from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from typing import Any, Optional
from kafka import KafkaProducer
import json, time, uuid, os

app = FastAPI(title="Analytics Ingestion API", version="1.0.0")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "user-events")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    compression_type="gzip",
    batch_size=16384,
    linger_ms=5,
    retries=3,
)


class Event(BaseModel):
    event: str                              = Field(..., example="page_view")
    user_id: str                            = Field(..., example="user_abc123")
    anonymous_id: Optional[str]             = None
    properties: dict[str, Any]             = Field(default_factory=dict)
    context: Optional[dict[str, Any]]       = None


class TrackResponse(BaseModel):
    status: str
    event_id: str
    timestamp: float


@app.post("/track", response_model=TrackResponse, status_code=202)
async def track(event: Event):
    """Ingest a single analytics event."""
    payload = {
        "event_id":    str(uuid.uuid4()),
        "event":       event.event,
        "user_id":     event.user_id,
        "anonymous_id": event.anonymous_id,
        "properties":  event.properties,
        "context":     event.context or {},
        "timestamp":   time.time(),
    }

    future = producer.send(KAFKA_TOPIC, value=payload)
    try:
        future.get(timeout=5)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Kafka unavailable: {e}")

    return TrackResponse(
        status="queued",
        event_id=payload["event_id"],
        timestamp=payload["timestamp"],
    )


@app.post("/batch", status_code=202)
async def batch_track(events: list[Event]):
    """Ingest up to 100 events in a single request."""
    if len(events) > 100:
        raise HTTPException(status_code=400, detail="Max 100 events per batch")

    event_ids = []
    ts = time.time()
    for event in events:
        eid = str(uuid.uuid4())
        payload = {
            "event_id":  eid,
            "event":     event.event,
            "user_id":   event.user_id,
            "properties": event.properties,
            "timestamp": ts,
        }
        producer.send(KAFKA_TOPIC, value=payload)
        event_ids.append(eid)

    producer.flush()
    return {"status": "queued", "count": len(events), "event_ids": event_ids}


@app.get("/health")
async def health():
    return {"status": "ok", "kafka_topic": KAFKA_TOPIC}
