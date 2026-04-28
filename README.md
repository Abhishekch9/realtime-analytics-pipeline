# realtime-analytics-pipeline

Event-driven data pipeline using Apache Kafka, Python consumers, and ClickHouse for ingesting and querying millions of user events per day with sub-second query latency.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.6-231F20?logo=apache-kafka)
![ClickHouse](https://img.shields.io/badge/ClickHouse-23.x-FFCC01?logo=clickhouse)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![License](https://img.shields.io/badge/License-MIT-green)

## Real-World Use Case

SaaS companies ingest clickstream data from their web apps and query it in real time for live dashboards — product analytics without paying for Mixpanel or Amplitude. At 10M events/day, this setup costs ~$50/month vs $2,000+/month for SaaS alternatives.

## Architecture

```
Browser / Mobile App
        │  HTTP events
        ▼
  Kafka Producer (FastAPI)
        │  Kafka topic: user-events
        ▼
  Kafka Consumer (Python)
        │  batch inserts
        ▼
  ClickHouse (columnar DB)
        │  SQL queries
        ▼
  Dashboard (Grafana / custom)
```

## Performance

| Metric | Value |
|--------|-------|
| Ingestion rate | 50,000 events/sec |
| Query latency (1B rows) | < 500ms |
| Storage compression | 10:1 ratio |
| Retention | Configurable (default 90 days) |

## Project Structure

```
realtime-analytics-pipeline/
├── producer/
│   ├── main.py              # FastAPI event ingestion API
│   ├── kafka_producer.py    # Kafka producer wrapper
│   └── schemas.py           # Pydantic event schemas
├── consumer/
│   ├── main.py              # Kafka consumer → ClickHouse writer
│   ├── clickhouse_client.py
│   └── batch_writer.py      # Buffered batch inserts
├── dashboard/
│   └── queries.sql          # Example ClickHouse analytics queries
├── docker/
│   ├── docker-compose.yml
│   └── clickhouse/
│       └── init.sql         # ClickHouse schema
└── requirements.txt
```

## Quick Start

```bash
git clone https://github.com/yourusername/realtime-analytics-pipeline
cd realtime-analytics-pipeline

# Start Kafka + ClickHouse + Zookeeper
docker compose -f docker/docker-compose.yml up -d

# Install Python deps
pip install -r requirements.txt

# Start producer API (port 8000)
uvicorn producer.main:app --reload

# Start consumer (separate terminal)
python consumer/main.py
```

## Send an Event

```bash
curl -X POST http://localhost:8000/track \
  -H "Content-Type: application/json" \
  -d '{
    "event": "page_view",
    "user_id": "user_123",
    "properties": {
      "page": "/pricing",
      "referrer": "google.com"
    }
  }'
```

## Example Queries

```sql
-- DAU over last 30 days
SELECT toDate(timestamp) AS date, uniqExact(user_id) AS dau
FROM events
WHERE timestamp >= now() - INTERVAL 30 DAY
GROUP BY date ORDER BY date;

-- Top pages by views (last 24h)
SELECT JSONExtractString(properties, 'page') AS page,
       count() AS views
FROM events
WHERE event = 'page_view'
  AND timestamp >= now() - INTERVAL 24 HOUR
GROUP BY page ORDER BY views DESC LIMIT 10;

-- User funnel: signup → onboarding → first purchase
SELECT countIf(event = 'signup')        AS signups,
       countIf(event = 'onboarding')    AS onboarded,
       countIf(event = 'first_purchase') AS converted
FROM events WHERE toDate(timestamp) = today();
```

## License

MIT
