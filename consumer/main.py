import json, os, time, logging
from kafka import KafkaConsumer
from clickhouse_driver import Client

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "user-events")
KAFKA_GROUP     = os.getenv("KAFKA_GROUP_ID", "analytics-consumer")
CH_HOST         = os.getenv("CLICKHOUSE_HOST", "localhost")
BATCH_SIZE      = int(os.getenv("BATCH_SIZE", "500"))
FLUSH_INTERVAL  = int(os.getenv("FLUSH_INTERVAL_SECONDS", "5"))


def get_clickhouse_client() -> Client:
    return Client(host=CH_HOST, database="analytics")


def insert_batch(client: Client, batch: list[dict]) -> None:
    rows = [
        (
            row["event_id"],
            row["event"],
            row["user_id"],
            row.get("anonymous_id", ""),
            json.dumps(row.get("properties", {})),
            json.dumps(row.get("context", {})),
            row["timestamp"],
        )
        for row in batch
    ]
    client.execute(
        """
        INSERT INTO events
          (event_id, event, user_id, anonymous_id, properties, context, timestamp)
        VALUES
        """,
        rows,
    )
    log.info(f"Inserted {len(rows)} events into ClickHouse")


def main():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=BATCH_SIZE,
    )

    client = get_clickhouse_client()
    buffer: list[dict] = []
    last_flush = time.time()

    log.info(f"Consumer started. Listening to topic: {KAFKA_TOPIC}")

    try:
        for message in consumer:
            buffer.append(message.value)

            should_flush = (
                len(buffer) >= BATCH_SIZE
                or (time.time() - last_flush) >= FLUSH_INTERVAL
            )

            if should_flush and buffer:
                try:
                    insert_batch(client, buffer)
                    consumer.commit()
                    buffer.clear()
                    last_flush = time.time()
                except Exception as e:
                    log.error(f"ClickHouse insert failed: {e}")
                    time.sleep(2)

    except KeyboardInterrupt:
        log.info("Shutting down consumer...")
    finally:
        if buffer:
            insert_batch(client, buffer)
            consumer.commit()
        consumer.close()


if __name__ == "__main__":
    main()
