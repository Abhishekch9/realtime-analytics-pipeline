CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
    event_id     String,
    event        LowCardinality(String),
    user_id      String,
    anonymous_id String,
    properties   String,   -- JSON blob
    context      String,   -- JSON blob
    timestamp    Float64,
    date         Date MATERIALIZED toDate(fromUnixTimestamp(toUInt32(timestamp)))
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (event, user_id, timestamp)
TTL date + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- Materialized view: daily event counts per type
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.event_counts_daily
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (date, event)
AS
SELECT
    toDate(fromUnixTimestamp(toUInt32(timestamp))) AS date,
    event,
    count() AS cnt
FROM analytics.events
GROUP BY date, event;
