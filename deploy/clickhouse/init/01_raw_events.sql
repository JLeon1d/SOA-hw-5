CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events_raw
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       Int32,
    event_type_name  String MATERIALIZED multiIf(
                            event_type = 1, 'VIEW_STARTED',
                            event_type = 2, 'VIEW_FINISHED',
                            event_type = 3, 'VIEW_PAUSED',
                            event_type = 4, 'VIEW_RESUMED',
                            event_type = 5, 'LIKED',
                            event_type = 6, 'SEARCHED',
                            'UNKNOWN'),
    event_ts         DateTime64(3, 'UTC') MATERIALIZED fromUnixTimestamp64Milli(timestamp_unix_ms),
    event_date       Date MATERIALIZED toDate(event_ts),
    timestamp_unix_ms Int64,
    device_type      Int32,
    session_id       String,
    progress_seconds Int32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, user_id, timestamp_unix_ms)
TTL event_date + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS analytics.events_kafka
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       Int32,
    timestamp_unix_ms Int64,
    device_type      Int32,
    session_id       String,
    progress_seconds Int32
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'movie-events',
    kafka_group_name = 'clickhouse-movie-events',
    kafka_format = 'ProtobufSingle',
    kafka_schema = 'movie_event.proto:MovieEvent',
    kafka_num_consumers = 1,
    kafka_thread_per_consumer = 0,
    kafka_skip_broken_messages = 10;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.events_mv TO analytics.events_raw AS
SELECT
    event_id,
    user_id,
    movie_id,
    event_type,
    timestamp_unix_ms,
    device_type,
    session_id,
    progress_seconds
FROM analytics.events_kafka;
