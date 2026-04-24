CREATE TABLE IF NOT EXISTS analytics.daily_user_first_seen
(
    user_id    String,
    first_date Date
)
ENGINE = ReplacingMergeTree
ORDER BY user_id;

CREATE TABLE IF NOT EXISTS analytics.daily_metrics
(
    event_date   Date,
    metric       String,
    value        Float64,
    dimension    String DEFAULT '',
    computed_at  DateTime64(3, 'UTC') DEFAULT now64()
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, metric, dimension);
