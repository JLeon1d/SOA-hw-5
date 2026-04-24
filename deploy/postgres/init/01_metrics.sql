CREATE TABLE IF NOT EXISTS daily_metrics (
    id          BIGSERIAL PRIMARY KEY,
    event_date  DATE        NOT NULL,
    metric      TEXT        NOT NULL,
    dimension   TEXT        NOT NULL DEFAULT '',
    value       DOUBLE PRECISION NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (event_date, metric, dimension)
);

CREATE INDEX IF NOT EXISTS idx_daily_metrics_date ON daily_metrics(event_date);
CREATE INDEX IF NOT EXISTS idx_daily_metrics_metric ON daily_metrics(metric);
