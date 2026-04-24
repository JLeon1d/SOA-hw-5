package aggregator

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

type Metric struct {
	Date      time.Time
	Name      string
	Dimension string
	Value     float64
}

type Computer struct {
	ch clickhouse.Conn
}

func NewComputer(ch clickhouse.Conn) *Computer {
	return &Computer{ch: ch}
}

func (c *Computer) Compute(ctx context.Context, date time.Time) ([]Metric, error) {
	day := date.UTC().Format("2006-01-02")
	var metrics []Metric

	steps := []func(context.Context, string) ([]Metric, error){
		c.dau,
		c.avgWatchTime,
		c.topMovies,
		c.conversion,
		c.retention,
	}
	for _, step := range steps {
		part, err := step(ctx, day)
		if err != nil {
			return nil, err
		}
		metrics = append(metrics, part...)
	}
	return metrics, nil
}

func parseDay(s string) time.Time {
	t, _ := time.Parse("2006-01-02", s)
	return t
}

func (c *Computer) dau(ctx context.Context, day string) ([]Metric, error) {
	const q = `SELECT uniqExact(user_id) FROM analytics.events_raw WHERE event_date = ?`
	var v uint64
	if err := c.ch.QueryRow(ctx, q, day).Scan(&v); err != nil {
		return nil, fmt.Errorf("dau: %w", err)
	}
	return []Metric{{Date: parseDay(day), Name: "dau", Value: float64(v)}}, nil
}

func (c *Computer) avgWatchTime(ctx context.Context, day string) ([]Metric, error) {
	const q = `
		SELECT avg(progress_seconds)
		FROM analytics.events_raw
		WHERE event_date = ? AND event_type = 2`
	var v float64
	if err := c.ch.QueryRow(ctx, q, day).Scan(&v); err != nil {
		return nil, fmt.Errorf("avg_watch_time: %w", err)
	}
	return []Metric{{Date: parseDay(day), Name: "avg_watch_time_seconds", Value: v}}, nil
}

func (c *Computer) topMovies(ctx context.Context, day string) ([]Metric, error) {
	const q = `
		SELECT movie_id, countIf(event_type = 1) AS views
		FROM analytics.events_raw
		WHERE event_date = ? AND movie_id != ''
		GROUP BY movie_id
		ORDER BY views DESC
		LIMIT 10`
	rows, err := c.ch.Query(ctx, q, day)
	if err != nil {
		return nil, fmt.Errorf("top_movies: %w", err)
	}
	defer rows.Close()
	var out []Metric
	for rows.Next() {
		var movie string
		var views uint64
		if err := rows.Scan(&movie, &views); err != nil {
			return nil, err
		}
		out = append(out, Metric{Date: parseDay(day), Name: "top_movie_views", Dimension: movie, Value: float64(views)})
	}
	return out, rows.Err()
}

func (c *Computer) conversion(ctx context.Context, day string) ([]Metric, error) {
	const q = `
		SELECT
			countIf(event_type = 1) AS started,
			countIf(event_type = 2) AS finished
		FROM analytics.events_raw
		WHERE event_date = ?`
	var started, finished uint64
	if err := c.ch.QueryRow(ctx, q, day).Scan(&started, &finished); err != nil {
		return nil, fmt.Errorf("conversion: %w", err)
	}
	var ratio float64
	if started > 0 {
		ratio = float64(finished) / float64(started)
	}
	return []Metric{
		{Date: parseDay(day), Name: "views_started", Value: float64(started)},
		{Date: parseDay(day), Name: "views_finished", Value: float64(finished)},
		{Date: parseDay(day), Name: "view_conversion", Value: ratio},
	}, nil
}

func (c *Computer) retention(ctx context.Context, day string) ([]Metric, error) {
	const q = `
		WITH
			first_seen AS (
				SELECT user_id, min(event_date) AS first_date
				FROM analytics.events_raw
				WHERE event_type IN (1, 2)
				GROUP BY user_id
			),
			cohort AS (
				SELECT user_id FROM first_seen WHERE first_date = ?
			),
			returned AS (
				SELECT
					e.user_id AS user_id,
					dateDiff('day', toDate(?), e.event_date) AS day_offset
				FROM analytics.events_raw e
				INNER JOIN cohort c ON e.user_id = c.user_id
				WHERE e.event_date > toDate(?) AND e.event_type IN (1, 2)
			)
		SELECT
			(SELECT count() FROM cohort) AS cohort_size,
			uniqExactIf(user_id, day_offset = 1) AS returned_d1,
			uniqExactIf(user_id, day_offset = 7) AS returned_d7
		FROM returned`
	var cohortSize, d1, d7 uint64
	if err := c.ch.QueryRow(ctx, q, day, day, day).Scan(&cohortSize, &d1, &d7); err != nil {
		return nil, fmt.Errorf("retention: %w", err)
	}
	var r1, r7 float64
	if cohortSize > 0 {
		r1 = float64(d1) / float64(cohortSize)
		r7 = float64(d7) / float64(cohortSize)
	}
	return []Metric{
		{Date: parseDay(day), Name: "cohort_size", Value: float64(cohortSize)},
		{Date: parseDay(day), Name: "retention_d1", Value: r1},
		{Date: parseDay(day), Name: "retention_d7", Value: r7},
	}, nil
}

func (c *Computer) PersistToClickHouse(ctx context.Context, metrics []Metric) error {
	if len(metrics) == 0 {
		return nil
	}
	batch, err := c.ch.PrepareBatch(ctx, "INSERT INTO analytics.daily_metrics (event_date, metric, dimension, value, computed_at)")
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	for _, m := range metrics {
		if err := batch.Append(m.Date, m.Name, m.Dimension, m.Value, now); err != nil {
			return err
		}
	}
	return batch.Send()
}
