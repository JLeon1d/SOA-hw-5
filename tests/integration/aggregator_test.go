//go:build integration

package integration

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func openPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), postgresDSN())
	require.NoError(t, err)
	return pool
}

func seedEvents(t *testing.T, day time.Time, userCount, startEvents, finishEvents int) {
	t.Helper()
	ch := openClickHouse(t)
	defer ch.Close()
	ctx := context.Background()

	// isolate the day's partition so re-runs are deterministic
	require.NoError(t, ch.Exec(ctx,
		"ALTER TABLE analytics.events_raw DELETE WHERE event_date = toDate(?) SETTINGS mutations_sync = 2",
		day.Format("2006-01-02")))

	batch, err := ch.PrepareBatch(ctx,
		`INSERT INTO analytics.events_raw
		 (event_id, user_id, movie_id, event_type, timestamp_unix_ms, device_type, session_id, progress_seconds)`)
	require.NoError(t, err)

	baseTs := day.UTC()

	// users making VIEW_STARTED
	for i := 0; i < startEvents; i++ {
		user := fmt.Sprintf("agg-user-%d-%d", day.Unix(), i%userCount)
		ts := baseTs.Add(time.Duration(i) * time.Minute).UnixMilli()
		require.NoError(t, batch.Append(
			uuid.NewString(), user, fmt.Sprintf("agg-movie-%d", i%3),
			int32(1), ts, int32(1), uuid.NewString(), int32(0),
		))
	}
	// some FINISHED events with progress
	for i := 0; i < finishEvents; i++ {
		user := fmt.Sprintf("agg-user-%d-%d", day.Unix(), i%userCount)
		ts := baseTs.Add(time.Duration(i) * time.Minute).Add(10 * time.Second).UnixMilli()
		require.NoError(t, batch.Append(
			uuid.NewString(), user, fmt.Sprintf("agg-movie-%d", i%3),
			int32(2), ts, int32(1), uuid.NewString(), int32(120+i),
		))
	}
	require.NoError(t, batch.Send())

	// ensure ClickHouse has flushed parts
	require.NoError(t, ch.Exec(ctx, "OPTIMIZE TABLE analytics.events_raw FINAL"))
}

func TestAggregator_Recompute(t *testing.T) {
	waitForHTTP(t, aggregatorURL()+"/health", 60*time.Second)

	day := time.Now().UTC().Truncate(24 * time.Hour).Add(-48 * time.Hour)
	dayStr := day.Format("2006-01-02")

	seedEvents(t, day, 5, 10, 6)

	triggerRecompute(t, dayStr)

	pool := openPostgres(t)
	defer pool.Close()

	metrics := readMetrics(t, pool, dayStr)

	require.Equal(t, float64(5), metrics["dau"], "DAU should match unique users")
	require.Equal(t, float64(10), metrics["views_started"])
	require.Equal(t, float64(6), metrics["views_finished"])
	require.InDelta(t, 0.6, metrics["view_conversion"], 0.0001)
	require.Greater(t, metrics["avg_watch_time_seconds"], 100.0)

	// idempotency: second call must not duplicate rows
	triggerRecompute(t, dayStr)
	countAfter := countMetricRows(t, pool, dayStr)

	triggerRecompute(t, dayStr)
	countFinal := countMetricRows(t, pool, dayStr)
	require.Equal(t, countAfter, countFinal, "recompute must be idempotent")
}

func triggerRecompute(t *testing.T, day string) {
	t.Helper()
	req, _ := http.NewRequest("POST", aggregatorURL()+"/recompute?date="+day, nil)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equalf(t, http.StatusOK, resp.StatusCode, "recompute status for %s", day)
}

func readMetrics(t *testing.T, pool *pgxpool.Pool, day string) map[string]float64 {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT metric, value FROM daily_metrics WHERE event_date = $1 AND dimension = ''`, day)
	require.NoError(t, err)
	defer rows.Close()
	out := make(map[string]float64)
	for rows.Next() {
		var name string
		var val float64
		require.NoError(t, rows.Scan(&name, &val))
		out[name] = val
	}
	require.NoError(t, rows.Err())
	return out
}

func countMetricRows(t *testing.T, pool *pgxpool.Pool, day string) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT count(*) FROM daily_metrics WHERE event_date = $1`, day).Scan(&n))
	return n
}
