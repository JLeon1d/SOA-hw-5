//go:build integration

package integration

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func producerURL() string   { return envOr("PRODUCER_URL", "http://localhost:8080") }
func aggregatorURL() string { return envOr("AGGREGATOR_URL", "http://localhost:8081") }
func clickhouseDSN() string {
	return envOr("CLICKHOUSE_DSN", "clickhouse://default:@localhost:9000/analytics?dial_timeout=10s")
}
func postgresDSN() string {
	return envOr("POSTGRES_DSN", "postgres://movie:movie@localhost:5432/movie_analytics?sslmode=disable")
}

func openClickHouse(t *testing.T) clickhouse.Conn {
	t.Helper()
	opts, err := clickhouse.ParseDSN(clickhouseDSN())
	require.NoError(t, err)
	conn, err := clickhouse.Open(opts)
	require.NoError(t, err)
	return conn
}

func waitForHTTP(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode < 500 {
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", url)
}

func TestPipeline_ProducerToClickHouse(t *testing.T) {
	waitForHTTP(t, producerURL()+"/health", 60*time.Second)

	eventID := uuid.NewString()
	userID := "test-user-" + uuid.NewString()
	movieID := "test-movie-" + uuid.NewString()
	sessionID := uuid.NewString()
	now := time.Now().UTC().Truncate(time.Second)

	body, _ := json.Marshal(map[string]any{
		"event_id":         eventID,
		"user_id":          userID,
		"movie_id":         movieID,
		"event_type":       "VIEW_STARTED",
		"timestamp":        now.Format(time.RFC3339Nano),
		"device_type":      "MOBILE",
		"session_id":       sessionID,
		"progress_seconds": 0,
	})
	resp, err := http.Post(producerURL()+"/events", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusAccepted, resp.StatusCode)

	ch := openClickHouse(t)
	defer ch.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	require.Eventually(t, func() bool {
		var (
			movie   string
			etype   int32
			device  int32
			session string
		)
		err := ch.QueryRow(ctx,
			`SELECT movie_id, event_type, device_type, session_id
			 FROM analytics.events_raw
			 WHERE event_id = ? LIMIT 1`, eventID).Scan(&movie, &etype, &device, &session)
		if err != nil {
			if err == sql.ErrNoRows {
				return false
			}
			t.Logf("query err: %v", err)
			return false
		}
		return movie == movieID && etype == 1 && device == 1 && session == sessionID
	}, 45*time.Second, 500*time.Millisecond, "event not propagated to ClickHouse")
}

func TestPipeline_InvalidEventRejected(t *testing.T) {
	waitForHTTP(t, producerURL()+"/health", 30*time.Second)
	body := []byte(`{"user_id":"u","movie_id":"m","event_type":"WRONG","device_type":"MOBILE","session_id":"s"}`)
	resp, err := http.Post(producerURL()+"/events", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestPipeline_SchemaRegistered(t *testing.T) {
	srURL := envOr("SCHEMA_REGISTRY_URL", "http://localhost:8085")
	waitForHTTP(t, srURL+"/subjects", 30*time.Second)

	resp, err := http.Get(srURL + "/subjects/movie-events-value/versions")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var versions []int
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&versions))
	require.NotEmpty(t, versions, "expected at least one registered schema version")
}
