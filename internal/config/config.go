package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Producer struct {
	HTTPAddr         string
	KafkaBrokers     string
	KafkaTopic       string
	SchemaRegistry   string
	GeneratorEnabled bool
	GeneratorRate    time.Duration
	GeneratorUsers   int
	GeneratorMovies  int
}

type Aggregator struct {
	HTTPAddr      string
	ClickHouseDSN string
	PostgresDSN   string
	Schedule      string
	LookbackDays  int
}

func LoadProducer() (Producer, error) {
	return Producer{
		HTTPAddr:         env("HTTP_ADDR", ":8080"),
		KafkaBrokers:     must("KAFKA_BROKERS"),
		KafkaTopic:       env("KAFKA_TOPIC", "movie-events"),
		SchemaRegistry:   env("SCHEMA_REGISTRY_URL", ""),
		GeneratorEnabled: envBool("GENERATOR_ENABLED", false),
		GeneratorRate:    envDuration("GENERATOR_RATE", 200*time.Millisecond),
		GeneratorUsers:   envInt("GENERATOR_USERS", 50),
		GeneratorMovies:  envInt("GENERATOR_MOVIES", 20),
	}, nil
}

func LoadAggregator() (Aggregator, error) {
	return Aggregator{
		HTTPAddr:      env("HTTP_ADDR", ":8081"),
		ClickHouseDSN: must("CLICKHOUSE_DSN"),
		PostgresDSN:   must("POSTGRES_DSN"),
		Schedule:      env("SCHEDULE_CRON", "0 */15 * * * *"),
		LookbackDays:  envInt("LOOKBACK_DAYS", 8),
	}, nil
}

func env(k, def string) string {
	if v, ok := os.LookupEnv(k); ok {
		return v
	}
	return def
}

func must(k string) string {
	v := os.Getenv(k)
	if v == "" {
		panic(fmt.Sprintf("env %s is required", k))
	}
	return v
}

func envInt(k string, def int) int {
	if v, ok := os.LookupEnv(k); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(k string, def bool) bool {
	if v, ok := os.LookupEnv(k); ok {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(k); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
