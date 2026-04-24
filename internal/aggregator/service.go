package aggregator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"
)

type Service struct {
	comp     *Computer
	pg       *PGStore
	log      *slog.Logger
	lookback int
}

func NewService(comp *Computer, pg *PGStore, log *slog.Logger, lookbackDays int) *Service {
	if lookbackDays <= 0 {
		lookbackDays = 1
	}
	return &Service{comp: comp, pg: pg, log: log, lookback: lookbackDays}
}

func (s *Service) Recompute(ctx context.Context, date time.Time) (int, error) {
	start := time.Now()
	metrics, err := s.comp.Compute(ctx, date)
	if err != nil {
		return 0, fmt.Errorf("compute: %w", err)
	}
	if err := retry(ctx, 3, 500*time.Millisecond, func() error {
		return s.comp.PersistToClickHouse(ctx, metrics)
	}); err != nil {
		return 0, fmt.Errorf("persist clickhouse: %w", err)
	}
	if err := retry(ctx, 3, 500*time.Millisecond, func() error {
		return s.pg.Upsert(ctx, metrics)
	}); err != nil {
		return 0, fmt.Errorf("upsert postgres: %w", err)
	}
	s.log.Info("cycle finished",
		"date", date.Format("2006-01-02"),
		"metrics_written", len(metrics),
		"duration", time.Since(start).String(),
	)
	return len(metrics), nil
}

func (s *Service) RunCycle(ctx context.Context) {
	s.log.Info("cycle started", "lookback_days", s.lookback)
	now := time.Now().UTC()
	for i := 0; i < s.lookback; i++ {
		date := now.AddDate(0, 0, -i)
		if _, err := s.Recompute(ctx, date); err != nil {
			s.log.Error("recompute failed", "date", date.Format("2006-01-02"), "err", err)
		}
	}
}

func (s *Service) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /recompute", s.handleRecompute)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func (s *Service) handleRecompute(w http.ResponseWriter, r *http.Request) {
	dateStr := r.URL.Query().Get("date")
	if dateStr == "" {
		dateStr = time.Now().UTC().Format("2006-01-02")
	}
	date, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid date: %s", err))
		return
	}
	n, err := s.Recompute(r.Context(), date)
	if err != nil {
		s.log.Error("manual recompute failed", "date", dateStr, "err", err)
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"date": dateStr, "metrics_written": n})
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func retry(ctx context.Context, attempts int, delay time.Duration, fn func() error) error {
	var err error
	for i := 0; i < attempts; i++ {
		if err = fn(); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(delay):
			delay *= 2
		}
	}
	return err
}
