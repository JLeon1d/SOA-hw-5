package aggregator

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
	pool *pgxpool.Pool
}

func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

func (s *PGStore) Upsert(ctx context.Context, metrics []Metric) error {
	if len(metrics) == 0 {
		return nil
	}
	const q = `
		INSERT INTO daily_metrics (event_date, metric, dimension, value, computed_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (event_date, metric, dimension)
		DO UPDATE SET value = EXCLUDED.value, computed_at = EXCLUDED.computed_at`

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	now := time.Now().UTC()
	for _, m := range metrics {
		if _, err := tx.Exec(ctx, q, m.Date, m.Name, m.Dimension, m.Value, now); err != nil {
			return fmt.Errorf("upsert %s/%s: %w", m.Name, m.Dimension, err)
		}
	}
	return tx.Commit(ctx)
}
