package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/robfig/cron/v3"

	"github.com/soa/hw5/internal/aggregator"
	"github.com/soa/hw5/internal/config"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.LoadAggregator()
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	ch, err := openClickHouse(cfg.ClickHouseDSN)
	if err != nil {
		log.Error("clickhouse open", "err", err)
		os.Exit(1)
	}
	defer ch.Close()

	pool, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		log.Error("postgres open", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	svc := aggregator.NewService(aggregator.NewComputer(ch), aggregator.NewPGStore(pool), log, cfg.LookbackDays)

	c := cron.New(cron.WithSeconds(), cron.WithChain(cron.SkipIfStillRunning(cron.DefaultLogger)))
	if _, err := c.AddFunc(cfg.Schedule, func() { svc.RunCycle(ctx) }); err != nil {
		log.Error("cron schedule", "err", err, "spec", cfg.Schedule)
		os.Exit(1)
	}
	c.Start()
	defer c.Stop()
	log.Info("cron started", "schedule", cfg.Schedule)

	httpSrv := &http.Server{Addr: cfg.HTTPAddr, Handler: svc.Routes(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("aggregator listening", "addr", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
}

func openClickHouse(dsn string) (clickhouse.Conn, error) {
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	opts.DialTimeout = 10 * time.Second
	return clickhouse.Open(opts)
}
