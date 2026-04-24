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

	"github.com/soa/hw5/internal/config"
	"github.com/soa/hw5/internal/kafkax"
	"github.com/soa/hw5/internal/producer"
	"github.com/soa/hw5/internal/schemaregistry"
)

const protoSchema = `syntax = "proto3";

package movie_events.v1;

enum EventType {
  EVENT_TYPE_UNSPECIFIED = 0;
  VIEW_STARTED = 1;
  VIEW_FINISHED = 2;
  VIEW_PAUSED = 3;
  VIEW_RESUMED = 4;
  LIKED = 5;
  SEARCHED = 6;
}

enum DeviceType {
  DEVICE_TYPE_UNSPECIFIED = 0;
  MOBILE = 1;
  DESKTOP = 2;
  TV = 3;
  TABLET = 4;
}

message MovieEvent {
  string event_id = 1;
  string user_id = 2;
  string movie_id = 3;
  EventType event_type = 4;
  int64 timestamp_unix_ms = 5;
  DeviceType device_type = 6;
  string session_id = 7;
  int32 progress_seconds = 8;
}
`

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.LoadProducer()
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(1)
	}

	if cfg.SchemaRegistry != "" {
		registerSchemaWithRetry(log, cfg.SchemaRegistry, cfg.KafkaTopic)
	}

	kp, err := kafkax.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopic, log)
	if err != nil {
		log.Error("kafka producer", "err", err)
		os.Exit(1)
	}
	defer kp.Close()

	srv := producer.NewServer(kp, log)
	httpSrv := &http.Server{Addr: cfg.HTTPAddr, Handler: srv.Routes(), ReadHeaderTimeout: 5 * time.Second}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if cfg.GeneratorEnabled {
		gen := producer.NewGenerator(kp, log, cfg.GeneratorRate, cfg.GeneratorUsers, cfg.GeneratorMovies)
		go gen.Run(ctx)
	}

	go func() {
		log.Info("producer listening", "addr", cfg.HTTPAddr, "generator", cfg.GeneratorEnabled)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
}

func registerSchemaWithRetry(log *slog.Logger, url, topic string) {
	client := schemaregistry.New(url)
	subject := topic + "-value"
	for i := 0; i < 30; i++ {
		id, err := client.RegisterProtobuf(subject, protoSchema)
		if err == nil {
			log.Info("schema registered", "subject", subject, "id", id)
			return
		}
		log.Warn("schema registry not ready", "attempt", i+1, "err", err)
		time.Sleep(2 * time.Second)
	}
	log.Error("schema registry unavailable, continuing without registration")
}
