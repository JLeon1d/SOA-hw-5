package producer

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand"
	"time"

	"github.com/google/uuid"

	"github.com/soa/hw5/internal/kafkax"
	moviev1 "github.com/soa/hw5/proto/movie_events/v1"
)

type Generator struct {
	producer *kafkax.Producer
	log      *slog.Logger
	rate     time.Duration
	users    []string
	movies   []string
	devices  []moviev1.DeviceType
	rng      *rand.Rand
}

func NewGenerator(p *kafkax.Producer, log *slog.Logger, rate time.Duration, nUsers, nMovies int) *Generator {
	users := make([]string, nUsers)
	for i := range users {
		users[i] = fmt.Sprintf("user-%04d", i)
	}
	movies := make([]string, nMovies)
	for i := range movies {
		movies[i] = fmt.Sprintf("movie-%03d", i)
	}
	return &Generator{
		producer: p,
		log:      log,
		rate:     rate,
		users:    users,
		movies:   movies,
		devices:  []moviev1.DeviceType{moviev1.DeviceType_MOBILE, moviev1.DeviceType_DESKTOP, moviev1.DeviceType_TV, moviev1.DeviceType_TABLET},
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (g *Generator) Run(ctx context.Context) {
	g.log.Info("event generator started", "rate", g.rate.String(), "users", len(g.users), "movies", len(g.movies))
	ticker := time.NewTicker(g.rate)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			g.emitSession(ctx)
		}
	}
}

func (g *Generator) emitSession(ctx context.Context) {
	user := g.users[g.rng.Intn(len(g.users))]
	movie := g.movies[g.rng.Intn(len(g.movies))]
	device := g.devices[g.rng.Intn(len(g.devices))]
	sessionID := uuid.NewString()

	now := time.Now().UTC()
	progress := int32(0)

	g.publish(ctx, user, movie, sessionID, device, moviev1.EventType_VIEW_STARTED, progress, now)

	if g.rng.Float64() < 0.6 {
		progress += int32(30 + g.rng.Intn(120))
		g.publish(ctx, user, movie, sessionID, device, moviev1.EventType_VIEW_PAUSED, progress, now.Add(time.Second*time.Duration(progress)))
		progress += 1
		g.publish(ctx, user, movie, sessionID, device, moviev1.EventType_VIEW_RESUMED, progress, now.Add(time.Second*time.Duration(progress+2)))
	}

	progress += int32(60 + g.rng.Intn(240))
	if g.rng.Float64() < 0.7 {
		g.publish(ctx, user, movie, sessionID, device, moviev1.EventType_VIEW_FINISHED, progress, now.Add(time.Second*time.Duration(progress+5)))
		if g.rng.Float64() < 0.3 {
			g.publish(ctx, user, movie, sessionID, device, moviev1.EventType_LIKED, progress, now.Add(time.Second*time.Duration(progress+6)))
		}
	}

	if g.rng.Float64() < 0.2 {
		g.publish(ctx, user, "", sessionID, device, moviev1.EventType_SEARCHED, 0, now)
	}
}

func (g *Generator) publish(ctx context.Context, user, movie, session string, device, eventType interface{}, progress int32, ts time.Time) {
	if ctx.Err() != nil {
		return
	}
	et := eventType.(moviev1.EventType)
	dt := device.(moviev1.DeviceType)
	ev := &moviev1.MovieEvent{
		EventId:         uuid.NewString(),
		UserId:          user,
		MovieId:         movie,
		EventType:       et,
		TimestampUnixMs: ts.UnixMilli(),
		DeviceType:      dt,
		SessionId:       session,
		ProgressSeconds: progress,
	}
	if err := g.producer.Publish(ev.UserId, ev, ev.EventId, et.String(), ts); err != nil {
		g.log.Error("generator publish failed", "err", err)
	}
}
