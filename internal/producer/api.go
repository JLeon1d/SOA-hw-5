package producer

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/soa/hw5/internal/kafkax"
	moviev1 "github.com/soa/hw5/proto/movie_events/v1"
)

type EventInput struct {
	EventID         string    `json:"event_id,omitempty"`
	UserID          string    `json:"user_id"`
	MovieID         string    `json:"movie_id"`
	EventType       string    `json:"event_type"`
	Timestamp       time.Time `json:"timestamp"`
	DeviceType      string    `json:"device_type"`
	SessionID       string    `json:"session_id"`
	ProgressSeconds int32     `json:"progress_seconds"`
}

type Server struct {
	producer *kafkax.Producer
	log      *slog.Logger
}

func NewServer(p *kafkax.Producer, log *slog.Logger) *Server {
	return &Server{producer: p, log: log}
}

func (s *Server) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", s.handleCreateEvent)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func (s *Server) handleCreateEvent(w http.ResponseWriter, r *http.Request) {
	var in EventInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid json: %s", err))
		return
	}
	ev, err := BuildEvent(in)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.producer.Publish(ev.UserId, ev, ev.EventId, ev.EventType.String(), time.UnixMilli(ev.TimestampUnixMs)); err != nil {
		s.log.Error("publish failed", "err", err)
		writeErr(w, http.StatusBadGateway, "publish failed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"event_id": ev.EventId})
}

func BuildEvent(in EventInput) (*moviev1.MovieEvent, error) {
	if in.UserID == "" {
		return nil, fmt.Errorf("user_id is required")
	}
	if in.MovieID == "" && in.EventType != "SEARCHED" {
		return nil, fmt.Errorf("movie_id is required")
	}
	evType, ok := moviev1.EventType_value[in.EventType]
	if !ok || evType == 0 {
		return nil, fmt.Errorf("invalid event_type: %q", in.EventType)
	}
	devType, ok := moviev1.DeviceType_value[in.DeviceType]
	if !ok || devType == 0 {
		return nil, fmt.Errorf("invalid device_type: %q", in.DeviceType)
	}
	if in.SessionID == "" {
		return nil, fmt.Errorf("session_id is required")
	}
	if in.ProgressSeconds < 0 {
		return nil, fmt.Errorf("progress_seconds must be non-negative")
	}
	eventID := in.EventID
	if eventID == "" {
		eventID = uuid.NewString()
	}
	ts := in.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	return &moviev1.MovieEvent{
		EventId:         eventID,
		UserId:          in.UserID,
		MovieId:         in.MovieID,
		EventType:       moviev1.EventType(evType),
		TimestampUnixMs: ts.UTC().UnixMilli(),
		DeviceType:      moviev1.DeviceType(devType),
		SessionId:       in.SessionID,
		ProgressSeconds: in.ProgressSeconds,
	}, nil
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
