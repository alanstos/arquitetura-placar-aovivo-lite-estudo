// Package api is the HTTP API of the frontend: REST for queries and
// Server-Sent Events (SSE) for live updates.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/web-server/internal/postgres"
)

// History is the durable side (Postgres): match list and event log.
type History interface {
	ListMatches(ctx context.Context, status events.MatchStatus) ([]postgres.MatchSummary, error)
	MatchEvents(ctx context.Context, matchID string) ([]events.Event, error)
}

// Live is the real-time side (Redis): snapshots and Pub/Sub.
type Live interface {
	Snapshot(ctx context.Context, matchID string) (*livestate.Snapshot, error)
	Subscribe(ctx context.Context, channel string) (msgs <-chan []byte, stop func(), err error)
}

// Server holds the dependencies of the handlers.
type Server struct {
	history History
	live    Live
	log     *slog.Logger

	// Heartbeat is how often an idle SSE stream gets a comment line, so
	// proxies and browsers do not consider the connection dead.
	Heartbeat time.Duration
	// CORSOrigin is sent as Access-Control-Allow-Origin ("" disables CORS).
	CORSOrigin string
}

// New creates a Server.
func New(history History, live Live, log *slog.Logger) *Server {
	return &Server{history: history, live: live, log: log, Heartbeat: 15 * time.Second, CORSOrigin: "*"}
}

// Handler returns the routes (Go 1.22+ patterns).
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	mux.HandleFunc("GET /matches", s.listMatches)
	mux.HandleFunc("GET /matches/{match_id}", s.getMatch)
	mux.HandleFunc("GET /matches/{match_id}/events", s.matchStream)
	mux.HandleFunc("GET /matches/{match_id}/stats", s.matchStats)
	mux.HandleFunc("GET /events", s.allMatchesStream)
	return s.cors(mux)
}

func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.CORSOrigin != "" {
			w.Header().Set("Access-Control-Allow-Origin", s.CORSOrigin)
		}
		next.ServeHTTP(w, r)
	})
}

// errNotFound means the match exists neither in Redis nor in Postgres.
var errNotFound = errors.New("match not found")

// matchID reads and validates the {match_id} path value. IDs are always
// UUIDs: anything else (like "1" or "1001") is rejected.
func matchID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("match_id")
	if !events.IsUUID(id) {
		writeError(w, http.StatusBadRequest, "match_id must be a UUID")
		return "", false
	}
	return id, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// internalError logs the cause and hides it from the client.
func (s *Server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}
