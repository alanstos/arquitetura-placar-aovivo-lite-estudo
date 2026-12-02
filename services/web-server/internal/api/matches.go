package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

// GET /matches[?status=scheduled|live|half_time|finished]
func (s *Server) listMatches(w http.ResponseWriter, r *http.Request) {
	status := events.MatchStatus(r.URL.Query().Get("status"))
	switch status {
	case "", events.StatusScheduled, events.StatusLive, events.StatusHalfTime, events.StatusFinished:
	default:
		writeError(w, http.StatusBadRequest, "status must be scheduled, live, half_time or finished")
		return
	}
	list, err := s.history.ListMatches(r.Context(), status)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

// MatchDetail is the response of GET /matches/{match_id}: the snapshot plus
// where it came from ("redis" while the match is not finished, "postgres" after).
type MatchDetail struct {
	livestate.Snapshot
	Source string `json:"source"`
}

// GET /matches/{match_id}
func (s *Server) getMatch(w http.ResponseWriter, r *http.Request) {
	id, ok := matchID(w, r)
	if !ok {
		return
	}
	detail, err := s.detail(r.Context(), id)
	if errors.Is(err, errNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

// detail picks the source of a match:
//   - not finished: the Redis snapshot (kept up to date by redis-state);
//   - finished, or missing from Redis: rebuilt from the Postgres event log
//     with the same Snapshot.Apply the consumer uses, so both look identical.
func (s *Server) detail(ctx context.Context, id string) (MatchDetail, error) {
	snap, err := s.live.Snapshot(ctx, id)
	if err != nil {
		return MatchDetail{}, err
	}
	if snap != nil && snap.Status != events.StatusFinished {
		return MatchDetail{Snapshot: *snap, Source: "redis"}, nil
	}

	list, err := s.history.MatchEvents(ctx, id)
	if err != nil {
		return MatchDetail{}, err
	}
	if len(list) > 0 {
		return MatchDetail{Snapshot: rebuild(list), Source: "postgres"}, nil
	}
	if snap != nil { // finished in Redis but not in Postgres yet (consumer lag)
		return MatchDetail{Snapshot: *snap, Source: "redis"}, nil
	}
	return MatchDetail{}, errNotFound
}

// rebuild replays stored events into a snapshot.
func rebuild(list []events.Event) livestate.Snapshot {
	var snap livestate.Snapshot
	for _, e := range list {
		snap.Apply(e)
	}
	return snap
}
