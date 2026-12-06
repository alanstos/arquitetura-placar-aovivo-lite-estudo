package redisstate

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

var (
	testMatch   = events.MatchID("csv", "1001")
	testKickoff = time.Date(2026, 12, 2, 20, 0, 0, 0, time.UTC)
)

func newTestStore(t *testing.T) (*Store, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return New(rdb, slog.New(slog.NewTextHandler(io.Discard, nil))), mr
}

func readSnapshot(t *testing.T, mr *miniredis.Miniredis, matchID string) livestate.Snapshot {
	t.Helper()
	raw, err := mr.Get(livestate.SnapshotKey(matchID))
	if err != nil {
		t.Fatalf("snapshot not found for %s: %v", matchID, err)
	}
	var snap livestate.Snapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		t.Fatal(err)
	}
	return snap
}

func TestHandleAppliesFirstEvent(t *testing.T) {
	s, mr := newTestStore(t)
	e := events.New(testMatch, 1, events.MatchStarted, 0, testKickoff)

	applied, err := s.Handle(context.Background(), e)
	if err != nil || !applied {
		t.Fatalf("Handle() = %v, %v; want true, nil", applied, err)
	}
	snap := readSnapshot(t, mr, testMatch)
	if snap.Status != events.StatusLive {
		t.Fatalf("status = %q, want %q", snap.Status, events.StatusLive)
	}
}

func TestHandleIsIdempotent(t *testing.T) {
	// Idempotency: Snapshot.Apply ignores sequence <= last_sequence, so a
	// redelivered event (at-least-once Kafka delivery) has no visible effect.
	s, _ := newTestStore(t)
	e := events.New(testMatch, 1, events.MatchStarted, 0, testKickoff)

	if _, err := s.Handle(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	applied, err := s.Handle(context.Background(), e)
	if err != nil {
		t.Fatalf("second Handle() error: %v", err)
	}
	if applied {
		t.Fatal("duplicate event must not be applied (idempotency)")
	}
}

func TestHandleMultipleMatchesAreIndependent(t *testing.T) {
	// A goal in one match must never change another match's snapshot. Each match
	// has its own Redis key (match:{id}:snapshot) so there is no shared state.
	s, mr := newTestStore(t)
	match2 := events.MatchID("csv", "2001")

	for _, id := range []string{testMatch, match2} {
		e := events.New(id, 1, events.MatchStarted, 0, testKickoff)
		if _, err := s.Handle(context.Background(), e); err != nil {
			t.Fatal(err)
		}
	}

	goal := events.New(testMatch, 2, events.Goal, 10, testKickoff)
	goal.Team = events.Home
	if _, err := s.Handle(context.Background(), goal); err != nil {
		t.Fatal(err)
	}

	snap1 := readSnapshot(t, mr, testMatch)
	snap2 := readSnapshot(t, mr, match2)
	if snap1.HomeScore != 1 {
		t.Fatalf("match1 home_score = %d, want 1", snap1.HomeScore)
	}
	if snap2.HomeScore != 0 {
		t.Fatalf("match2 home_score = %d, want 0 (goal must not spill over)", snap2.HomeScore)
	}
}
