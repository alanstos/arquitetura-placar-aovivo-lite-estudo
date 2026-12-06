package fanout

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

var (
	fanoutMatch   = events.MatchID("csv", "1001")
	fanoutKickoff = time.Date(2026, 12, 2, 20, 0, 0, 0, time.UTC)
)

func newTestPublisher(t *testing.T) *Publisher {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return New(rdb)
}

func matchEvent(seq int64) events.Event {
	return events.New(fanoutMatch, seq, events.MatchStarted, 0, fanoutKickoff)
}

func TestHandlePublishesNewEvent(t *testing.T) {
	p := newTestPublisher(t)
	applied, err := p.Handle(context.Background(), matchEvent(1))
	if err != nil || !applied {
		t.Fatalf("Handle() = %v, %v; want true, nil", applied, err)
	}
}

func TestHandleFiltersDuplicateSequence(t *testing.T) {
	// The Lua script keeps the last published sequence per match. A second
	// delivery of the same sequence is a no-op (Kafka at-least-once).
	p := newTestPublisher(t)
	if _, err := p.Handle(context.Background(), matchEvent(1)); err != nil {
		t.Fatal(err)
	}
	applied, err := p.Handle(context.Background(), matchEvent(1))
	if err != nil {
		t.Fatalf("second Handle() error: %v", err)
	}
	if applied {
		t.Fatal("duplicate sequence must not be published (Lua deduplication)")
	}
}

func TestHandleFiltersOldSequence(t *testing.T) {
	// A sequence older than the last published one must be dropped. This guards
	// against a consumer-group rebalance that momentarily replays older offsets
	// while the other replica has already published newer ones.
	p := newTestPublisher(t)
	if _, err := p.Handle(context.Background(), matchEvent(5)); err != nil {
		t.Fatal(err)
	}
	applied, err := p.Handle(context.Background(), matchEvent(3))
	if err != nil {
		t.Fatalf("Handle() error: %v", err)
	}
	if applied {
		t.Fatal("older sequence must not be published after a newer one")
	}
}
