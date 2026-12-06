package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// fakeHandler fails the first failures calls, then succeeds.
type fakeHandler struct {
	failures int
	calls    int
	got      []events.Event
}

func (h *fakeHandler) Handle(_ context.Context, e events.Event) (bool, error) {
	h.calls++
	if h.calls <= h.failures {
		return false, errors.New("store unavailable")
	}
	h.got = append(h.got, e)
	return true, nil
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func record(t *testing.T) *kgo.Record {
	t.Helper()
	m := events.MatchID("csv", "1001")
	b, err := events.Marshal(events.New(m, 2, events.MatchStarted, 0, time.Now()))
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Key: []byte(m), Value: b}
}

func TestProcessSkipsInvalidEvents(t *testing.T) {
	h := &fakeHandler{}
	if err := process(context.Background(), h, &kgo.Record{Value: []byte(`{"type":"GOAL"}`)}, quiet); err != nil {
		t.Fatalf("invalid event should be skipped, got %v", err)
	}
	if h.calls != 0 {
		t.Fatal("handler must not see invalid events")
	}
}

func TestProcessRetriesUntilSuccess(t *testing.T) {
	retryDelay = time.Millisecond
	h := &fakeHandler{failures: maxAttempts - 1}
	if err := process(context.Background(), h, record(t), quiet); err != nil {
		t.Fatal(err)
	}
	if h.calls != maxAttempts || len(h.got) != 1 || h.got[0].Sequence != 2 {
		t.Fatalf("calls = %d, got = %+v", h.calls, h.got)
	}
}

func TestProcessGivesUp(t *testing.T) {
	retryDelay = time.Millisecond
	h := &fakeHandler{failures: maxAttempts}
	if err := process(context.Background(), h, record(t), quiet); err == nil {
		t.Fatal("expected an error after the last attempt")
	}
	if h.calls != maxAttempts {
		t.Fatalf("calls = %d, want %d", h.calls, maxAttempts)
	}
}

// alreadyStored simulates a handler whose store already has the event (idempotent skip).
type alreadyStored struct{ calls int }

func (h *alreadyStored) Handle(_ context.Context, _ events.Event) (bool, error) {
	h.calls++
	return false, nil // duplicate: not an error, just a no-op
}

func TestProcessSkipsDuplicate(t *testing.T) {
	// applied=false with no error means the event was already stored. The
	// consumer must not retry (it is not a failure) and must not return an error.
	h := &alreadyStored{}
	if err := process(context.Background(), h, record(t), quiet); err != nil {
		t.Fatalf("duplicate event must not cause an error: %v", err)
	}
	if h.calls != 1 {
		t.Fatalf("calls = %d, want exactly 1 (no retry on applied=false)", h.calls)
	}
}
