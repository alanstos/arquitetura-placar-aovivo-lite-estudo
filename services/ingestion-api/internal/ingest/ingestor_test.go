package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

type message struct {
	key   string
	value []byte
}

type fakePublisher struct {
	sent []message
	fail bool
}

func (f *fakePublisher) Publish(_ context.Context, key string, value []byte) (int32, int64, error) {
	if f.fail {
		return 0, 0, errors.New("broker down")
	}
	f.sent = append(f.sent, message{key, value})
	return 0, int64(len(f.sent) - 1), nil
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func decode(t *testing.T, b []byte) events.Event {
	t.Helper()
	e, err := events.Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestSequencesArePerMatchAndKeyedByMatchID(t *testing.T) {
	pub := &fakePublisher{}
	ing := New("csv", pub, quiet)
	ctx := context.Background()
	now := time.Now()

	updates := []provider.Update{
		{ExternalMatchID: "1001", Type: events.MatchScheduled, OccurredAt: now,
			Match: &provider.MatchInfo{HomeTeam: "A", AwayTeam: "B", KickoffAt: now}},
		{ExternalMatchID: "1002", Type: events.MatchScheduled, OccurredAt: now,
			Match: &provider.MatchInfo{HomeTeam: "C", AwayTeam: "D", KickoffAt: now}},
		{ExternalMatchID: "1001", Type: events.MatchStarted, OccurredAt: now, ClockRate: 60},
		{ExternalMatchID: "1001", Type: events.Goal, Minute: 23, Team: events.Home, Player: "Ana", OccurredAt: now},
	}
	for _, u := range updates {
		if err := ing.Handle(ctx, u); err != nil {
			t.Fatal(err)
		}
	}

	m1 := events.MatchID("csv", "1001")
	wantSeq := map[string][]int64{m1: {1, 2, 3}, events.MatchID("csv", "1002"): {1}}
	gotSeq := map[string][]int64{}
	for _, msg := range pub.sent {
		e := decode(t, msg.value)
		if msg.key != e.MatchID {
			t.Fatalf("message key %s != match_id %s", msg.key, e.MatchID)
		}
		if strings.Contains(string(msg.value), "1001") || strings.Contains(string(msg.value), "1002") {
			t.Fatalf("provider ID leaked: %s", msg.value)
		}
		gotSeq[e.MatchID] = append(gotSeq[e.MatchID], e.Sequence)
	}
	for id, want := range wantSeq {
		if len(gotSeq[id]) != len(want) {
			t.Fatalf("match %s sequences %v, want %v", id, gotSeq[id], want)
		}
		for i := range want {
			if gotSeq[id][i] != want[i] {
				t.Fatalf("match %s sequences %v, want %v", id, gotSeq[id], want)
			}
		}
	}

	// Payloads: team names on MATCH_SCHEDULED, clock_rate on MATCH_STARTED.
	var sched events.ScheduledPayload
	if err := json.Unmarshal(decode(t, pub.sent[0].value).Payload, &sched); err != nil || sched.HomeTeam != "A" {
		t.Fatalf("scheduled payload %+v, err %v", sched, err)
	}
	var period events.PeriodPayload
	if err := json.Unmarshal(decode(t, pub.sent[2].value).Payload, &period); err != nil || period.ClockRate != 60 {
		t.Fatalf("period payload %+v, err %v", period, err)
	}
}

func TestFailedPublishDoesNotAdvanceSequence(t *testing.T) {
	pub := &fakePublisher{fail: true}
	ing := New("csv", pub, quiet)
	u := provider.Update{ExternalMatchID: "1001", Type: events.MatchStarted, OccurredAt: time.Now()}

	if err := ing.Handle(context.Background(), u); err == nil {
		t.Fatal("expected error")
	}
	pub.fail = false
	if err := ing.Handle(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	if seq := decode(t, pub.sent[0].value).Sequence; seq != 1 {
		t.Fatalf("sequence after a failed publish = %d, want 1 (no gap)", seq)
	}
}

func TestInvalidUpdateIsRejected(t *testing.T) {
	pub := &fakePublisher{}
	ing := New("csv", pub, quiet)
	err := ing.Handle(context.Background(), provider.Update{
		ExternalMatchID: "1001", Type: events.Goal, OccurredAt: time.Now(), // no team
	})
	if err == nil || len(pub.sent) != 0 {
		t.Fatalf("invalid event must not be published (err=%v, sent=%d)", err, len(pub.sent))
	}
}
