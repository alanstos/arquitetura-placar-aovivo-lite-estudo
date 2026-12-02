package events

import (
	"strings"
	"testing"
	"time"
)

// Known vector: uuid.uuid5(uuid.NAMESPACE_DNS, "python.org") in Python.
func TestUUIDv5KnownVector(t *testing.T) {
	ns := mustParseUUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	got := uuidV5(ns, "python.org")
	want := "886313e1-3b8a-5372-9b90-0c9aee199e5d"
	if got != want {
		t.Fatalf("uuidV5 = %s, want %s", got, want)
	}
}

func TestMatchIDIsDeterministicAndOpaque(t *testing.T) {
	a := MatchID("csv", "1001")
	b := MatchID("csv", "1001")
	if a != b {
		t.Fatalf("same input gave different IDs: %s vs %s", a, b)
	}
	if !isUUID(a) || a[14] != '5' {
		t.Fatalf("expected a UUID v5, got %s", a)
	}
	if MatchID("csv", "1002") == a {
		t.Fatal("different external IDs must give different match IDs")
	}
	if MatchID("api-football", "1001") == a {
		t.Fatal("same external ID from another provider must give a different match ID")
	}
	if strings.Contains(a, "1001") {
		t.Fatalf("match ID leaks the provider ID: %s", a)
	}
}

func TestEventIDDependsOnSequence(t *testing.T) {
	m := MatchID("csv", "1001")
	if EventID(m, 1) == EventID(m, 2) {
		t.Fatal("different sequences must give different event IDs")
	}
	if EventID(m, 1) != EventID(m, 1) {
		t.Fatal("event ID must be deterministic")
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	m := MatchID("csv", "1001")
	at := time.Date(2026, 12, 1, 20, 23, 0, 0, time.UTC)
	e := New(m, 3, Goal, 23, at)
	e.Team = Home
	e.Player = "Rafael Lima"

	b, err := Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.EventID != e.EventID || got.Sequence != 3 || got.Type != Goal ||
		got.Team != Home || !got.OccurredAt.Equal(at) || got.SchemaVersion != SchemaVersion {
		t.Fatalf("round trip mismatch: %+v", got)
	}
}

func TestScheduledPayload(t *testing.T) {
	m := MatchID("csv", "1003")
	kick := time.Date(2026, 12, 2, 19, 0, 0, 0, time.UTC)
	e, err := New(m, 1, MatchScheduled, 0, time.Now()).
		WithPayload(ScheduledPayload{HomeTeam: "A", AwayTeam: "B", KickoffAt: kick})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Validate(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(e.Payload), `"home_team":"A"`) {
		t.Fatalf("unexpected payload: %s", e.Payload)
	}
}

func TestValidateRejectsBadEvents(t *testing.T) {
	m := MatchID("csv", "1001")
	now := time.Now()
	cases := map[string]Event{
		"sequential match id": func() Event { e := New(m, 1, MatchStarted, 0, now); e.MatchID = "42"; return e }(),
		"zero sequence":       New(m, 0, MatchStarted, 0, now),
		"unknown type":        New(m, 1, "PENALTY", 10, now),
		"goal without team":   New(m, 2, Goal, 10, now),
		"invalid team":        func() Event { e := New(m, 2, Goal, 10, now); e.Team = "visitor"; return e }(),
		"missing occurred_at": New(m, 1, MatchStarted, 0, time.Time{}),
		"old schema":          func() Event { e := New(m, 1, MatchStarted, 0, now); e.SchemaVersion = 99; return e }(),
	}
	for name, e := range cases {
		t.Run(name, func(t *testing.T) {
			if err := e.Validate(); err == nil {
				t.Fatal("expected a validation error")
			}
		})
	}
}
