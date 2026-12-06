package livestate

import (
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

var (
	matchID = events.MatchID("csv", "1001")
	kickoff = time.Date(2026, 12, 2, 20, 0, 0, 0, time.UTC)
)

// matchEvents is a short match: 1-1 at half time, a card and a late winner.
func matchEvents(t *testing.T) []events.Event {
	t.Helper()
	ev := func(seq int64, typ events.EventType, minute int, team events.Team) events.Event {
		e := events.New(matchID, seq, typ, minute, kickoff.Add(time.Duration(minute)*time.Second))
		e.Team = team
		return e
	}
	sched, err := ev(1, events.MatchScheduled, 0, "").
		WithPayload(events.ScheduledPayload{HomeTeam: "Aurora FC", AwayTeam: "Porto Vermelho EC", KickoffAt: kickoff})
	if err != nil {
		t.Fatal(err)
	}
	started, err := ev(2, events.MatchStarted, 0, "").WithPayload(events.PeriodPayload{ClockRate: 60})
	if err != nil {
		t.Fatal(err)
	}
	return []events.Event{
		sched,
		started,
		ev(3, events.Goal, 23, events.Home),
		ev(4, events.YellowCard, 30, events.Away),
		ev(5, events.Goal, 38, events.Away),
		ev(6, events.HalfTime, 45, ""),
		ev(7, events.SecondHalfStarted, 46, ""),
		ev(8, events.RedCard, 70, events.Away),
		ev(9, events.Goal, 84, events.Home),
		ev(10, events.MatchFinished, 90, ""),
	}
}

func TestApplyBuildsTheSnapshot(t *testing.T) {
	var s Snapshot
	for _, e := range matchEvents(t) {
		if !s.Apply(e) {
			t.Fatalf("event %d should have been applied", e.Sequence)
		}
		if e.Type == events.HalfTime && (s.Status != events.StatusHalfTime || s.Clock.Running) {
			t.Fatalf("at half time: status %q, running %v", s.Status, s.Clock.Running)
		}
	}

	if s.MatchID != matchID || s.HomeTeam != "Aurora FC" || s.AwayTeam != "Porto Vermelho EC" {
		t.Fatalf("match data not filled: %+v", s)
	}
	if s.HomeScore != 2 || s.AwayScore != 1 {
		t.Fatalf("score = %d x %d, want 2 x 1", s.HomeScore, s.AwayScore)
	}
	if s.Cards != (Cards{AwayYellow: 1, AwayRed: 1}) {
		t.Fatalf("cards = %+v", s.Cards)
	}
	if s.Status != events.StatusFinished || s.Clock.Running || s.Minute != 90 || s.LastSequence != 10 {
		t.Fatalf("end state: status %q running %v minute %d last %d",
			s.Status, s.Clock.Running, s.Minute, s.LastSequence)
	}
	if s.Clock.Period != 2 || s.Clock.BaseMinute != 45 || s.Clock.ClockRate != 1 {
		// The second half event in this test has no payload, so the rate falls back to 1.
		t.Fatalf("clock = %+v", s.Clock)
	}
	if len(s.RecentEvents) != 10 {
		t.Fatalf("recent events = %d, want 10", len(s.RecentEvents))
	}
}

func TestApplyStartsTheClock(t *testing.T) {
	var s Snapshot
	for _, e := range matchEvents(t)[:2] {
		s.Apply(e)
	}
	if s.Status != events.StatusLive || !s.Clock.Running || s.Clock.Period != 1 ||
		s.Clock.ClockRate != 60 || s.Clock.PeriodStartedAt == nil || !s.Clock.PeriodStartedAt.Equal(kickoff) {
		t.Fatalf("clock after kickoff = %+v (status %q)", s.Clock, s.Status)
	}
}

func TestApplyIsIdempotent(t *testing.T) {
	all := matchEvents(t)
	var once, twice Snapshot
	for _, e := range all {
		once.Apply(e)
	}
	// Simulate a redelivery: every event twice, plus an old one replayed at the end.
	for _, e := range all {
		twice.Apply(e)
		if twice.Apply(e) {
			t.Fatalf("duplicate of sequence %d was applied", e.Sequence)
		}
	}
	if twice.Apply(all[2]) {
		t.Fatal("old event was applied after newer ones")
	}
	if once.HomeScore != twice.HomeScore || once.AwayScore != twice.AwayScore ||
		once.Cards != twice.Cards || len(once.RecentEvents) != len(twice.RecentEvents) {
		t.Fatalf("redelivery changed the state:\n once  %+v\n twice %+v", once, twice)
	}
}

func TestApplyOutOfOrderLosesEffect(t *testing.T) {
	all := matchEvents(t)

	// Kafka guarantees in-order delivery per partition (key = match_id). This test
	// documents what would go wrong if that guarantee broke: a late event whose
	// sequence is older than last_sequence is permanently ignored, so its effect
	// — here, starting the clock — is lost forever.
	var s Snapshot
	s.Apply(all[0]) // seq 1: MATCH_SCHEDULED
	s.Apply(all[2]) // seq 3: GOAL — arrives before seq 2 (hypothetical delivery gap)

	if applied := s.Apply(all[1]); applied { // seq 2: MATCH_STARTED, now late
		t.Fatal("late MATCH_STARTED must be rejected (sequence 2 <= last_sequence 3)")
	}
	if s.Clock.Running {
		t.Error("clock must not start when MATCH_STARTED was skipped")
	}
	if s.Status == events.StatusLive {
		t.Error("status must not be live when MATCH_STARTED was never applied")
	}
}

func TestRecentEventsAreCapped(t *testing.T) {
	var s Snapshot
	for seq := int64(1); seq <= MaxRecentEvents+5; seq++ {
		e := events.New(matchID, seq, events.YellowCard, int(seq), kickoff)
		e.Team = events.Home
		s.Apply(e)
	}
	if len(s.RecentEvents) != MaxRecentEvents {
		t.Fatalf("recent events = %d, want %d", len(s.RecentEvents), MaxRecentEvents)
	}
	if first := s.RecentEvents[0].Sequence; first != 6 {
		t.Fatalf("oldest kept sequence = %d, want 6", first)
	}
}
