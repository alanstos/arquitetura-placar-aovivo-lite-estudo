package manualprovider

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

// clock is a settable fake clock.
type clock struct{ t time.Time }

func (c *clock) now() time.Time                   { return c.t }
func (c *clock) advance(d time.Duration)          { c.t = c.t.Add(d) }
func newClock() *clock                            { return &clock{t: time.Date(2026, 12, 5, 20, 0, 0, 0, time.UTC)} }
func intPtr(n int) *int                           { return &n }
func ev(id string, t events.EventType) EventInput { return EventInput{MatchID: id, Type: t} }

// run starts Stream with an emit that records updates (or fails when failErr is set).
func run(t *testing.T, p *Provider, failErr error) (*[]provider.Update, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var got []provider.Update
	done := make(chan error, 1)
	go func() {
		done <- p.Stream(ctx, func(_ context.Context, u provider.Update) error {
			if failErr != nil {
				return failErr
			}
			got = append(got, u)
			return nil
		})
	}()
	return &got, done
}

func mustCreate(t *testing.T, p *Provider) string {
	t.Helper()
	id, err := p.CreateMatch(context.Background(), "Home FC", "Away FC", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustAdd(t *testing.T, p *Provider, in EventInput) {
	t.Helper()
	if err := p.AddEvent(context.Background(), in); err != nil {
		t.Fatalf("%s: %v", in.Type, err)
	}
}

func TestFullMatchEmitsUpdatesWithCurrentTime(t *testing.T) {
	c := newClock()
	p := New(Config{Now: c.now})
	got, _ := run(t, p, nil)
	kickoff := c.t

	id := mustCreate(t, p)
	mustAdd(t, p, ev(id, events.MatchStarted))
	c.advance(22*time.Minute + 30*time.Second)
	mustAdd(t, p, EventInput{MatchID: id, Type: events.Goal, Team: events.Home, Player: " Ana "})
	c.advance(3 * time.Minute)
	mustAdd(t, p, ev(id, events.HalfTime))
	c.advance(15 * time.Minute)
	mustAdd(t, p, ev(id, events.SecondHalfStarted))
	c.advance(10*time.Minute + 5*time.Second)
	mustAdd(t, p, EventInput{MatchID: id, Type: events.YellowCard, Team: events.Away, Player: "Bia"})
	mustAdd(t, p, EventInput{MatchID: id, Type: events.Goal, Team: events.Away, Minute: intPtr(88)})
	mustAdd(t, p, ev(id, events.MatchFinished))

	want := []struct {
		typ    events.EventType
		minute int
		rate   float64
	}{
		{events.MatchScheduled, 0, 0},
		{events.MatchStarted, 0, 1},
		{events.Goal, 23, 0},
		{events.HalfTime, 45, 0},
		{events.SecondHalfStarted, 46, 1},
		{events.YellowCard, 56, 0},
		{events.Goal, 88, 0}, // explicit minute wins
		{events.MatchFinished, 90, 0},
	}
	if len(*got) != len(want) {
		t.Fatalf("got %d updates, want %d", len(*got), len(want))
	}
	ext := (*got)[0].ExternalMatchID
	for i, w := range want {
		u := (*got)[i]
		if u.Type != w.typ || u.Minute != w.minute || u.ClockRate != w.rate {
			t.Errorf("update %d = %s min %d rate %v, want %s min %d rate %v",
				i, u.Type, u.Minute, u.ClockRate, w.typ, w.minute, w.rate)
		}
		if u.ExternalMatchID != ext {
			t.Errorf("update %d has external ID %q, want %q", i, u.ExternalMatchID, ext)
		}
	}
	if s := (*got)[0]; s.Match == nil || s.Match.HomeTeam != "Home FC" || !s.Match.KickoffAt.Equal(kickoff) {
		t.Errorf("scheduled update = %+v, want teams and kickoff = now", s.Match)
	}
	if (*got)[2].Player != "Ana" {
		t.Errorf("player = %q, want trimmed", (*got)[2].Player)
	}
	if id != events.MatchID(Name, ext) {
		t.Errorf("CreateMatch returned %s, want the match_id of %s", id, ext)
	}

	m := p.Matches()[0]
	if m.Status != events.StatusFinished || m.HomeScore != 1 || m.AwayScore != 1 || len(m.Events) != 8 {
		t.Errorf("state = %s %d-%d with %d events", m.Status, m.HomeScore, m.AwayScore, len(m.Events))
	}
	if NextLifecycle(m) != "" {
		t.Errorf("finished match should have no next step, got %s", NextLifecycle(m))
	}
}

func TestInvalidTransitionsAreRejectedWithoutEmitting(t *testing.T) {
	p := New(Config{Now: newClock().now})
	got, _ := run(t, p, nil)
	ctx := context.Background()
	id := mustCreate(t, p)

	cases := []struct {
		name string
		in   EventInput
	}{
		{"goal before kickoff", EventInput{MatchID: id, Type: events.Goal, Team: events.Home}},
		{"half time before kickoff", ev(id, events.HalfTime)},
		{"finish before kickoff", ev(id, events.MatchFinished)},
		{"schedule again", ev(id, events.MatchScheduled)},
		{"unknown type", ev(id, "PENALTY")},
		{"unknown match", ev(events.MatchID(Name, "nope"), events.MatchStarted)},
	}
	for _, tc := range cases {
		if err := p.AddEvent(ctx, tc.in); err == nil {
			t.Errorf("%s: expected an error", tc.name)
		}
	}

	mustAdd(t, p, ev(id, events.MatchStarted))
	for name, in := range map[string]EventInput{
		"start twice":       ev(id, events.MatchStarted),
		"second half now":   ev(id, events.SecondHalfStarted),
		"goal without team": {MatchID: id, Type: events.Goal},
		"negative minute":   {MatchID: id, Type: events.Goal, Team: events.Home, Minute: intPtr(-1)},
	} {
		if err := p.AddEvent(ctx, in); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
	mustAdd(t, p, ev(id, events.HalfTime))
	if err := p.AddEvent(ctx, EventInput{MatchID: id, Type: events.Goal, Team: events.Home}); err == nil {
		t.Error("goal at half time: expected an error")
	}

	if len(*got) != 3 { // scheduled, started, half time
		t.Errorf("emitted %d updates, want 3", len(*got))
	}
	if err := p.AddEvent(ctx, ev(events.MatchID(Name, "nope"), events.MatchStarted)); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown match error = %v, want ErrNotFound", err)
	}
}

func TestEmitErrorReachesCallerAndStopsStream(t *testing.T) {
	p := New(Config{Now: newClock().now})
	boom := errors.New("broker down")
	_, done := run(t, p, boom)

	_, err := p.CreateMatch(context.Background(), "A", "B", time.Time{})
	if !errors.Is(err, boom) {
		t.Fatalf("CreateMatch error = %v, want %v", err, boom)
	}
	if err := <-done; !errors.Is(err, boom) {
		t.Errorf("Stream returned %v, want %v", err, boom)
	}
	if len(p.Matches()) != 0 {
		t.Error("a match that failed to publish must not be recorded")
	}
}

func TestCreateMatchValidatesTeamsAndKeepsIDsUnique(t *testing.T) {
	p := New(Config{Now: newClock().now}) // frozen clock: IDs must still differ
	run(t, p, nil)
	ctx := context.Background()

	for _, teams := range [][2]string{{"", "B"}, {"A", " "}, {"Aurora", "aurora"}} {
		if _, err := p.CreateMatch(ctx, teams[0], teams[1], time.Time{}); err == nil {
			t.Errorf("CreateMatch(%q, %q): expected an error", teams[0], teams[1])
		}
	}
	a, b := mustCreate(t, p), mustCreate(t, p)
	if a == b {
		t.Error("two matches got the same match_id")
	}
	if ms := p.Matches(); len(ms) != 2 || ms[0].MatchID != b {
		t.Error("Matches should list the newest first")
	}
}

func TestSubmitHonoursContextWhenStreamIsNotRunning(t *testing.T) {
	p := New(Config{})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := p.CreateMatch(ctx, "A", "B", time.Time{})
	if err == nil || !strings.Contains(err.Error(), "deadline") {
		t.Errorf("error = %v, want deadline exceeded", err)
	}
}
