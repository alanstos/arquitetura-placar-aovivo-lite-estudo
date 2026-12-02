package csvprovider

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

var start = time.Date(2026, 12, 1, 20, 0, 0, 0, time.UTC)

func writeFiles(t *testing.T, matches, evts string) Config {
	t.Helper()
	dir := t.TempDir()
	mp := filepath.Join(dir, "matches.csv")
	ep := filepath.Join(dir, "events.csv")
	if err := os.WriteFile(mp, []byte(matches), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ep, []byte(evts), 0o600); err != nil {
		t.Fatal(err)
	}
	return Config{MatchesPath: mp, EventsPath: ep, Speed: 60, Now: func() time.Time { return start }}
}

const matchesHeader = "external_id,home_team,away_team,kickoff_offset\n"
const eventsHeader = "external_match_id,elapsed_seconds,kind,minute,side,player\n"

func TestPlanLiveHistoricalAndScheduled(t *testing.T) {
	cfg := writeFiles(t,
		matchesHeader+"L,Home L,Away L,0s\nH,Home H,Away H,-72h\nS,Home S,Away S,3h\n",
		eventsHeader+"L,0,kickoff,0,,\nL,1350,goal,23,home,Ana\nH,0,kickoff,0,,\nH,600,yellow,10,away,Bia\n")
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	steps := p.plan(start)

	byMatch := map[string][]step{}
	for _, s := range steps {
		byMatch[s.update.ExternalMatchID] = append(byMatch[s.update.ExternalMatchID], s)
	}

	// Every match starts with MATCH_SCHEDULED carrying the team names.
	for ext, list := range byMatch {
		if list[0].update.Type != events.MatchScheduled || list[0].update.Match == nil {
			t.Fatalf("match %s: first update is %s", ext, list[0].update.Type)
		}
	}

	// Live: goal at 1350s of match time, at 60x => 22.5s after start.
	liveGoal := byMatch["L"][2]
	if want := start.Add(22500 * time.Millisecond); !liveGoal.due.Equal(want) || !liveGoal.update.OccurredAt.Equal(want) {
		t.Fatalf("live goal due %v, want %v", liveGoal.due, want)
	}
	if byMatch["L"][1].update.ClockRate != 60 {
		t.Fatalf("live kickoff clock rate = %v, want 60", byMatch["L"][1].update.ClockRate)
	}

	// Historical: emitted immediately, with the real (1x) past timestamp.
	histCard := byMatch["H"][2]
	if !histCard.due.Equal(start) {
		t.Fatalf("historical event due %v, want immediately", histCard.due)
	}
	if want := start.Add(-72*time.Hour + 600*time.Second); !histCard.update.OccurredAt.Equal(want) {
		t.Fatalf("historical occurred_at %v, want %v", histCard.update.OccurredAt, want)
	}

	// Scheduled without events: only MATCH_SCHEDULED, kickoff in the future.
	if len(byMatch["S"]) != 1 || !byMatch["S"][0].update.Match.KickoffAt.Equal(start.Add(3*time.Hour)) {
		t.Fatalf("scheduled match: %+v", byMatch["S"])
	}

	// Timeline is sorted by due time.
	for i := 1; i < len(steps); i++ {
		if steps[i].due.Before(steps[i-1].due) {
			t.Fatalf("plan not sorted at %d", i)
		}
	}
}

func TestValidationErrors(t *testing.T) {
	cases := map[string]struct{ matches, events, want string }{
		"unknown kind":  {"M,A,B,0s\n", "M,0,penalty,0,,\n", "unknown kind"},
		"goal w/o side": {"M,A,B,0s\n", "M,10,goal,1,,\n", "requires a side"},
		"unknown match": {"M,A,B,0s\n", "X,0,kickoff,0,,\n", "unknown match"},
		"out of order":  {"M,A,B,0s\n", "M,100,kickoff,0,,\nM,50,goal,1,home,\n", "elapsed order"},
		"bad offset":    {"M,A,B,soon\n", "", "kickoff_offset"},
		"duplicate":     {"M,A,B,0s\nM,C,D,0s\n", "", "duplicate"},
		"bad side":      {"M,A,B,0s\n", "M,10,goal,1,visitor,\n", "side"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := New(writeFiles(t, matchesHeader+c.matches, eventsHeader+c.events))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}

func TestStreamEmitsInOrderAndStopsOnError(t *testing.T) {
	cfg := writeFiles(t, matchesHeader+"M,A,B,0s\n", eventsHeader+"M,0,kickoff,0,,\nM,6,goal,1,home,\n")
	cfg.Speed = 600 // 6s of match time => 10ms
	cfg.Now = time.Now
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}

	var got []events.EventType
	err = p.Stream(context.Background(), func(_ context.Context, u provider.Update) error {
		got = append(got, u.Type)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []events.EventType{events.MatchScheduled, events.MatchStarted, events.Goal}
	if strings.Join(toStrings(got), ",") != strings.Join(toStrings(want), ",") {
		t.Fatalf("got %v, want %v", got, want)
	}

	stop := context.DeadlineExceeded
	err = p.Stream(context.Background(), func(context.Context, provider.Update) error { return stop })
	if err != stop {
		t.Fatalf("Stream should return emit's error, got %v", err)
	}
}

// The real sample data in data/ must always load.
func TestSampleDataLoads(t *testing.T) {
	root := filepath.Join("..", "..", "..", "..", "..", "data")
	p, err := New(Config{
		MatchesPath: filepath.Join(root, "matches.csv"),
		EventsPath:  filepath.Join(root, "events.csv"),
		Speed:       60,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.matches) < 2 {
		t.Fatalf("expected at least 2 sample matches, got %d", len(p.matches))
	}
}

func toStrings(ts []events.EventType) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = string(t)
	}
	return out
}
