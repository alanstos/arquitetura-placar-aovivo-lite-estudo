// Package csvprovider implements provider.DataProvider by replaying the mock
// CSV files in data/ along a timeline, at a configurable speed.
//
// matches.csv: external_id,home_team,away_team,kickoff_offset
// events.csv:  external_match_id,elapsed_seconds,kind,minute,side,player
//
// kickoff_offset is relative to the moment the replay starts:
//   - negative ("-72h"): historical match, all events emitted immediately
//     with their real (1x) past timestamps;
//   - zero or positive ("0s", "2m"): replayed live, each event emitted at
//     kickoff + elapsed/speed. A match with no events stays scheduled.
package csvprovider

import (
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

// Name is the provider name used in match_id generation. Never change it.
const Name = "csv"

// Config configures the CSV provider.
type Config struct {
	MatchesPath string
	EventsPath  string
	Speed       float64          // 1 = real time, 60 = one match minute per second
	Now         func() time.Time // injectable clock for tests; defaults to time.Now
}

// Provider replays CSV data.
type Provider struct {
	speed   float64
	now     func() time.Time
	matches []matchRow
	events  map[string][]eventRow // by external match ID, in elapsed order
}

type matchRow struct {
	externalID    string
	homeTeam      string
	awayTeam      string
	kickoffOffset time.Duration
}

type eventRow struct {
	elapsed time.Duration
	typ     events.EventType
	minute  int
	team    events.Team
	player  string
}

// kinds translates the provider vocabulary into canonical event types.
// This mapping is exactly the kind of knowledge that must stay in this package.
var kinds = map[string]events.EventType{
	"kickoff":     events.MatchStarted,
	"goal":        events.Goal,
	"yellow":      events.YellowCard,
	"red":         events.RedCard,
	"halftime":    events.HalfTime,
	"second_half": events.SecondHalfStarted,
	"fulltime":    events.MatchFinished,
}

var sides = map[string]events.Team{"": "", "home": events.Home, "away": events.Away}

// New loads and validates both CSV files.
func New(cfg Config) (*Provider, error) {
	if cfg.Speed <= 0 {
		return nil, fmt.Errorf("speed must be > 0, got %v", cfg.Speed)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	p := &Provider{speed: cfg.Speed, now: cfg.Now, events: map[string][]eventRow{}}

	if err := readCSV(cfg.MatchesPath, 4, p.addMatch); err != nil {
		return nil, fmt.Errorf("read matches: %w", err)
	}
	if err := readCSV(cfg.EventsPath, 6, p.addEvent); err != nil {
		return nil, fmt.Errorf("read events: %w", err)
	}
	return p, nil
}

// Name implements provider.DataProvider.
func (p *Provider) Name() string { return Name }

// Stream implements provider.DataProvider: it sleeps until each update is due
// and hands it to emit.
func (p *Provider) Stream(ctx context.Context, emit func(context.Context, provider.Update) error) error {
	for _, s := range p.plan(p.now()) {
		if err := sleepUntil(ctx, p.now, s.due); err != nil {
			return err
		}
		if err := emit(ctx, s.update); err != nil {
			return err
		}
	}
	return nil
}

// step is an update and the wall-clock instant it must be emitted.
type step struct {
	due    time.Time
	update provider.Update
}

// plan builds the full timeline, sorted by due time. Steps with the same due
// time keep file order, so each match's events stay in sequence order.
func (p *Provider) plan(start time.Time) []step {
	var steps []step
	for _, m := range p.matches {
		kickoff := start.Add(m.kickoffOffset)
		historical := m.kickoffOffset < 0

		registeredAt := start
		if historical {
			registeredAt = kickoff
		}
		steps = append(steps, step{due: start, update: provider.Update{
			ExternalMatchID: m.externalID,
			Type:            events.MatchScheduled,
			OccurredAt:      registeredAt,
			Match:           &provider.MatchInfo{HomeTeam: m.homeTeam, AwayTeam: m.awayTeam, KickoffAt: kickoff},
		}})

		for _, e := range p.events[m.externalID] {
			u := provider.Update{
				ExternalMatchID: m.externalID,
				Type:            e.typ,
				Minute:          e.minute,
				Team:            e.team,
				Player:          e.player,
			}
			due := start
			if historical {
				u.OccurredAt = kickoff.Add(e.elapsed) // the real past instant
				u.ClockRate = 1
			} else {
				due = kickoff.Add(time.Duration(float64(e.elapsed) / p.speed))
				u.OccurredAt = due
				u.ClockRate = p.speed
			}
			if u.Type != events.MatchStarted && u.Type != events.SecondHalfStarted {
				u.ClockRate = 0
			}
			steps = append(steps, step{due: due, update: u})
		}
	}
	sort.SliceStable(steps, func(i, j int) bool { return steps[i].due.Before(steps[j].due) })
	return steps
}

func (p *Provider) addMatch(line int, rec []string) error {
	offset, err := time.ParseDuration(rec[3])
	if err != nil {
		return fmt.Errorf("line %d: kickoff_offset: %w", line, err)
	}
	m := matchRow{externalID: rec[0], homeTeam: rec[1], awayTeam: rec[2], kickoffOffset: offset}
	if m.externalID == "" || m.homeTeam == "" || m.awayTeam == "" {
		return fmt.Errorf("line %d: external_id, home_team and away_team are required", line)
	}
	for _, existing := range p.matches {
		if existing.externalID == m.externalID {
			return fmt.Errorf("line %d: duplicate match %q", line, m.externalID)
		}
	}
	p.matches = append(p.matches, m)
	return nil
}

func (p *Provider) addEvent(line int, rec []string) error {
	ext := rec[0]
	if !p.hasMatch(ext) {
		return fmt.Errorf("line %d: unknown match %q", line, ext)
	}
	secs, err := strconv.Atoi(rec[1])
	if err != nil || secs < 0 {
		return fmt.Errorf("line %d: elapsed_seconds %q must be a non-negative integer", line, rec[1])
	}
	typ, ok := kinds[rec[2]]
	if !ok {
		return fmt.Errorf("line %d: unknown kind %q", line, rec[2])
	}
	minute, err := strconv.Atoi(rec[3])
	if err != nil || minute < 0 {
		return fmt.Errorf("line %d: minute %q must be a non-negative integer", line, rec[3])
	}
	team, ok := sides[rec[4]]
	if !ok {
		return fmt.Errorf("line %d: side %q must be home, away or empty", line, rec[4])
	}
	if typ.RequiresTeam() && team == "" {
		return fmt.Errorf("line %d: %s requires a side", line, rec[2])
	}

	e := eventRow{elapsed: time.Duration(secs) * time.Second, typ: typ, minute: minute, team: team, player: rec[5]}
	list := p.events[ext]
	if n := len(list); n > 0 && e.elapsed < list[n-1].elapsed {
		return fmt.Errorf("line %d: events of match %q must be in elapsed order", line, ext)
	}
	p.events[ext] = append(list, e)
	return nil
}

func (p *Provider) hasMatch(ext string) bool {
	for _, m := range p.matches {
		if m.externalID == ext {
			return true
		}
	}
	return false
}

// readCSV reads a CSV with a header row, calling fn for each data row.
func readCSV(path string, fields int, fn func(line int, rec []string) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = fields
	r.TrimLeadingSpace = true
	if _, err := r.Read(); err != nil {
		return fmt.Errorf("header: %w", err)
	}
	for line := 2; ; line++ {
		rec, err := r.Read()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		for i := range rec {
			rec[i] = strings.TrimSpace(rec[i])
		}
		if err := fn(line, rec); err != nil {
			return err
		}
	}
}

func sleepUntil(ctx context.Context, now func() time.Time, due time.Time) error {
	d := due.Sub(now())
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
