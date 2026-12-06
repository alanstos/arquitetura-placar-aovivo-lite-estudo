// Package manualprovider implements provider.DataProvider for matches and
// events typed by a person on the admin page, timestamped with the current time.
//
// Every command (create match, add event) is executed by the Stream goroutine:
// validation, emit (which publishes to Kafka and waits for the ack) and the
// state update happen one at a time. That keeps per-match sequences serialized
// without extra locking in the ingestor, and the caller only gets an answer
// after the event is safely in Kafka.
//
// State lives in memory (see ADR 0010): after a restart the manual matches are
// forgotten and new ones must be created.
package manualprovider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

// Name is the provider name used in match_id generation. Never change it.
const Name = "manual"

// ErrNotFound is returned when an event refers to an unknown match.
var ErrNotFound = errors.New("match not found")

// Config configures the manual provider.
type Config struct {
	Now func() time.Time // injectable clock for tests; defaults to time.Now
}

// Match is what the admin page shows about a manual match.
type Match struct {
	MatchID         string // application match_id (UUID v5)
	HomeTeam        string
	AwayTeam        string
	KickoffAt       time.Time
	Status          events.MatchStatus
	Period          int // 0 before kickoff, 1 or 2 while playing
	PeriodStartedAt time.Time
	HomeScore       int
	AwayScore       int
	Events          []Entry // in sequence order
}

// Entry is one event already published for a match.
type Entry struct {
	Type       events.EventType
	Minute     int
	Team       events.Team
	Player     string
	OccurredAt time.Time
}

// EventInput is a request to add an event to a match.
type EventInput struct {
	MatchID string
	Type    events.EventType
	Team    events.Team
	Player  string
	Minute  *int // nil = computed from the time elapsed in the current period
}

// Provider holds the manual matches and turns commands into updates.
type Provider struct {
	now  func() time.Time
	cmds chan command

	mu      sync.Mutex        // guards matches/order: written by Stream, read by the page
	matches map[string]*state // by match_id
	order   []string          // match_ids in creation order
	created int               // counter that keeps external IDs unique
}

// state is a match plus the provider ID that must never leave this service.
type state struct {
	Match
	externalID string
}

// command is executed inside Stream. prepare validates and builds the update;
// apply records it after a successful emit.
type command struct {
	prepare func(now time.Time) (provider.Update, func(), error)
	reply   chan error
}

// New creates an empty manual provider.
func New(cfg Config) *Provider {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Provider{now: cfg.Now, cmds: make(chan command), matches: map[string]*state{}}
}

// Name implements provider.DataProvider.
func (p *Provider) Name() string { return Name }

// Stream implements provider.DataProvider: it runs commands until ctx is
// cancelled or emit fails (a publish error stops the process, see rule 8).
// Validation errors are returned to the caller and do not stop the stream.
func (p *Provider) Stream(ctx context.Context, emit func(context.Context, provider.Update) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case c := <-p.cmds:
			u, apply, err := c.prepare(p.now())
			if err != nil {
				c.reply <- err
				continue
			}
			if err := emit(ctx, u); err != nil {
				c.reply <- err
				return err
			}
			p.mu.Lock()
			apply()
			p.mu.Unlock()
			c.reply <- nil
		}
	}
}

// submit hands a command to Stream and waits for its result.
func (p *Provider) submit(ctx context.Context, prepare func(time.Time) (provider.Update, func(), error)) error {
	c := command{prepare: prepare, reply: make(chan error, 1)}
	select {
	case p.cmds <- c:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-c.reply:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// CreateMatch announces a new match (MATCH_SCHEDULED) and returns its match_id.
// A zero kickoffAt means "now".
func (p *Provider) CreateMatch(ctx context.Context, home, away string, kickoffAt time.Time) (string, error) {
	home, away = strings.TrimSpace(home), strings.TrimSpace(away)
	switch {
	case home == "" || away == "":
		return "", errors.New("home and away teams are required")
	case strings.EqualFold(home, away):
		return "", errors.New("home and away teams must be different")
	}

	var matchID string
	err := p.submit(ctx, func(now time.Time) (provider.Update, func(), error) {
		if kickoffAt.IsZero() {
			kickoffAt = now
		}
		p.mu.Lock()
		p.created++
		extID := fmt.Sprintf("m-%d-%d", now.UnixNano(), p.created) // unique across restarts
		p.mu.Unlock()
		matchID = events.MatchID(Name, extID)

		u := provider.Update{
			ExternalMatchID: extID,
			Type:            events.MatchScheduled,
			OccurredAt:      now,
			Match:           &provider.MatchInfo{HomeTeam: home, AwayTeam: away, KickoffAt: kickoffAt},
		}
		apply := func() {
			s := &state{externalID: extID, Match: Match{
				MatchID: matchID, HomeTeam: home, AwayTeam: away,
				KickoffAt: kickoffAt.UTC(), Status: events.StatusScheduled,
			}}
			s.Events = append(s.Events, Entry{Type: u.Type, OccurredAt: now})
			p.matches[matchID] = s
			p.order = append(p.order, matchID)
		}
		return u, apply, nil
	})
	if err != nil {
		return "", err
	}
	return matchID, nil
}

// AddEvent validates and publishes one event of an existing match.
func (p *Provider) AddEvent(ctx context.Context, in EventInput) error {
	return p.submit(ctx, func(now time.Time) (provider.Update, func(), error) {
		p.mu.Lock()
		s, ok := p.matches[in.MatchID]
		var m Match
		if ok {
			m = s.Match
		}
		p.mu.Unlock()
		if !ok {
			return provider.Update{}, nil, ErrNotFound
		}
		if err := checkTransition(m, in); err != nil {
			return provider.Update{}, nil, err
		}

		minute := defaultMinute(m, in.Type, now)
		if in.Minute != nil {
			if *in.Minute < 0 || *in.Minute > 150 {
				return provider.Update{}, nil, fmt.Errorf("minute must be between 0 and 150, got %d", *in.Minute)
			}
			minute = *in.Minute
		}
		if in.Type == events.MatchStarted {
			minute = 0 // the client clock starts from the period start, not from this field
		}

		u := provider.Update{
			ExternalMatchID: s.externalID,
			Type:            in.Type,
			Minute:          minute,
			OccurredAt:      now,
			Team:            in.Team,
			Player:          strings.TrimSpace(in.Player),
		}
		if in.Type == events.MatchStarted || in.Type == events.SecondHalfStarted {
			u.ClockRate = 1 // real time: the frontend clock follows the wall clock
		}

		apply := func() {
			if st, ok := events.StatusAfter(in.Type); ok {
				s.Status = st
			}
			switch in.Type {
			case events.MatchStarted:
				s.Period, s.PeriodStartedAt = 1, now
			case events.SecondHalfStarted:
				s.Period, s.PeriodStartedAt = 2, now
			case events.Goal:
				if in.Team == events.Home {
					s.HomeScore++
				} else {
					s.AwayScore++
				}
			}
			s.Events = append(s.Events, Entry{
				Type: u.Type, Minute: u.Minute, Team: u.Team, Player: u.Player, OccurredAt: now,
			})
		}
		return u, apply, nil
	})
}

// Matches returns a copy of every manual match, newest first.
func (p *Provider) Matches() []Match {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Match, 0, len(p.order))
	for i := len(p.order) - 1; i >= 0; i-- {
		m := p.matches[p.order[i]].Match
		m.Events = append([]Entry(nil), m.Events...)
		out = append(out, m)
	}
	return out
}

// NextLifecycle returns the lifecycle event that can follow the current state
// (start, half time, second half, finish), or "" when the match is over.
func NextLifecycle(m Match) events.EventType {
	switch {
	case m.Status == events.StatusScheduled:
		return events.MatchStarted
	case m.Status == events.StatusLive && m.Period == 1:
		return events.HalfTime
	case m.Status == events.StatusHalfTime:
		return events.SecondHalfStarted
	case m.Status == events.StatusLive && m.Period == 2:
		return events.MatchFinished
	}
	return ""
}

// checkTransition enforces the match lifecycle:
// scheduled → started → half time → second half → finished,
// with goals and cards only while the ball is rolling.
func checkTransition(m Match, in EventInput) error {
	switch {
	case !in.Type.Valid():
		return fmt.Errorf("unknown event type %q", in.Type)
	case in.Type == events.MatchScheduled:
		return errors.New("use CreateMatch to schedule a match")
	case in.Type.RequiresTeam():
		if m.Status != events.StatusLive {
			return fmt.Errorf("%s is only allowed while the match is live (status: %s)", in.Type, m.Status)
		}
		if in.Team != events.Home && in.Team != events.Away {
			return fmt.Errorf("%s requires team home or away", in.Type)
		}
		return nil
	case in.Type != NextLifecycle(m):
		return fmt.Errorf("%s is not allowed now (status: %s)", in.Type, m.Status)
	}
	return nil
}

// defaultMinute follows the provider convention of the CSV data: the minute in
// progress (a goal 22m30s into the match is "23"), 45 at half time, 46 when the
// second half starts and 90 at full time.
func defaultMinute(m Match, t events.EventType, now time.Time) int {
	switch t {
	case events.MatchStarted:
		return 0
	case events.HalfTime:
		return 45
	case events.SecondHalfStarted:
		return 46
	case events.MatchFinished:
		return 90
	}
	base := 0
	if m.Period == 2 {
		base = 45
	}
	elapsed := now.Sub(m.PeriodStartedAt)
	if elapsed < 0 {
		elapsed = 0
	}
	return base + int(elapsed/time.Minute) + 1
}
