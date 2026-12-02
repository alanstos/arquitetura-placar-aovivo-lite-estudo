package livestate

import (
	"encoding/json"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// MaxRecentEvents is how many events the snapshot keeps for the timeline.
const MaxRecentEvents = 20

// Snapshot is the current state of one match, rebuilt from its events.
//
// It is stored in Redis as JSON. A client that connects mid-match gets the
// snapshot first and then follows the live events (sequence > LastSequence).
type Snapshot struct {
	MatchID      string             `json:"match_id"`
	HomeTeam     string             `json:"home_team"`
	AwayTeam     string             `json:"away_team"`
	KickoffAt    time.Time          `json:"kickoff_at"`
	Status       events.MatchStatus `json:"status"`
	HomeScore    int                `json:"home_score"`
	AwayScore    int                `json:"away_score"`
	Minute       int                `json:"minute"` // minute of the last event
	Clock        Clock              `json:"clock"`
	Cards        Cards              `json:"cards"`
	LastSequence int64              `json:"last_sequence"`
	RecentEvents []events.Event     `json:"recent_events"` // oldest first
}

// Clock holds the marks the client needs to run the match clock by itself:
//
//	minute = BaseMinute + (now - PeriodStartedAt) * ClockRate / 60s
//
// When Running is false the client shows Snapshot.Minute instead.
type Clock struct {
	Running         bool       `json:"running"`
	Period          int        `json:"period"`      // 0 before kickoff, 1 or 2
	BaseMinute      int        `json:"base_minute"` // 0 in the first half, 45 in the second
	PeriodStartedAt *time.Time `json:"period_started_at,omitempty"`
	ClockRate       float64    `json:"clock_rate"`
}

// Cards counts the cards of each team.
type Cards struct {
	HomeYellow int `json:"home_yellow"`
	HomeRed    int `json:"home_red"`
	AwayYellow int `json:"away_yellow"`
	AwayRed    int `json:"away_red"`
}

// Apply updates the snapshot with e and reports whether it changed anything.
//
// It is idempotent: events with sequence <= LastSequence were already applied
// and are ignored. This is what makes Kafka redeliveries harmless.
func (s *Snapshot) Apply(e events.Event) bool {
	if e.Sequence <= s.LastSequence {
		return false
	}
	if s.MatchID == "" {
		s.MatchID = e.MatchID
		s.Status = events.StatusScheduled
	}

	if status, ok := events.StatusAfter(e.Type); ok {
		s.Status = status
	}

	switch e.Type {
	case events.MatchScheduled:
		var p events.ScheduledPayload
		if json.Unmarshal(e.Payload, &p) == nil {
			s.HomeTeam, s.AwayTeam, s.KickoffAt = p.HomeTeam, p.AwayTeam, p.KickoffAt
		}
	case events.MatchStarted:
		s.startPeriod(1, 0, e)
	case events.SecondHalfStarted:
		s.startPeriod(2, 45, e)
	case events.HalfTime, events.MatchFinished:
		s.Clock.Running = false
	case events.Goal:
		if e.Team == events.Home {
			s.HomeScore++
		} else {
			s.AwayScore++
		}
	case events.YellowCard:
		if e.Team == events.Home {
			s.Cards.HomeYellow++
		} else {
			s.Cards.AwayYellow++
		}
	case events.RedCard:
		if e.Team == events.Home {
			s.Cards.HomeRed++
		} else {
			s.Cards.AwayRed++
		}
	}

	s.Minute = e.Minute
	s.LastSequence = e.Sequence
	s.RecentEvents = append(s.RecentEvents, e)
	if n := len(s.RecentEvents); n > MaxRecentEvents {
		s.RecentEvents = s.RecentEvents[n-MaxRecentEvents:]
	}
	return true
}

func (s *Snapshot) startPeriod(period, baseMinute int, e events.Event) {
	rate := 1.0
	var p events.PeriodPayload
	if json.Unmarshal(e.Payload, &p) == nil && p.ClockRate > 0 {
		rate = p.ClockRate
	}
	at := e.OccurredAt
	s.Clock = Clock{
		Running:         true,
		Period:          period,
		BaseMinute:      baseMinute,
		PeriodStartedAt: &at,
		ClockRate:       rate,
	}
}
