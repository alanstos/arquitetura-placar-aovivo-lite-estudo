// Package events defines the canonical event contract shared by every service.
//
// The IngestionAPI translates provider data into Event values and publishes them
// to Kafka (topic "match-events", key = MatchID). Every other service only knows
// this contract: provider IDs and provider vocabulary never leave the IngestionAPI.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// SchemaVersion is the current version of the Event contract.
// Bump it on breaking changes and keep consumers able to read older versions.
const SchemaVersion = 1

// Topic is the Kafka topic that carries canonical events.
const Topic = "match-events"

// EventType is the kind of thing that happened in a match.
type EventType string

const (
	MatchScheduled    EventType = "MATCH_SCHEDULED" // match registered; payload = ScheduledPayload
	MatchStarted      EventType = "MATCH_STARTED"
	Goal              EventType = "GOAL"
	YellowCard        EventType = "YELLOW_CARD"
	RedCard           EventType = "RED_CARD"
	HalfTime          EventType = "HALF_TIME"
	SecondHalfStarted EventType = "SECOND_HALF_STARTED"
	MatchFinished     EventType = "MATCH_FINISHED"
)

// Valid reports whether t is a known event type.
func (t EventType) Valid() bool {
	switch t {
	case MatchScheduled, MatchStarted, Goal, YellowCard, RedCard,
		HalfTime, SecondHalfStarted, MatchFinished:
		return true
	}
	return false
}

// RequiresTeam reports whether events of this type must say which team they refer to.
func (t EventType) RequiresTeam() bool {
	return t == Goal || t == YellowCard || t == RedCard
}

// Team identifies the side of the match an event refers to.
type Team string

const (
	Home Team = "home"
	Away Team = "away"
)

// Event is the canonical event of the application.
type Event struct {
	SchemaVersion int             `json:"schema_version"`
	EventID       string          `json:"event_id"` // UUID v5 of (match_id, sequence): same event => same ID
	MatchID       string          `json:"match_id"` // UUID v5 of (provider, external_id)
	Sequence      int64           `json:"sequence"` // strictly increasing per match, starting at 1
	Type          EventType       `json:"type"`
	Minute        int             `json:"minute"`      // match minute (0 for MATCH_SCHEDULED / MATCH_STARTED)
	OccurredAt    time.Time       `json:"occurred_at"` // when it happened (UTC); used by the client clock
	Team          Team            `json:"team,omitempty"`
	Player        string          `json:"player,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
}

// ScheduledPayload is the payload of a MATCH_SCHEDULED event.
type ScheduledPayload struct {
	HomeTeam  string    `json:"home_team"`
	AwayTeam  string    `json:"away_team"`
	KickoffAt time.Time `json:"kickoff_at"`
}

// PeriodPayload is the (optional) payload of MATCH_STARTED and SECOND_HALF_STARTED.
//
// ClockRate is how many match seconds pass per real second. It is 1 for a real
// provider and > 1 when a simulation is replayed faster (e.g. 60 = 1 min per second).
// The client clock computes: minute = base + (now - occurred_at) * clock_rate.
// Missing or zero means 1.
type PeriodPayload struct {
	ClockRate float64 `json:"clock_rate"`
}

// New builds an event with SchemaVersion and a deterministic EventID filled in.
func New(matchID string, sequence int64, typ EventType, minute int, occurredAt time.Time) Event {
	return Event{
		SchemaVersion: SchemaVersion,
		EventID:       EventID(matchID, sequence),
		MatchID:       matchID,
		Sequence:      sequence,
		Type:          typ,
		Minute:        minute,
		OccurredAt:    occurredAt.UTC(),
	}
}

// WithPayload marshals v into the event payload.
func (e Event) WithPayload(v any) (Event, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return e, fmt.Errorf("marshal payload: %w", err)
	}
	e.Payload = b
	return e, nil
}

// Validate checks the invariants every producer must respect.
func (e Event) Validate() error {
	var errs []error
	if e.SchemaVersion != SchemaVersion {
		errs = append(errs, fmt.Errorf("unsupported schema_version %d", e.SchemaVersion))
	}
	if !isUUID(e.MatchID) {
		errs = append(errs, fmt.Errorf("match_id %q is not a UUID", e.MatchID))
	}
	if !isUUID(e.EventID) {
		errs = append(errs, fmt.Errorf("event_id %q is not a UUID", e.EventID))
	}
	if e.Sequence < 1 {
		errs = append(errs, fmt.Errorf("sequence must be >= 1, got %d", e.Sequence))
	}
	if !e.Type.Valid() {
		errs = append(errs, fmt.Errorf("unknown type %q", e.Type))
	}
	if e.Minute < 0 {
		errs = append(errs, fmt.Errorf("minute must be >= 0, got %d", e.Minute))
	}
	if e.OccurredAt.IsZero() {
		errs = append(errs, errors.New("occurred_at is required"))
	}
	switch {
	case e.Team != "" && e.Team != Home && e.Team != Away:
		errs = append(errs, fmt.Errorf("team must be home or away, got %q", e.Team))
	case e.Type.RequiresTeam() && e.Team == "":
		errs = append(errs, fmt.Errorf("team is required for %s", e.Type))
	}
	if len(e.Payload) > 0 && !json.Valid(e.Payload) {
		errs = append(errs, errors.New("payload is not valid JSON"))
	}
	return errors.Join(errs...)
}

// Marshal encodes the event as JSON (the Kafka message value).
func Marshal(e Event) ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, fmt.Errorf("invalid event: %w", err)
	}
	return json.Marshal(e)
}

// Unmarshal decodes and validates an event from JSON.
func Unmarshal(b []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(b, &e); err != nil {
		return e, fmt.Errorf("decode event: %w", err)
	}
	if err := e.Validate(); err != nil {
		return e, fmt.Errorf("invalid event: %w", err)
	}
	return e, nil
}
