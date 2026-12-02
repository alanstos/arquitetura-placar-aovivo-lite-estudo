// Package provider defines the boundary between the IngestionAPI and external
// data sources (CSV today; FIFA, API-Football or TheSportsDB later).
//
// To add a new source, implement DataProvider in a new sub-package and wire it in
// cmd/main.go. Nothing outside services/ingestion-api needs to change.
package provider

import (
	"context"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// DataProvider is an external source of match data.
type DataProvider interface {
	// Name identifies the provider. It is part of the match_id hash, so it must
	// be stable: changing it changes every match ID.
	Name() string

	// Stream emits updates in the order they happen, blocking until the source
	// is exhausted (CSV) or ctx is cancelled (live APIs). Updates of the same
	// match MUST be emitted in chronological order. If emit returns an error,
	// Stream stops and returns it.
	Stream(ctx context.Context, emit func(context.Context, Update) error) error
}

// Update is a provider-neutral fact about a match. Each provider translates
// its own vocabulary ("yellow", "fulltime", JSON fields...) into this type.
// It still carries the provider's external ID; the ingestor replaces it with
// the application match_id before anything leaves this service.
type Update struct {
	ExternalMatchID string
	Type            events.EventType
	Minute          int
	OccurredAt      time.Time
	Team            events.Team
	Player          string

	// Match is set only for MATCH_SCHEDULED.
	Match *MatchInfo

	// ClockRate is set for MATCH_STARTED / SECOND_HALF_STARTED (0 means 1x).
	ClockRate float64
}

// MatchInfo describes a match when it is first announced.
type MatchInfo struct {
	HomeTeam  string
	AwayTeam  string
	KickoffAt time.Time
}
