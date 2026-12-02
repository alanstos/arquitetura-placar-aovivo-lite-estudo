// Package postgres reads matches and their event history (written by the
// persistence consumer).
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// MatchSummary is one row of the match list.
type MatchSummary struct {
	MatchID   string             `json:"match_id"`
	HomeTeam  string             `json:"home_team"`
	AwayTeam  string             `json:"away_team"`
	KickoffAt time.Time          `json:"kickoff_at"`
	Status    events.MatchStatus `json:"status"`
	HomeScore int                `json:"home_score"`
	AwayScore int                `json:"away_score"`
	UpdatedAt time.Time          `json:"updated_at"`
}

// Store reads from Postgres.
type Store struct {
	pool *pgxpool.Pool
}

// Connect opens a connection pool and checks the database is reachable.
func Connect(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("postgres pool: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close closes the pool.
func (s *Store) Close() { s.pool.Close() }

// ListMatches returns every match, newest kickoff first. An empty status means
// no filter.
func (s *Store) ListMatches(ctx context.Context, status events.MatchStatus) ([]MatchSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT match_id::text, home_team, away_team, kickoff_at, status,
		       home_score, away_score, updated_at
		FROM matches
		WHERE $1 = '' OR status = $1
		ORDER BY kickoff_at DESC`, string(status))
	if err != nil {
		return nil, fmt.Errorf("list matches: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (MatchSummary, error) {
		var m MatchSummary
		err := row.Scan(&m.MatchID, &m.HomeTeam, &m.AwayTeam, &m.KickoffAt, &m.Status,
			&m.HomeScore, &m.AwayScore, &m.UpdatedAt)
		return m, err
	})
	if err != nil {
		return nil, fmt.Errorf("list matches: %w", err)
	}
	return list, nil
}

// MatchEvents returns the stored events of a match in sequence order
// (empty when the match is unknown).
func (s *Store) MatchEvents(ctx context.Context, matchID string) ([]events.Event, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT event_id::text, match_id::text, sequence, type, minute,
		       COALESCE(team, ''), COALESCE(player, ''), occurred_at, schema_version, payload
		FROM match_events
		WHERE match_id = $1
		ORDER BY sequence`, matchID)
	if err != nil {
		return nil, fmt.Errorf("match events: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (events.Event, error) {
		var e events.Event
		var payload []byte
		err := row.Scan(&e.EventID, &e.MatchID, &e.Sequence, &e.Type, &e.Minute,
			&e.Team, &e.Player, &e.OccurredAt, &e.SchemaVersion, &payload)
		e.OccurredAt = e.OccurredAt.UTC()
		e.Payload = payload
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("match events: %w", err)
	}
	return list, nil
}
