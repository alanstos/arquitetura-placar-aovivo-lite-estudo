// Package postgres stores events in the append-only log (match_events) and
// keeps the per-match projection (matches) up to date.
package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// Store is the handler of the "postgres" role.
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

// Handle inserts the event and updates the projection in one transaction.
//
// Idempotency: UNIQUE (match_id, sequence) + ON CONFLICT DO NOTHING. When the
// insert affects no row the event was stored before, so the projection is left
// alone too (otherwise a redelivered goal would be counted twice).
func (s *Store) Handle(ctx context.Context, e events.Event) (bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) // no-op after Commit

	payload := e.Payload
	if len(payload) == 0 {
		payload = json.RawMessage("{}")
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO match_events
			(event_id, match_id, sequence, type, minute, team, player, occurred_at, schema_version, payload)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), NULLIF($7, ''), $8, $9, $10)
		ON CONFLICT DO NOTHING`,
		e.EventID, e.MatchID, e.Sequence, string(e.Type), e.Minute,
		string(e.Team), e.Player, e.OccurredAt, e.SchemaVersion, []byte(payload))
	if err != nil {
		return false, fmt.Errorf("insert event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil // duplicate
	}

	if err := project(ctx, tx, e); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

// project applies the event to the matches table.
func project(ctx context.Context, tx pgx.Tx, e events.Event) error {
	if e.Type == events.MatchScheduled {
		var p events.ScheduledPayload
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			return fmt.Errorf("scheduled payload: %w", err)
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO matches (match_id, home_team, away_team, kickoff_at, status, last_sequence)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (match_id) DO NOTHING`,
			e.MatchID, p.HomeTeam, p.AwayTeam, p.KickoffAt, string(events.StatusScheduled), e.Sequence)
		if err != nil {
			return fmt.Errorf("insert match: %w", err)
		}
		return nil
	}

	// Every other event: bump last_sequence, plus the status or score change.
	// COALESCE keeps the current status when the event does not change it.
	var status *string
	if st, ok := events.StatusAfter(e.Type); ok {
		s := string(st)
		status = &s
	}
	homeGoal, awayGoal := 0, 0
	if e.Type == events.Goal {
		if e.Team == events.Home {
			homeGoal = 1
		} else {
			awayGoal = 1
		}
	}
	_, err := tx.Exec(ctx, `
		UPDATE matches SET
			status        = COALESCE($2, status),
			home_score    = home_score + $3,
			away_score    = away_score + $4,
			last_sequence = $5,
			updated_at    = now()
		WHERE match_id = $1 AND last_sequence < $5`,
		e.MatchID, status, homeGoal, awayGoal, e.Sequence)
	if err != nil {
		return fmt.Errorf("update match: %w", err)
	}
	return nil
}
