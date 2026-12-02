// Package redisstate keeps the live snapshot of each match in Redis.
package redisstate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

// Store is the handler of the "redis-state" role.
type Store struct {
	rdb *redis.Client
	log *slog.Logger
}

// New creates the store.
func New(rdb *redis.Client, log *slog.Logger) *Store {
	return &Store{rdb: rdb, log: log}
}

// maxTxRetries bounds the optimistic-lock retries (see Handle).
const maxTxRetries = 10

// Handle reads the snapshot, applies the event and writes it back.
//
// Idempotency comes from Snapshot.Apply (sequence <= last_sequence is ignored).
// The read-modify-write runs under WATCH: if another writer changed the key in
// between (only possible for a moment during a rebalance), the transaction is
// aborted and retried with fresh data.
func (s *Store) Handle(ctx context.Context, e events.Event) (bool, error) {
	key := livestate.SnapshotKey(e.MatchID)
	for range maxTxRetries {
		var applied bool
		err := s.rdb.Watch(ctx, func(tx *redis.Tx) error {
			snap, err := load(ctx, tx, key)
			if err != nil {
				return err
			}
			if e.Sequence > snap.LastSequence+1 {
				// Should never happen (Kafka keeps order per match); worth a warning.
				s.log.Warn("sequence gap", "match_id", e.MatchID,
					"last_sequence", snap.LastSequence, "sequence", e.Sequence)
			}
			if applied = snap.Apply(e); !applied {
				return nil
			}
			value, err := json.Marshal(snap)
			if err != nil {
				return fmt.Errorf("encode snapshot: %w", err)
			}
			// MULTI/EXEC: the snapshot and the live set change together.
			_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
				p.Set(ctx, key, value, 0)
				if snap.Status.IsLive() {
					p.SAdd(ctx, livestate.LiveMatchesKey, e.MatchID)
				} else {
					p.SRem(ctx, livestate.LiveMatchesKey, e.MatchID)
				}
				return nil
			})
			return err
		}, key)

		if errors.Is(err, redis.TxFailedErr) {
			continue // key changed under us: try again
		}
		if err != nil {
			return false, fmt.Errorf("update snapshot: %w", err)
		}
		return applied, nil
	}
	return false, fmt.Errorf("update snapshot: gave up after %d conflicting writes", maxTxRetries)
}

func load(ctx context.Context, tx *redis.Tx, key string) (*livestate.Snapshot, error) {
	var snap livestate.Snapshot
	raw, err := tx.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return &snap, nil // first event of the match
	}
	if err != nil {
		return nil, fmt.Errorf("get snapshot: %w", err)
	}
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode snapshot: %w", err)
	}
	return &snap, nil
}
