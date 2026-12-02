// Package redislive reads the live snapshots and listens to Pub/Sub (both
// written by the consumers).
package redislive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

// Store reads from Redis.
type Store struct {
	rdb *redis.Client
}

// New creates the store.
func New(rdb *redis.Client) *Store { return &Store{rdb: rdb} }

// Snapshot returns the snapshot of a match, or nil when Redis has none.
func (s *Store) Snapshot(ctx context.Context, matchID string) (*livestate.Snapshot, error) {
	raw, err := s.rdb.Get(ctx, livestate.SnapshotKey(matchID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get snapshot: %w", err)
	}
	var snap livestate.Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode snapshot: %w", err)
	}
	return &snap, nil
}

// Subscribe listens to a Pub/Sub channel. It returns only after Redis
// confirmed the subscription, so nothing published afterwards is missed.
// The messages channel is closed when stop is called or ctx ends.
//
// Each subscriber uses its own Redis connection: simple, and fine for a study
// project (a real system would share one subscription per channel).
func (s *Store) Subscribe(ctx context.Context, channel string) (<-chan []byte, func(), error) {
	ps := s.rdb.Subscribe(ctx, channel)
	if _, err := ps.Receive(ctx); err != nil { // waits for the "subscribe" confirmation
		ps.Close()
		return nil, nil, fmt.Errorf("subscribe %s: %w", channel, err)
	}

	out := make(chan []byte, 64)
	go func() {
		defer close(out)
		for msg := range ps.Channel() {
			select {
			case out <- []byte(msg.Payload):
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, func() { ps.Close() }, nil
}
