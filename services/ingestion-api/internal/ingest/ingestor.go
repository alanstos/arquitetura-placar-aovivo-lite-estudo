// Package ingest turns provider updates into canonical events and publishes them.
//
// This is where provider identity is erased: the external match ID becomes a
// UUID v5 match_id, and each match gets its own increasing sequence.
package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
)

// Publisher sends one message to the event log. key is always the match_id,
// which is what guarantees per-match ordering in Kafka.
type Publisher interface {
	Publish(ctx context.Context, key string, value []byte) (partition int32, offset int64, err error)
}

// Ingestor assigns IDs and sequences and publishes canonical events.
//
// Sequences live in memory. That is fine for the CSV replay: it is deterministic,
// so a restart re-emits the same (match_id, sequence) pairs and consumers drop
// them as duplicates. A real provider would need to persist the last sequence
// per match (or derive it from the provider's own event IDs).
type Ingestor struct {
	provider string
	pub      Publisher
	log      *slog.Logger

	mu      sync.Mutex
	matches map[string]*MatchStatus // by match_id
}

// MatchStatus is what the ingestor knows about a match (exposed on /status).
type MatchStatus struct {
	MatchID      string           `json:"match_id"`
	LastSequence int64            `json:"last_sequence"`
	LastType     events.EventType `json:"last_type"`
	Partition    int32            `json:"partition"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

// New creates an Ingestor for the named provider.
func New(providerName string, pub Publisher, log *slog.Logger) *Ingestor {
	return &Ingestor{provider: providerName, pub: pub, log: log, matches: map[string]*MatchStatus{}}
}

// Run streams the provider until it is exhausted, ctx is cancelled or a publish fails.
func (i *Ingestor) Run(ctx context.Context, p provider.DataProvider) error {
	return p.Stream(ctx, i.Handle)
}

// Handle converts one update into a canonical event and publishes it.
// The sequence only advances after Kafka acknowledged the write, so a failed
// publish never leaves a gap.
func (i *Ingestor) Handle(ctx context.Context, u provider.Update) error {
	matchID := events.MatchID(i.provider, u.ExternalMatchID)
	seq := i.lastSequence(matchID) + 1

	e := events.New(matchID, seq, u.Type, u.Minute, u.OccurredAt)
	e.Team = u.Team
	e.Player = u.Player

	var err error
	switch {
	case u.Type == events.MatchScheduled && u.Match != nil:
		e, err = e.WithPayload(events.ScheduledPayload{
			HomeTeam:  u.Match.HomeTeam,
			AwayTeam:  u.Match.AwayTeam,
			KickoffAt: u.Match.KickoffAt.UTC(),
		})
	case u.Type == events.MatchStarted || u.Type == events.SecondHalfStarted:
		rate := u.ClockRate
		if rate <= 0 {
			rate = 1
		}
		e, err = e.WithPayload(events.PeriodPayload{ClockRate: rate})
	}
	if err != nil {
		return err
	}

	value, err := events.Marshal(e)
	if err != nil {
		return fmt.Errorf("match %s seq %d: %w", matchID, seq, err)
	}
	partition, offset, err := i.pub.Publish(ctx, matchID, value)
	if err != nil {
		return fmt.Errorf("publish match %s seq %d: %w", matchID, seq, err)
	}

	i.mu.Lock()
	i.matches[matchID] = &MatchStatus{
		MatchID: matchID, LastSequence: seq, LastType: e.Type,
		Partition: partition, UpdatedAt: time.Now().UTC(),
	}
	i.mu.Unlock()

	i.log.Info("event published",
		"match_id", matchID, "sequence", seq, "type", e.Type, "minute", e.Minute,
		"partition", partition, "offset", offset)
	return nil
}

// Status returns a snapshot of every match seen so far, ordered by match_id.
func (i *Ingestor) Status() []MatchStatus {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := make([]MatchStatus, 0, len(i.matches))
	for _, m := range i.matches {
		out = append(out, *m)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].MatchID < out[b].MatchID })
	return out
}

func (i *Ingestor) lastSequence(matchID string) int64 {
	i.mu.Lock()
	defer i.mu.Unlock()
	if m, ok := i.matches[matchID]; ok {
		return m.LastSequence
	}
	return 0
}
