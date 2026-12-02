// Package kafka runs the consume loop shared by every consumer role.
//
// The loop gives at-least-once delivery: offsets are committed only after the
// handler stored the event. Handlers must be idempotent so that a redelivery
// (after a crash or a rebalance) has no visible effect.
package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// Handler stores one event. applied is false when the event was a duplicate
// (already stored), which is not an error.
type Handler interface {
	Handle(ctx context.Context, e events.Event) (applied bool, err error)
}

// Config of a consumer.
type Config struct {
	Brokers []string
	Topic   string
	Group   string // consumer group: replicas with the same group share the partitions
	Role    string // only used in logs and as the Kafka client ID
}

// maxAttempts is how many times a failing event is retried before giving up.
// Giving up stops the process; the event is not committed, so after the
// restart (or on another replica) it is read again.
const maxAttempts = 5

// retryDelay is the base wait between attempts (attempt n waits n × retryDelay).
// A variable so tests can make it short.
var retryDelay = time.Second

// Run consumes the topic until ctx is cancelled or a handler keeps failing.
func Run(ctx context.Context, cfg Config, h Handler, log *slog.Logger) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("consumers-"+cfg.Role),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// A new group starts from the oldest message, so it can rebuild its
		// state from the whole log.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// We commit by hand, after storing (see the loop below).
		kgo.DisableAutoCommit(),
		// Partitions are not moved to another replica while we process a poll;
		// we allow it again right after committing.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) {
			log.Info("partitions assigned", "partitions", p[cfg.Topic])
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, p map[string][]int32) {
			log.Info("partitions revoked", "partitions", p[cfg.Topic])
		}),
	)
	if err != nil {
		return fmt.Errorf("kafka client: %w", err)
	}
	// Close leaves the group, so the other replicas take over our partitions
	// right away. It does not commit: anything not committed is read again.
	// With BlockRebalanceOnPoll, leaving the group waits until rebalancing is
	// allowed, so we must allow it first or Close would hang.
	defer func() {
		log.Info("leaving consumer group")
		client.AllowRebalance()
		client.Close()
		log.Info("left consumer group")
	}()

	log.Info("consumer started", "group", cfg.Group, "topic", cfg.Topic, "brokers", cfg.Brokers)
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			log.Warn("fetch error", "topic", topic, "partition", partition, "err", err)
		})

		// Records come in offset order within each partition, and one match
		// lives in one partition, so each match is processed in sequence order.
		records := fetches.Records()
		for _, rec := range records {
			if err := process(ctx, h, rec, log); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
		}

		if len(records) > 0 {
			// CommitRecords commits, per partition, the offset after the last record.
			if err := client.CommitRecords(ctx, records...); err != nil && ctx.Err() == nil {
				// Not fatal: the records will be processed again and dropped as duplicates.
				log.Warn("commit failed", "err", err)
			}
		}
		client.AllowRebalance()
	}
}

// process decodes one record and hands it to the handler, retrying on errors.
func process(ctx context.Context, h Handler, rec *kgo.Record, log *slog.Logger) error {
	log = log.With("partition", rec.Partition, "offset", rec.Offset)

	e, err := events.Unmarshal(rec.Value)
	if err != nil {
		// A malformed message will never succeed: log it and move on, otherwise
		// it would block the partition forever (a "poison pill").
		log.Error("skipping invalid event", "err", err, "key", string(rec.Key))
		return nil
	}
	if string(rec.Key) != e.MatchID {
		log.Warn("record key differs from match_id", "key", string(rec.Key), "match_id", e.MatchID)
	}
	log = log.With("match_id", e.MatchID, "sequence", e.Sequence, "type", e.Type)

	for attempt := 1; ; attempt++ {
		applied, err := h.Handle(ctx, e)
		if err == nil {
			if applied {
				log.Info("event applied")
			} else {
				log.Info("duplicate skipped")
			}
			return nil
		}
		if attempt == maxAttempts || ctx.Err() != nil {
			return fmt.Errorf("handle match %s seq %d after %d attempts: %w", e.MatchID, e.Sequence, attempt, err)
		}
		wait := time.Duration(attempt) * retryDelay
		log.Warn("handle failed, retrying", "attempt", attempt, "wait", wait, "err", err)
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
