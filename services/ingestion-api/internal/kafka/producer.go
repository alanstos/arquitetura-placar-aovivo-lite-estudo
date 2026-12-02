// Package kafka wraps the franz-go client as an idempotent, ordered producer.
package kafka

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// Producer publishes canonical events to Kafka.
type Producer struct {
	client *kgo.Client
}

// NewProducer connects to the brokers and checks they are reachable.
//
// Guarantees we rely on:
//   - acks=all: a write is acknowledged only after every in-sync replica has it.
//   - idempotent writes (franz-go default, we never disable it): the broker
//     drops duplicates caused by producer retries, and ordering within a
//     partition is preserved even with retries.
//   - the default partitioner hashes the record key (murmur2, same as the Java
//     client), so the same match_id always lands on the same partition.
func NewProducer(ctx context.Context, brokers []string, topic string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ClientID("ingestion-api"),
	)
	if err != nil {
		return nil, fmt.Errorf("kafka client: %w", err)
	}

	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx); err != nil {
		client.Close()
		return nil, fmt.Errorf("kafka ping: %w", err)
	}
	return &Producer{client: client}, nil
}

// Publish writes one record and waits for the broker acknowledgement.
// Producing synchronously, one event at a time, keeps the code obvious;
// throughput is irrelevant for a scoreboard.
func (p *Producer) Publish(ctx context.Context, key string, value []byte) (int32, int64, error) {
	rec := &kgo.Record{
		Key:   []byte(key),
		Value: value,
		Headers: []kgo.RecordHeader{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "schema_version", Value: []byte(strconv.Itoa(events.SchemaVersion))},
		},
	}
	r, err := p.client.ProduceSync(ctx, rec).First()
	if err != nil {
		return 0, 0, err
	}
	return r.Partition, r.Offset, nil
}

// Close flushes pending records and closes the connection.
func (p *Producer) Close() {
	p.client.Close()
}
