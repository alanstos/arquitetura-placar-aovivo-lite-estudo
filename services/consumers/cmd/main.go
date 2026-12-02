// Command consumers reads canonical events from Kafka and stores them.
//
// One binary, three roles (--role). Each role has its own consumer group, so
// every role receives every event:
//
//	postgres      group persistence  → match_events + matches (Postgres)
//	redis-state   group live-state   → snapshot per match (Redis)
//	redis-pubsub  group live-fanout  → Redis Pub/Sub channels
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/config"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/consumers/internal/fanout"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/consumers/internal/kafka"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/consumers/internal/postgres"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/consumers/internal/redisstate"
)

// groups maps each role to its Kafka consumer group.
var groups = map[string]string{
	"postgres":     "persistence",
	"redis-state":  "live-state",
	"redis-pubsub": "live-fanout",
}

func main() {
	role := flag.String("role", config.String("CONSUMER_ROLE", ""), "postgres | redis-state | redis-pubsub")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("role", *role)
	if err := run(*role, log); err != nil {
		log.Error("consumer stopped", "err", err)
		os.Exit(1)
	}
}

func run(role string, log *slog.Logger) error {
	group, ok := groups[role]
	if !ok {
		return fmt.Errorf("unknown role %q (use postgres, redis-state or redis-pubsub)", role)
	}
	brokers := config.List("KAFKA_BROKERS", []string{"localhost:29092"})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var handler kafka.Handler
	switch role {
	case "postgres":
		store, err := postgres.Connect(ctx,
			config.String("POSTGRES_URL", "postgres://placar:placar@localhost:5432/placar?sslmode=disable"))
		if err != nil {
			return err
		}
		defer store.Close()
		handler = store
	case "redis-state", "redis-pubsub":
		rdb, err := connectRedis(ctx, config.String("REDIS_ADDR", "localhost:6379"))
		if err != nil {
			return err
		}
		defer rdb.Close()
		if role == "redis-state" {
			handler = redisstate.New(rdb, log)
		} else {
			handler = fanout.New(rdb)
		}
	}

	return kafka.Run(ctx, kafka.Config{
		Brokers: brokers,
		Topic:   events.Topic,
		Group:   group,
		Role:    role,
	}, handler, log)
}

func connectRedis(ctx context.Context, addr string) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		rdb.Close()
		return nil, fmt.Errorf("redis ping: %w", err)
	}
	return rdb, nil
}
