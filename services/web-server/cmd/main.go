// Command web-server is the only API of the frontend: REST + Server-Sent Events.
//
// It reads what the consumers wrote: Postgres (history, match list, stats) and
// Redis (live snapshots and Pub/Sub). It never talks to Kafka or the provider.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/config"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/web-server/internal/api"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/web-server/internal/postgres"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/web-server/internal/redislive"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("web-server stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	httpAddr := config.String("HTTP_ADDR", ":8080")
	pgURL := config.String("POSTGRES_URL", "postgres://placar:placar@localhost:5432/placar?sslmode=disable")
	redisAddr := config.String("REDIS_ADDR", "localhost:6379")
	corsOrigin := config.String("CORS_ALLOW_ORIGIN", "*")
	heartbeat, err := config.Duration("SSE_HEARTBEAT", 15*time.Second)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	history, err := postgres.Connect(ctx, pgURL)
	if err != nil {
		return err
	}
	defer history.Close()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return fmt.Errorf("redis ping: %w", err)
	}

	server := api.New(history, redislive.New(rdb), log)
	server.Heartbeat = heartbeat
	server.CORSOrigin = corsOrigin

	srv := &http.Server{
		Addr:              httpAddr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// No WriteTimeout: SSE responses stay open for as long as the client
		// watches the match.
		//
		// Request contexts derive from ctx, so on SIGTERM every open SSE
		// stream ends and Shutdown does not wait for them forever.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}

	errc := make(chan error, 1)
	go func() {
		log.Info("web-server listening", "addr", httpAddr)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	log.Info("shutting down")
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()
	return srv.Shutdown(shutdownCtx)
}
