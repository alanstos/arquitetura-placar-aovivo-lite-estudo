// Command ingestion-api replays provider data as canonical events on Kafka.
//
// It is the only service that knows about the data provider. It also exposes
// a tiny HTTP API for operations: GET /healthz and GET /status.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/config"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/ingest"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/kafka"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider/csvprovider"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("ingestion-api stopped", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	brokers := config.List("KAFKA_BROKERS", []string{"localhost:29092"})
	dataDir := config.String("DATA_DIR", "data")
	httpAddr := config.String("HTTP_ADDR", ":8081")
	speed, err := config.Float("REPLAY_SPEED", 60)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Swapping the data source means changing only this block.
	prov, err := csvprovider.New(csvprovider.Config{
		MatchesPath: filepath.Join(dataDir, "matches.csv"),
		EventsPath:  filepath.Join(dataDir, "events.csv"),
		Speed:       speed,
	})
	if err != nil {
		return fmt.Errorf("csv provider: %w", err)
	}

	producer, err := kafka.NewProducer(ctx, brokers, events.Topic)
	if err != nil {
		return err
	}
	defer producer.Close()

	ing := ingest.New(prov.Name(), producer, log)

	var finished atomic.Bool // written by the replay, read by /status
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{
			"provider": prov.Name(),
			"speed":    speed,
			"finished": finished.Load(),
			"matches":  ing.Status(),
		})
	})
	srv := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()

	log.Info("replay started", "provider", prov.Name(), "speed", speed, "brokers", brokers)
	err = ing.Run(ctx, prov)
	switch {
	case err == nil:
		finished.Store(true)
		log.Info("replay finished; idling until stopped")
		<-ctx.Done()
	case ctx.Err() != nil:
		log.Info("replay interrupted")
	default:
		// Stop the process: sequences must never skip, so we let the container
		// restart and replay deterministically (consumers drop duplicates).
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
