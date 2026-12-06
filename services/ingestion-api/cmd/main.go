// Command ingestion-api publishes provider data as canonical events on Kafka.
//
// It is the only service that knows about the data providers:
//   - csv:    replays the mock files in data/ (deterministic);
//   - manual: matches and events typed on the admin page (GET /admin).
//
// PROVIDER=csv|manual|both picks which ones run. It also exposes
// GET /healthz and GET /status.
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
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/admin"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/ingest"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/kafka"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider/csvprovider"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider/manualprovider"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("ingestion-api stopped", "err", err)
		os.Exit(1)
	}
}

// source is one provider and the ingestor that owns its sequences.
// Each provider gets its own ingestor because the provider name is part of
// the match_id hash (csv and manual matches never share an ID).
type source struct {
	prov provider.DataProvider
	ing  *ingest.Ingestor
}

func run(log *slog.Logger) error {
	brokers := config.List("KAFKA_BROKERS", []string{"localhost:29092"})
	dataDir := config.String("DATA_DIR", "data")
	httpAddr := config.String("HTTP_ADDR", ":8081")
	webURL := config.String("WEB_URL", "http://localhost:3000")
	useCSV, useManual, err := parseProviders(config.String("PROVIDER", "both"))
	if err != nil {
		return err
	}
	speed, err := config.Float("REPLAY_SPEED", 60)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	producer, err := kafka.NewProducer(ctx, brokers, events.Topic)
	if err != nil {
		return err
	}
	defer producer.Close()

	// Adding a data source means adding a block here.
	var sources []source
	if useCSV {
		prov, err := csvprovider.New(csvprovider.Config{
			MatchesPath: filepath.Join(dataDir, "matches.csv"),
			EventsPath:  filepath.Join(dataDir, "events.csv"),
			Speed:       speed,
		})
		if err != nil {
			return fmt.Errorf("csv provider: %w", err)
		}
		sources = append(sources, source{prov, ingest.New(prov.Name(), producer, log)})
	}
	var manual *manualprovider.Provider
	if useManual {
		manual = manualprovider.New(manualprovider.Config{})
		sources = append(sources, source{manual, ingest.New(manual.Name(), producer, log)})
	}

	var csvFinished atomic.Bool // written by the CSV replay, read by /status
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		names := []string{}
		matches := []ingest.MatchStatus{}
		for _, s := range sources {
			names = append(names, s.prov.Name())
			matches = append(matches, s.ing.Status()...)
		}
		status := map[string]any{"providers": names, "matches": matches}
		if useCSV {
			status["speed"] = speed
			status["csv_finished"] = csvFinished.Load()
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(status)
	})
	if manual != nil {
		admin.New(manual, webURL, log).Register(mux)
		mux.Handle("GET /{$}", http.RedirectHandler("/admin", http.StatusFound))
	}
	srv := &http.Server{Addr: httpAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "err", err)
			stop()
		}
	}()

	// Run every provider in its own goroutine and wait for all of them.
	type result struct {
		name string
		err  error
	}
	results := make(chan result, len(sources))
	for _, s := range sources {
		go func() {
			log.Info("provider started", "provider", s.prov.Name(), "speed", speed, "brokers", brokers)
			results <- result{s.prov.Name(), s.ing.Run(ctx, s.prov)}
		}()
	}
	for range sources {
		r := <-results
		switch {
		case r.err == nil: // only the CSV replay ever ends on its own
			if r.name == csvprovider.Name {
				csvFinished.Store(true)
			}
			log.Info("provider finished; idling until stopped", "provider", r.name)
		case ctx.Err() != nil:
			log.Info("provider interrupted", "provider", r.name)
		default:
			// Stop the process: sequences must never skip, so we let the container
			// restart and replay deterministically (consumers drop duplicates).
			return fmt.Errorf("provider %s: %w", r.name, r.err)
		}
	}
	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}

// parseProviders reads PROVIDER: csv, manual or both.
func parseProviders(v string) (useCSV, useManual bool, err error) {
	switch v {
	case "csv":
		return true, false, nil
	case "manual":
		return false, true, nil
	case "both":
		return true, true, nil
	}
	return false, false, fmt.Errorf("PROVIDER must be csv, manual or both, got %q", v)
}
