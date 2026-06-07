package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zatcham/wtr-tile-api/internal/api"
	"github.com/zatcham/wtr-tile-api/internal/config"
	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
	"github.com/zatcham/wtr-tile-api/internal/ingest"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := config.Load()
	log.Info("starting wtr-tile-api", "addr", cfg.ListenAddr, "db", cfg.DBPath)

	db, err := wtrdb.Open(cfg.DBPath)
	if err != nil {
		log.Error("failed to open database", "err", err)
		os.Exit(1)
	}
	defer db.Close()

	ingester := &ingest.Service{
		DB:       db,
		Interval: cfg.RefreshInterval,
		Log:      log.WithGroup("ingest"),
	}

	// Root context — cancelled on SIGINT/SIGTERM for graceful shutdown
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Ingest runs in the background; the HTTP server starts immediately.
	// Tile requests during the first ingest get a 503 until data_version is set.
	go ingester.Start(ctx)

	srv := &api.Server{
		DB:             db,
		Log:            log.WithGroup("api"),
		AdminKey:       cfg.AdminKey,
		TriggerRefresh: ingester.TriggerRefresh,
	}

	mux := http.NewServeMux()
	srv.Register(mux)

	httpServer := &http.Server{
		Addr:         cfg.ListenAddr,
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Serve in a goroutine so we can wait for shutdown signal
	go func() {
		log.Info("HTTP server listening", "addr", cfg.ListenAddr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("HTTP server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("shutting down…")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "err", err)
	}

	log.Info("stopped")
}
