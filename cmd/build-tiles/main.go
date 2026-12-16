package main

import (
	"context"
	"database/sql"
	"log/slog"
	"os"

	"github.com/zatcham/wtr-tile-api/internal/config"
	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
	"github.com/zatcham/wtr-tile-api/internal/ingest"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := config.Load()

	// Default to local path if not provided
	dbPath := cfg.DBPath
	if dbPath == "" {
		dbPath = "wtr.db"
	}
	pmTilesPath := cfg.PMTilesPath
	if pmTilesPath == "" {
		pmTilesPath = "wtr.pmtiles"
	}

	log.Info("starting one-off tile build", "db", dbPath, "pmtiles", pmTilesPath)

	db, err := wtrdb.Open(dbPath)
	if err != nil {
		log.Error("failed to open database", "err", err)
		os.Exit(1)
	}
	defer func(db *sql.DB) {
		err := db.Close()
		if err != nil {
			log.Error("failed to close database", "err", err)
		}
	}(db)

	ingester := &ingest.Service{
		DB:          db,
		Interval:    0,
		Log:         log.WithGroup("ingest"),
		PMTilesPath: pmTilesPath,
	}

	ingester.Run(context.Background())
}
