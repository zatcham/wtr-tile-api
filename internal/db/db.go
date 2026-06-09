// Package db manages the SQLite connection and schema.
//
// Spatial indexing strategy
// ─────────────────────────
// SQLite ships with an R-tree module (compiled in by default in modernc.org/sqlite).
// We maintain two R-tree virtual tables:
//
//	licences_rtree — one entry per licence row; min=max=coordinate (point case).
//	links_rtree    — one entry per P2P link; bbox spans BOTH endpoints.
//
// Tile queries hit the R-tree first (O(log n)), then JOIN to the main table for the full row data and data-version filter.
// This replaces the previous `lat BETWEEN … AND lng BETWEEN …` compound B-tree scan (O(n)).
//
// R-tree overlap query pattern (SQLite docs):
//
//	WHERE r.min_col <= <query_max> AND r.max_col >= <query_min>
//
// For a point (min=max=coord) this reduces to: coord is within [query_min, query_max].
// For a line bbox it catches any line whose extent overlaps the tile, including long links that cross a tile without having an endpoint inside it.
package db

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

// SchemaVersion is incremented whenever the table structure changes.
// On startup, if the stored version is older, all tables are dropped and recreated.
const SchemaVersion = 5

// Open opens (or creates) the SQLite database at path, enables WAL mode, and ensures all tables and indexes exist at the current SchemaVersion.
func Open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("sql.Open: %w", err)
	}

	// WAL allows concurrent readers alongside the ingest writer.
	// busy_timeout prevents "database is locked" errors under concurrent load.
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
		"PRAGMA synchronous=NORMAL",  // safe with WAL; faster than FULL
		"PRAGMA cache_size=-65536",   // 64 MB page cache (negative = kibibytes)
		"PRAGMA mmap_size=268435456", // 256 MB memory-mapped I/O; reads bypass syscalls
		"PRAGMA temp_store=MEMORY",   // temp tables/indexes stay in RAM
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("pragma %q: %w", pragma, err)
		}
	}

	// Allow many concurrent readers; ingest serialises through one writer at a time.
	db.SetMaxOpenConns(16)
	db.SetMaxIdleConns(4)

	if err := ensureSchema(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("ensureSchema: %w", err)
	}

	return db, nil
}

func ensureSchema(db *sql.DB) error {
	// Check stored schema version (table may not exist yet... that's fine)
	var current int
	db.QueryRow("SELECT value FROM meta WHERE key='schema_version'").Scan(&current) //nolint:errcheck

	if current < SchemaVersion {
		// Drop everything and rebuild. The ingestion service re-downloads on startup when it finds no data_version in the meta table.
		drops := []string{
			"DROP TABLE IF EXISTS links_rtree",
			"DROP TABLE IF EXISTS licences_rtree",
			"DROP TABLE IF EXISTS links",
			"DROP TABLE IF EXISTS licences",
			"DROP TABLE IF EXISTS meta",
		}
		for _, s := range drops {
			if _, err := db.Exec(s); err != nil {
				return fmt.Errorf("drop: %w", err)
			}
		}
	}

	stmts := []string{
		`CREATE TABLE IF NOT EXISTS meta (
			key   TEXT PRIMARY KEY,
			value TEXT NOT NULL
		)`,

		`CREATE TABLE IF NOT EXISTS licences (
			id                  INTEGER PRIMARY KEY,
			licence_number      TEXT    NOT NULL,
			sector              TEXT,
			class               TEXT,
			licensee            TEXT,
			frequency           TEXT,
			ngr                 TEXT,
			station_type        TEXT,
			antenna_azimuth     REAL,
			product_description TEXT,
			licence_issue_date  TEXT,
			product_code        TEXT,
			channel_width       TEXT,
			height_asl          TEXT,
			antenna_erp         TEXT,
			antenna_erp_unit    TEXT,
			antenna_erp_type    TEXT,
			antenna_type        TEXT,
			antenna_gain        REAL,
			antenna_direction   TEXT,
			status              TEXT,
			lat                 REAL    NOT NULL,
			lng                 REAL    NOT NULL,
			data_version        TEXT    NOT NULL
		)`,

		`CREATE INDEX IF NOT EXISTS idx_licences_version ON licences(data_version)`,

		// R-tree for licence points.
		// For a point: min_lat = max_lat = lat, min_lng = max_lng = lng.
		`CREATE VIRTUAL TABLE IF NOT EXISTS licences_rtree USING rtree(
			id,
			min_lat, max_lat,
			min_lng, max_lng
		)`,

		`CREATE TABLE IF NOT EXISTS links (
			id                  INTEGER PRIMARY KEY,
			licence_number      TEXT    NOT NULL,
			licensee            TEXT,
			sector              TEXT,
			class               TEXT,
			frequency           TEXT,
			ngr                 TEXT,
			station_type        TEXT,
			product_description TEXT,
			licence_issue_date  TEXT,
			product_code        TEXT,
			channel_width       TEXT,
			height_asl          TEXT,
			antenna_azimuth     REAL,
			antenna_erp         TEXT,
			antenna_erp_unit    TEXT,
			antenna_erp_type    TEXT,
			antenna_type        TEXT,
			antenna_gain        REAL,
			antenna_direction   TEXT,
			status              TEXT,
			lat_a               REAL    NOT NULL,
			lng_a               REAL    NOT NULL,
			lat_b               REAL    NOT NULL,
			lng_b               REAL    NOT NULL,
			data_version        TEXT    NOT NULL
		)`,

		`CREATE INDEX IF NOT EXISTS idx_links_version ON links(data_version)`,

		// R-tree for link bounding boxes.
		// The bbox spans both endpoints: min = MIN(a,b), max = MAX(a,b).
		// A tile query returns any link whose bbox overlaps the tile — this correctly catches long links that cross a tile without having an endpoint inside it.
		`CREATE VIRTUAL TABLE IF NOT EXISTS links_rtree USING rtree(
			id,
			min_lat, max_lat,
			min_lng, max_lng
		)`,
	}

	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			return fmt.Errorf("exec schema: %w\nSQL: %s", err, s)
		}
	}

	return SetMeta(db, nil, "schema_version", fmt.Sprintf("%d", SchemaVersion))
}

// SetMeta writes a key/value pair to the meta table.
// If tx is non-nil the write participates in that transaction.
func SetMeta(db *sql.DB, tx *sql.Tx, key, value string) error {
	const q = "INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)"
	var err error
	if tx != nil {
		_, err = tx.Exec(q, key, value)
	} else {
		_, err = db.Exec(q, key, value)
	}
	return err
}

// GetMeta reads a value from the meta table. Returns "" if not found.
func GetMeta(db *sql.DB, key string) string {
	var v string
	db.QueryRow("SELECT value FROM meta WHERE key=?", key).Scan(&v) //nolint:errcheck
	return v
}
