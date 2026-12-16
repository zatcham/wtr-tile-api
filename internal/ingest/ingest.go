// Package ingest downloads and processes the Ofcom WTR CSV.
package ingest

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
	"github.com/zatcham/wtr-tile-api/internal/pmtiles"
)

const csvURL = "https://static.ofcom.org.uk/static/radiolicensing/html/register/WTR.csv"

// Service downloads and ingests the WTR CSV, then triggers link detection.
// Call Start in a goroutine; it blocks until ctx is cancelled.
type Service struct {
	DB          *sql.DB
	Interval    time.Duration
	Log         *slog.Logger
	PMTilesPath string // if non-empty, rebuild the PMTiles archive after each ingest
}

// Start runs an immediate ingest (if no data exists) then repeats on Interval.
func (s *Service) Start(ctx context.Context) {
	if wtrdb.GetMeta(s.DB, "data_version") == "" {
		s.Run(ctx)
	} else {
		s.Log.Info("WTR data already present; skipping startup ingest",
			"next_refresh", time.Now().Add(s.Interval).Format(time.RFC3339))
	}

	// Check if pmtiles file exists
	if s.PMTilesPath != "" {
		if _, err := os.Stat(s.PMTilesPath); os.IsNotExist(err) {
			s.Log.Info("PMtiles file not found, creating...")
			version := wtrdb.GetMeta(s.DB, "data_version")
			prevRecord, _ := strconv.ParseInt(wtrdb.GetMeta(s.DB, "record_count"), 10, 64)
			prevLink, _ := strconv.ParseInt(wtrdb.GetMeta(s.DB, "link_count"), 10, 64)
			if err := pmtiles.Build(ctx, s.DB, version, s.PMTilesPath, prevRecord, prevLink, s.Log.WithGroup("pmtiles")); err != nil {
				s.Log.Error("PMTiles build failed", "err", err)
			}
		}
	}

	ticker := time.NewTicker(s.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Run(ctx)
		}
	}
}

// TriggerRefresh is called by the admin endpoint for an out-of-cycle refresh.
func (s *Service) TriggerRefresh(ctx context.Context) {
	go s.Run(ctx)
}

// Core ingest

func (s *Service) Run(ctx context.Context) {
	version := time.Now().UTC().Format(time.RFC3339)
	s.Log.Info("WTR ingest starting", "version", version)

	// Capture previous counts before overwriting; env vars take precedence (CI has fresh DB each run).
	prevRecordCount := int64(0)
	prevLinkCount := int64(0)
	if v, ok := os.LookupEnv("LAST_RECORD_COUNT"); ok {
		prevRecordCount, _ = strconv.ParseInt(v, 10, 64)
	} else {
		prevRecordCount, _ = strconv.ParseInt(wtrdb.GetMeta(s.DB, "record_count"), 10, 64)
	}
	if v, ok := os.LookupEnv("LAST_LINK_COUNT"); ok {
		prevLinkCount, _ = strconv.ParseInt(v, 10, 64)
	} else {
		prevLinkCount, _ = strconv.ParseInt(wtrdb.GetMeta(s.DB, "link_count"), 10, 64)
	}

	body, err := download(ctx)
	if err != nil {
		s.Log.Error("download failed", "err", err)
		return
	}
	defer body.Close()

	inserted, skipped, newNums, oldNums, err := s.insertLicences(ctx, body, version)
	if err != nil {
		s.Log.Error("ingest failed", "err", err)
		return
	}
	s.Log.Info("licences ingested", "inserted", inserted, "skipped", skipped)

	if err := buildLinks(ctx, s.DB, version, s.Log); err != nil {
		s.Log.Error("link building failed", "err", err)
		return
	}

	if s.PMTilesPath != "" {
		if err := pmtiles.Build(ctx, s.DB, version, s.PMTilesPath, prevRecordCount, prevLinkCount, s.Log.WithGroup("pmtiles")); err != nil {
			s.Log.Error("PMTiles build failed", "err", err)
		}

		addedNums := make(map[string]struct{})
		for num := range newNums {
			if _, existed := oldNums[num]; !existed {
				addedNums[num] = struct{}{}
			}
		}
		if len(addedNums) > 0 {
			diffPath := strings.TrimSuffix(s.PMTilesPath, ".pmtiles") + "-diff.pmtiles"
			s.Log.Info("building diff PMTiles", "new_licences", len(addedNums))
			if err := pmtiles.BuildDiff(ctx, s.DB, version, addedNums, diffPath, s.Log.WithGroup("pmtiles")); err != nil {
				s.Log.Error("diff PMTiles build failed", "err", err)
			}
		}
	}

	s.Log.Info("WTR ingest complete", "version", version)
}

func download(ctx context.Context) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, csvURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "wtr-tile-api/1.0")

	client := &http.Client{Timeout: 10 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, csvURL)
	}
	return resp.Body, nil
}

// Licence insertion

func (s *Service) insertLicences(ctx context.Context, body io.Reader, version string) (inserted, skipped int64, newNums, oldNums map[string]struct{}, err error) {
	// Snapshot licence numbers that exist before this ingest for diff detection.
	oldNums = make(map[string]struct{})
	if rows, qErr := s.DB.QueryContext(ctx, "SELECT DISTINCT licence_number FROM licences"); qErr == nil {
		for rows.Next() {
			var ln string
			if rows.Scan(&ln) == nil {
				oldNums[ln] = struct{}{}
			}
		}
		rows.Close()
	}

	newNums = make(map[string]struct{})

	// Ofcom CSVs are often latin-1; Go's encoding/csv works on byte streams so we read as-is.
	// Non-ASCII characters in licensee names may render oddly but coordinates and licence numbers (the important fields) are always ASCII.
	r := csv.NewReader(body)
	r.LazyQuotes = true // tolerate malformed quoting in Ofcom's output
	r.TrimLeadingSpace = true

	header, err := r.Read()
	if err != nil {
		return 0, 0, nil, nil, fmt.Errorf("read header: %w", err)
	}
	idx := buildColIndex(header)

	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	defer func() {
		if err != nil {
			tx.Rollback() //nolint:errcheck
		}
	}()

	licStmt, err := tx.PrepareContext(ctx, `
		INSERT INTO licences
		    (licence_number, sector, class, licensee, frequency, ngr,
		     station_type, antenna_azimuth, product_description,
		     licence_issue_date, product_code, channel_width, height_asl,
		     antenna_erp, antenna_erp_unit, antenna_erp_type,
		     antenna_type, antenna_gain, antenna_direction, status,
		     lat, lng, data_version)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	defer licStmt.Close()

	for {
		if ctx.Err() != nil {
			return 0, 0, nil, nil, ctx.Err()
		}

		fields, readErr := r.Read()
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			// Skip malformed rows rather than aborting the whole ingest
			skipped++
			continue
		}

		lat, lng, ok := resolveLocation(fields, idx)
		if !ok {
			skipped++
			continue
		}

		licNum := field(fields, idx.licNo)
		if _, err = licStmt.ExecContext(ctx,
			licNum,
			nullable(field(fields, idx.sector)),
			nullable(field(fields, idx.class)),
			nullable(field(fields, idx.licensee)),
			nullable(field(fields, idx.freq)),
			nullable(field(fields, idx.ngr)),
			nullable(field(fields, idx.stationType)),
			nullableFloat(field(fields, idx.azimuth)),
			nullable(field(fields, idx.productDesc)),
			nullable(field(fields, idx.issueDate)),
			nullable(field(fields, idx.productCode)),
			nullable(field(fields, idx.channelWidth)),
			nullable(field(fields, idx.heightAsl)),
			nullable(field(fields, idx.antennaErp)),
			nullable(field(fields, idx.antennaErpUnit)),
			nullable(field(fields, idx.antennaErpType)),
			nullable(field(fields, idx.antennaType)),
			nullableFloat(field(fields, idx.antennaGain)),
			nullable(field(fields, idx.antennaDirection)),
			nullable(field(fields, idx.status)),
			lat, lng,
			version,
		); err != nil {
			return 0, 0, nil, nil, fmt.Errorf("insert licence: %w", err)
		}
		inserted++
		newNums[licNum] = struct{}{}

		if inserted%10_000 == 0 {
			s.Log.Debug("ingest progress", "inserted", inserted)
		}
	}

	// Remove old version rows atomically before commit
	if _, err = tx.ExecContext(ctx,
		"DELETE FROM licences WHERE data_version != ?", version); err != nil {
		return 0, 0, nil, nil, err
	}
	if _, err = tx.ExecContext(ctx,
		"DELETE FROM licences_rtree WHERE id NOT IN (SELECT id FROM licences)"); err != nil {
		return 0, 0, nil, nil, err
	}

	// Populate R-tree for the new data (inside same transaction)
	if _, err = tx.ExecContext(ctx, `
		INSERT INTO licences_rtree(id, min_lat, max_lat, min_lng, max_lng)
		SELECT id, lat, lat, lng, lng FROM licences WHERE data_version = ?`, version); err != nil {
		return 0, 0, nil, nil, fmt.Errorf("populate licences_rtree: %w", err)
	}

	if err = wtrdb.SetMeta(s.DB, tx, "data_version", version); err != nil {
		return 0, 0, nil, nil, err
	}
	if err = wtrdb.SetMeta(s.DB, tx, "last_updated", version); err != nil {
		return 0, 0, nil, nil, err
	}
	if err = wtrdb.SetMeta(s.DB, tx, "record_count", strconv.FormatInt(inserted, 10)); err != nil {
		return 0, 0, nil, nil, err
	}

	return inserted, skipped, newNums, oldNums, tx.Commit()
}

// resolveLocation tries the explicit Latitude(Deg)/Longitude(Deg) columns first, then falls back to NGR conversion.
func resolveLocation(fields []string, idx colIndex) (lat, lng float64, ok bool) {
	if latS := field(fields, idx.lat); latS != "" {
		if lngS := field(fields, idx.lng); lngS != "" {
			latF, errLat := strconv.ParseFloat(latS, 64)
			lngF, errLng := strconv.ParseFloat(lngS, 64)
			if errLat == nil && errLng == nil && latF != 0 && lngF != 0 {
				return latF, lngF, true
			}
		}
	}
	if ngr := field(fields, idx.ngr); ngr != "" {
		lat, lng, ok = TryConvert(ngr)
		return
	}
	return 0, 0, false
}

// Column index

type colIndex struct {
	licNo, sector, class, licensee, freq int
	ngr, lat, lng                        int
	stationType, azimuth, productDesc    int
	issueDate, productCode               int
	channelWidth, heightAsl              int
	antennaErp, antennaErpUnit           int
	antennaErpType, antennaType          int
	antennaGain, antennaDirection        int
	status                               int
}

func buildColIndex(header []string) colIndex {
	find := func(candidates ...string) int {
		for _, c := range candidates {
			for i, h := range header {
				if strings.Contains(strings.ToLower(h), strings.ToLower(c)) {
					return i
				}
			}
		}
		return -1
	}
	return colIndex{
		licNo:            find("licence number", "licencenumber", "ap_name"),
		sector:           find("sector"),
		class:            find("class"),
		licensee:         find("licencee company", "licensee", "licencee surname"),
		freq:             find("frequency"),
		ngr:              find("ngr", "bng_letter", "national grid"),
		lat:              find("latitude(deg)", "latitude", "latitiude"),
		lng:              find("longitude(deg)", "longitude"),
		stationType:      find("station type", "eq_equip_type"),
		azimuth:          find("antenna azimuth", "get_azi", "azimuth"),
		productDesc:      find("product description"),
		issueDate:        find("license issue date", "licence issue date"),
		productCode:      find("product code"),
		channelWidth:     find("channel width"),
		heightAsl:        find("antenna height"),
		antennaErpUnit:   find("antenna erp unit"),
		antennaErpType:   find("antenna erp type"),
		antennaErp:       find("antenna erp"),
		antennaType:      find("antenna type"),
		antennaGain:      find("antenna gain"),
		antennaDirection: find("antenna direction"),
		status:           find("status"),
	}
}

// Field helpers

func field(fields []string, col int) string {
	if col < 0 || col >= len(fields) {
		return ""
	}
	return strings.TrimSpace(fields[col])
}

// nullable converts an empty string to nil (stored as NULL in SQLite).
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func nullableFloat(s string) any {
	if s == "" {
		return nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f == 0 {
		return nil
	}
	return f
}
