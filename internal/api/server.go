// Package api
//
// R-tree overlap query form (SQLite docs):
//
//	WHERE r.min_col <= <query_max>
//	  AND r.max_col >= <query_min>
//
// For points (min=max=coord) this is equivalent to: coord BETWEEN min AND max.
// For link bounding boxes it additionally catches links that cross the tile.
package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"

	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
	"github.com/zatcham/wtr-tile-api/internal/tile"
)

const maxFeatures = 2000

// Server holds shared state for all HTTP handlers.
type Server struct {
	DB             *sql.DB
	Log            *slog.Logger
	AdminKey       string
	PMTilesPath    string // path to the generated .pmtiles archive
	TriggerRefresh func(ctx context.Context)
	tileCache      responseCache
	linkCache      responseCache
}

// Register mounts all routes onto mux.
func (s *Server) Register(mux *http.ServeMux) {
	// Catch-all OPTIONS handler so CORS preflights (e.g. Range requests for
	// /wtr.pmtiles) reach the cors middleware instead of getting a 405.
	mux.HandleFunc("OPTIONS /", cors(func(w http.ResponseWriter, _ *http.Request) {}))
	mux.HandleFunc("GET /health",
		cors(s.handleHealth))
	mux.HandleFunc("GET /api/v1/meta",
		cors(s.handleMeta))
	mux.HandleFunc("GET /api/v1/tiles/{z}/{x}/{y}",
		cors(s.handleTile))
	mux.HandleFunc("GET /api/v1/links/{z}/{x}/{y}",
		cors(s.handleLinks))
	mux.HandleFunc("GET /wtr.pmtiles",
		cors(s.handlePMTiles))
	mux.HandleFunc("POST /api/v1/admin/refresh",
		cors(s.handleRefresh))
}

// -- Handlers

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleMeta(w http.ResponseWriter, r *http.Request) {
	version := wtrdb.GetMeta(s.DB, "data_version")
	if version == "" {
		http.Error(w, `{"error":"not yet ingested"}`, http.StatusServiceUnavailable)
		return
	}
	recordCount, _ := strconv.ParseInt(wtrdb.GetMeta(s.DB, "record_count"), 10, 64)
	linkCount, _ := strconv.ParseInt(wtrdb.GetMeta(s.DB, "link_count"), 10, 64)

	writeJSON(w, http.StatusOK, map[string]any{
		"dataVersion":  version,
		"lastUpdated":  wtrdb.GetMeta(s.DB, "last_updated"),
		"recordCount":  recordCount,
		"linkCount":    linkCount,
		"csvSourceUrl": "https://static.ofcom.org.uk/static/radiolicensing/html/register/WTR.csv",
	})
}

// handleTile serves licence points for an XYZ tile.
func (s *Server) handleTile(w http.ResponseWriter, r *http.Request) {
	z, x, y, ok := parseTile(w, r)
	if !ok {
		return
	}

	version := wtrdb.GetMeta(s.DB, "data_version")
	if version == "" {
		http.Error(w, `{"error":"not yet ingested"}`, http.StatusServiceUnavailable)
		return
	}

	cacheKey := fmt.Sprintf("t/%d/%d/%d", z, x, y)
	if body, hit := s.tileCache.get(cacheKey, version); hit {
		cacheHeaders(w, version)
		writeBody(w, body)
		return
	}

	bb := tile.TileToBBox(z, x, y)

	// R-tree overlap query: returns all points whose bbox overlaps the tile bbox.
	// For a point (min=max=coord), this is exactly "coord inside tile".
	// Parameter order: maxLat, minLat, maxLng, minLng (overlap condition).
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT l.id, l.licence_number, l.sector, l.class, l.licensee, l.frequency, l.ngr,
		       l.station_type, l.product_code, l.product_description, l.licence_issue_date,
		       l.channel_width, l.height_asl,
		       l.antenna_azimuth, l.antenna_erp, l.antenna_erp_unit, l.antenna_erp_type,
		       l.antenna_type, l.antenna_gain, l.antenna_direction,
		       l.status, l.lat, l.lng
		FROM   licences_rtree r
		JOIN   licences l ON l.id = r.id
		WHERE  r.min_lat <= ?
		  AND  r.max_lat >= ?
		  AND  r.min_lng <= ?
		  AND  r.max_lng >= ?
		  AND  l.data_version = ?
		LIMIT  ?`,
		bb.MaxLat, bb.MinLat, bb.MaxLng, bb.MinLng, version, maxFeatures)
	if err != nil {
		s.Log.Error("tile query", "z", z, "x", x, "y", y, "err", err)
		http.Error(w, `{"error":"query failed"}`, http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	features := make([]tile.PointFeature, 0, 64)
	for rows.Next() {
		var (
			id                                               int64
			licNo                                            string
			lat, lng                                         float64
			sector, class, licensee, freq, ngr               sql.NullString
			stationType, productCode, productDesc, issueDate sql.NullString
			channelWidth, heightAsl                          sql.NullString
			antennaErp, antennaErpUnit, antennaErpType       sql.NullString
			antennaType, antennaDirection, status            sql.NullString
			antennaAzimuth, antennaGain                      sql.NullFloat64
		)
		if err := rows.Scan(
			&id, &licNo, &sector, &class, &licensee, &freq, &ngr,
			&stationType, &productCode, &productDesc, &issueDate,
			&channelWidth, &heightAsl,
			&antennaAzimuth, &antennaErp, &antennaErpUnit, &antennaErpType,
			&antennaType, &antennaGain, &antennaDirection,
			&status, &lat, &lng,
		); err != nil {
			continue
		}
		features = append(features, tile.PointFeature{
			Type: "Feature",
			Id:   id,
			Geometry: tile.PointGeometry{
				Type:        "Point",
				Coordinates: [2]float64{lng, lat},
			},
			Properties: tile.LicenceProps{
				LicenceNumber:    licNo,
				Sector:           nullStr(sector),
				Class:            nullStr(class),
				Licensee:         nullStr(licensee),
				Frequency:        nullStr(freq),
				Ngr:              nullStr(ngr),
				StationType:      nullStr(stationType),
				ProductCode:      nullStr(productCode),
				ProductDesc:      nullStr(productDesc),
				LicenceIssueDate: nullStr(issueDate),
				ChannelWidth:     nullStr(channelWidth),
				HeightAsl:        nullStr(heightAsl),
				AntennaAzimuth:   nullFloat(antennaAzimuth),
				AntennaErp:       nullStr(antennaErp),
				AntennaErpUnit:   nullStr(antennaErpUnit),
				AntennaErpType:   nullStr(antennaErpType),
				AntennaType:      nullStr(antennaType),
				AntennaGain:      nullFloat(antennaGain),
				AntennaDirection: nullStr(antennaDirection),
				Status:           nullStr(status),
			},
		})
	}
	if err := rows.Err(); err != nil {
		s.Log.Error("tile rows", "err", err)
	}

	body, err := json.Marshal(tile.PointCollection{
		Type:     "FeatureCollection",
		Features: features,
		Meta:     tile.Meta{TileZ: z, TileX: x, TileY: y, Count: len(features), DataVersion: version},
	})
	if err != nil {
		s.Log.Error("tile marshal", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "marshal failed"})
		return
	}
	s.tileCache.set(cacheKey, version, body)
	cacheHeaders(w, version)
	writeBody(w, body)
}

// handleLinks serves P2P fixed links for an XYZ tile.
func (s *Server) handleLinks(w http.ResponseWriter, r *http.Request) {
	z, x, y, ok := parseTile(w, r)
	if !ok {
		return
	}

	version := wtrdb.GetMeta(s.DB, "data_version")
	if version == "" {
		http.Error(w, `{"error":"not yet ingested"}`, http.StatusServiceUnavailable)
		return
	}

	cacheKey := fmt.Sprintf("l/%d/%d/%d", z, x, y)
	if body, hit := s.linkCache.get(cacheKey, version); hit {
		cacheHeaders(w, version)
		writeBody(w, body)
		return
	}

	bb := tile.TileToBBox(z, x, y)

	// R-tree overlap on the link bbox (which spans both endpoints).
	// Catches links that cross through the tile even if neither endpoint is inside — important for long microwave hops that span multiple tiles.
	rows, err := s.DB.QueryContext(r.Context(), `
		SELECT l.licence_number, l.sector, l.class, l.licensee, l.frequency, l.ngr,
		       l.station_type, l.product_code, l.product_description, l.licence_issue_date,
		       l.channel_width, l.height_asl,
		       l.antenna_azimuth, l.antenna_erp, l.antenna_erp_unit, l.antenna_erp_type,
		       l.antenna_type, l.antenna_gain, l.antenna_direction,
		       l.status,
		       l.lat_a, l.lng_a, l.lat_b, l.lng_b
		FROM   links_rtree r
		JOIN   links l ON l.id = r.id
		WHERE  r.min_lat <= ?
		  AND  r.max_lat >= ?
		  AND  r.min_lng <= ?
		  AND  r.max_lng >= ?
		  AND  l.data_version = ?
		LIMIT  ?`,
		bb.MaxLat, bb.MinLat, bb.MaxLng, bb.MinLng, version, maxFeatures)
	if err != nil {
		s.Log.Error("links query", "z", z, "x", x, "y", y, "err", err)
		http.Error(w, `{"error":"query failed"}`, http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	features := make([]tile.LinkFeature, 0, 32)
	for rows.Next() {
		var (
			licNo                                            string
			latA, lngA, latB, lngB                           float64
			sector, class, licensee, freq, ngr               sql.NullString
			stationType, productCode, productDesc, issueDate sql.NullString
			channelWidth, heightAsl                          sql.NullString
			antennaErp, antennaErpUnit, antennaErpType       sql.NullString
			antennaType, antennaDirection, status            sql.NullString
			antennaAzimuth, antennaGain                      sql.NullFloat64
		)
		if err := rows.Scan(
			&licNo, &sector, &class, &licensee, &freq, &ngr,
			&stationType, &productCode, &productDesc, &issueDate,
			&channelWidth, &heightAsl,
			&antennaAzimuth, &antennaErp, &antennaErpUnit, &antennaErpType,
			&antennaType, &antennaGain, &antennaDirection,
			&status, &latA, &lngA, &latB, &lngB,
		); err != nil {
			continue
		}
		features = append(features, tile.LinkFeature{
			Type: "Feature",
			Geometry: tile.LineGeometry{
				Type:        "LineString",
				Coordinates: [2][2]float64{{lngA, latA}, {lngB, latB}},
			},
			Properties: tile.LinkProps{
				LicenceNumber:    licNo,
				Sector:           nullStr(sector),
				Class:            nullStr(class),
				Licensee:         nullStr(licensee),
				Frequency:        nullStr(freq),
				Ngr:              nullStr(ngr),
				StationType:      nullStr(stationType),
				ProductCode:      nullStr(productCode),
				ProductDesc:      nullStr(productDesc),
				LicenceIssueDate: nullStr(issueDate),
				ChannelWidth:     nullStr(channelWidth),
				HeightAsl:        nullStr(heightAsl),
				AntennaAzimuth:   nullFloat(antennaAzimuth),
				AntennaErp:       nullStr(antennaErp),
				AntennaErpUnit:   nullStr(antennaErpUnit),
				AntennaErpType:   nullStr(antennaErpType),
				AntennaType:      nullStr(antennaType),
				AntennaGain:      nullFloat(antennaGain),
				AntennaDirection: nullStr(antennaDirection),
				Status:           nullStr(status),
				LatA:             latA,
				LngA:             lngA,
				LatB:             latB,
				LngB:             lngB,
			},
		})
	}
	if err := rows.Err(); err != nil {
		s.Log.Error("links rows", "err", err)
	}

	body, err := json.Marshal(tile.LinkCollection{
		Type:     "FeatureCollection",
		Features: features,
		Meta:     tile.Meta{TileZ: z, TileX: x, TileY: y, Count: len(features), DataVersion: version},
	})
	if err != nil {
		s.Log.Error("links marshal", "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "marshal failed"})
		return
	}
	s.linkCache.set(cacheKey, version, body)
	cacheHeaders(w, version)
	writeBody(w, body)
}

// handlePMTiles serves the generated PMTiles archive with HTTP range request support.
func (s *Server) handlePMTiles(w http.ResponseWriter, r *http.Request) {
	if s.PMTilesPath == "" {
		http.Error(w, `{"error":"PMTiles not configured"}`, http.StatusNotFound)
		return
	}
	f, err := os.Open(s.PMTilesPath)
	if err != nil {
		http.Error(w, `{"error":"PMTiles not available"}`, http.StatusServiceUnavailable)
		return
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		http.Error(w, `{"error":"stat failed"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	http.ServeContent(w, r, "wtr.pmtiles", stat.ModTime(), f)
}

// handleRefresh triggers an out-of-cycle ingest.
func (s *Server) handleRefresh(w http.ResponseWriter, r *http.Request) {
	if s.AdminKey != "" && r.Header.Get("X-Admin-Key") != s.AdminKey {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	s.TriggerRefresh(r.Context())
	writeJSON(w, http.StatusAccepted, map[string]string{"message": "refresh triggered"})
}

// Middleware & helpers

func cors(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Admin-Key, Range")
		// Content-Range must be exposed so the pmtiles JS library can read the total
		// file size from partial-content (206) responses and make correct subsequent requests.
		w.Header().Set("Access-Control-Expose-Headers", "Content-Range, Content-Length, Accept-Ranges")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next(w, r)
	}
}

func cacheHeaders(w http.ResponseWriter, version string) {
	w.Header().Set("X-Data-Version", version)
	w.Header().Set("Cache-Control", "public, max-age=3600")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v) //nolint:errcheck
}

func writeBody(w http.ResponseWriter, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(body) //nolint:errcheck
}

func parseTile(w http.ResponseWriter, r *http.Request) (z, x, y int, ok bool) {
	z, err1 := strconv.Atoi(r.PathValue("z"))
	x, err2 := strconv.Atoi(r.PathValue("x"))
	y, err3 := strconv.Atoi(r.PathValue("y"))

	if err1 != nil || err2 != nil || err3 != nil || z < 0 || z > 22 {
		http.Error(w, `{"error":"invalid tile coordinates"}`, http.StatusBadRequest)
		return 0, 0, 0, false
	}
	maxTile := 1 << z
	if x < 0 || x >= maxTile || y < 0 || y >= maxTile {
		http.Error(w, `{"error":"tile out of range"}`, http.StatusBadRequest)
		return 0, 0, 0, false
	}
	return z, x, y, true
}

func nullStr(n sql.NullString) *string {
	if !n.Valid || n.String == "" {
		return nil
	}
	s := n.String
	return &s
}

func nullFloat(n sql.NullFloat64) *float64 {
	if !n.Valid {
		return nil
	}
	f := n.Float64
	return &f
}
