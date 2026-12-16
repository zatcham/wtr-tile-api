// Package pmtiles generates a PMTiles v3 archive from the WTR SQLite database.
//
// Tile scheme: z9–z14, two layers per tile ("licences" and "links").
// Tiles with no data are omitted from the archive.
//
// Performance strategy:
//   - Load all licence and link records from SQLite in two bulk queries (one each).
//   - Build an in-memory tile index (tileID → record indices) so no DB I/O happens during tile encoding.
//   - Encode tiles in parallel using a worker pool (GOMAXPROCS workers).
//   - Stream results to the temp file in Hilbert-ID order using a small ordered buffer, keeping peak memory proportional to the worker count, not the total tile count.
package pmtiles

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/paulmach/orb"
	"github.com/paulmach/orb/clip"
	"github.com/paulmach/orb/encoding/mvt"
	"github.com/paulmach/orb/geojson"
	"github.com/paulmach/orb/maptile"
	pm "github.com/protomaps/go-pmtiles/pmtiles"
	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
)

const (
	minZoom        = 5 // z5-11 emit cluster aggregates; z9-14 emit individual points + links
	maxZoom        = 14
	clusterMaxZoom = 11 // cluster layer present in every tile from z5 through z11
	pointMinZoom   = 6  // individual licence points start at z9
)

type licenceRec struct {
	id       int64
	lat, lng float64
	props    geojson.Properties // read-only after construction; shared safely across tiles
}

type linkRec struct {
	line  orb.LineString
	props geojson.Properties
}

// tile coordinate (hilbert id)
type tileCoord struct {
	z    uint8
	x, y uint32
	id   uint64
}

// spatial index (in mem)
type tileIndex struct {
	licences []licenceRec
	links    []linkRec
	licIdx   map[uint64][]int32 // Hilbert tileID → indices into licences
	linkIdx  map[uint64][]int32 // Hilbert tileID → indices into links
}

type clusterAccumulator struct {
	count  int
	latSum float64
	lngSum float64
}

// Build queries the database for the given data version and writes a PMTiles archive to outputPath.
func Build(ctx context.Context, db *sql.DB, version, outputPath string, prevRecordCount, prevLinkCount int64, log *slog.Logger) error {
	log.Info("PMTiles build starting", "version", version, "output", outputPath)

	idx, coords, err := loadAndIndex(ctx, db, version, nil, log)
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	if len(coords) == 0 {
		return fmt.Errorf("no tiles found for version %s", version)
	}
	sort.Slice(coords, func(i, j int) bool { return coords[i].id < coords[j].id })
	log.Info("index built",
		"licences", len(idx.licences),
		"links", len(idx.links),
		"tiles", len(coords),
	)

	tmpfile, err := os.CreateTemp("", "wtr-pmtiles-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer os.Remove(tmpfile.Name())
	defer tmpfile.Close()

	entries, tileDataLen, err := writeTilesParallel(ctx, idx, coords, tmpfile, log)
	if err != nil {
		return fmt.Errorf("write tiles: %w", err)
	}
	log.Info("tiles encoded", "entries", len(entries), "bytes", tileDataLen)

	if err := assemble(log, entries, tileDataLen, tmpfile, outputPath, version); err != nil {
		return err
	}

	return writeMetaJSON(db, outputPath, prevRecordCount, prevLinkCount, log)
}

// BuildDiff builds a PMTiles archive containing only licences whose licence_number is in newNums.
func BuildDiff(ctx context.Context, db *sql.DB, version string, newNums map[string]struct{}, outputPath string, log *slog.Logger) error {
	if len(newNums) == 0 {
		return nil
	}
	log.Info("PMTiles diff build starting", "new_licences", len(newNums))

	idx, coords, err := loadAndIndex(ctx, db, version, newNums, log)
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	if len(coords) == 0 {
		log.Info("no diff tiles to generate")
		return nil
	}
	sort.Slice(coords, func(i, j int) bool { return coords[i].id < coords[j].id })

	tmpfile, err := os.CreateTemp("", "wtr-pmtiles-diff-*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer os.Remove(tmpfile.Name())
	defer tmpfile.Close()

	entries, tileDataLen, err := writeTilesParallel(ctx, idx, coords, tmpfile, log)
	if err != nil {
		return fmt.Errorf("write tiles: %w", err)
	}
	log.Info("diff tiles encoded", "entries", len(entries), "bytes", tileDataLen)

	return assemble(log, entries, tileDataLen, tmpfile, outputPath, version)
}

// writeMetaJSON writes a wtr-meta.json alongside the PMTiles archive, including delta fields.
func writeMetaJSON(db *sql.DB, pmtilesPath string, prevRecord, prevLink int64, log *slog.Logger) error {
	recordCount, _ := strconv.ParseInt(wtrdb.GetMeta(db, "record_count"), 10, 64)
	linkCount, _ := strconv.ParseInt(wtrdb.GetMeta(db, "link_count"), 10, 64)
	meta := map[string]any{
		"dataVersion":     wtrdb.GetMeta(db, "data_version"),
		"lastUpdated":     wtrdb.GetMeta(db, "last_updated"),
		"recordCount":     recordCount,
		"linkCount":       linkCount,
		"lastRecordCount": prevRecord,
		"lastLinkCount":   prevLink,
		"recordDelta":     recordCount - prevRecord,
		"linkDelta":       linkCount - prevLink,
		"csvSourceUrl":    "https://static.ofcom.org.uk/static/radiolicensing/html/register/WTR.csv",
	}

	base := strings.TrimSuffix(pmtilesPath, filepath.Ext(pmtilesPath))
	metaPath := base + "-meta.json"

	data, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal meta: %w", err)
	}
	if err := os.WriteFile(metaPath, data, 0o644); err != nil {
		return fmt.Errorf("write meta: %w", err)
	}
	log.Info("meta JSON written", "path", metaPath)
	return nil
}

// loadAndIndex bulk-loads all licence and link records from the DB, builds the per-tile index, and returns the list of non-empty tile coordinates.
// filter, if non-nil, restricts results to only licence numbers present in the map.
func loadAndIndex(ctx context.Context, db *sql.DB, version string, filter map[string]struct{}, log *slog.Logger) (*tileIndex, []tileCoord, error) {
	idx := &tileIndex{
		licIdx:  make(map[uint64][]int32),
		linkIdx: make(map[uint64][]int32),
	}
	seen := make(map[uint64]tileCoord)

	log.Info("loading licences from DB…")
	rows, err := db.QueryContext(ctx, `
		SELECT id, licence_number, sector, class, licensee, frequency, ngr,
		       station_type, product_code, product_description, licence_issue_date,
		       channel_width, height_asl,
		       antenna_azimuth, antenna_erp, antenna_erp_unit, antenna_erp_type,
		       antenna_type, antenna_gain, antenna_direction,
		       status, lat, lng
		FROM licences WHERE data_version = ?`, version)
	if err != nil {
		return nil, nil, fmt.Errorf("query licences: %w", err)
	}
	defer rows.Close()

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
		if filter != nil {
			if _, ok := filter[licNo]; !ok {
				continue
			}
		}

		p := geojson.Properties{"licenceNumber": licNo}
		setStr(p, "sector", sector)
		setStr(p, "class", class)
		setStr(p, "licensee", licensee)
		setStr(p, "frequency", freq)
		setStr(p, "ngr", ngr)
		setStr(p, "stationType", stationType)
		setStr(p, "productCode", productCode)
		setStr(p, "productDescription", productDesc)
		setStr(p, "licenceIssueDate", issueDate)
		setStr(p, "channelWidth", channelWidth)
		setStr(p, "heightAsl", heightAsl)
		setStr(p, "antennaErp", antennaErp)
		setStr(p, "antennaErpUnit", antennaErpUnit)
		setStr(p, "antennaErpType", antennaErpType)
		setStr(p, "antennaType", antennaType)
		setStr(p, "antennaDirection", antennaDirection)
		setStr(p, "status", status)
		setFloat(p, "antennaAzimuth", antennaAzimuth)
		setFloat(p, "antennaGain", antennaGain)
		setFrequencyBuckets(p, freq)

		recIdx := int32(len(idx.licences))
		idx.licences = append(idx.licences, licenceRec{id: id, lat: lat, lng: lng, props: p})

		// Index at all zoom levels: z5-8 only appear in the cluster layer;
		// z9-14 appear in both the cluster layer (z9-11) and individual points layer.
		for z := uint8(minZoom); z <= maxZoom; z++ {
			x, y := latLngToTileXY(lat, lng, z)
			tid := pm.ZxyToID(z, x, y)
			idx.licIdx[tid] = append(idx.licIdx[tid], recIdx)
			if _, ok := seen[tid]; !ok {
				seen[tid] = tileCoord{z: z, x: x, y: y, id: tid}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}

	// links section
	log.Info("loading links from DB…")
	lrows, err := db.QueryContext(ctx, `
		SELECT licence_number, sector, class, licensee, frequency, ngr,
		       station_type, product_code, product_description, licence_issue_date,
		       channel_width, height_asl,
		       antenna_azimuth, antenna_erp, antenna_erp_unit, antenna_erp_type,
		       antenna_type, antenna_gain, antenna_direction,
		       status, lat_a, lng_a, lat_b, lng_b
		FROM links WHERE data_version = ?`, version)
	if err != nil {
		return nil, nil, fmt.Errorf("query links: %w", err)
	}
	defer lrows.Close()

	for lrows.Next() {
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
		if err := lrows.Scan(
			&licNo, &sector, &class, &licensee, &freq, &ngr,
			&stationType, &productCode, &productDesc, &issueDate,
			&channelWidth, &heightAsl,
			&antennaAzimuth, &antennaErp, &antennaErpUnit, &antennaErpType,
			&antennaType, &antennaGain, &antennaDirection,
			&status, &latA, &lngA, &latB, &lngB,
		); err != nil {
			continue
		}
		if filter != nil {
			if _, ok := filter[licNo]; !ok {
				continue
			}
		}

		p := geojson.Properties{"licenceNumber": licNo}
		setStr(p, "sector", sector)
		setStr(p, "class", class)
		setStr(p, "licensee", licensee)
		setStr(p, "frequency", freq)
		setStr(p, "ngr", ngr)
		setStr(p, "stationType", stationType)
		setStr(p, "productCode", productCode)
		setStr(p, "productDescription", productDesc)
		setStr(p, "licenceIssueDate", issueDate)
		setStr(p, "channelWidth", channelWidth)
		setStr(p, "heightAsl", heightAsl)
		setStr(p, "antennaErp", antennaErp)
		setStr(p, "antennaErpUnit", antennaErpUnit)
		setStr(p, "antennaErpType", antennaErpType)
		setStr(p, "antennaType", antennaType)
		setStr(p, "antennaDirection", antennaDirection)
		setStr(p, "status", status)
		setFloat(p, "antennaAzimuth", antennaAzimuth)
		setFloat(p, "antennaGain", antennaGain)
		setFrequencyBuckets(p, freq)

		distMetres := haversineDistance(latA, lngA, latB, lngB)
		setFloat(p, "distMetres", sql.NullFloat64{Float64: distMetres})
		setFloat(p, "distKm", sql.NullFloat64{Float64: math.Round((distMetres/1000.0)*100) / 100})
		p["latA"] = latA
		p["lngA"] = lngA
		p["latB"] = latB
		p["lngB"] = lngB

		recIdx := int32(len(idx.links))

		segmented := segmentLine(latA, lngA, latB, lngB)
		idx.links = append(idx.links, linkRec{line: segmented, props: p})

		// Index links only at z9+; links don't render below pointMinZoom.
		minLat := math.Min(latA, latB)
		maxLat := math.Max(latA, latB)
		minLng := math.Min(lngA, lngB)
		maxLng := math.Max(lngA, lngB)
		for z := uint8(pointMinZoom); z <= maxZoom; z++ {
			xMin, yMin := latLngToTileXY(maxLat, minLng, z)
			xMax, yMax := latLngToTileXY(minLat, maxLng, z)
			for x := xMin; x <= xMax; x++ {
				for y := yMin; y <= yMax; y++ {
					tid := pm.ZxyToID(z, x, y)
					idx.linkIdx[tid] = append(idx.linkIdx[tid], recIdx)
					if _, ok := seen[tid]; !ok {
						seen[tid] = tileCoord{z: z, x: x, y: y, id: tid}
					}
				}
			}
		}
	}
	if err := lrows.Err(); err != nil {
		return nil, nil, err
	}

	coords := make([]tileCoord, 0, len(seen))
	for _, c := range seen {
		coords = append(coords, c)
	}
	return idx, coords, nil
}

// writeTilesParallel encodes tiles concurrently using a worker pool, streaming results to tmpfile in Hilbert order. Peak memory is O(workers × avg tile size).
func writeTilesParallel(
	ctx context.Context,
	idx *tileIndex,
	coords []tileCoord,
	tmpfile *os.File,
	log *slog.Logger,
) (entries []pm.EntryV3, tileDataLen uint64, err error) {
	numWorkers := runtime.GOMAXPROCS(0)

	type result struct {
		pos  int
		data []byte
	}

	resultCh := make(chan result, numWorkers*4)

	// Launch worker pool
	var wg sync.WaitGroup
	sem := make(chan struct{}, numWorkers)
	go func() {
		for i, tc := range coords {
			if ctx.Err() != nil {
				break
			}
			sem <- struct{}{}
			wg.Add(1)
			go func(pos int, tc tileCoord) {
				defer wg.Done()
				defer func() { <-sem }()
				resultCh <- result{pos, idx.encodeTile(tc)}
			}(i, tc)
		}
		wg.Wait()
		close(resultCh)
	}()

	// Consume results in Hilbert order using a small ordered buffer.
	// pending[i] is non-nil once tile i has been encoded; it's cleared after writing.
	pending := make([][]byte, len(coords))
	nextWrite := 0
	done := 0

	for r := range resultCh {
		pending[r.pos] = r.data
		if r.data == nil {
			pending[r.pos] = []byte{} // sentinel: encoded but empty
		}

		// Flush any consecutive ready results
		for nextWrite < len(coords) && pending[nextWrite] != nil {
			data := pending[nextWrite]
			pending[nextWrite] = nil
			currentTileIdx := nextWrite
			nextWrite++

			if len(data) == 0 {
				continue
			}
			if _, werr := tmpfile.Write(data); werr != nil {
				return nil, 0, fmt.Errorf("write tile data: %w", werr)
			}
			entries = append(entries, pm.EntryV3{
				TileID:    coords[currentTileIdx].id,
				Offset:    tileDataLen,
				Length:    uint32(len(data)),
				RunLength: 1,
			})
			tileDataLen += uint64(len(data))
		}

		done++
		if done%10000 == 0 {
			log.Info("PMTiles encoding progress", "done", done, "total", len(coords))
		}
	}

	if ctx.Err() != nil {
		return nil, 0, ctx.Err()
	}
	return entries, tileDataLen, nil
}

// encodeTile builds an MVT tile from the in-memory index and returns gzip-compressed bytes.
// Returns nil for empty tiles. Safe to call concurrently.
func (idx *tileIndex) encodeTile(tc tileCoord) []byte {
	licIdxs := idx.licIdx[tc.id]
	linkIdxs := idx.linkIdx[tc.id]

	if len(licIdxs) == 0 && len(linkIdxs) == 0 {
		return nil
	}

	tile := maptile.New(tc.x, tc.y, maptile.Zoom(tc.z))
	layers := make(mvt.Layers, 0, 3)

	// Cluster layer: z5 through z11
	if tc.z <= clusterMaxZoom && len(licIdxs) > 0 {
		if layer := idx.encodeClusterLayer(tc, licIdxs); layer != nil {
			layers = append(layers, layer)
		}
	}

	// Individual points: z9 and above only (clusters dominate below z12)
	if tc.z >= pointMinZoom && len(licIdxs) > 0 {
		fc := geojson.NewFeatureCollection()
		for _, i := range licIdxs {
			rec := &idx.licences[i]
			f := geojson.NewFeature(orb.Point{rec.lng, rec.lat})
			f.ID = rec.id
			f.Properties = rec.props // read-only; safe to share across goroutines
			fc.Append(f)
		}
		l := mvt.NewLayer("licences", fc)
		l.Version = 2
		l.ProjectToTile(tile)
		layers = append(layers, l)
	}

	if len(linkIdxs) > 0 {
		fc := geojson.NewFeatureCollection()
		for _, i := range linkIdxs {
			rec := &idx.links[i]
			lineCopy := make(orb.LineString, len(rec.line))
			copy(lineCopy, rec.line)

			f := geojson.NewFeature(lineCopy)
			f.Properties = rec.props
			fc.Append(f)
		}
		l := mvt.NewLayer("links", fc)
		l.Version = 2
		l.ProjectToTile(tile)
		// Clip projected line coordinates to the tile extent
		// (plus a small buffer so endpoints at shared tile boundaries land at the same integer coordinate in both adjacent tiles, eliminating the pixel-gap that integer rounding causes).
		const tileExtent = 4096
		const tileBuffer = 8192
		clipBound := orb.Bound{
			Min: orb.Point{-tileBuffer, -tileBuffer},
			Max: orb.Point{tileExtent + tileBuffer, tileExtent + tileBuffer},
		}
		clipped := make([]*geojson.Feature, 0, len(l.Features))
		for _, f := range l.Features {
			if ls, ok := f.Geometry.(orb.LineString); ok {
				segs := clip.LineString(clipBound, ls)
				for _, seg := range segs {
					cf := geojson.NewFeature(seg)
					cf.Properties = f.Properties
					clipped = append(clipped, cf)
				}
			}
		}
		l.Features = clipped
		layers = append(layers, l)
	}

	data, err := marshalGzip(layers)
	if err != nil {
		return nil
	}
	return data
}

func (idx *tileIndex) encodeClusterLayer(tc tileCoord, licIdxs []int32) *mvt.Layer {
	clusters := make(map[[2]int]*clusterAccumulator)
	cells := 8
	for _, i := range licIdxs {
		rec := &idx.licences[i]
		px, py := pointTileFraction(rec.lat, rec.lng, tc.z)
		cellX := int(math.Floor((px - float64(tc.x)) * float64(cells)))
		cellY := int(math.Floor((py - float64(tc.y)) * float64(cells)))
		if cellX < 0 || cellX >= cells || cellY < 0 || cellY >= cells {
			continue
		}
		key := [2]int{cellX, cellY}
		c := clusters[key]
		if c == nil {
			c = &clusterAccumulator{}
			clusters[key] = c
		}
		c.count++
		c.latSum += rec.lat
		c.lngSum += rec.lng
	}
	if len(clusters) == 0 {
		return nil
	}

	fc := geojson.NewFeatureCollection()
	for _, c := range clusters {
		if c.count < 2 {
			continue
		}
		lat := c.latSum / float64(c.count)
		lng := c.lngSum / float64(c.count)
		f := geojson.NewFeature(orb.Point{lng, lat})
		f.Properties = geojson.Properties{"point_count": c.count}
		fc.Append(f)
	}
	if len(fc.Features) == 0 {
		return nil
	}

	l := mvt.NewLayer("licence_clusters", fc)
	l.Version = 2
	l.ProjectToTile(maptile.New(tc.x, tc.y, maptile.Zoom(tc.z)))
	return l
}

// assemble writes the final PMTiles v3 archive from the accumulated tile entries and data.
func assemble(
	log *slog.Logger,
	entries []pm.EntryV3,
	tileDataLen uint64,
	tmpfile *os.File,
	outputPath, version string,
) error {
	const targetRootLen = 16384 - pm.HeaderV3LenBytes
	rootBytes, leavesBytes, numLeaves := pm.BuildDirectories(entries, targetRootLen, pm.Gzip)
	log.Info("PMTiles directories built",
		"root_bytes", len(rootBytes),
		"leaf_dirs", numLeaves,
		"leaf_bytes", len(leavesBytes),
	)

	metadata := map[string]interface{}{
		"name":        "WTR Licences",
		"description": "Ofcom Wireless Telegraphy Register licences and P2P links",
		"version":     version,
		"attribution": "© Ofcom",
		"type":        "overlay",
		"format":      "pbf",
		"minzoom":     minZoom,
		"maxzoom":     maxZoom,
		"vector_layers": []map[string]interface{}{
			{"id": "licences", "description": "WTR licence points", "minzoom": pointMinZoom, "maxzoom": maxZoom},
			{"id": "licence_clusters", "description": "Clustered WTR licence points", "minzoom": minZoom, "maxzoom": clusterMaxZoom},
			{"id": "links", "description": "P2P fixed link lines", "minzoom": pointMinZoom, "maxzoom": maxZoom},
		},
	}

	metadataBytes, err := pm.SerializeMetadata(metadata, pm.Gzip)
	if err != nil {
		return fmt.Errorf("serialize metadata: %w", err)
	}

	const (
		minLonE7 = int32(-80_000_000)
		maxLonE7 = int32(20_000_000)
		minLatE7 = int32(495_000_000)
		maxLatE7 = int32(610_000_000)
	)

	header := pm.HeaderV3{
		SpecVersion:         3,
		TileType:            pm.Mvt,
		TileCompression:     pm.Gzip,
		InternalCompression: pm.Gzip,
		Clustered:           true,
		MinZoom:             uint8(minZoom),
		MaxZoom:             uint8(maxZoom),
		MinLonE7:            minLonE7,
		MinLatE7:            minLatE7,
		MaxLonE7:            maxLonE7,
		MaxLatE7:            maxLatE7,
		CenterZoom:          11,
		CenterLonE7:         int32(-20_000_000),
		CenterLatE7:         int32(540_000_000),
		AddressedTilesCount: uint64(len(entries)),
		TileEntriesCount:    uint64(len(entries)),
		TileContentsCount:   uint64(len(entries)),
		RootOffset:          uint64(pm.HeaderV3LenBytes),
		RootLength:          uint64(len(rootBytes)),
	}
	header.MetadataOffset = header.RootOffset + header.RootLength
	header.MetadataLength = uint64(len(metadataBytes))
	header.LeafDirectoryOffset = header.MetadataOffset + header.MetadataLength
	header.LeafDirectoryLength = uint64(len(leavesBytes))
	header.TileDataOffset = header.LeafDirectoryOffset + header.LeafDirectoryLength
	header.TileDataLength = tileDataLen

	headerBytes := pm.SerializeHeader(header)

	outfile, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("create output file: %w", err)
	}
	defer outfile.Close()

	for _, chunk := range [][]byte{headerBytes, rootBytes, metadataBytes, leavesBytes} {
		if _, err := outfile.Write(chunk); err != nil {
			return fmt.Errorf("write archive: %w", err)
		}
	}
	if _, err := tmpfile.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek temp file: %w", err)
	}
	if _, err := io.Copy(outfile, tmpfile); err != nil {
		return fmt.Errorf("copy tile data: %w", err)
	}

	stat, _ := outfile.Stat()
	log.Info("PMTiles archive written",
		"path", outputPath,
		"size_mb", stat.Size()/(1024*1024),
	)
	return nil
}

// marshalGzip encodes the MVT layers and gzip-compresses the result.
func marshalGzip(layers mvt.Layers) ([]byte, error) {
	raw, err := mvt.Marshal(layers)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	gz, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if _, err := gz.Write(raw); err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Geo helpers
func latLngToTileXY(lat, lng float64, z uint8) (uint32, uint32) {
	xFloat, yFloat := pointTileFraction(lat, lng, z)
	x := uint32(math.Floor(xFloat))
	y := uint32(math.Floor(yFloat))
	return x, y
}

func pointTileFraction(lat, lng float64, z uint8) (float64, float64) {
	n := math.Pow(2, float64(z))
	x := (lng + 180.0) / 360.0 * n
	rad := lat * math.Pi / 180.0
	y := (1 - math.Log(math.Tan(rad)+1/math.Cos(rad))/math.Pi) / 2 * n
	return x, y
}

// Property helpers
// The orb MVT encoder has no nil case and returns an error for nil property values.
// Only set keys that have actual content; missing fields are absent from the tile.

func setStr(p geojson.Properties, key string, n sql.NullString) {
	if n.Valid && n.String != "" {
		p[key] = n.String
	}
}

func setFloat(p geojson.Properties, key string, n sql.NullFloat64) {
	if n.Valid {
		p[key] = n.Float64
	}
}

func setFrequencyBuckets(p geojson.Properties, n sql.NullString) {
	if !n.Valid || n.String == "" {
		return
	}
	frequency, err := strconv.ParseFloat(n.String, 64)
	if err != nil || frequency <= 0 {
		return
	}
	p["frequencyHz"] = frequency
	p["frequencyGhzFloor"] = int(math.Floor(frequency / 1e9))
}

func segmentLine(latA, lngA, latB, lngB float64) orb.LineString {
	const maxStepDegrees = 0.02 // Roughly 2 kilometers.

	distLat := latB - latA
	distLng := lngB - lngA
	dist := math.Hypot(distLat, distLng)

	// If the line is short, just return the two points
	if dist <= maxStepDegrees {
		return orb.LineString{{lngA, latA}, {lngB, latB}}
	}

	numSteps := int(math.Ceil(dist / maxStepDegrees))
	line := make(orb.LineString, numSteps+1)

	for i := 0; i <= numSteps; i++ {
		fraction := float64(i) / float64(numSteps)
		lat := latA + fraction*distLat
		lng := lngA + fraction*distLng
		line[i] = orb.Point{lng, lat}
	}
	return line
}

// haversineDistance calculates the great-circle distance between two points in meters.
func haversineDistance(lat1, lng1, lat2, lng2 float64) float64 {
	const earthRadiusMeters = 6371000.0

	phi1 := lat1 * math.Pi / 180.0
	phi2 := lat2 * math.Pi / 180.0
	deltaPhi := (lat2 - lat1) * math.Pi / 180.0
	deltaLambda := (lng2 - lng1) * math.Pi / 180.0

	a := math.Sin(deltaPhi/2)*math.Sin(deltaPhi/2) +
		math.Cos(phi1)*math.Cos(phi2)*math.Sin(deltaLambda/2)*math.Sin(deltaLambda/2)
	c := 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))

	return earthRadiusMeters * c
}
