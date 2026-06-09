package ingest

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"

	wtrdb "github.com/zatcham/wtr-tile-api/internal/db"
)

// buildLinks identifies P2P fixed links and writes them to the links table.
//
// Detection algorithm:
//  1. For all fixed-link licences, collect distinct (rounded) sites per licence number.
//     Rounding to 4 dp (~11 m) merges co-located T and R rows — both the transmitter and receiver at one mast share the same coordinates.
//  2. Licences with EXACTLY TWO distinct sites are point-to-point links.
//  3. All others (single-site, or 3+ sites = repeater chains / hub networks) are skipped.
//
// The links R-tree is populated in the same transaction so tile queries are immediately usable once the function returns.
func buildLinks(ctx context.Context, db *sql.DB, version string, log *slog.Logger) error {
	log.Info("building P2P links", "version", version)

	// collect distinct sites per fixed-link licence

	rows, err := db.QueryContext(ctx, `
		SELECT
		    licence_number,
		    ROUND(lat, 4)            AS rlat,
		    ROUND(lng, 4)            AS rlng,
		    MAX(licensee)            AS licensee,
		    MAX(sector)              AS sector,
		    MAX(class)               AS class,
		    MAX(frequency)           AS frequency,
		    MAX(ngr)                 AS ngr,
		    MAX(station_type)        AS station_type,
		    MAX(product_code)        AS product_code,
		    MAX(product_description) AS product,
		    MAX(licence_issue_date)  AS licence_issue_date,
		    MAX(channel_width)       AS channel_width,
		    MAX(height_asl)          AS height_asl,
		    MAX(antenna_azimuth)     AS antenna_azimuth,
		    MAX(antenna_erp)         AS antenna_erp,
		    MAX(antenna_erp_unit)    AS antenna_erp_unit,
		    MAX(antenna_erp_type)    AS antenna_erp_type,
		    MAX(antenna_type)        AS antenna_type,
		    MAX(antenna_gain)        AS antenna_gain,
		    MAX(antenna_direction)   AS antenna_direction,
		    MAX(status)              AS status
		FROM licences
		WHERE data_version = ?
		  AND (
		         LOWER(sector)              LIKE '%fixed%'
		      OR LOWER(product_description) LIKE '%fixed link%'
		      OR LOWER(product_description) LIKE '%point to point%'
		      OR LOWER(product_description) LIKE '%point-to-point%'
		      )
		GROUP BY licence_number, ROUND(lat, 4), ROUND(lng, 4)
		ORDER BY licence_number`,
		version)
	if err != nil {
		return fmt.Errorf("query sites: %w", err)
	}
	defer rows.Close()

	type site struct {
		lat, lng float64

		licensee, sector, class, frequency, ngr, stationType  string
		productCode, product, issueDate, channelWidth         string
		heightAsl, antennaErp, antennaErpUnit, antennaErpType string
		antennaType, antennaDirection, status                 string
		antennaAzimuth, antennaGain                           sql.NullFloat64
	}
	sitesByLicence := make(map[string][]site, 50_000)

	for rows.Next() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var (
			licNo                                                   string
			lat, lng                                                float64
			licensee, sec, class, freq, ngr, stationType            sql.NullString
			productCode, prod, issueDate, channelWidth, heightAsl   sql.NullString
			antennaErp, antennaErpUnit, antennaErpType, antennaType sql.NullString
			antennaDirection, status                                sql.NullString
			antennaAzimuth, antennaGain                             sql.NullFloat64
		)
		if err := rows.Scan(
			&licNo, &lat, &lng, &licensee, &sec, &class, &freq, &ngr,
			&stationType, &productCode, &prod, &issueDate, &channelWidth, &heightAsl,
			&antennaAzimuth, &antennaErp, &antennaErpUnit, &antennaErpType,
			&antennaType, &antennaGain, &antennaDirection, &status,
		); err != nil {
			continue
		}
		sitesByLicence[licNo] = append(sitesByLicence[licNo], site{
			lat: lat, lng: lng,
			licensee:         licensee.String,
			sector:           sec.String,
			class:            class.String,
			frequency:        freq.String,
			ngr:              ngr.String,
			stationType:      stationType.String,
			productCode:      productCode.String,
			product:          prod.String,
			issueDate:        issueDate.String,
			channelWidth:     channelWidth.String,
			heightAsl:        heightAsl.String,
			antennaAzimuth:   antennaAzimuth,
			antennaErp:       antennaErp.String,
			antennaErpUnit:   antennaErpUnit.String,
			antennaErpType:   antennaErpType.String,
			antennaType:      antennaType.String,
			antennaGain:      antennaGain,
			antennaDirection: antennaDirection.String,
			status:           status.String,
		})
	}
	if err := rows.Err(); err != nil {
		return err
	}

	// insert links for licences with exactly two distinct sites
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			tx.Rollback() //nolint:errcheck
		}
	}()

	// Clear stale data
	if _, err = tx.ExecContext(ctx, "DELETE FROM links WHERE data_version != ?", version); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx,
		"DELETE FROM links_rtree WHERE id NOT IN (SELECT id FROM links)"); err != nil {
		return err
	}

	ins, err := tx.PrepareContext(ctx, `
		INSERT INTO links
		    (licence_number, licensee, sector, class, frequency, ngr,
		     station_type, product_code, product_description, licence_issue_date,
		     channel_width, height_asl, antenna_azimuth, antenna_erp,
		     antenna_erp_unit, antenna_erp_type, antenna_type, antenna_gain,
		     antenna_direction, status,
		     lat_a, lng_a, lat_b, lng_b, data_version)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer ins.Close()

	var count int64
	for licNo, sites := range sitesByLicence {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if len(sites) != 2 {
			continue // single-site or multi-hop — not a simple P2P link; todo
		}

		a, b := sites[0], sites[1]
		res, err := ins.ExecContext(ctx,
			licNo,
			nullable(a.licensee), nullable(a.sector), nullable(a.class),
			nullable(a.frequency), nullable(a.ngr), nullable(a.stationType),
			nullable(a.productCode), nullable(a.product), nullable(a.issueDate),
			nullable(a.channelWidth), nullable(a.heightAsl), nullableSQLFloat(a.antennaAzimuth),
			nullable(a.antennaErp), nullable(a.antennaErpUnit), nullable(a.antennaErpType),
			nullable(a.antennaType), nullableSQLFloat(a.antennaGain), nullable(a.antennaDirection),
			nullable(a.status),
			a.lat, a.lng, b.lat, b.lng,
			version)
		if err != nil {
			return fmt.Errorf("insert link: %w", err)
		}
		id, _ := res.LastInsertId()

		// R-tree bbox covers both endpoints; catches tiles where the link crosses through but neither endpoint is inside.
		if _, err = tx.ExecContext(ctx,
			"INSERT INTO links_rtree(id, min_lat, max_lat, min_lng, max_lng) VALUES(?,?,?,?,?)",
			id,
			math.Min(a.lat, b.lat), math.Max(a.lat, b.lat),
			math.Min(a.lng, b.lng), math.Max(a.lng, b.lng),
		); err != nil {
			return fmt.Errorf("insert links_rtree: %w", err)
		}
		count++
	}

	if err = wtrdb.SetMeta(db, tx, "link_count", strconv.FormatInt(count, 10)); err != nil {
		return err
	}

	if err = tx.Commit(); err != nil {
		return err
	}

	log.Info("P2P link detection complete", "links", count,
		"skipped", int64(len(sitesByLicence))-count)
	return nil
}

// isFixedLink is kept for clarity even though the SQL filter does the same job.
// Used if we ever want to do the filtering in Go instead.
func isFixedLink(sector, product string) bool { //nolint:unused
	s := strings.ToLower(sector + " " + product)
	return strings.Contains(s, "fixed") ||
		strings.Contains(s, "point to point") ||
		strings.Contains(s, "point-to-point")
}

func nullableSQLFloat(n sql.NullFloat64) any {
	if !n.Valid {
		return nil
	}
	return n.Float64
}
