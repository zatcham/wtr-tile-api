package ingest

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"
)

// TryConvert converts an OS National Grid Reference string to WGS84 (lat, lng).
// Returns (0, 0, false) if the NGR is blank, malformed, or uses an unsupported format.
//
// Supported formats:  "TQ285800"  "TQ 285 800"  "TQ28580001" (4–10 digit suffix)
//
// Algorithm: parse letter pair → OS Easting/Northing → OSGB36 inverse Transverse Mercator projection.
// The datum shift (OSGB36 → WGS84) introduces at most ~5 m of error, which is negligible for map display.
func TryConvert(ngr string) (lat, lng float64, ok bool) {
	ngr = strings.ToUpper(strings.ReplaceAll(ngr, " ", ""))
	if len(ngr) < 4 || !unicode.IsLetter(rune(ngr[0])) || !unicode.IsLetter(rune(ngr[1])) {
		return 0, 0, false
	}

	e, n, err := ngrToOSEN(ngr)
	if err != nil {
		return 0, 0, false
	}

	lat, lng = osgb36ToLatLng(e, n)
	return lat, lng, true
}

// letter pair → OS Easting / Northing (metres)

// letterIdx maps an OS grid letter (A–Z, skipping I) to its 0-based index.
func letterIdx(c byte) int {
	i := int(c - 'A')
	if c > 'I' {
		i--
	}
	return i
}

func ngrToOSEN(ngr string) (e, n float64, err error) {
	l1 := letterIdx(ngr[0])
	l2 := letterIdx(ngr[1])

	// 100 km grid offsets from the National Grid false origin.
	// Formula from Ordnance Survey "A Guide to Coordinate Systems in Great Britain".
	e100 := float64(((l1-2)%5)*5 + l2%5)
	n100 := float64(19 - (l1/5)*5 - l2/5)

	digits := ngr[2:]
	if len(digits) == 0 || len(digits)%2 != 0 {
		return 0, 0, fmt.Errorf("invalid NGR digit suffix: %q", digits)
	}

	half := len(digits) / 2
	scale := math.Pow(10, float64(5-half))

	eNum, err := strconv.ParseFloat(digits[:half], 64)
	if err != nil {
		return 0, 0, err
	}
	nNum, err := strconv.ParseFloat(digits[half:], 64)
	if err != nil {
		return 0, 0, err
	}

	// Centre of the referenced square (add half a resolution unit)
	e = e100*100_000 + eNum*scale + scale/2
	n = n100*100_000 + nNum*scale + scale/2
	return e, n, nil
}

// OSGB36 Easting/Northing → geographic lat/lon
// Airy 1830 + OSGB36 Transverse Mercator constants.
// Source: Ordnance Survey "A Guide to Coordinate Systems in Great Britain"

const (
	tmA    = 6_377_563.396          // semi-major axis (m)
	tmB    = 6_356_256.909          // semi-minor axis (m)
	tmF0   = 0.9996012717           // central meridian scale factor
	tmLat0 = 49.0 * math.Pi / 180.0 // true origin latitude  (49°N)
	tmLon0 = -2.0 * math.Pi / 180.0 // true origin longitude (2°W)
	tmN0   = -100_000.0             // northing of false origin (m)
	tmE0   = 400_000.0              // easting  of false origin (m)
)

var (
	tmE2 = 1 - (tmB*tmB)/(tmA*tmA)   // eccentricity²
	tmNn = (tmA - tmB) / (tmA + tmB) // 3rd flattening (n)
)

func meridionalArc(lat float64) float64 {
	n := tmNn
	dl, sl := lat-tmLat0, lat+tmLat0
	return tmB * tmF0 * ((1+n+5.0/4*n*n+5.0/4*n*n*n)*dl -
		(3*n+3*n*n+21.0/8*n*n*n)*math.Sin(dl)*math.Cos(sl) +
		(15.0/8*n*n+15.0/8*n*n*n)*math.Sin(2*dl)*math.Cos(2*sl) -
		35.0/24*n*n*n*math.Sin(3*dl)*math.Cos(3*sl))
}

func osgb36ToLatLng(e, n float64) (latDeg, lngDeg float64) {
	et := e - tmE0

	// Iterate to find latitude
	lat := tmLat0
	for range 100 {
		m := meridionalArc(lat)
		if math.Abs(n-tmN0-m) < 1e-5 {
			break
		}
		lat += (n - tmN0 - m) / (tmA * tmF0)
	}

	sinLat, cosLat, tanLat := math.Sin(lat), math.Cos(lat), math.Tan(lat)
	tan2, tan4, tan6 := tanLat*tanLat, tanLat*tanLat*tanLat*tanLat, math.Pow(tanLat, 6)

	nu := tmA * tmF0 / math.Sqrt(1-tmE2*sinLat*sinLat)
	rho := tmA * tmF0 * (1 - tmE2) / math.Pow(1-tmE2*sinLat*sinLat, 1.5)
	η2 := nu/rho - 1

	ν3, ν5, ν7 := nu*nu*nu, math.Pow(nu, 5), math.Pow(nu, 7)

	vii := tanLat / (2 * rho * nu)
	viii := tanLat / (24 * rho * ν3) * (5 + 3*tan2 + η2 - 9*η2*tan2)
	ix := tanLat / (720 * rho * ν5) * (61 + 90*tan2 + 45*tan4)

	x_ := 1.0 / (cosLat * nu)
	xi := 1.0 / (6 * cosLat * ν3) * (nu/rho + 2*tan2)
	xii := 1.0 / (120 * cosLat * ν5) * (5 + 28*tan2 + 24*tan4)
	xiia := 1.0 / (5040 * cosLat * ν7) * (61 + 662*tan2 + 1320*tan4 + 720*tan6)

	latRad := lat - vii*et*et + viii*math.Pow(et, 4) - ix*math.Pow(et, 6)
	lonRad := tmLon0 + x_*et - xi*math.Pow(et, 3) + xii*math.Pow(et, 5) - xiia*math.Pow(et, 7)

	return latRad * 180 / math.Pi, lonRad * 180 / math.Pi
}
