// Package tile contains the XYZ tile coordinate math and GeoJSON types.
package tile

import "math"

// BBox is a geographic bounding box.
type BBox struct {
	MinLat, MaxLat float64 // south, north
	MinLng, MaxLng float64 // west, east
}

// TileToBBox converts an XYZ Web Mercator tile to its geographic bounding box.
// Follows the standard OSM / EPSG:3857 convention:
//
//	x: left=0, increasing eastward
//	y: top=0, increasing southward (opposite to cartographic north-up)
//	z: zoom level 0–22
func TileToBBox(z, x, y int) BBox {
	n := math.Pow(2, float64(z))

	west := float64(x)/n*360.0 - 180.0
	east := float64(x+1)/n*360.0 - 180.0

	// y=0 is the northernmost tile; y increases toward the south.
	north := math.Atan(math.Sinh(math.Pi*(1-2*float64(y)/n))) * 180.0 / math.Pi
	south := math.Atan(math.Sinh(math.Pi*(1-2*float64(y+1)/n))) * 180.0 / math.Pi

	return BBox{MinLat: south, MaxLat: north, MinLng: west, MaxLng: east}
}
