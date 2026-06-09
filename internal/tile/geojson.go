package tile

// All GeoJSON types use standard encoding/json tags.
// Coordinates follow GeoJSON order: [longitude, latitude].

type PointCollection struct {
	Type     string         `json:"type"` // "FeatureCollection"
	Features []PointFeature `json:"features"`
	Meta     Meta           `json:"meta"`
}

type PointFeature struct {
	Type       string        `json:"type"` // "Feature"
	Id         int64         `json:"id"`
	Geometry   PointGeometry `json:"geometry"`
	Properties LicenceProps  `json:"properties"`
}

type PointGeometry struct {
	Type        string     `json:"type"`        // "Point"
	Coordinates [2]float64 `json:"coordinates"` // [lng, lat]
}

type LicenceProps struct {
	LicenceNumber    string   `json:"licenceNumber"`
	Sector           *string  `json:"sector"`
	Class            *string  `json:"class"`
	Licensee         *string  `json:"licensee"`
	Frequency        *string  `json:"frequency"`
	Ngr              *string  `json:"ngr"`
	StationType      *string  `json:"stationType"`
	ProductCode      *string  `json:"productCode"`
	ProductDesc      *string  `json:"productDescription"`
	LicenceIssueDate *string  `json:"licenceIssueDate"`
	ChannelWidth     *string  `json:"channelWidth"`
	HeightAsl        *string  `json:"heightAsl"`
	AntennaAzimuth   *float64 `json:"antennaAzimuth"`
	AntennaErp       *string  `json:"antennaErp"`
	AntennaErpUnit   *string  `json:"antennaErpUnit"`
	AntennaErpType   *string  `json:"antennaErpType"`
	AntennaType      *string  `json:"antennaType"`
	AntennaGain      *float64 `json:"antennaGain"`
	AntennaDirection *string  `json:"antennaDirection"`
	Status           *string  `json:"status"`
}

// P2P links

type LinkCollection struct {
	Type     string        `json:"type"` // "FeatureCollection"
	Features []LinkFeature `json:"features"`
	Meta     Meta          `json:"meta"`
}

type LinkFeature struct {
	Type       string       `json:"type"` // "Feature"
	Geometry   LineGeometry `json:"geometry"`
	Properties LinkProps    `json:"properties"`
}

type LineGeometry struct {
	Type        string        `json:"type"`        // "LineString"
	Coordinates [2][2]float64 `json:"coordinates"` // [[lngA, latA], [lngB, latB]]
}

type LinkProps struct {
	LicenceNumber    string   `json:"licenceNumber"`
	Sector           *string  `json:"sector"`
	Class            *string  `json:"class"`
	Licensee         *string  `json:"licensee"`
	Frequency        *string  `json:"frequency"`
	Ngr              *string  `json:"ngr"`
	StationType      *string  `json:"stationType"`
	ProductCode      *string  `json:"productCode"`
	ProductDesc      *string  `json:"productDescription"`
	LicenceIssueDate *string  `json:"licenceIssueDate"`
	ChannelWidth     *string  `json:"channelWidth"`
	HeightAsl        *string  `json:"heightAsl"`
	AntennaAzimuth   *float64 `json:"antennaAzimuth"`
	AntennaErp       *string  `json:"antennaErp"`
	AntennaErpUnit   *string  `json:"antennaErpUnit"`
	AntennaErpType   *string  `json:"antennaErpType"`
	AntennaType      *string  `json:"antennaType"`
	AntennaGain      *float64 `json:"antennaGain"`
	AntennaDirection *string  `json:"antennaDirection"`
	Status           *string  `json:"status"`
	LatA             float64  `json:"latA"`
	LngA             float64  `json:"lngA"`
	LatB             float64  `json:"latB"`
	LngB             float64  `json:"lngB"`
}

// Shared tile metadata

type Meta struct {
	TileZ       int    `json:"tileZ"`
	TileX       int    `json:"tileX"`
	TileY       int    `json:"tileY"`
	Count       int    `json:"count"`
	DataVersion string `json:"dataVersion"`
}
