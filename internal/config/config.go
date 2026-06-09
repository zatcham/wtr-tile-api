package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	DBPath             string
	ListenAddr         string
	RefreshInterval    time.Duration
	AdminKey           string
	MaxFeaturesPerTile int
	PMTilesPath        string
}

func Load() Config {
	return Config{
		DBPath:             env("WTR_DB_PATH", "wtr.db"),
		ListenAddr:         env("WTR_LISTEN_ADDR", ":8080"),
		RefreshInterval:    envDays("WTR_REFRESH_DAYS", 7),
		AdminKey:           env("WTR_ADMIN_KEY", ""),
		MaxFeaturesPerTile: envInt("WTR_MAX_FEATURES", 2000),
		PMTilesPath:        env("WTR_PMTILES_PATH", "wtr.pmtiles"),
	}
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDays(key string, def int) time.Duration {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * 24 * time.Hour
		}
	}
	return time.Duration(def) * 24 * time.Hour
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
