package api

import "sync"

// responseCache is an in-memory store of pre-marshaled tile JSON, keyed by
// tile path. Entries are version-tagged so stale data from a previous ingest
// is naturally skipped on the next read and overwritten on the next write.
//
// The cache is unbounded but flushes itself when it grows past maxEntries to
// prevent indefinite memory growth on long-running servers.
const maxCacheEntries = 3000

type responseCache struct {
	mu    sync.RWMutex
	store map[string]cacheEntry
}

type cacheEntry struct {
	version string
	body    []byte
}

func (c *responseCache) get(key, version string) ([]byte, bool) {
	c.mu.RLock()
	e, ok := c.store[key]
	c.mu.RUnlock()
	if !ok || e.version != version {
		return nil, false
	}
	return e.body, true
}

func (c *responseCache) set(key, version string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store == nil {
		c.store = make(map[string]cacheEntry, 256)
	}
	if len(c.store) >= maxCacheEntries {
		c.store = make(map[string]cacheEntry, 256)
	}
	c.store[key] = cacheEntry{version, body}
}
