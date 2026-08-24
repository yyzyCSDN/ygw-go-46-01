package parser

import (
	"sync"

	"dbproxy/internal/model"
)

type cacheEntry struct {
	plan    *model.Plan
	version uint64
}

// Cache stores parsed plans per table.  Entries carry the schema version they
// were built against; lookups compare it with the current version and evict
// stale entries instead of returning them.
type Cache struct {
	mu      sync.RWMutex
	entries map[string]cacheEntry
}

// NewCache creates an empty plan cache.
func NewCache() *Cache {
	return &Cache{entries: make(map[string]cacheEntry)}
}

// Lookup returns the cached plan for a table when it was built at the given
// schema version.  A plan built against an older schema is stale and is
// removed rather than returned.
func (c *Cache) Lookup(table string, schemaVersion uint64) (*model.Plan, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[table]
	if !ok {
		return nil, false
	}
	if entry.version != schemaVersion {
		delete(c.entries, table)
		return nil, false
	}
	return entry.plan, true
}

// Put stores a plan for a table at a schema version.
func (c *Cache) Put(table string, plan *model.Plan, schemaVersion uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[table] = cacheEntry{plan: plan, version: schemaVersion}
}

// Invalidate removes every cached plan.  It is called after DDL so the next
// parse sees the current schema.
func (c *Cache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]cacheEntry)
}

// Len returns the number of cached plans.
func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}
