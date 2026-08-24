// Package router decides which shard serves a statement.  It combines the
// metadata shard mapping with a hash-based fallback and keeps a versioned
// cache so hot paths avoid metadata lookups.
package router

import (
	"fmt"
	"sync"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
)

// ErrNoShard is returned when routing cannot resolve a shard.
var ErrNoShard = fmt.Errorf("router: no shard resolvable")

// Router maps statements to shard IDs.
type Router struct {
	meta   *meta.Meta
	hash   *Hasher
	cache  *RouteCache
	policy *Policy
}

// New creates a router bound to metadata.
func New(metaStore *meta.Meta) *Router {
	return &Router{
		meta:   metaStore,
		hash:   &Hasher{},
		cache:  NewRouteCache(),
		policy: DefaultPolicy(),
	}
}

// Route resolves the shard ID for a table and shard key value.  The meta
// version is passed in so callers can detect mapping changes.
func (r *Router) Route(table, shardVal string) (int, error) {
	version := r.meta.Version()
	if shard, ok := r.cache.Get(table, shardVal, version); ok {
		return shard, nil
	}
	tableInfo, err := r.meta.Table(table)
	if err != nil {
		return 0, err
	}
	shard := 0
	if explicit, ok := tableInfo.Shards[shardVal]; ok {
		shard = explicit
	} else {
		shard = r.hash.Shard(table, shardVal, tableInfo.ShardCount)
	}
	r.cache.Put(table, shardVal, shard, version)
	return shard, nil
}

// RouteStatement resolves the shard for a full statement.
func (r *Router) RouteStatement(stmt *model.Statement) (int, error) {
	shardVal := stmt.ShardVal
	if shardVal == "" {
		shardVal = stmt.WhereVal
	}
	if shardVal == "" {
		return 0, fmt.Errorf("router: statement on %s has no shard key value", stmt.Table)
	}
	return r.Route(stmt.Table, shardVal)
}

// PinRoute returns the shard a transaction pinned to for a statement and
// whether the statement is compatible with that pin.  A plain transaction
// must stay on the pinned shard; cross-shard access requires the distributed
// transaction path.
func (r *Router) PinRoute(pinnedShard int, stmt *model.Statement) (int, error) {
	shard, err := r.RouteStatement(stmt)
	if err != nil {
		return 0, err
	}
	if shard != pinnedShard {
		return 0, fmt.Errorf("router: statement crosses pinned shard %d -> %d", pinnedShard, shard)
	}
	return pinnedShard, nil
}

// InvalidateCache drops every cached route.  Called after mapping changes.
func (r *Router) InvalidateCache() {
	r.cache.Invalidate()
}

// CacheLen reports the number of cached routes.
func (r *Router) CacheLen() int {
	return r.cache.Len()
}

// Hasher computes shard IDs from shard key values using xxhash.
type Hasher struct{}

// Shard maps table+value into [0, shardCount).
func (h *Hasher) Shard(table, value string, shardCount int) int {
	if shardCount <= 1 {
		return 0
	}
	return h.digest(table + ":" + value) % shardCount
}

// RouteCache is a versioned route cache.
type RouteCache struct {
	mu      sync.RWMutex
	entries map[string]int
	version uint64
}

// NewRouteCache creates an empty route cache.
func NewRouteCache() *RouteCache {
	return &RouteCache{entries: make(map[string]int)}
}

// Get returns the cached shard when it was recorded at the given meta
// version.  Stale entries are dropped.
func (c *RouteCache) Get(table, value string, version uint64) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.version != version {
		c.entries = make(map[string]int)
		c.version = version
		return 0, false
	}
	shard, ok := c.entries[table+"\x00"+value]
	return shard, ok
}

// Put records a route at a meta version.
func (c *RouteCache) Put(table, value string, shard int, version uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.version != version {
		c.entries = make(map[string]int)
		c.version = version
	}
	c.entries[table+"\x00"+value] = shard
}

// Invalidate clears all cached routes.
func (c *RouteCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]int)
}

// Len returns the number of cached routes.
func (c *RouteCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}
