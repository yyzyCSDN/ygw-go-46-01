// Package meta owns the table metadata, shard topology and instance health
// state that every other component consults.  Changes bump a global version
// so caches downstream can invalidate atomically.
package meta

import (
	"fmt"
	"sync"

	"dbproxy/internal/model"
)

// ErrUnknownTable is returned when routing asks about a table that has no
// registered metadata.
var ErrUnknownTable = fmt.Errorf("meta: unknown table")

// Meta is the in-process metadata store.  All reads and writes go through a
// single mutex so a mapping update and its version bump are one atomic unit.
type Meta struct {
	mu         sync.RWMutex
	tables     map[string]*model.TableInfo
	shards     map[int]*model.Shard
	instances  map[string]*model.Instance
	version    uint64
	ddlVersion uint64
}

// New creates an empty metadata store.
func New() *Meta {
	return &Meta{
		tables:    make(map[string]*model.TableInfo),
		shards:    make(map[int]*model.Shard),
		instances: make(map[string]*model.Instance),
	}
}

// AddTable registers a table with an explicit shard map.  The shard map maps
// shard key values to shard IDs.
func (m *Meta) AddTable(name, shardKey string, shardCount int, columns []string, shards map[string]int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if name == "" {
		return fmt.Errorf("meta: empty table name")
	}
	if shardKey == "" {
		return fmt.Errorf("meta: table %s has no shard key", name)
	}
	if shardCount < 1 {
		return fmt.Errorf("meta: table %s needs at least one shard", name)
	}
	table := &model.TableInfo{
		Name:       name,
		ShardKey:   shardKey,
		ShardCount: shardCount,
		Columns:    append([]string(nil), columns...),
		Shards:     make(map[string]int, len(shards)),
		Version:    m.version,
	}
	for key, shardID := range shards {
		table.Shards[key] = shardID
	}
	m.tables[name] = table
	m.version++
	table.Version = m.version
	return nil
}

// AddShard registers a shard and its instances.
func (m *Meta) AddShard(shard *model.Shard) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if shard == nil || shard.Master == nil {
		return fmt.Errorf("meta: shard %d has no master", shard.ID)
	}
	m.shards[shard.ID] = shard
	m.instances[shard.Master.ID] = shard.Master
	for _, replica := range shard.Replicas {
		m.instances[replica.ID] = replica
	}
	m.version++
	return nil
}

// Table returns a copy of the table metadata.
func (m *Meta) Table(name string) (model.TableInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	table, ok := m.tables[name]
	if !ok {
		return model.TableInfo{}, ErrUnknownTable
	}
	copied := *table
	copied.Columns = append([]string(nil), table.Columns...)
	copied.Shards = make(map[string]int, len(table.Shards))
	for key, value := range table.Shards {
		copied.Shards[key] = value
	}
	return copied, nil
}

// Shard returns the shard definition by ID.
func (m *Meta) Shard(id int) (*model.Shard, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	shard, ok := m.shards[id]
	if !ok {
		return nil, fmt.Errorf("meta: unknown shard %d", id)
	}
	return shard, nil
}

// Instance returns an instance by ID.
func (m *Meta) Instance(id string) (*model.Instance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	instance, ok := m.instances[id]
	if !ok {
		return nil, fmt.Errorf("meta: unknown instance %s", id)
	}
	return instance, nil
}

// Version returns the global metadata version.  Any structural change
// (mapping, instance state, DDL) bumps this counter.
func (m *Meta) Version() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.version
}

// ShardFor resolves the shard for a table + shard key value using the
// explicit mapping registered for the table.
func (m *Meta) ShardFor(tableName, shardVal string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	table, ok := m.tables[tableName]
	if !ok {
		return 0, ErrUnknownTable
	}
	if shardID, ok := table.Shards[shardVal]; ok {
		return shardID, nil
	}
	return 0, fmt.Errorf("meta: no shard mapping for %s=%q", tableName, shardVal)
}

// ShardKey returns the shard key column of a table.
func (m *Meta) ShardKey(tableName string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	table, ok := m.tables[tableName]
	if !ok {
		return "", ErrUnknownTable
	}
	return table.ShardKey, nil
}
