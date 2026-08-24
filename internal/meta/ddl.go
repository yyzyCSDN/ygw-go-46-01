package meta

import (
	"fmt"

	"dbproxy/internal/model"
)

// ApplyDDL registers new columns on an existing table and bumps both the
// global version and the schema version.  Parser plan caches keyed on the
// schema version observe the bump and must evict stale plans.
func (m *Meta) ApplyDDL(tableName string, newColumns []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	table, ok := m.tables[tableName]
	if !ok {
		return ErrUnknownTable
	}
	if len(newColumns) == 0 {
		return fmt.Errorf("meta: DDL for %s adds no columns", tableName)
	}
	existing := make(map[string]bool, len(table.Columns))
	for _, column := range table.Columns {
		existing[column] = true
	}
	for _, column := range newColumns {
		if existing[column] {
			continue
		}
		table.Columns = append(table.Columns, column)
		existing[column] = true
	}
	m.ddlVersion++
	m.version++
	return nil
}

// DDLVersion returns the schema version.  It only changes on DDL.
func (m *Meta) DDLVersion() uint64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.ddlVersion
}

// Columns returns the current column list of a table.
func (m *Meta) Columns(tableName string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	table, ok := m.tables[tableName]
	if !ok {
		return nil, ErrUnknownTable
	}
	return append([]string(nil), table.Columns...), nil
}

// RenameShardMapping moves a shard key value from one shard to another and
// bumps the metadata version atomically.  Used by DBA tooling and failover
// procedures to rebalance tables.
func (m *Meta) RenameShardMapping(tableName, shardVal string, newShardID int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	table, ok := m.tables[tableName]
	if !ok {
		return ErrUnknownTable
	}
	if _, ok := m.shards[newShardID]; !ok {
		return fmt.Errorf("meta: target shard %d does not exist", newShardID)
	}
	table.Shards[shardVal] = newShardID
	m.version++
	return nil
}

// ApplyStatement resolves the schema columns referenced by a statement against
// the current table definition.  It returns the resolved column list.
func (m *Meta) ApplyStatement(stmt model.Statement) ([]string, error) {
	columns, err := m.Columns(stmt.Table)
	if err != nil {
		return nil, err
	}
	if len(stmt.Columns) == 0 {
		return columns, nil
	}
	resolved := make([]string, 0, len(stmt.Columns))
	known := make(map[string]bool, len(columns))
	for _, column := range columns {
		known[column] = true
	}
	for _, column := range stmt.Columns {
		if !known[column] {
			return nil, fmt.Errorf("meta: unknown column %s on %s", column, stmt.Table)
		}
		resolved = append(resolved, column)
	}
	return resolved, nil
}
