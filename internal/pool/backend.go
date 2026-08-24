// Package pool owns the physical backend connections of one shard.  A pool
// tracks checked-out and idle connections, rebuilds broken ones and keeps
// statistics for the admin console.
package pool

import (
	"fmt"
	"sync"

	"dbproxy/internal/model"
)

// Entry is one stored row inside a backend table.
type Entry struct {
	Key   string
	Value string
}

// Backend simulates the physical data store of a shard.  In production this
// would sit behind a database driver; here it is an in-memory table store so
// the pool and transaction machinery can be exercised deterministically.
type Backend struct {
	mu    sync.Mutex
	tables map[string]map[string]string
}

// NewBackend creates an empty backend.
func NewBackend() *Backend {
	return &Backend{tables: make(map[string]map[string]string)}
}

func (b *Backend) table(table string) map[string]string {
	rows, ok := b.tables[table]
	if !ok {
		rows = make(map[string]string)
		b.tables[table] = rows
	}
	return rows
}

// Get returns a value by table and key.
func (b *Backend) Get(table, key string) (string, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rows, ok := b.tables[table]
	if !ok {
		return "", false
	}
	value, ok := rows[key]
	return value, ok
}

// Set stores a value by table and key.
func (b *Backend) Set(table, key, value string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.table(table)[key] = value
}

// Delete removes a value by table and key.
func (b *Backend) Delete(table, key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if rows, ok := b.tables[table]; ok {
		delete(rows, key)
	}
}

// Scan returns every row of a table.
func (b *Backend) Scan(table string) []Entry {
	b.mu.Lock()
	defer b.mu.Unlock()
	rows, ok := b.tables[table]
	if !ok {
		return nil
	}
	result := make([]Entry, 0, len(rows))
	for key, value := range rows {
		result = append(result, Entry{Key: key, Value: value})
	}
	return result
}

// Apply merges committed rows into the backend.
func (b *Backend) Apply(table string, entries []Entry) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	target := b.table(table)
	for _, entry := range entries {
		if entry.Key == "" {
			return fmt.Errorf("pool: refused empty key in commit")
		}
		target[entry.Key] = entry.Value
	}
	return nil
}

// Rows converts backend entries into model.Row values.
func Rows(table string, entries []Entry) []model.Row {
	result := make([]model.Row, 0, len(entries))
	for _, entry := range entries {
		result = append(result, model.Row{entry.Key: entry.Value})
	}
	return result
}
