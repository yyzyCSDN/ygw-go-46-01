package pool

import (
	"fmt"
	"sync"
	"sync/atomic"

	"dbproxy/internal/model"
)

var connSequence atomic.Int64

// Conn is one physical backend connection.  It carries a private write view so
// uncommitted statements are invisible to other sessions until Commit merges
// the view into the backend.
type Conn struct {
	id       int
	shardID  int
	backend  *Backend
	mu       sync.Mutex
	busy     bool
	broken   bool
	inTxn    bool
	autocommit bool
	view     map[string]map[string]Entry
	inPool   bool
	pinned   int
}

func newConn(shardID int, backend *Backend) *Conn {
	return &Conn{
		id:         int(connSequence.Add(1)),
		shardID:    shardID,
		backend:    backend,
		autocommit: true,
		view:       make(map[string]map[string]Entry),
	}
}

// ID returns the connection identifier.
func (c *Conn) ID() int {
	return c.id
}

// ShardID returns the shard this connection serves.
func (c *Conn) ShardID() int {
	return c.shardID
}

// InTxn reports whether the connection has an open transaction.
func (c *Conn) InTxn() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inTxn
}

// Autocommit reports the autocommit flag.
func (c *Conn) Autocommit() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.autocommit
}

// Broken reports whether the connection is marked broken.
func (c *Conn) Broken() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.broken
}

// Begin starts a transaction on the connection.
func (c *Conn) Begin() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inTxn {
		return fmt.Errorf("pool: connection %d already in transaction", c.id)
	}
	c.inTxn = true
	c.autocommit = false
	return nil
}

// Get reads a value through the connection view.
func (c *Conn) Get(table, key string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rows, ok := c.view[table]; ok {
		if entry, ok := rows[key]; ok {
			return entry.Value, true
		}
	}
	return c.backend.Get(table, key)
}

// Set stages a write on the connection view.
func (c *Conn) Set(table, key, value string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rows, ok := c.view[table]
	if !ok {
		rows = make(map[string]Entry)
		c.view[table] = rows
	}
	rows[key] = Entry{Key: key, Value: value}
}

// Delete stages a delete on the connection view.
func (c *Conn) Delete(table, key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rows, ok := c.view[table]
	if !ok {
		rows = make(map[string]Entry)
		c.view[table] = rows
	}
	rows[key] = Entry{Key: key, Value: ""}
}

// Commit merges the view into the backend and clears it.
func (c *Conn) Commit() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.inTxn {
		return fmt.Errorf("pool: commit without transaction on connection %d", c.id)
	}
	for table, rows := range c.view {
		entries := make([]Entry, 0, len(rows))
		for _, entry := range rows {
			entries = append(entries, entry)
		}
		if err := c.backend.Apply(table, entries); err != nil {
			return err
		}
	}
	c.view = make(map[string]map[string]Entry)
	c.inTxn = false
	c.autocommit = true
	return nil
}

// Rollback discards the view without touching the backend.
func (c *Conn) Rollback() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.inTxn {
		return fmt.Errorf("pool: rollback without transaction on connection %d", c.id)
	}
	c.view = make(map[string]map[string]Entry)
	c.inTxn = false
	c.autocommit = true
	return nil
}

// Reset clears per-session transaction state so a reused connection cannot
// leak an unfinished transaction to the next session.  It deliberately leaves
// the broken flag untouched: a broken connection must be rebuilt by Reconnect,
// not silently "repaired" here, otherwise a known-bad connection slips back
// into the idle list.  Callers that must also reset a connection in isolation
// can chain Rollback first when a real transaction is open.
func (c *Conn) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.view = make(map[string]map[string]Entry)
	c.inTxn = false
	c.autocommit = true
}

// Snapshot returns the rows visible through this connection for a table.
func (c *Conn) Snapshot(table string) []model.Row {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]string)
	for _, entry := range c.backend.Scan(table) {
		seen[entry.Key] = entry.Value
	}
	if rows, ok := c.view[table]; ok {
		for key, entry := range rows {
			seen[key] = entry.Value
		}
	}
	result := make([]model.Row, 0, len(seen))
	for key, value := range seen {
		result = append(result, model.Row{key: value})
	}
	return result
}

// VisibleRows returns the rows a session can read from a table through this
// connection, used by the proxy cursor.
func (c *Conn) VisibleRows(table string) []Entry {
	c.mu.Lock()
	defer c.mu.Unlock()
	merged := make(map[string]Entry)
	for _, entry := range c.backend.Scan(table) {
		merged[entry.Key] = entry
	}
	if rows, ok := c.view[table]; ok {
		for key, entry := range rows {
			merged[key] = entry
		}
	}
	result := make([]Entry, 0, len(merged))
	for _, entry := range merged {
		result = append(result, entry)
	}
	return result
}
