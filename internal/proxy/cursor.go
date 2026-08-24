package proxy

import (
	"fmt"
	"sync"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
)

// Cursor pages through a query result.  It materializes the result rows at
// open time so paging never depends on the physical connection surviving
// pool re-checkout.
type Cursor struct {
	id       string
	session  *Session
	conn     *pool.Conn
	rows     []model.Row
	pageSize int
	offset   int
	closed   bool
	mu       sync.Mutex
}

// OpenCursor executes a query and materializes its rows for paging.
func (s *Session) OpenCursor(stmt *model.Statement, pageSize int) (*Cursor, error) {
	if pageSize <= 0 {
		return nil, fmt.Errorf("proxy: cursor page size must be positive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == model.SessionClosing {
		return nil, fmt.Errorf("proxy: session %s is closing", s.id)
	}
	shardID, err := s.router.RouteStatement(stmt)
	if err != nil {
		return nil, err
	}
	p, err := s.poolFor(shardID)
	if err != nil {
		return nil, err
	}
	conn, err := p.Acquire()
	if err != nil {
		return nil, err
	}
	entries := conn.VisibleRows(stmt.Table)
	rows := pool.Rows(stmt.Table, entries)
	p.Pin(conn)
	_ = p.Release(conn)
	return &Cursor{
		id:       fmt.Sprintf("cursor-%s-%d", s.id, len(rows)),
		session:  s,
		conn:     conn,
		rows:     rows,
		pageSize: pageSize,
	}, nil
}

// FetchNext returns the next page of rows.
func (c *Cursor) FetchNext() ([]model.Row, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, fmt.Errorf("proxy: cursor %s is closed", c.id)
	}
	if c.offset >= len(c.rows) {
		return nil, nil
	}
	end := c.offset + c.pageSize
	if end > len(c.rows) {
		end = len(c.rows)
	}
	page := append([]model.Row(nil), c.rows[c.offset:end]...)
	c.offset = end
	return page, nil
}

// Close releases the cursor and its connection pin.
func (c *Cursor) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	if c.conn != nil {
		if poolRef, ok := c.session.pools[c.conn.ShardID()]; ok {
			poolRef.Unpin(c.conn)
		}
	}
	return nil
}

// Progress returns how many rows have been consumed.
func (c *Cursor) Progress() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.offset
}
