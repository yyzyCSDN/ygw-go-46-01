package pool

import (
	"fmt"
	"sync"
)

// Stats summarizes pool occupancy for monitoring.
type Stats struct {
	Total   int
	Idle    int
	Checked int
	Broken  int
}

// BrokenHandler receives the ID of a connection that had to be rebuilt.  The
// distributed transaction coordinator installs one to abort transactions that
// depended on the old connection.
type BrokenHandler func(connID int)

// Pool manages the physical connections of one shard.
type Pool struct {
	mu        sync.Mutex
	shardID   int
	backend   *Backend
	conns     []*Conn
	idle      []*Conn
	max       int
	brokenCnt int
	onBroken  BrokenHandler
}

// NewPool creates a pool with the given initial size and upper bound.
func NewPool(shardID, size, max int, backend *Backend) *Pool {
	pool := &Pool{shardID: shardID, backend: backend, max: max}
	for i := 0; i < size; i++ {
		conn := newConn(shardID, backend)
		conn.inPool = true
		pool.conns = append(pool.conns, conn)
		pool.idle = append(pool.idle, conn)
	}
	return pool
}

// OnBroken installs a handler invoked when a connection is rebuilt.
func (p *Pool) OnBroken(handler BrokenHandler) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onBroken = handler
}

// Acquire returns an idle connection, growing the pool when it is below the
// configured maximum and no idle connection is available.
func (p *Pool) Acquire() (*Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i, conn := range p.idle {
		if conn.pinned > 0 {
			continue
		}
		p.idle = append(p.idle[:i], p.idle[i+1:]...)
		conn.busy = true
		conn.inPool = false
		return conn, nil
	}
	if len(p.conns) < p.max {
		conn := newConn(p.shardID, p.backend)
		conn.busy = true
		conn.inPool = false
		p.conns = append(p.conns, conn)
		return conn, nil
	}
	return nil, fmt.Errorf("pool: shard %d exhausted (%d/%d)", p.shardID, len(p.conns), p.max)
}

// Release returns a connection to the idle list after clearing its
// transaction state so the next session starts clean.  Any leftover view,
// inTxn flag or autocommit override is reset; a broken connection is rejected
// instead of being recycled so the pool rebuilds it on a later Reconnect.
func (p *Pool) Release(conn *Conn) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn == nil {
		return fmt.Errorf("pool: cannot release nil connection")
	}
	if conn.broken {
		conn.busy = false
		conn.inPool = false
		return fmt.Errorf("pool: connection %d is broken", conn.id)
	}
	// Drop any transaction context the previous session left behind.  This is
	// what prevents an aborted or half-finished transaction from leaking into
	// the next checkout: a normal session ends with Commit/Rollback, but error
	// and close paths can release a connection that is still inTxn with a
	// populated view and autocommit flipped off.
	conn.Reset()
	conn.busy = false
	if conn.inPool {
		return fmt.Errorf("pool: connection %d already in pool", conn.id)
	}
	conn.inPool = true
	p.idle = append(p.idle, conn)
	return nil
}

// Pin marks a connection as reserved by an external owner (for example a
// cursor).  Pinned connections are not handed out by Acquire.
func (p *Pool) Pin(conn *Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn != nil {
		conn.pinned++
	}
}

// Unpin releases one pin reservation.
func (p *Pool) Unpin(conn *Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn != nil && conn.pinned > 0 {
		conn.pinned--
	}
}

// Grow creates additional idle connections up to the pool maximum.
func (p *Pool) Grow(n int) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	created := 0
	for created < n && len(p.conns) < p.max {
		conn := newConn(p.shardID, p.backend)
		conn.inPool = true
		p.conns = append(p.conns, conn)
		p.idle = append(p.idle, conn)
		created++
	}
	return nil
}

// Stats returns a snapshot of pool occupancy.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	checked := 0
	broken := 0
	for _, conn := range p.conns {
		if conn.broken {
			broken++
		} else if conn.busy {
			checked++
		}
	}
	return Stats{
		Total:   len(p.conns),
		Idle:    len(p.idle),
		Checked: checked,
		Broken:  p.brokenCnt,
	}
}

// Max returns the pool upper bound.
func (p *Pool) Max() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.max
}

// Size returns the current number of connections.
func (p *Pool) Size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}
