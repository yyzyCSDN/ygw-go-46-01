package pool

import "fmt"

// Break marks a connection broken so the pool rebuilds it on the next
// Acquire/Release cycle.
func (p *Pool) Break(conn *Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if conn == nil {
		return
	}
	if !conn.broken {
		conn.broken = true
		p.brokenCnt++
	}
}

// BreakByID marks the connection with the given ID broken and returns it so
// the caller can rebuild it.  It returns an error when no such connection is
// managed by the pool.
func (p *Pool) BreakByID(connID int) (*Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, conn := range p.conns {
		if conn.id == connID {
			if !conn.broken {
				conn.broken = true
				p.brokenCnt++
			}
			return conn, nil
		}
	}
	return nil, fmt.Errorf("pool: no connection with id %d", connID)
}

// DuplicateCount returns how many copies of a connection ID exist in the
// idle list.  A healthy pool returns exactly one for an idle connection and
// zero for a checked-out one.
func (p *Pool) DuplicateCount(connID int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	count := 0
	for _, conn := range p.idle {
		if conn.id == connID {
			count++
		}
	}
	return count
}

// IdleIDs returns the IDs of every idle connection, used by health checks to
// detect duplicate or leaked connections.
func (p *Pool) IdleIDs() []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]int, 0, len(p.idle))
	for _, conn := range p.idle {
		ids = append(ids, conn.id)
	}
	return ids
}

// Reconnect rebuilds a broken connection.  The replacement starts with a
// clean session state, and any handler installed via OnBroken is notified so
// open transactions on the old connection can be resolved.
func (p *Pool) Reconnect(conn *Conn) (*Conn, error) {
	p.mu.Lock()
	handler := p.onBroken
	if conn == nil || !conn.broken {
		p.mu.Unlock()
		return nil, fmt.Errorf("pool: connection %d is not broken", func() int {
			if conn == nil {
				return 0
			}
			return conn.id
		}())
	}
	id := conn.id
	for i := range p.conns {
		if p.conns[i] == conn {
			replacement := newConn(p.shardID, p.backend)
			replacement.inPool = true
			p.conns[i] = replacement
			p.idle = append(p.idle, replacement)
			conn.broken = false
			conn.inPool = false
			p.mu.Unlock()
			if handler != nil {
				handler(id)
			}
			return replacement, nil
		}
	}
	p.mu.Unlock()
	return nil, fmt.Errorf("pool: connection %d is not managed by this pool", conn.id)
}
