// Package proxy implements the client session and execution path of the
// middleware: session state machine, statement routing, connection checkout
// and result cursors.
package proxy

import (
	"fmt"
	"sync"
	"time"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
	"dbproxy/internal/router"
)

// Session is one client session.  It owns the session state machine and, for
// plain transactions, pins a single backend connection for the whole
// transaction so commit and rollback always act on the same shard.
type Session struct {
	id          string
	state       model.SessionState
	txn         *model.TxnContext
	txnConn     *pool.Conn
	txnShard    int
	lastWriteAt time.Time
	router      *router.Router
	pools       map[int]*pool.Pool
	mu          sync.Mutex
}

// NewSession creates a session bound to a router and a shard pool resolver.
func NewSession(id string, route *router.Router, pools map[int]*pool.Pool) *Session {
	return &Session{
		id:     id,
		state:  model.SessionIdle,
		router: route,
		pools:  pools,
	}
}

// ID returns the session identifier.
func (s *Session) ID() string {
	return s.id
}

// State returns the current session state.
func (s *Session) State() model.SessionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// Begin starts a transaction on the session.
func (s *Session) Begin() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == model.SessionClosing {
		return fmt.Errorf("proxy: session %s is closing", s.id)
	}
	if s.state == model.SessionInTxn {
		return fmt.Errorf("proxy: session %s already in transaction", s.id)
	}
	s.state = model.SessionInTxn
	s.txn = &model.TxnContext{ID: s.id + "-txn", Phase: model.TxnActive, StartedAt: time.Now()}
	return nil
}

// LastWrite returns the time of the last committed write, used by read
// routing to satisfy read-your-writes.
func (s *Session) LastWrite() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastWriteAt
}

// poolFor returns the pool serving a shard.
func (s *Session) poolFor(shardID int) (*pool.Pool, error) {
	p, ok := s.pools[shardID]
	if !ok {
		return nil, fmt.Errorf("proxy: no pool for shard %d", shardID)
	}
	return p, nil
}

// RouteFor resolves the shard for a statement without executing it.
func (s *Session) RouteFor(stmt *model.Statement) (int, error) {
	return s.router.RouteStatement(stmt)
}

// Execute runs a statement on the correct shard.  Inside a plain transaction
// the session reuses the pinned connection and refuses statements that cross
// to another shard.
func (s *Session) Execute(stmt *model.Statement) (*model.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == model.SessionClosing {
		return nil, fmt.Errorf("proxy: session %s is closing", s.id)
	}
	if s.state == model.SessionInTxn {
		return s.executeInTxn(stmt)
	}
	return s.executeAuto(stmt)
}

func (s *Session) executeAuto(stmt *model.Statement) (*model.Result, error) {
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
	defer p.Release(conn)
	if stmt.IsWrite() {
		if err := conn.Begin(); err != nil {
			return nil, err
		}
	}
	result, err := applyStatement(conn, stmt)
	if err != nil {
		if stmt.IsWrite() {
			_ = conn.Rollback()
		}
		return nil, err
	}
	if stmt.IsWrite() {
		if err := conn.Commit(); err != nil {
			return nil, err
		}
		s.lastWriteAt = time.Now()
	}
	return result, nil
}

func (s *Session) executeInTxn(stmt *model.Statement) (*model.Result, error) {
	if s.txnConn == nil {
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
		if err := conn.Begin(); err != nil {
			_ = p.Release(conn)
			return nil, err
		}
		s.txnConn = conn
		s.txnShard = shardID
	}
	if _, err := s.router.PinRoute(s.txnShard, stmt); err != nil {
		return nil, err
	}
	result, err := applyStatement(s.txnConn, stmt)
	if err != nil {
		return nil, err
	}
	if stmt.IsWrite() {
		s.lastWriteAt = time.Now()
	}
	return result, nil
}

// Commit ends the plain transaction by committing the pinned connection.
func (s *Session) Commit() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != model.SessionInTxn || s.txnConn == nil {
		return fmt.Errorf("proxy: session %s has no open transaction", s.id)
	}
	if err := s.txnConn.Commit(); err != nil {
		return err
	}
	s.txn.Phase = model.TxnCommitted
	p, _ := s.poolFor(s.txnShard)
	if p != nil {
		_ = p.Release(s.txnConn)
	}
	s.txnConn = nil
	s.state = model.SessionIdle
	return nil
}

// Rollback ends the plain transaction by discarding the pinned connection.
func (s *Session) Rollback() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != model.SessionInTxn || s.txnConn == nil {
		return fmt.Errorf("proxy: session %s has no open transaction", s.id)
	}
	if err := s.txnConn.Rollback(); err != nil {
		return err
	}
	s.txn.Phase = model.TxnAborted
	p, _ := s.poolFor(s.txnShard)
	if p != nil {
		_ = p.Release(s.txnConn)
	}
	s.txnConn = nil
	s.state = model.SessionIdle
	return nil
}

// Close tears down the session and releases any pinned connection.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == model.SessionClosing {
		return nil
	}
	if s.txnConn != nil {
		if s.txn != nil && s.txn.Phase != model.TxnCommitted {
			_ = s.txnConn.Rollback()
		}
		p, _ := s.poolFor(s.txnShard)
		if p != nil {
			_ = p.Release(s.txnConn)
		}
		s.txnConn = nil
	}
	s.state = model.SessionClosing
	return nil
}

// WriteMark returns the session write mark for read routing.
func (s *Session) WriteMark(replicaLag time.Duration) model.WriteMark {
	s.mu.Lock()
	defer s.mu.Unlock()
	return model.WriteMark{
		SessionID:  s.id,
		LastWrite:  s.lastWriteAt,
		ReplicaLag: replicaLag,
	}
}
