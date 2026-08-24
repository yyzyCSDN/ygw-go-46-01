// Package disttx implements the two-phase commit coordinator for cross-shard
// transactions.  Participants stage writes on their shard connection during
// prepare and either apply or discard them on the final decision.
package disttx

import (
	"fmt"
	"sync"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
)

// Op is one staged write of a distributed transaction.
type Op struct {
	Table  string
	Key    string
	Value  string
	Delete bool
}

// Participant owns one shard leg of a distributed transaction.
type Participant struct {
	ShardID int
	pool    *pool.Pool
	conn    *pool.Conn
	phase   model.TxnPhase
	mu      sync.Mutex
}

// NewParticipant creates a participant over a shard pool.
func NewParticipant(shardID int, poolRef *pool.Pool) *Participant {
	return &Participant{ShardID: shardID, pool: poolRef, phase: model.TxnIdle}
}

// Open acquires a connection and starts a transaction on it.
func (p *Participant) Open() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn != nil {
		return fmt.Errorf("disttx: participant %d already open", p.ShardID)
	}
	conn, err := p.pool.Acquire()
	if err != nil {
		return err
	}
	if err := conn.Begin(); err != nil {
		_ = p.pool.Release(conn)
		return err
	}
	p.conn = conn
	p.phase = model.TxnActive
	return nil
}

// Stage writes one operation into the participant transaction view.
func (p *Participant) Stage(op Op) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil || p.phase != model.TxnActive {
		return fmt.Errorf("disttx: participant %d not active", p.ShardID)
	}
	if op.Delete {
		p.conn.Delete(op.Table, op.Key)
	} else {
		p.conn.Set(op.Table, op.Key, op.Value)
	}
	return nil
}

// Prepare flushes the staged writes and moves the participant to prepared.
func (p *Participant) Prepare() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil || p.phase != model.TxnActive {
		return fmt.Errorf("disttx: participant %d cannot prepare in phase %s", p.ShardID, p.phase)
	}
	if p.conn.Broken() {
		return fmt.Errorf("disttx: participant %d connection broken before prepare", p.ShardID)
	}
	p.phase = model.TxnPrepared
	return nil
}

// Commit applies the staged writes on this shard.
func (p *Participant) Commit() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return fmt.Errorf("disttx: participant %d has no connection", p.ShardID)
	}
	if p.phase == model.TxnAborted {
		return fmt.Errorf("disttx: participant %d already aborted", p.ShardID)
	}
	if err := p.conn.Commit(); err != nil {
		return err
	}
	p.phase = model.TxnCommitted
	return nil
}

// Rollback discards the staged writes on this shard.  It is idempotent so
// recovery can replay it safely.
func (p *Participant) Rollback() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return nil
	}
	if p.phase == model.TxnCommitted {
		return fmt.Errorf("disttx: participant %d already committed", p.ShardID)
	}
	if p.phase != model.TxnAborted {
		if err := p.conn.Rollback(); err != nil && p.phase == model.TxnActive {
			return err
		}
	}
	p.phase = model.TxnAborted
	return nil
}

// Close returns the connection to the pool and marks the participant idle.
func (p *Participant) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return nil
	}
	err := p.pool.Release(p.conn)
	p.conn = nil
	p.phase = model.TxnIdle
	return err
}

// Phase returns the current participant phase.
func (p *Participant) Phase() model.TxnPhase {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.phase
}

// ShardIDName returns a stable label for recovery reporting.
func (p *Participant) ShardIDName() string {
	return fmt.Sprintf("shard-%d", p.ShardID)
}

// ConnID returns the ID of the connection serving this participant, or zero
// when the participant is closed.
func (p *Participant) ConnID() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn == nil {
		return 0
	}
	return p.conn.ID()
}
