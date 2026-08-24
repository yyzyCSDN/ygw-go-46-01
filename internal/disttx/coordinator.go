package disttx

import (
	"fmt"
	"sync"

	"dbproxy/internal/model"
)

// Coordinator drives a distributed transaction across participants.
type Coordinator struct {
	tx           *model.TxnContext
	participants []*Participant
	decision     *DecisionLog
	mu           sync.Mutex
}

// NewCoordinator creates a coordinator for a transaction.
func NewCoordinator(tx *model.TxnContext, decision *DecisionLog) *Coordinator {
	return &Coordinator{tx: tx, decision: decision}
}

// AddParticipant registers one shard leg.
func (c *Coordinator) AddParticipant(participant *Participant) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.participants = append(c.participants, participant)
	c.tx.ShardIDs = append(c.tx.ShardIDs, participant.ShardID)
}

// WatchConnections installs break handlers on every participant pool so a
// mid-transaction connection loss forces an abort instead of leaving the
// transaction half-executed.
func (c *Coordinator) WatchConnections() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, participant := range c.participants {
		participant.pool.OnBroken(func(connID int) {
			c.AbortBrokenTxn(connID)
		})
	}
}

// AbortBrokenTxn rolls back the transaction when a watched connection breaks.
func (c *Coordinator) AbortBrokenTxn(connID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx.IsTerminal() {
		return
	}
	for _, participant := range c.participants {
		if participant.ConnID() == connID {
			c.tx.Phase = model.TxnAborted
			c.decision.Record(c.tx.ID, model.TxnAborted)
			for _, other := range c.participants {
				_ = other.Rollback()
			}
			return
		}
	}
}

// Prepare runs phase one.  Every participant must reach prepared; when any
// participant fails, the already-prepared legs are rolled back so no shard is
// left in a half-committed state.
func (c *Coordinator) Prepare() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx.Phase != model.TxnActive {
		return fmt.Errorf("disttx: cannot prepare transaction in phase %s", c.tx.Phase)
	}
	prepared := make([]*Participant, 0, len(c.participants))
	for _, participant := range c.participants {
		if err := participant.Prepare(); err != nil {
			for _, done := range prepared {
				_ = done.Rollback()
			}
			_ = participant.Rollback()
			c.tx.Phase = model.TxnAborted
			c.decision.Record(c.tx.ID, model.TxnAborted)
			return fmt.Errorf("disttx: prepare failed on shard %d: %w", participant.ShardID, err)
		}
		prepared = append(prepared, participant)
		c.tx.Prepared = append(c.tx.Prepared, participant.ShardID)
	}
	c.tx.Phase = model.TxnPrepared
	c.decision.Record(c.tx.ID, model.TxnPrepared)
	return nil
}

// Commit applies every prepared participant.
func (c *Coordinator) Commit() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx.Phase != model.TxnPrepared {
		return fmt.Errorf("disttx: cannot commit transaction in phase %s", c.tx.Phase)
	}
	for _, participant := range c.participants {
		if err := participant.Commit(); err != nil {
			c.tx.Phase = model.TxnAborted
			c.decision.Record(c.tx.ID, model.TxnAborted)
			return err
		}
	}
	c.tx.Phase = model.TxnCommitted
	c.decision.Record(c.tx.ID, model.TxnCommitted)
	return nil
}

// Rollback discards every participant.
func (c *Coordinator) Rollback() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tx.Phase == model.TxnCommitted {
		return fmt.Errorf("disttx: cannot roll back committed transaction %s", c.tx.ID)
	}
	for _, participant := range c.participants {
		_ = participant.Rollback()
	}
	c.tx.Phase = model.TxnAborted
	c.decision.Record(c.tx.ID, model.TxnAborted)
	return nil
}

// Phase returns the coordinator transaction phase.
func (c *Coordinator) Phase() model.TxnPhase {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tx.Phase
}

// Close releases every participant connection.
func (c *Coordinator) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, participant := range c.participants {
		_ = participant.Close()
	}
	return nil
}
