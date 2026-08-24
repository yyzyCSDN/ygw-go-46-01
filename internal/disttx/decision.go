package disttx

import (
	"sync"

	"dbproxy/internal/model"
)

// DecisionRecord is one durable decision entry.
type DecisionRecord struct {
	TxID  string
	Phase model.TxnPhase
}

// DecisionLog is the durable record of coordinator decisions.  Recovery reads
// it to complete in-doubt transactions after a restart.
type DecisionLog struct {
	mu        sync.Mutex
	decisions map[string]model.TxnPhase
	order     []string
}

// NewDecisionLog creates an empty decision log.
func NewDecisionLog() *DecisionLog {
	return &DecisionLog{decisions: make(map[string]model.TxnPhase)}
}

// Record stores a decision for a transaction.
func (d *DecisionLog) Record(txID string, phase model.TxnPhase) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.decisions[txID]; !ok {
		d.order = append(d.order, txID)
	}
	d.decisions[txID] = phase
}

// Decision returns the recorded decision for a transaction.
func (d *DecisionLog) Decision(txID string) (model.TxnPhase, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	phase, ok := d.decisions[txID]
	return phase, ok
}

// Replay returns all decisions in record order.
func (d *DecisionLog) Replay() []DecisionRecord {
	d.mu.Lock()
	defer d.mu.Unlock()
	result := make([]DecisionRecord, 0, len(d.order))
	for _, txID := range d.order {
		result = append(result, DecisionRecord{TxID: txID, Phase: d.decisions[txID]})
	}
	return result
}

// Count returns the number of recorded decisions.
func (d *DecisionLog) Count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.decisions)
}
