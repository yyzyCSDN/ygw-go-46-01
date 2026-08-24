package proxy

import "sync/atomic"

// Metrics aggregates proxy-level counters for the admin console.
type Metrics struct {
	sessionsOpened atomic.Int64
	statements     atomic.Int64
	txCommitted    atomic.Int64
	txRolledBack   atomic.Int64
	cursorsOpened  atomic.Int64
}

// NewMetrics creates an empty metrics set.
func NewMetrics() *Metrics {
	return &Metrics{}
}

// Snapshot returns current counters.
func (m *Metrics) Snapshot() map[string]int64 {
	return map[string]int64{
		"sessions_opened": m.sessionsOpened.Load(),
		"statements":      m.statements.Load(),
		"tx_committed":    m.txCommitted.Load(),
		"tx_rolled_back":  m.txRolledBack.Load(),
		"cursors_opened":  m.cursorsOpened.Load(),
	}
}

func (m *Metrics) opened() {
	m.sessionsOpened.Add(1)
}

func (m *Metrics) statement() {
	m.statements.Add(1)
}

func (m *Metrics) committed() {
	m.txCommitted.Add(1)
}

func (m *Metrics) rolledBack() {
	m.txRolledBack.Add(1)
}

func (m *Metrics) cursor() {
	m.cursorsOpened.Add(1)
}
