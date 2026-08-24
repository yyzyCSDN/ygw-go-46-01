package model

import "time"

// TxnPhase is the phase of a transaction in the coordinator state machine.
// The canonical transition is idle -> active -> prepared -> committed or
// aborted; every participant must land in the same terminal phase.
type TxnPhase int

const (
	TxnIdle TxnPhase = iota
	TxnActive
	TxnPrepared
	TxnCommitted
	TxnAborted
)

func (p TxnPhase) String() string {
	switch p {
	case TxnIdle:
		return "idle"
	case TxnActive:
		return "active"
	case TxnPrepared:
		return "prepared"
	case TxnCommitted:
		return "committed"
	case TxnAborted:
		return "aborted"
	default:
		return "unknown"
	}
}

// TxnContext is the per-transaction state shared by the proxy session and the
// distributed transaction coordinator.
type TxnContext struct {
	ID        string
	Phase     TxnPhase
	ShardIDs  []int
	Prepared  []int
	StartedAt time.Time
}

// IsTerminal reports whether the transaction reached a final phase.
func (t *TxnContext) IsTerminal() bool {
	return t.Phase == TxnCommitted || t.Phase == TxnAborted
}

// SessionState is the proxy-side session state machine.
type SessionState int

const (
	SessionIdle SessionState = iota
	SessionInTxn
	SessionClosing
)

func (s SessionState) String() string {
	switch s {
	case SessionIdle:
		return "idle"
	case SessionInTxn:
		return "in-tx"
	case SessionClosing:
		return "closing"
	default:
		return "unknown"
	}
}

// WriteMark records the most recent committed write of a session.  Read
// routing consults it to enforce read-your-writes visibility.
type WriteMark struct {
	SessionID  string
	LastWrite  time.Time
	ReplicaLag time.Duration
}

// UpToDate reports whether a replica whose observed replication lag is lag has
// replayed past the session's last write, so a read against it would see that
// write.  lag is the replica's current delay; the write is visible only once
// more time has elapsed since LastWrite than the replica lags behind.  A
// session that never wrote always reads up to date.
func (w WriteMark) UpToDate(lag time.Duration) bool {
	if w.LastWrite.IsZero() {
		return true
	}
	return time.Since(w.LastWrite) >= lag
}
