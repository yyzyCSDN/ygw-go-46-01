package rw

import (
	"sync"
	"time"
)

// LagTracker holds the observed replication delay of the read replicas.  The
// value is refreshed by a monitor goroutine in the proxy server.
type LagTracker struct {
	mu      sync.RWMutex
	current time.Duration
}

// NewLagTracker creates a tracker with zero lag.
func NewLagTracker() *LagTracker {
	return &LagTracker{}
}

// Set updates the observed replica lag.
func (t *LagTracker) Set(lag time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.current = lag
}

// Current returns the observed replica lag.
func (t *LagTracker) Current() time.Duration {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.current
}
