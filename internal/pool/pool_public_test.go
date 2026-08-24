package pool

import (
	"testing"
)

func TestPoolAcquireReleaseRoundTrip(t *testing.T) {
	backend := NewBackend()
	p := NewPool(0, 2, 4, backend)
	conn, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Begin(); err != nil {
		t.Fatal(err)
	}
	conn.Set("accounts", "u100", "alice")
	if err := conn.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := p.Release(conn); err != nil {
		t.Fatal(err)
	}
	stats := p.Stats()
	if stats.Idle != 2 {
		t.Fatalf("idle = %d", stats.Idle)
	}
	value, ok := backend.Get("accounts", "u100")
	if !ok || value != "alice" {
		t.Fatalf("backend value = %q ok=%v", value, ok)
	}
}

func TestPoolGrowStaysWithinMax(t *testing.T) {
	backend := NewBackend()
	p := NewPool(0, 1, 3, backend)
	if err := p.Grow(10); err != nil {
		t.Fatal(err)
	}
	if p.Size() != 3 {
		t.Fatalf("size = %d", p.Size())
	}
}

// TestPoolReleaseClearsLeftoverTxnState reproduces the connection-context
// leak: a session that releases a connection while it still holds an open
// transaction (error or close paths can do this) must not leave that state for
// the next checkout.  Before the fix Release only flipped busy/inPool and the
// next session inherited inTxn=true, autocommit=false and a view full of
// uncommitted writes.
func TestPoolReleaseClearsLeftoverTxnState(t *testing.T) {
	backend := NewBackend()
	p := NewPool(0, 1, 2, backend)

	// Session A: open a transaction, stage a write, then bail out without
	// committing or rolling back -- e.g. a panic or a session Close mid-txn.
	conn, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Begin(); err != nil {
		t.Fatal(err)
	}
	conn.Set("accounts", "u100", "alice-uncommitted")
	if conn.InTxn() != true {
		t.Fatalf("conn should be inTxn before release")
	}
	if conn.Autocommit() != false {
		t.Fatalf("autocommit should be off mid-txn")
	}
	if err := p.Release(conn); err != nil {
		t.Fatal(err)
	}

	// Session B: reuses the same physical connection.  It must start clean.
	conn2, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if conn2.ID() != conn.ID() {
		t.Fatalf("expected to reuse conn %d, got %d", conn.ID(), conn2.ID())
	}
	if conn2.InTxn() {
		t.Fatalf("reused connection leaked inTxn=true from previous session")
	}
	if !conn2.Autocommit() {
		t.Fatalf("reused connection leaked autocommit=false from previous session")
	}
	// The uncommitted write must NOT be visible through the fresh connection,
	// and must NOT have reached the backend.
	if v, ok := conn2.Get("accounts", "u100"); ok && v == "alice-uncommitted" {
		t.Fatalf("uncommitted write leaked into next session's view: %q", v)
	}
	if v, ok := backend.Get("accounts", "u100"); ok {
		t.Fatalf("uncommitted write leaked to backend: %q", v)
	}
	// A new transaction on conn2 must be openable: if inTxn leaked, Begin
	// would error with "already in transaction".
	if err := conn2.Begin(); err != nil {
		t.Fatalf("Begin on reused conn failed, inTxn leaked: %v", err)
	}
	_ = conn2.Rollback()
	_ = p.Release(conn2)
}
