package verifycase

import (
	"testing"

	"dbproxy/internal/pool"
)

func TestPoolReturnClearsTxnState(t *testing.T) {
	backend := pool.NewBackend()
	p := pool.NewPool(0, 1, 2, backend)
	conn, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Begin(); err != nil {
		t.Fatal(err)
	}
	conn.Set("accounts", "u100", "stale")
	if err := p.Release(conn); err != nil {
		t.Fatal(err)
	}
	next, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	if next.InTxn() {
		t.Fatalf("reused connection still carries transaction state from the previous session")
	}
	if !next.Autocommit() {
		t.Fatalf("reused connection did not restore autocommit")
	}
}
