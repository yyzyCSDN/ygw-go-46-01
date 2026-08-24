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
