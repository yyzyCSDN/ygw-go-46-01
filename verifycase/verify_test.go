package verifycase

import (
	"sync"
	"testing"

	"dbproxy/internal/pool"
)

func TestPoolNoDoubleReturnOnResize(t *testing.T) {
	backend := pool.NewBackend()
	p := pool.NewPool(0, 1, 8, backend)
	conn, err := p.Acquire()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = p.Release(conn)
			_ = p.Grow(1)
		}()
	}
	wg.Wait()
	if dup := p.DuplicateCount(conn.ID()); dup > 1 {
		t.Fatalf("connection %d appears %d times in the idle list (double return)", conn.ID(), dup)
	}
}
