package model

import (
	"testing"
	"time"
)

// TestWriteMarkUpToDate pins the read-your-writes predicate: a replica with lag
// L serves a write only once more than L has elapsed since LastWrite, and a
// session that never wrote is always up to date.
func TestWriteMarkUpToDate(t *testing.T) {
	lag := 150 * time.Millisecond

	// No write in the session: always safe on a replica.
	noWrite := WriteMark{SessionID: "s1"}
	if !noWrite.UpToDate(lag) {
		t.Fatal("a session that never wrote must be up to date")
	}

	// Write just happened: replica lag not yet absorbed -> not up to date.
	fresh := WriteMark{SessionID: "s1", LastWrite: time.Now()}
	if fresh.UpToDate(lag) {
		t.Fatal("fresh write must not be visible on a lagging replica")
	}

	// Write older than the lag: replica has caught up -> up to date.
	absorbed := WriteMark{SessionID: "s1", LastWrite: time.Now().Add(-300 * time.Millisecond)}
	if !absorbed.UpToDate(lag) {
		t.Fatal("write older than the lag must be visible on a replica")
	}
}
