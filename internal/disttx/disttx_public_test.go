package disttx

import (
	"testing"
	"time"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
)

func TestCoordinatorCommitsAllParticipants(t *testing.T) {
	backend := pool.NewBackend()
	p := pool.NewPool(0, 1, 2, backend)
	participant := NewParticipant(0, p)
	if err := participant.Open(); err != nil {
		t.Fatal(err)
	}
	if err := participant.Stage(Op{Table: "accounts", Key: "u100", Value: "alice"}); err != nil {
		t.Fatal(err)
	}
	tx := &model.TxnContext{ID: "txn-1", Phase: model.TxnActive, StartedAt: time.Now()}
	coordinator := NewCoordinator(tx, NewDecisionLog())
	coordinator.AddParticipant(participant)
	if err := coordinator.Prepare(); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Commit(); err != nil {
		t.Fatal(err)
	}
	if coordinator.Phase() != model.TxnCommitted {
		t.Fatalf("phase = %s", coordinator.Phase())
	}
	value, ok := backend.Get("accounts", "u100")
	if !ok || value != "alice" {
		t.Fatalf("value = %q ok=%v", value, ok)
	}
}
