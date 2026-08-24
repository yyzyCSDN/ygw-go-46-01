package rw

import (
	"testing"
	"time"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
)

func TestRouteWriteUsesMaster(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp}},
	})
	r := New(metaStore)
	addr, err := r.RouteWrite(0)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "m0:3306" {
		t.Fatalf("master = %q", addr)
	}
}

func TestRouteReadUsesReplicaWhenCaughtUp(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp}},
	})
	r := New(metaStore)
	mark := model.WriteMark{SessionID: "s1"}
	addr, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "r0:3306" {
		t.Fatalf("expected replica for caught-up read, got %q", addr)
	}
}

// TestRouteReadHitsMasterRightAfterWrite covers the read-your-writes bug: a
// session that just committed a write must read the master until the observed
// replica lag has elapsed since the write, instead of being routed to a
// replica that has not replayed the write yet.
func TestRouteReadHitsMasterRightAfterWrite(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp}},
	})
	r := New(metaStore)
	r.SetLag(150 * time.Millisecond)

	mark := model.WriteMark{SessionID: "s1", LastWrite: time.Now()}
	addr, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "m0:3306" {
		t.Fatalf("expected master for read-your-writes, got %q", addr)
	}
}

// TestRouteReadReturnsToReplicaAfterLagElapsed verifies the session escapes
// read-your-writes routing once enough time has passed since the write for the
// replica lag to have been absorbed.
func TestRouteReadReturnsToReplicaAfterLagElapsed(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp}},
	})
	r := New(metaStore)
	r.SetLag(150 * time.Millisecond)

	mark := model.WriteMark{SessionID: "s1", LastWrite: time.Now().Add(-300 * time.Millisecond)}
	addr, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if addr != "r0:3306" {
		t.Fatalf("expected replica after lag elapsed, got %q", addr)
	}
}
