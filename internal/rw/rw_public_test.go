package rw

import (
	"testing"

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
