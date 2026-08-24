package verifycase

import (
	"testing"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
	"dbproxy/internal/rw"
)

func TestReadRouteSkipsFailedReplica(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{
			{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp},
			{ID: "r1", Addr: "r1:3306", Role: "replica", Status: model.InstanceUp},
		},
	})
	r := rw.New(metaStore)
	mark := model.WriteMark{SessionID: "s1"}
	first, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if err := metaStore.SetInstanceStatus("r0", model.InstanceDown); err != nil {
		t.Fatal(err)
	}
	second, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if second == "r0:3306" {
		t.Fatalf("read still routed to failed replica after failover")
	}
	if second == first {
		t.Fatalf("read routing did not react to the failover")
	}
}
