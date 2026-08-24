package verifycase

import (
	"testing"
	"time"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
	"dbproxy/internal/rw"
)

func TestReadYourWritesAfterCommit(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:   0,
		Name: "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
		Replicas: []*model.Instance{
			{ID: "r0", Addr: "r0:3306", Role: "replica", Status: model.InstanceUp},
		},
	})
	_ = metaStore.AddTable("accounts", "uid", 1, []string{"uid", "name"}, map[string]int{"u100": 0})
	r := rw.New(metaStore)
	r.SetLag(2 * time.Second)
	mark := model.WriteMark{SessionID: "s1", LastWrite: time.Now(), ReplicaLag: 2 * time.Second}
	addr, err := r.RouteRead(0, mark)
	if err != nil {
		t.Fatal(err)
	}
	if addr == "r0:3306" {
		t.Fatalf("read routed to lagging replica right after a write")
	}
	if addr != "m0:3306" {
		t.Fatalf("expected master fallback, got %q", addr)
	}
}
