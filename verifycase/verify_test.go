package verifycase

import (
	"testing"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
	"dbproxy/internal/router"
)

func TestRouteCacheInvalidatedOnMetaChange(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddShard(&model.Shard{
		ID:     0,
		Name:   "shard-0",
		Master: &model.Instance{ID: "m0", Addr: "m0:3306", Role: "master", Status: model.InstanceUp},
	})
	_ = metaStore.AddShard(&model.Shard{
		ID:     1,
		Name:   "shard-1",
		Master: &model.Instance{ID: "m1", Addr: "m1:3306", Role: "master", Status: model.InstanceUp},
	})
	_ = metaStore.AddTable("accounts", "uid", 2, []string{"uid", "name"}, map[string]int{"u100": 0})
	r := router.New(metaStore)
	shard, err := r.Route("accounts", "u100")
	if err != nil {
		t.Fatal(err)
	}
	if shard != 0 {
		t.Fatalf("initial shard = %d", shard)
	}
	if err := metaStore.RenameShardMapping("accounts", "u100", 1); err != nil {
		t.Fatal(err)
	}
	shard, err = r.Route("accounts", "u100")
	if err != nil {
		t.Fatal(err)
	}
	if shard != 1 {
		t.Fatalf("route cache still served old shard %d after mapping change", shard)
	}
}
