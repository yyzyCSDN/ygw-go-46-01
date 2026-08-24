package verifycase

import (
	"testing"

	"dbproxy/internal/meta"
	"dbproxy/internal/parser"
)

func TestPlanCacheInvalidatedOnDDL(t *testing.T) {
	metaStore := meta.New()
	_ = metaStore.AddTable("accounts", "uid", 2, []string{"uid", "name"}, map[string]int{"u100": 0})
	resolver := parser.NewResolver(metaStore)
	plan1, err := resolver.Resolve("SELECT uid, name FROM accounts")
	if err != nil {
		t.Fatal(err)
	}
	if !plan1.HasColumn("uid") {
		t.Fatalf("plan 1 is missing uid")
	}
	if err := metaStore.ApplyDDL("accounts", []string{"email"}); err != nil {
		t.Fatal(err)
	}
	plan2, err := resolver.Resolve("SELECT uid, name, email FROM accounts")
	if err != nil {
		t.Fatal(err)
	}
	if !plan2.HasColumn("email") {
		t.Fatalf("new column missing after DDL: plan cache served a stale plan")
	}
}
