package parser

import (
	"testing"

	"dbproxy/internal/model"
)

func TestParseSelect(t *testing.T) {
	p := New()
	stmt, err := p.ParseStatement("SELECT uid, name FROM accounts WHERE uid = u100")
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != model.KindSelect {
		t.Fatalf("kind = %s", stmt.Kind)
	}
	if stmt.Table != "accounts" {
		t.Fatalf("table = %s", stmt.Table)
	}
	if stmt.WhereVal != "u100" {
		t.Fatalf("where value = %q", stmt.WhereVal)
	}
}

func TestParseInsertShardValue(t *testing.T) {
	p := New()
	stmt, err := p.ParseStatement("INSERT INTO accounts VALUES (u300, bob, 50, shanghai)")
	if err != nil {
		t.Fatal(err)
	}
	if stmt.ShardVal != "u300" {
		t.Fatalf("shard value = %q", stmt.ShardVal)
	}
}

func TestParseAlterAddsColumn(t *testing.T) {
	p := New()
	stmt, err := p.ParseStatement("ALTER TABLE accounts ADD COLUMN email")
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != model.KindDDL || len(stmt.Columns) != 1 || stmt.Columns[0] != "email" {
		t.Fatalf("ddl parse = %+v", stmt)
	}
}
