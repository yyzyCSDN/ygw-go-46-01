package parser

import (
	"dbproxy/internal/meta"
	"dbproxy/internal/model"
)

// Resolver turns SQL text into a plan, consulting metadata for the schema.
type Resolver struct {
	parser *Parser
	meta   *meta.Meta
	cache  *Cache
}

// NewResolver creates a resolver wired to metadata and a plan cache.
func NewResolver(metaStore *meta.Meta) *Resolver {
	return &Resolver{parser: New(), meta: metaStore, cache: NewCache()}
}

// Resolve parses SQL and returns a plan valid at the current schema version.
func (r *Resolver) Resolve(text string) (*model.Plan, error) {
	stmt, err := r.parser.ParseStatement(text)
	if err != nil {
		return nil, err
	}
	if stmt.Kind == model.KindDDL {
		plan := BuildPlan(stmt, stmt.Columns, r.meta.DDLVersion())
		return plan, nil
	}
	schemaVersion := r.meta.DDLVersion()
	if cached, ok := r.cache.Lookup(stmt.Table, schemaVersion); ok {
		return cached, nil
	}
	columns, err := r.meta.Columns(stmt.Table)
	if err != nil {
		return nil, err
	}
	plan := BuildPlan(stmt, columns, schemaVersion)
	r.cache.Put(stmt.Table, plan, schemaVersion)
	return plan, nil
}

// Invalidate drops every cached plan after a DDL.
func (r *Resolver) Invalidate() {
	r.cache.Invalidate()
}

// CacheLen exposes the number of cached plans for diagnostics.
func (r *Resolver) CacheLen() int {
	return r.cache.Len()
}
