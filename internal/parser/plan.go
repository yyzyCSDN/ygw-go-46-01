package parser

import (
	"dbproxy/internal/model"
)

// BuildPlan resolves a statement against a column list and attaches the
// schema version observed at plan time.
func BuildPlan(stmt model.Statement, columns []string, schemaVersion uint64) *model.Plan {
	resolved := make([]string, 0, len(columns))
	known := make(map[string]bool, len(columns))
	for _, column := range columns {
		known[column] = true
	}
	for _, column := range stmt.Columns {
		if column == "*" {
			resolved = append(resolved, columns...)
			break
		}
		if known[column] {
			resolved = append(resolved, column)
		}
	}
	if len(resolved) == 0 {
		resolved = append(resolved, columns...)
	}
	return &model.Plan{
		Statement:     stmt,
		Columns:       resolved,
		SchemaVersion: schemaVersion,
	}
}
