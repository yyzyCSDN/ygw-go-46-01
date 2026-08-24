package model

// Plan is the cached execution plan produced by the parser.  It binds a
// statement to the table schema observed at a specific metadata version so
// stale plans can be detected after DDL changes.
type Plan struct {
	Statement    Statement
	Columns      []string
	SchemaVersion uint64
}

// HasColumn reports whether the plan exposes a column.
func (p *Plan) HasColumn(name string) bool {
	for _, column := range p.Columns {
		if column == name {
			return true
		}
	}
	return false
}
