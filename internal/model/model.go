package model

// StatementKind classifies a parsed SQL statement into the operation families
// the proxy understands.  DDL statements are routed to metadata, everything
// else is routed to a backend shard.
type StatementKind int

const (
	KindSelect StatementKind = iota
	KindInsert
	KindUpdate
	KindDelete
	KindDDL
)

func (k StatementKind) String() string {
	switch k {
	case KindSelect:
		return "select"
	case KindInsert:
		return "insert"
	case KindUpdate:
		return "update"
	case KindDelete:
		return "delete"
	case KindDDL:
		return "ddl"
	default:
		return "unknown"
	}
}

// Statement is the normalized representation produced by the parser.  It
// carries the sharding inputs (table and shard key value) plus the columns
// involved so downstream components never need to re-lex SQL text.
type Statement struct {
	Text     string
	Kind     StatementKind
	Table    string
	Columns  []string
	ShardCol string
	ShardVal string
	WhereCol string
	WhereVal string
	Value    string
	Limit    int
	Offset   int
}

// IsWrite reports whether the statement mutates backend state.
func (s *Statement) IsWrite() bool {
	switch s.Kind {
	case KindInsert, KindUpdate, KindDelete:
		return true
	default:
		return false
	}
}

// IsQuery reports whether the statement is a read.
func (s *Statement) IsQuery() bool {
	return s.Kind == KindSelect
}

// Row is a single backend result row keyed by column name.
type Row map[string]string

// Result is the outcome of executing a statement on a backend.
type Result struct {
	Affected int
	Columns  []string
	Rows     []Row
}
