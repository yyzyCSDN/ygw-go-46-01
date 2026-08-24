package proxy

import (
	"fmt"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
)

// applyStatement executes a normalized statement against a connection.
func applyStatement(conn *pool.Conn, stmt *model.Statement) (*model.Result, error) {
	switch stmt.Kind {
	case model.KindSelect:
		rows := conn.VisibleRows(stmt.Table)
		result := &model.Result{Columns: append([]string(nil), stmt.Columns...)}
		for _, row := range rows {
			if stmt.WhereVal != "" && row.Key != stmt.WhereVal {
				continue
			}
			result.Rows = append(result.Rows, model.Row{row.Key: row.Value})
		}
		result.Affected = len(result.Rows)
		return result, nil
	case model.KindInsert, model.KindUpdate:
		if stmt.ShardVal == "" {
			return nil, fmt.Errorf("proxy: write on %s needs a shard key value", stmt.Table)
		}
		conn.Set(stmt.Table, stmt.ShardVal, valueOf(stmt))
		return &model.Result{Affected: 1}, nil
	case model.KindDelete:
		conn.Delete(stmt.Table, stmt.WhereVal)
		return &model.Result{Affected: 1}, nil
	default:
		return nil, fmt.Errorf("proxy: statement kind %s is not executable here", stmt.Kind)
	}
}

func valueOf(stmt *model.Statement) string {
	if stmt.Value != "" {
		return stmt.Value
	}
	if len(stmt.Columns) > 1 {
		return stmt.Columns[1]
	}
	return stmt.ShardVal
}
