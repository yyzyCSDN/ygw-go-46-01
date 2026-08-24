package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"dbproxy/internal/model"
	"dbproxy/internal/pool"
	"dbproxy/internal/proxy"
)

type queryRequest struct {
	SQL string `json:"sql"`
}

type queryResponse struct {
	Shard    int            `json:"shard"`
	Affected int            `json:"affected"`
	Columns  []string       `json:"columns"`
	Rows     []model.Row    `json:"rows"`
	Stats    map[string]int64 `json:"stats"`
}

// handleQuery parses and executes one SQL statement over the proxy session.
func (s *Server) handleQuery(w http.ResponseWriter, r *http.Request) {
	var request queryRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, fmt.Sprintf("bad request: %v", err), http.StatusBadRequest)
		return
	}
	request.SQL = strings.TrimSpace(request.SQL)
	if request.SQL == "" {
		http.Error(w, "empty sql", http.StatusBadRequest)
		return
	}
	stmt, err := s.resolver.Resolve(request.SQL)
	if err != nil {
		http.Error(w, fmt.Sprintf("parse failed: %v", err), http.StatusBadRequest)
		return
	}
	if stmt.Statement.Kind == model.KindDDL {
		if err := s.meta.ApplyDDL(stmt.Statement.Table, stmt.Statement.Columns); err != nil {
			http.Error(w, fmt.Sprintf("ddl failed: %v", err), http.StatusBadRequest)
			return
		}
		s.resolver.Invalidate()
		writeJSON(w, queryResponse{Stats: s.metrics.Snapshot()})
		return
	}
	session := proxy.NewSession(r.RemoteAddr, s.router, s.pools)
	result, err := session.Execute(&stmt.Statement)
	if err != nil {
		http.Error(w, fmt.Sprintf("execute failed: %v", err), http.StatusBadRequest)
		return
	}
	writeJSON(w, queryResponse{
		Shard:    stmtShard(session, &stmt.Statement),
		Affected: result.Affected,
		Columns:  result.Columns,
		Rows:     result.Rows,
		Stats:    s.metrics.Snapshot(),
	})
}

func stmtShard(session *proxy.Session, stmt *model.Statement) int {
	shard, err := session.RouteFor(stmt)
	if err != nil {
		return -1
	}
	return shard
}

// handleHealth reports liveness plus pool health.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	healthy := true
	details := make(map[string]any)
	for shardID, p := range s.pools {
		stats := p.Stats()
		details[fmt.Sprintf("shard-%d", shardID)] = stats.Describe()
		if !stats.Healthy() {
			healthy = false
		}
		for _, connID := range p.IdleIDs() {
			if dup := p.DuplicateCount(connID); dup > 1 {
				healthy = false
				details[fmt.Sprintf("shard-%d-dup-conn-%d", shardID, connID)] = dup
			}
		}
	}
	details["meta_version"] = s.meta.Version()
	details["ddl_version"] = s.meta.DDLVersion()
	status := http.StatusOK
	if !healthy {
		status = http.StatusServiceUnavailable
	}
	w.WriteHeader(status)
	writeJSON(w, map[string]any{"ok": healthy, "details": details})
}

// handleStats exposes proxy and pool metrics for the console.
func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	payload := map[string]any{
		"metrics":    s.metrics.Snapshot(),
		"routeCache": s.router.CacheLen(),
		"planCache":  s.resolver.CacheLen(),
		"pools":      poolStats(s.pools),
	}
	writeJSON(w, payload)
}

func poolStats(pools map[int]*pool.Pool) map[string]any {
	result := make(map[string]any)
	for shardID, p := range pools {
		result[fmt.Sprintf("shard-%d", shardID)] = p.Stats().Describe()
	}
	return result
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(payload)
}
