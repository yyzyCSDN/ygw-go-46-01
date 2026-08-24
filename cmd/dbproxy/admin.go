package main

import (
	"encoding/json"
	"net/http"

	"dbproxy/internal/model"
)

type failoverRequest struct {
	InstanceID string `json:"instance_id"`
	Status     string `json:"status"`
	ConnID     int    `json:"conn_id"`
}

// handleFailover changes the health state of an instance so read routing and
// the console observe failover immediately.
func (s *Server) handleFailover(w http.ResponseWriter, r *http.Request) {
	var request failoverRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	status, ok := parseStatus(request.Status)
	if !ok {
		http.Error(w, "unknown status", http.StatusBadRequest)
		return
	}
	if err := s.meta.SetInstanceStatus(request.InstanceID, status); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if request.ConnID > 0 {
		for _, p := range s.pools {
			if _, err := p.BreakByID(request.ConnID); err == nil {
				break
			}
		}
	}
	writeJSON(w, map[string]string{"instance": request.InstanceID, "status": status.String()})
}

func parseStatus(value string) (model.InstanceStatus, bool) {
	switch value {
	case "up":
		return model.InstanceUp, true
	case "suspect":
		return model.InstanceSuspect, true
	case "down":
		return model.InstanceDown, true
	default:
		return 0, false
	}
}

// handleConsole serves the management console page.
func (s *Server) handleConsole(w http.ResponseWriter, r *http.Request) {
	http.ServeFile(w, r, "web/console.html")
}

// routes registers the HTTP API and the console page.
func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/api/query", s.handleQuery)
	mux.HandleFunc("/api/stats", s.handleStats)
	mux.HandleFunc("/api/failover", s.handleFailover)
	mux.HandleFunc("/console", s.handleConsole)
	return mux
}
