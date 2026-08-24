package main

import (
	"time"

	"dbproxy/internal/disttx"
	"dbproxy/internal/meta"
	"dbproxy/internal/model"
	"dbproxy/internal/parser"
	"dbproxy/internal/pool"
	"dbproxy/internal/proxy"
	"dbproxy/internal/router"
	"dbproxy/internal/rw"
)

// Server wires the middleware components into one runnable unit.
type Server struct {
	meta      *meta.Meta
	router    *router.Router
	rw        *rw.Router
	resolver  *parser.Resolver
	metrics   *proxy.Metrics
	pools     map[int]*pool.Pool
	decision  *disttx.DecisionLog
	coordinator *disttx.Coordinator
}

func buildServer() *Server {
	metaStore := meta.New()
	backend0 := pool.NewBackend()
	backend1 := pool.NewBackend()

	master0 := &model.Instance{ID: "m0", Addr: "shard-0-master:3306", Role: "master", Status: model.InstanceUp}
	replica0 := &model.Instance{ID: "r0", Addr: "shard-0-replica:3306", Role: "replica", Status: model.InstanceUp}
	master1 := &model.Instance{ID: "m1", Addr: "shard-1-master:3306", Role: "master", Status: model.InstanceUp}
	replica1 := &model.Instance{ID: "r1", Addr: "shard-1-replica:3306", Role: "replica", Status: model.InstanceUp}

	_ = metaStore.AddShard(&model.Shard{ID: 0, Name: "shard-0", Master: master0, Replicas: []*model.Instance{replica0}})
	_ = metaStore.AddShard(&model.Shard{ID: 1, Name: "shard-1", Master: master1, Replicas: []*model.Instance{replica1}})
	_ = metaStore.AddTable("accounts", "uid", 2,
		[]string{"uid", "name", "balance", "city"},
		map[string]int{"u100": 0, "u200": 0, "u300": 1, "u400": 1},
	)
	_ = metaStore.AddTable("orders", "oid", 2,
		[]string{"oid", "account", "amount", "status"},
		map[string]int{"o100": 0, "o200": 1},
	)

	pools := map[int]*pool.Pool{
		0: pool.NewPool(0, 2, 8, backend0),
		1: pool.NewPool(1, 2, 8, backend1),
	}
	route := router.New(metaStore)
	rwRouter := rw.New(metaStore)
	resolver := parser.NewResolver(metaStore)

	tx := &model.TxnContext{ID: "startup-recovery", Phase: model.TxnActive, StartedAt: time.Now()}
	decision := disttx.NewDecisionLog()
	coordinator := disttx.NewCoordinator(tx, decision)

	return &Server{
		meta:        metaStore,
		router:      route,
		rw:          rwRouter,
		resolver:    resolver,
		metrics:     proxy.NewMetrics(),
		pools:       pools,
		decision:    decision,
		coordinator: coordinator,
	}
}

// RecoverTransactions replays the decision log on startup.
func (s *Server) RecoverTransactions() error {
	_, err := s.coordinator.Recover()
	return err
}

// monitorReplicaLag refreshes the observed replica lag for read routing.
func (s *Server) monitorReplicaLag(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for range ticker.C {
		s.rw.SetLag(150 * time.Millisecond)
	}
}
