// Package rw implements read/write splitting: writes go to the shard master,
// reads go to a replica when its lag satisfies the session write mark, and
// failover-aware routing skips instances the metadata marks as down.
package rw

import (
	"fmt"
	"time"

	"dbproxy/internal/meta"
	"dbproxy/internal/model"
)

// Router decides whether a read is served by the master or a replica.
type Router struct {
	meta     *meta.Meta
	lag      *LagTracker
	replicas map[int][]string
}

// New creates a read/write router.
func New(metaStore *meta.Meta) *Router {
	return &Router{meta: metaStore, lag: NewLagTracker(), replicas: make(map[int][]string)}
}

// RouteRead chooses the address for a read on a shard.  A session that wrote
// recently must read the master until replicas are observed to have caught
// up, otherwise the session would see stale data.
func (r *Router) RouteRead(shardID int, mark model.WriteMark) (string, error) {
	replicas, ok := r.replicas[shardID]
	if !ok {
		replicas = r.meta.UpReplicas(shardID)
		r.replicas[shardID] = replicas
	}
	if len(replicas) > 0 && r.withinLag(mark) {
		return replicas[0], nil
	}
	master, err := r.meta.HealthyMaster(shardID)
	if err != nil {
		return "", err
	}
	if master == "" {
		return "", fmt.Errorf("rw: shard %d has no healthy master", shardID)
	}
	return master, nil
}

// withinLag reports whether replicas have caught up with the session write
// mark.  A zero mark (no writes) is always caught up.
func (r *Router) withinLag(mark model.WriteMark) bool {
	if mark.LastWrite.IsZero() {
		return true
	}
	lag := r.lag.Current()
	if lag == 0 {
		return true
	}
	elapsed := time.Since(mark.LastWrite)
	return elapsed >= lag
}

// RouteWrite returns the master address for a shard.
func (r *Router) RouteWrite(shardID int) (string, error) {
	master, err := r.meta.HealthyMaster(shardID)
	if err != nil {
		return "", err
	}
	if master == "" {
		return "", fmt.Errorf("rw: shard %d has no healthy master", shardID)
	}
	return master, nil
}

// SetLag updates the observed replica lag used by read routing.
func (r *Router) SetLag(lag time.Duration) {
	r.lag.Set(lag)
}
