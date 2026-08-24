package rw

import "dbproxy/internal/model"

// FailoverRoutes returns the full set of read candidates for a shard after
// filtering out instances the metadata marks as down.
func (r *Router) FailoverRoutes(shardID int) []string {
	shard, err := r.meta.Shard(shardID)
	if err != nil {
		return nil
	}
	candidates := make([]string, 0, len(shard.Replicas)+1)
	if shard.Master != nil && shard.Master.Status != model.InstanceDown {
		candidates = append(candidates, shard.Master.Addr)
	}
	for _, replica := range shard.Replicas {
		if replica.Status != model.InstanceDown {
			candidates = append(candidates, replica.Addr)
		}
	}
	return candidates
}

// Probe is a small helper the admin API uses to check routing state.
type Probe struct {
	ShardID   int
	Replicas  []string
	Master    string
	Version   uint64
}

// ProbeShard returns routing state for the admin console.
func (r *Router) ProbeShard(shardID int) (Probe, error) {
	shard, err := r.meta.Shard(shardID)
	if err != nil {
		return Probe{}, err
	}
	master := ""
	if shard.Master != nil {
		master = shard.Master.Addr
	}
	return Probe{
		ShardID:  shardID,
		Replicas: r.meta.UpReplicas(shardID),
		Master:   master,
		Version:  r.meta.Version(),
	}, nil
}
