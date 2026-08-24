package meta

import (
	"dbproxy/internal/model"
)

// SetInstanceStatus updates the health state of an instance.  Read routing
// relies on observing this change before dispatching reads to replicas.
func (m *Meta) SetInstanceStatus(id string, status model.InstanceStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	instance, ok := m.instances[id]
	if !ok {
		return ErrUnknownTable
	}
	if instance.Status != status {
		instance.Status = status
		m.version++
	}
	return nil
}

// UpReplicas returns the addresses of replicas whose status is Up.
func (m *Meta) UpReplicas(shardID int) []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	shard, ok := m.shards[shardID]
	if !ok {
		return nil
	}
	result := make([]string, 0, len(shard.Replicas))
	for _, replica := range shard.Replicas {
		if replica.Status == model.InstanceUp {
			result = append(result, replica.Addr)
		}
	}
	return result
}

// HealthyMaster returns the master address if the master is not down.
func (m *Meta) HealthyMaster(shardID int) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	shard, ok := m.shards[shardID]
	if !ok {
		return "", ErrUnknownTable
	}
	if shard.Master == nil || shard.Master.Status == model.InstanceDown {
		return "", nil
	}
	return shard.Master.Addr, nil
}

// PromoteReplica promotes a replica to master and demotes the old master.
// Used by the failover flow; bumps the version so caches observe the change.
func (m *Meta) PromoteReplica(shardID int, replicaID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	shard, ok := m.shards[shardID]
	if !ok {
		return ErrUnknownTable
	}
	var promoted *model.Instance
	rest := make([]*model.Instance, 0, len(shard.Replicas))
	for _, replica := range shard.Replicas {
		if replica.ID == replicaID {
			promoted = replica
		} else {
			rest = append(rest, replica)
		}
	}
	if promoted == nil {
		return ErrUnknownTable
	}
	if shard.Master != nil {
		shard.Master.Status = model.InstanceDown
	}
	promoted.Status = model.InstanceUp
	shard.Replicas = rest
	shard.Master = promoted
	m.version++
	return nil
}
