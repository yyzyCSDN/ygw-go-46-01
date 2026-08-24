package model

// InstanceStatus describes the availability of a backend instance as seen by
// the metadata layer.  Failover transitions move an instance from Up to
// Down/Suspect; read routing must observe those transitions immediately.
type InstanceStatus int

const (
	InstanceUp InstanceStatus = iota
	InstanceSuspect
	InstanceDown
)

func (s InstanceStatus) String() string {
	switch s {
	case InstanceUp:
		return "up"
	case InstanceSuspect:
		return "suspect"
	case InstanceDown:
		return "down"
	default:
		return "unknown"
	}
}

// Instance describes one physical backend endpoint.
type Instance struct {
	ID     string
	Addr   string
	Role   string
	Status InstanceStatus
}

// Shard groups the physical instances that serve one logical shard.  The
// master handles writes; replicas serve reads when their lag is acceptable.
type Shard struct {
	ID       int
	Name     string
	Master   *Instance
	Replicas []*Instance
}

// MasterAddr returns the master address, or empty when the shard has none.
func (s *Shard) MasterAddr() string {
	if s.Master == nil {
		return ""
	}
	return s.Master.Addr
}

// ReplicaAddr returns the address of the i-th replica.
func (s *Shard) ReplicaAddr(i int) string {
	if i < 0 || i >= len(s.Replicas) {
		return ""
	}
	return s.Replicas[i].Addr
}

// TableInfo describes the sharding rules for one logical table.
type TableInfo struct {
	Name      string
	ShardKey  string
	ShardCount int
	Columns   []string
	Shards    map[string]int
	Version   uint64
}

// HasColumn reports whether the table exposes a column.
func (t *TableInfo) HasColumn(name string) bool {
	for _, column := range t.Columns {
		if column == name {
			return true
		}
	}
	return false
}
