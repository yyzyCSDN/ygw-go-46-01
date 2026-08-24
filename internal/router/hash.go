package router

import "github.com/cespare/xxhash/v2"

func (h *Hasher) digest(input string) int {
	sum := xxhash.Sum64String(input)
	return int(sum & 0x7fffffff)
}

// Bucket is a stable hash bucket used by the rebalancing policy.
type Bucket struct {
	Table string
	Value string
	Hash  int
}

// BucketFor exposes the raw hash of a shard key for diagnostics.
func (h *Hasher) BucketFor(table, value string) Bucket {
	return Bucket{Table: table, Value: value, Hash: h.digest(table + ":" + value)}
}
