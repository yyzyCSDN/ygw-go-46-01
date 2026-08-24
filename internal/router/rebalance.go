package router

// Rebalance is a helper the admin API uses to warm the route cache after a
// mapping change so the first request after the change is not a cold miss.
func (r *Router) Rebalance(table string, values []string) int {
	version := r.meta.Version()
	loaded := 0
	for _, value := range values {
		shard, err := r.Route(table, value)
		if err != nil {
			continue
		}
		r.cache.Put(table, value, shard, version)
		loaded++
	}
	return loaded
}
