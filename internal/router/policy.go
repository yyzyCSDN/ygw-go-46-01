package router

// Policy carries routing knobs that operators can tune per deployment.
type Policy struct {
	// HashFallback enables hash-based routing when no explicit mapping exists.
	HashFallback bool
	// StrictMapping rejects statements without an explicit mapping.
	StrictMapping bool
}

// DefaultPolicy returns the standard routing policy.
func DefaultPolicy() *Policy {
	return &Policy{HashFallback: true, StrictMapping: false}
}

// Clone returns a copy of the policy.
func (p *Policy) Clone() *Policy {
	return &Policy{HashFallback: p.HashFallback, StrictMapping: p.StrictMapping}
}
