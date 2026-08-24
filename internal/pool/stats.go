package pool

import "fmt"

// Describe renders pool statistics for the admin console.
func (s Stats) Describe() string {
	return fmt.Sprintf("total=%d idle=%d checked=%d broken=%d", s.Total, s.Idle, s.Checked, s.Broken)
}

// Healthy reports whether every connection is usable.
func (s Stats) Healthy() bool {
	return s.Broken == 0 && s.Total > 0
}
