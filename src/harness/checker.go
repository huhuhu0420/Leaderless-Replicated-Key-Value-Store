package harness

import "dynamo/core"

// Violation is one place where a run broke a specification property.
type Violation struct {
	Property string // "1", "2a", "3a", "4"
	Key      string
	Detail   string
	Ops      []Op // the operations that witness it
}

// CheckReadYourWrites checks property 1. Call it only for strict-quorum runs
// (cfg.Strict()).
//
// For every OK Put p and every OK Get g on the same key with p.End <= g.Start:
// g.RetCtx must cover p.Dot. (Covered and present in g.Siblings: g returned
// the value. Covered and absent: a dominating write replaced it.)
func CheckReadYourWrites(h *History) []Violation {
	panic("TODO")
}

// CheckWriteSafety checks property 2a at the moment it is called: for every
// OK Put, at least W replicas hold an Object whose Clock covers its Dot.
// Puts with Outcome Failed or Unknown are deliberately not constrained: zero,
// some, or all N replicas may hold them (property 2c).
func CheckWriteSafety(h *History, c *Cluster) []Violation {
	panic("TODO")
}

// CheckNoLostWrites checks property 4. A value seen as a sibling may be
// missing from a later Get only if some Put (of any Outcome) was issued with
// a Ctx covering its Dot. In particular, two OK Puts where neither Ctx covers
// the other's Dot must both be returned until such a Put exists.
func CheckNoLostWrites(h *History) []Violation {
	panic("TODO")
}

// CheckConverged checks property 3: every replica of each key holds
// dvv.Equal Objects. Call it after healing, restarting everything, reading
// each key once (3a), and letting the network go idle.
func CheckConverged(c *Cluster, keys []string) []Violation {
	panic("TODO")
}

// IsUnavailable is a helper for the "too many failures" test: it reports
// whether every Put in h ended Failed or Unknown.
func IsUnavailable(h *History) bool {
	for _, op := range h.Ops {
		if op.Kind == OpPut && op.Outcome == core.OK {
			return false
		}
	}
	return true
}
