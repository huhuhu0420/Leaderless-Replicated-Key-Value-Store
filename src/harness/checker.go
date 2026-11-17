package harness

import (
	"fmt"

	"dynamo/core"
)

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
//
// Ops whose Outcome is not OK are skipped: a Failed or Unknown Put has no
// known Dot and promises nothing, and a Failed or Unknown Get returned
// nothing. Violations come out in History order, so a run with a fixed
// seed always reports them the same way.
func CheckReadYourWrites(h *History) []Violation {
	var out []Violation
	for _, p := range h.Ops {
		// Only OK Puts: a Failed or Unknown Put may be on any number of
		// replicas (property 2c), so a later Get may miss it.
		if p.Kind != OpPut || p.Outcome != core.OK {
			continue
		}
		for _, g := range h.Ops {
			// Only OK Gets on the same key
			if g.Kind != OpGet || g.Outcome != core.OK || g.Key != p.Key {
				continue
			}
			// p must end before g starts; overlapping ops have no order
			if p.End > g.Start {
				continue
			}
			if !g.RetCtx.Covers(p.Dot) {
				out = append(out, Violation{
					Property: "1",
					Key:      p.Key,
					Detail: fmt.Sprintf("get by %s at %v missed put by %s (dot %s:%d) that ended at %v",
						g.Client, g.Start, p.Client, p.Dot.Node, p.Dot.Counter, p.End),
					Ops: []Op{p, g},
				})
			}
		}
	}
	return out
}

// CheckWriteSafety checks property 2a at the moment it is called: for every
// OK Put, at least W replicas hold an Object whose Clock covers its Dot.
// Puts with Outcome Failed or Unknown are deliberately not constrained: zero,
// some, or all N replicas may hold them (property 2c).
//
// A replica counts if its Clock covers the Dot, even when the value itself
// was since replaced by a newer write: the write was stored and is
// accounted for. Only the key's N replicas are counted, and a crashed
// replica still counts, since its Storage survives the crash.
func CheckWriteSafety(h *History, c *Cluster) []Violation {
	var out []Violation
	for _, p := range h.Ops {
		if p.Kind != OpPut || p.Outcome != core.OK {
			continue
		}
		var holders []core.NodeID
		for _, id := range c.Replicas(p.Key) {
			if obj, ok := c.Stored(id, p.Key); ok && obj.Clock.Covers(p.Dot) {
				holders = append(holders, id)
			}
		}
		if len(holders) < c.Cfg.W {
			out = append(out, Violation{
				Property: "2a",
				Key:      p.Key,
				Detail: fmt.Sprintf("put by %s (dot %s:%d) is held by %v, want at least W=%d replicas",
					p.Client, p.Dot.Node, p.Dot.Counter, holders, c.Cfg.W),
				Ops: []Op{p},
			})
		}
	}
	return out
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
