package harness

import (
	"bytes"
	"fmt"
	"strings"

	"dynamo/core"
	"dynamo/dvv"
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

// CheckNoLostWrites checks property 4. It has two parts:
//   - checkNotLost: a value must not disappear without a reason.
//   - checkDominates: a value that was replaced must disappear.
//
// Each part catches a different kind of bug.
func CheckNoLostWrites(h *History) []Violation {
	return append(checkNotLost(h), checkDominates(h)...)
}

// write is a write that the checker knows about.
type write struct {
	dot     core.Dot
	witness Op // the op that told us about this write
}

// knownWrites lists the known writes of each key.
// The writes are kept in the order they were first seen.
func knownWrites(h *History) map[string][]write {
	known := make(map[string][]write)
	add := func(key string, d core.Dot, witness Op) {
		for _, w := range known[key] {
			if w.dot == d {
				return // already known
			}
		}
		known[key] = append(known[key], write{d, witness})
	}
	for _, op := range h.Ops {
		if op.Outcome != core.OK {
			continue
		}
		switch op.Kind {
		case OpPut:
			// An OK Put tells us its Dot directly.
			add(op.Key, op.Dot, op)
		case OpGet:
			// We do not know the Dot of a failed Put.
			// We learn it when a Get returns its value.
			for _, s := range op.Siblings {
				add(op.Key, s.Dot, op)
			}
		}
	}
	return known
}

// checkNotLost finds values that disappeared without a reason.
// It checks every OK Get against every known write.
func checkNotLost(h *History) []Violation {
	known := knownWrites(h)
	var out []Violation
	for _, g := range h.Ops {
		if g.Kind != OpGet || g.Outcome != core.OK {
			continue
		}
		// We do not compare times here.
		// We only ask: has g heard of w? (Does g.RetCtx cover w's Dot?)
		for _, w := range known[g.Key] {
			// g has not heard of w:
			// 1) w came after g
			// 2) w and g overlapped,
			// 3) read stale replicas. (checked by property 1)
			// skipping these cases keeps this check valid for R+W <= N too.
			if !g.RetCtx.Covers(w.dot) {
				continue
			}
			// g knows the write and returned it: fine.
			if hasDot(g.Siblings, w.dot) {
				continue
			}
			// g knows the write but dropped it: fine only if a Put that
			// saw it had been issued by then. (because such Put can overwrite it already)
			if replaced(h, g, w.dot) {
				continue
			}
			out = append(out, Violation{
				Property: "4",
				Key:      g.Key,
				Detail: fmt.Sprintf("get by %s at %v knew dot %s:%d but did not return it. No put had replaced it.",
					g.Client, g.Start, w.dot.Node, w.dot.Counter),
				Ops: []Op{w.witness, g},
			})
		}
	}
	return out
}

// replaced reports whether some Put on the same key had seen d (its Ctx
// covers d) and was sent before g ended. Only such a Put may replace d.
func replaced(h *History, g Op, d core.Dot) bool {
	for _, p := range h.Ops {
		// Any Outcome counts, not just OK: a failed or timed-out Put may
		// still have been stored on some replicas (property 2c).
		if p.Kind != OpPut || p.Key != g.Key {
			continue
		}
		// Only a Put whose writer had seen d may replace it.
		if !p.Ctx.Covers(d) {
			continue
		}
		// A Put sent after g ended cannot explain what g returned.
		if p.Start > g.End {
			continue
		}
		return true
	}
	return false
}

// checkDominates checks that a Put really replaces the old values it saw.
//
//	s -> p -> g
//
//	s: an old value
//	p: a Put that saw s (p.Ctx covers s), so p replaced s
//	g: a Get that returned p's value
//
// Then g must not return s too.
func checkDominates(h *History) []Violation {
	var out []Violation
	for _, p := range h.Ops {
		// Any Outcome counts, not just OK.
		// If we can see a failed Put's value, it was stored.
		if p.Kind != OpPut {
			continue
		}
		for _, g := range h.Ops { // ok get with same key
			if g.Kind != OpGet || g.Outcome != core.OK || g.Key != p.Key {
				continue
			}
			// Skip g if it did not return p's value.
			// g may have read old replicas that do not have p yet.
			own, ok := findPut(p, g.Siblings)
			if !ok {
				continue
			}
			// Does g still return a value s that p replaced?
			for _, s := range g.Siblings {
				if s.Dot != own && p.Ctx.Covers(s.Dot) {
					out = append(out, Violation{
						Property: "4",
						Key:      p.Key,
						Detail: fmt.Sprintf("get by %s at %v returned dot %s:%d and dot %s:%d together. But put by %s (dot %s:%d) had replaced dot %s:%d.",
							g.Client, g.Start, own.Node, own.Counter, s.Dot.Node, s.Dot.Counter,
							p.Client, own.Node, own.Counter, s.Dot.Node, s.Dot.Counter),
						Ops: []Op{p, g},
					})
				}
			}
		}
	}
	return out
}

// findPut looks for p's value in ss.
// If it finds it, it returns the Dot of that value.
func findPut(p Op, ss []core.Sibling) (core.Dot, bool) {
	for _, s := range ss {
		// An OK Put is matched by its Dot.
		if p.Outcome == core.OK && s.Dot == p.Dot {
			return s.Dot, true
		}
		// For a failed Put we do not know the Dot, so we match its Value.
		// This works because tests give every Put a unique Value.
		if p.Outcome != core.OK && p.Value != nil && bytes.Equal(s.Value, p.Value) {
			return s.Dot, true
		}
	}
	return core.Dot{}, false
}

// hasDot reports whether a value in ss has the Dot d.
func hasDot(ss []core.Sibling, d core.Dot) bool {
	for _, s := range ss {
		if s.Dot == d {
			return true
		}
	}
	return false
}

// CheckConverged checks property 3: the N replicas of a key hold the same
// data.
//
// Call it at the end of a test, after these steps: heal the network,
// restart every node, read each key once, and run until the network is
// idle. It reports at most one Violation per key.
func CheckConverged(c *Cluster, keys []string) []Violation {
	var out []Violation
	for _, k := range keys {
		reps := c.Replicas(k) // only the key's N replicas must agree
		objs := make([]core.Object, len(reps))
		for i, id := range reps {
			// Read Storage directly, so a crashed replica counts too.
			// If a replica stores nothing, use the empty Object.
			objs[i], _ = c.Stored(id, k)
		}
		// Compare everyone with the first replica.
		for i := 1; i < len(objs); i++ {
			if !dvv.Equal(objs[0], objs[i]) {
				out = append(out, Violation{
					Property: "3a",
					Key:      k,
					Detail:   "replicas differ: " + describe(reps, objs),
				})
				break // one report per key is enough
			}
		}
	}
	return out
}

// describe lists what each replica holds, e.g.
// "n1={n1:1 n1:2} clock=map[n1:2]; n2={} clock=map[]".
func describe(ids []core.NodeID, objs []core.Object) string {
	var b strings.Builder
	for i, id := range ids {
		if i > 0 {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "%s={", id)
		for j, s := range objs[i].Siblings {
			if j > 0 {
				b.WriteString(" ")
			}
			fmt.Fprintf(&b, "%s:%d", s.Dot.Node, s.Dot.Counter)
		}
		fmt.Fprintf(&b, "} clock=%v", objs[i].Clock)
	}
	return b.String()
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
