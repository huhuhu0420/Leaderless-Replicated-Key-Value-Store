// Package dvv implements dotted version vectors over core.Object.
// Everything here is a pure function: no I/O, no time, no shared state.
// Inputs are never modified.
package dvv

import (
	"bytes"
	"dynamo/core"
	"maps"
)

// Put applies a client write at coordinator self and returns the new Object
// and the Dot assigned to the write. Only the coordinator calls it, on its
// own stored Object for the key (the zero Object if it has none).
//
//   - new Dot  = (self, max(o.Clock[self], ctx[self]) + 1)
//   - Siblings = siblings of o whose Dot ctx does not cover, plus the new one
//   - Clock    = Merge(o.Clock, ctx) with the new Dot added
//
// The Dot is unique as long as the caller persists the result before fanning
// it out (so the counter survives a restart) and does not interleave two Puts
// on the same key.
func Put(o core.Object, self core.NodeID, ctx core.VClock, value []byte) (core.Object, core.Dot) {
	newDot := core.Dot{
		Node:    self,
		Counter: max(ctx[self], o.Clock[self]) + 1,
	}
	newSiblings := []core.Sibling{}
	for _, sibling := range o.Siblings {
		if !ctx.Covers(sibling.Dot) {
			newSiblings = append(newSiblings, sibling)
		}
	}
	newSiblings = append(newSiblings, core.Sibling{
		Dot:   newDot,
		Value: bytes.Clone(value)})
	newObj := core.Object{
		Siblings: newSiblings,
		Clock:    Merge(o.Clock, ctx),
	}
	// current vector clock = current clock merge ctx and increment 1 for itself
	newObj.Clock[self] = newDot.Counter
	return newObj, newDot
}

// hasDot reports whether any sibling in list carries dot d.
func hasDot(list []core.Sibling, d core.Dot) bool {
	for _, s := range list {
		if s.Dot == d {
			return true
		}
	}
	return false
}

// Sync merges two states of the same key. A sibling survives iff both sides
// have it, or the side that lacks it has a Clock that does not cover its Dot.
// The resulting Clock is Merge(a.Clock, b.Clock).
//
// Sync must be commutative, associative and idempotent; the unit tests should
// check all three on random inputs.
func Sync(a, b core.Object) core.Object {
	out := core.Object{
		Clock: Merge(a.Clock, b.Clock),
	}
	// append a if b has this dot or b haven't seen it before
	for _, s := range a.Siblings {
		if hasDot(b.Siblings, s.Dot) || !b.Clock.Covers(s.Dot) {
			out.Siblings = append(out.Siblings, s)
		}
	}
	// append b if a haven't seen it before
	for _, s := range b.Siblings {
		if !a.Clock.Covers(s.Dot) {
			out.Siblings = append(out.Siblings, s)
		}
	}
	return out
}

// Merge returns the pointwise maximum of two clocks.
func Merge(a, b core.VClock) core.VClock {
	out := make(core.VClock, len(a)+len(b))
	maps.Copy(out, a)
	for node, counter := range b {
		if counter > out[node] {
			out[node] = counter
		}
	}
	return out
}

// hasSibling reports whether list holds a sibling with the same dot and value.
func hasSibling(list []core.Sibling, s core.Sibling) bool {
	for _, t := range list {
		if t.Dot == s.Dot && bytes.Equal(t.Value, s.Value) {
			return true
		}
	}
	return false
}

// Equal reports whether two replicas hold the same state for a key: the same
// set of Dots (in any order) and the same Clock. Used to decide whether read
// repair is needed and by the convergence checker (property 3).
func Equal(a, b core.Object) bool {
	clockEqual := maps.Equal(a.Clock, b.Clock)
	if !clockEqual {
		return false
	}
	if len(a.Siblings) != len(b.Siblings) {
		return false
	}
	// for each a sibling, check whether b has it
	for _, s := range a.Siblings {
		if !hasSibling(b.Siblings, s) {
			return false
		}
	}
	return true
}
