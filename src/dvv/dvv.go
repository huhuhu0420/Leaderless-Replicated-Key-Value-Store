// Package dvv implements dotted version vectors over core.Object.
// Everything here is a pure function: no I/O, no time, no shared state.
// Inputs are never modified.
package dvv

import "dynamo/core"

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
	panic("TODO")
}

// Sync merges two states of the same key. A sibling survives iff both sides
// have it, or the side that lacks it has a Clock that does not cover its Dot.
// The resulting Clock is Merge(a.Clock, b.Clock).
//
// Sync must be commutative, associative and idempotent; the unit tests should
// check all three on random inputs.
func Sync(a, b core.Object) core.Object {
	panic("TODO")
}

// Merge returns the pointwise maximum of two clocks.
func Merge(a, b core.VClock) core.VClock {
	panic("TODO")
}

// Equal reports whether two replicas hold the same state for a key: the same
// set of Dots (in any order) and the same Clock. Used to decide whether read
// repair is needed and by the convergence checker (property 3).
func Equal(a, b core.Object) bool {
	panic("TODO")
}
