package core

// Dot identifies exactly one write: the Counter-th write coordinated by Node
// for a given key. No two writes to the same key may ever share a Dot.
type Dot struct {
	Node    NodeID
	Counter uint64
}

// VClock maps a coordinator to the highest Counter known from it. It is also
// the causal context (ctx) handed to clients by Get and passed back in Put.
// A nil VClock is the empty context.
type VClock map[NodeID]uint64

// Covers reports whether the write identified by d is already known to c.
func (c VClock) Covers(d Dot) bool { return c[d.Node] >= d.Counter }

// Sibling is one stored value together with the Dot of the write that made it.
type Sibling struct {
	Dot   Dot
	Value []byte
}

// Object is the complete state of one key on one replica.
//
// Invariant: Clock covers the Dot of every Sibling. A Dot that Clock covers
// but that is absent from Siblings was overwritten by a causally later write.
//
// Objects are values: never modify an Object (or its map and slices) after it
// has been stored or sent. Build a new one instead. The operations on Objects
// live in package dvv.
type Object struct {
	Siblings []Sibling
	Clock    VClock
}
