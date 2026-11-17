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

// Clone returns a copy that shares no memory with c. A nil clock stays nil.
func (c VClock) Clone() VClock {
	if c == nil {
		return nil
	}
	out := make(VClock, len(c))
	for node, counter := range c {
		out[node] = counter
	}
	return out
}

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
// Objects are values: never modify an Object (or its map and slices) in
// place. Build a new one instead. As a second line of defence, simnet and the
// Storage implementations Clone every Object that crosses them, so that no
// two nodes, and no node and its Storage, ever share memory. The operations
// on Objects live in package dvv.
type Object struct {
	Siblings []Sibling
	Clock    VClock
}

// Clone returns a deep copy: the Siblings slice, every Value, and the Clock
// are all fresh. Nil slices and a nil Clock stay nil.
func (o Object) Clone() Object {
	out := Object{Clock: o.Clock.Clone()}
	if o.Siblings != nil {
		out.Siblings = make([]Sibling, len(o.Siblings))
		for i, s := range o.Siblings {
			out.Siblings[i] = s.Clone()
		}
	}
	return out
}

// Clone returns a copy of s with its own Value bytes.
func (s Sibling) Clone() Sibling {
	out := Sibling{Dot: s.Dot}
	if s.Value != nil {
		out.Value = append([]byte{}, s.Value...)
	}
	return out
}
