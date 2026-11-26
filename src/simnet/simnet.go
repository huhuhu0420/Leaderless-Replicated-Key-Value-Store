// Package simnet is a deterministic, single-threaded simulated network.
//
// All in-flight messages and timers sit in one event queue ordered by virtual
// time. Every random choice (drop, duplicate, delay) comes from one RNG
// seeded in New. Events scheduled for the same virtual time run in the order
// they were scheduled. A run is therefore fully determined by its seed and
// the sequence of calls the test makes. Nothing here may use goroutines, the
// wall clock, or map iteration order. Design notes: docs/design/simnet.md.
package simnet

import (
	"container/heap"
	"fmt"
	"math/rand"
	"time"

	"dynamo/core"
)

// ---- event queue ----

// eventKind says what an event does when it is taken off the queue.
type eventKind int

const (
	evDeliver eventKind = iota // deliver: a message arrives at its receiver
	evTimer                    // timer: a callback registered with After is due
)

// event is one pending item in the queue: a message still in flight, or a
// timer that has not fired yet.
type event struct {
	at   time.Duration // virtual time at which the event happens
	seq  uint64        // sequence number; breaks ties between equal at
	kind eventKind     // evDeliver or evTimer

	env core.Envelope // envelope: the message to deliver (evDeliver only, already deep-copied)
	f   func()        // function: the callback to run (evTimer only)

	target core.NodeID // node the event is for: env.To for a message, owner for a timer
	gen    uint64      // generation of target when scheduled; a mismatch at run time means target crashed, so drop the event
}

// eventHeap is a min-heap of events ordered by (at, seq):
// the earliest event go first, break-tie with the scheduled sequence
type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }

func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}

func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *eventHeap) Push(x any) { *h = append(*h, x.(*event)) }

func (h *eventHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	old[len(old)-1] = nil // let the GC reclaim it
	*h = old[:len(old)-1]
	return last
}

var _ heap.Interface = (*eventHeap)(nil)

// Faults is the fault profile applied to every message sent while it is set.
// Reordering is not a separate knob: it follows from MinDelay < MaxDelay.
type Faults struct {
	DropRate float64 // probability a message is lost
	DupRate  float64 // probability a message is delivered twice
	MinDelay time.Duration
	MaxDelay time.Duration
}

// Network acts as both post office and alarm clock. Nodes reach the outside
// world only through it, by sending messages (Send) and setting timers
// (After). It never runs on its own: the test drives it with Step, RunFor and
// RunUntilIdle.
type Network struct {
	rng   *rand.Rand    // random number generator; the seed fixes the run
	now   time.Duration // current virtual time; only Step moves it forward (RunFor also sets it to its deadline)
	seq   uint64        // sequence counter: the seq the next scheduled event gets; +1 per event
	queue eventHeap     // all pending events, ordered by (at, seq)

	handlers map[core.NodeID]core.Handler // address book: node ID -> function that receives its messages
	gen      map[core.NodeID]uint64       // generation (incarnation) of each node; +1 on every Unregister

	faults Faults              // current drop / duplicate / delay settings, applied in Send
	group  map[core.NodeID]int // partition group of each node; nil = no partition; unlisted endpoints reach everyone

	stats Stats // statistics: messages sent / delivered / dropped / duplicated
}

var _ core.Transport = (*Network)(nil)

// ---- internal helpers ----

// push gives ev the next sequence number and puts it on the queue. Every
// place that schedules an event (Send, After) goes through here.
func (n *Network) push(ev *event) {
	ev.seq = n.seq
	n.seq++
	heap.Push(&n.queue, ev)
}

// reachable reports whether a message from -> to may be delivered under the
// current partition. Endpoints not in any group reach everyone.
func (n *Network) reachable(from, to core.NodeID) bool {
	if n.group == nil {
		return true // no partition
	}
	gFrom, okFrom := n.group[from]
	gTo, okTo := n.group[to]
	if !okFrom || !okTo {
		return true // an unlisted endpoint, e.g. a client
	}
	return gFrom == gTo
}

// cloneMsg returns a deep copy of a message (see the comment on Send).
// It panics on a message type it does not know.
//
// m is a struct passed by value, so assigning it copies every plain field
// (strings, numbers, Dot, ReqID). Only slices and maps still point at the
// sender's memory, so each case replaces exactly those fields.
func cloneMsg(m any) any {
	switch m := m.(type) {
	case core.ClientPut:
		m.Value = cloneBytes(m.Value)
		m.Ctx = m.Ctx.Clone()
		return m
	case core.ClientGetResp:
		m.Siblings = cloneSiblings(m.Siblings)
		m.Ctx = m.Ctx.Clone()
		return m
	case core.StoreReq:
		m.Obj = m.Obj.Clone()
		return m
	case core.FetchResp:
		m.Obj = m.Obj.Clone()
		return m
	case core.ClientPutResp, core.ClientGet, core.StoreResp, core.FetchReq, core.ForwardAck:
		// No slices or maps inside: the value copy is already deep.
		return m
	default:
		panic(fmt.Sprintf("simnet: cannot deep-copy message of type %T", m))
	}
}

// cloneBytes copies b into new memory. nil stays nil.
func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte{}, b...)
}

// cloneSiblings deep-copies every Sibling, including its Value. nil stays nil.
func cloneSiblings(ss []core.Sibling) []core.Sibling {
	if ss == nil {
		return nil
	}
	out := make([]core.Sibling, len(ss))
	for i, s := range ss {
		out[i] = s.Clone()
	}
	return out
}

// delay picks a random network delay in [MinDelay, MaxDelay].
func (n *Network) delay() time.Duration {
	lo, hi := n.faults.MinDelay, n.faults.MaxDelay
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(n.rng.Int63n(int64(hi-lo)+1))
}

// enqueue schedules delivery of one copy of a message after a random delay.
func (n *Network) enqueue(env core.Envelope, msg any) {
	env.Msg = msg
	n.push(&event{
		at:     n.now + n.delay(),
		kind:   evDeliver,
		env:    env,
		target: env.To,
		gen:    n.gen[env.To],
	})
}

// deliver hands a message to its receiver, or counts it as dropped if the
// sender and receiver are partitioned now, or the receiver is not registered
// or has crashed since the message was sent.
func (n *Network) deliver(ev *event) {
	h, ok := n.handlers[ev.target]
	if !ok || ev.gen != n.gen[ev.target] || !n.reachable(ev.env.From, ev.target) {
		n.stats.Dropped++
		return
	}
	n.stats.Delivered++
	h(ev.env)
}

func New(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		handlers: make(map[core.NodeID]core.Handler),
		gen:      make(map[core.NodeID]uint64),
		// now, seq, queue, faults, stats start at their zero values;
		// group stays nil, meaning no partition.
	}
}

// ---- core.Transport ----

func (n *Network) Register(id core.NodeID, h core.Handler) {
	n.handlers[id] = h
}

// Send deep-copies env.Msg before queueing it, and once more for a duplicate.
// Fields that need copying: Object (Clone) in StoreReq and FetchResp; VClock
// (Clone) in ClientPut.Ctx and ClientGetResp.Ctx; []byte in ClientPut.Value;
// []Sibling in ClientGetResp. An unknown message type should panic rather
// than be passed through uncopied.
//
// Drop, duplicate and delay are all decided here, at send time. The
// partition is checked later, at delivery time.
func (n *Network) Send(env core.Envelope) {
	msg := cloneMsg(env.Msg) // panics on an unknown type before anything is counted
	n.stats.Sent++

	if n.rng.Float64() < n.faults.DropRate {
		n.stats.Dropped++
		return
	}
	n.enqueue(env, msg)

	if n.rng.Float64() < n.faults.DupRate {
		n.stats.Duplicated++
		n.enqueue(env, cloneMsg(msg)) // a second, independent copy with its own delay
	}
}

// After schedules f to run d after the current virtual time. The timer
// belongs to owner's current generation, so it is discarded if owner crashes
// (Unregister) before it fires.
func (n *Network) After(owner core.NodeID, d time.Duration, f func()) {
	n.push(&event{
		at:     n.now + d,
		kind:   evTimer,
		f:      f,
		target: owner,
		gen:    n.gen[owner],
	})
}

func (n *Network) Now() time.Duration { return n.now }

// ---- fault control ----

func (n *Network) SetFaults(f Faults) { n.faults = f }

// Partition splits the network: a message is delivered only if From and To
// are in the same group. Endpoints not listed in any group (for example
// clients) can reach everyone. The check happens at delivery time.
func (n *Network) Partition(groups ...[]core.NodeID) {
	n.group = make(map[core.NodeID]int)
	for i, g := range groups {
		for _, id := range g {
			n.group[id] = i
		}
	}
}

// Heal removes the partition.
func (n *Network) Heal() { n.group = nil }

// Unregister simulates a crash of id. It removes id's handler and increments
// id's generation, which has two effects:
//   - Events already queued for id (its timers, and messages in flight to
//     it) still carry the old generation, so Step skips them, even if id
//     restarts before they come up.
//   - Messages that arrive while id is down find no handler and are dropped.
func (n *Network) Unregister(id core.NodeID) {
	delete(n.handlers, id)
	n.gen[id]++
}

// ---- driving the simulation ----

// Step delivers the next event and advances virtual time to it. It returns
// false if the queue is empty.
func (n *Network) Step() bool {
	if n.queue.Len() == 0 {
		return false
	}
	ev := heap.Pop(&n.queue).(*event)
	// Move the clock first, so code run by the event sees Now() == ev.at.
	n.now = ev.at

	switch ev.kind {
	case evTimer:
		// The owner crashed after this timer was set: drop it.
		if ev.gen != n.gen[ev.target] {
			return true
		}
		ev.f()
	case evDeliver:
		n.deliver(ev)
	}
	return true
}

// RunFor processes every event scheduled within the next d of virtual time.
// Events scheduled exactly at the deadline are included, and the clock ends
// at the deadline even if no event happened there.
func (n *Network) RunFor(d time.Duration) {
	deadline := n.now + d
	// queue[0] is the earliest event; peeking does not remove it.
	for n.queue.Len() > 0 && n.queue[0].at <= deadline {
		n.Step()
	}
	n.now = deadline
}

// RunUntilIdle processes events until none are left.
func (n *Network) RunUntilIdle() {
	for n.Step() {
	}
}

// Stats counts traffic, for the repair-overhead benchmark.
type Stats struct {
	Sent, Delivered, Dropped, Duplicated uint64
}

func (n *Network) Stats() Stats { return n.stats }
