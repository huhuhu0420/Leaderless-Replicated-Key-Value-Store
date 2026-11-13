// Package simnet is a deterministic, single-threaded simulated network.
//
// All in-flight messages and timers sit in one event queue ordered by virtual
// time. Every random choice (drop, duplicate, delay, tie-break) comes from
// one RNG seeded in New, so a run is fully determined by its seed and the
// sequence of calls the test makes. Nothing here may use goroutines, the wall
// clock, or map iteration order.
package simnet

import (
	"time"

	"dynamo/core"
)

// Faults is the fault profile applied to every message sent while it is set.
// Reordering is not a separate knob: it follows from MinDelay < MaxDelay.
type Faults struct {
	DropRate float64 // probability a message is lost
	DupRate  float64 // probability a message is delivered twice
	MinDelay time.Duration
	MaxDelay time.Duration
}

type Network struct {
	// TODO: rng, virtual now, event heap, handlers, faults, partition groups
}

var _ core.Transport = (*Network)(nil)

func New(seed int64) *Network {
	panic("TODO")
}

// ---- core.Transport ----

func (n *Network) Register(id core.NodeID, h core.Handler) { panic("TODO") }

// Send deep-copies env.Msg before queueing it, and once more for a duplicate.
// Fields that need copying: Object (Clone) in StoreReq and FetchResp; VClock
// (Clone) in ClientPut.Ctx and ClientGetResp.Ctx; []byte in ClientPut.Value;
// []Sibling in ClientGetResp. An unknown message type should panic rather
// than be passed through uncopied.
func (n *Network) Send(env core.Envelope) { panic("TODO") }
func (n *Network) After(owner core.NodeID, d time.Duration, f func()) {
	panic("TODO")
}
func (n *Network) Now() time.Duration { panic("TODO") }

// ---- fault control ----

func (n *Network) SetFaults(f Faults) { panic("TODO") }

// Partition splits the network: a message is delivered only if From and To
// are in the same group. Endpoints not listed in any group (for example
// clients) can reach everyone. The check happens at delivery time.
func (n *Network) Partition(groups ...[]core.NodeID) { panic("TODO") }

// Heal removes the partition.
func (n *Network) Heal() { panic("TODO") }

// Unregister models a crash of id: its handler is removed, its pending
// timers are discarded, and messages that arrive while it is down are lost.
func (n *Network) Unregister(id core.NodeID) { panic("TODO") }

// ---- driving the simulation ----

// Step delivers the next event and advances virtual time to it. It returns
// false if the queue is empty.
func (n *Network) Step() bool { panic("TODO") }

// RunFor processes every event scheduled within the next d of virtual time.
func (n *Network) RunFor(d time.Duration) { panic("TODO") }

// RunUntilIdle processes events until none are left.
func (n *Network) RunUntilIdle() { panic("TODO") }

// Stats counts traffic, for the repair-overhead benchmark.
type Stats struct {
	Sent, Delivered, Dropped, Duplicated uint64
}

func (n *Network) Stats() Stats { panic("TODO") }
