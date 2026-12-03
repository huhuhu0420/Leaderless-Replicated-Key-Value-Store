// Package node is one server of the store. A Node is a state machine driven
// entirely by Transport callbacks: it starts no goroutines and never reads
// the wall clock, which is what makes simulated runs repeatable from a seed.
package node

import (
	"fmt"

	"dynamo/core"
	"dynamo/ring"
)

// Deps is everything a Node needs from outside.
type Deps struct {
	Ring       *ring.Ring
	Transport  core.Transport
	Storage    core.Storage // client data, never deleted
	Failpoints core.Failpoints

	// Hints holds the writes for other replicas, until they are handed off.
	// Kept apart from Storage so hint keys cannot collide with client keys.
	// Required when Config.Sloppy is set.
	Hints core.Storage

	// Meta holds the node's own durable state: the epoch of its last start.
	Meta core.Storage
}

// Node holds only volatile state. Everything that must survive a crash goes
// through Deps.Storage, Deps.Hints or Deps.Meta.
type Node struct {
	id    core.NodeID
	cfg   core.Config
	epoch uint64 // incarnation number, part of every ReqID this node creates
	seq   uint64 // next ReqID.Seq
	deps  Deps

	puts map[core.ReqID]*pendingPut
	gets map[core.ReqID]*pendingGet
	seen map[core.ReqID]bool

	forwards map[core.ReqID]*pendingForward // client requests awaiting a ForwardAck

	handoffs         map[core.ReqID]handoff // hints sent in the current round
	handoffScheduled bool                   // handoff timer pending
}

// New builds a node. Its epoch must be larger than in any earlier
// incarnation of the same id: with Deps.Meta, New reads and bumps the stored
// one (and the epoch argument is ignored); without it, the caller must pass
// such an epoch.
func New(id core.NodeID, cfg core.Config, epoch uint64, deps Deps) *Node {
	if cfg.Sloppy && deps.Hints == nil {
		panic("node: Config.Sloppy requires Deps.Hints")
	}
	if deps.Meta != nil {
		e, err := nextEpoch(deps.Meta)
		if err != nil {
			// Starting without a fresh, durable epoch could reuse ReqIDs.
			panic(fmt.Sprintf("node %s: %v", id, err))
		}
		epoch = e
	}
	return &Node{
		id:    id,
		cfg:   cfg,
		epoch: epoch,
		deps:  deps,
		seq:   0,
		puts:  make(map[core.ReqID]*pendingPut),
		gets:  make(map[core.ReqID]*pendingGet),
		seen:  make(map[core.ReqID]bool),

		forwards: make(map[core.ReqID]*pendingForward),
		handoffs: make(map[core.ReqID]handoff),
	}
}

// Epoch is this incarnation's epoch, the one in every ReqID it creates.
func (n *Node) Epoch() uint64 { return n.epoch }

// Start registers the node's handler on the Transport, and resumes handing
// off any hints that survived a crash.
func (n *Node) Start() {
	n.deps.Transport.Register(n.id, n.Handle)
	n.scheduleHandoff()
}

// Handle dispatches on the type of env.Msg:
//
//	ClientPut, ClientGet  -> coordinator.go (requests)
//	StoreResp, FetchResp  -> coordinator.go (replies from replicas)
//	StoreReq, FetchReq    -> replica.go
//	ForwardAck            -> forward.go
func (n *Node) Handle(env core.Envelope) {
	switch v := env.Msg.(type) {
	case core.ClientPut:
		n.handleClientPut(env.From, v)
	case core.ClientGet:
		n.handleClientGet(env.From, v)
	case core.ForwardAck:
		n.onForwardAck(v)
	case core.StoreReq:
		n.handleStore(env.From, v)
	case core.FetchReq:
		n.handleFetch(env.From, v)
	case core.StoreResp:
		n.onStoreResp(env.From, v)
	case core.FetchResp:
		n.onFetchResp(env.From, v)
	}
}

// hit reports whether the test just crashed this node at the named
// failpoint. If it returns true the caller must return immediately.
func (n *Node) hit(name string) bool {
	return n.deps.Failpoints.Hit(n.id, name)
}

// nextID returns a fresh ReqID for a request this node originates.
func (n *Node) nextID() core.ReqID {
	n.seq++
	return core.ReqID{
		Origin: n.id,
		Epoch:  n.epoch,
		Seq:    n.seq,
	}
}
