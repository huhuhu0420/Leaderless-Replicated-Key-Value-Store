// Package node is one server of the store. A Node is a state machine driven
// entirely by Transport callbacks: it starts no goroutines and never reads
// the wall clock, which is what makes simulated runs repeatable from a seed.
package node

import (
	"dynamo/core"
	"dynamo/ring"
)

// Deps is everything a Node needs from outside.
type Deps struct {
	Ring       *ring.Ring
	Transport  core.Transport
	Storage    core.Storage
	Failpoints core.Failpoints
}

// Node holds only volatile state. Everything that must survive a crash goes
// through Deps.Storage.
type Node struct {
	id    core.NodeID
	cfg   core.Config
	epoch uint64 // incarnation number, part of every ReqID this node creates
	seq   uint64 // next ReqID.Seq
	deps  Deps

	puts map[core.ReqID]*pendingPut
	gets map[core.ReqID]*pendingGet
	seen map[core.ReqID]bool
}

// New builds a node. epoch must be larger than in any earlier incarnation of
// the same id; the harness counts restarts to provide it.
func New(id core.NodeID, cfg core.Config, epoch uint64, deps Deps) *Node {
	return &Node{
		id:    id,
		cfg:   cfg,
		epoch: epoch,
		deps:  deps,
		seq:   0,
		puts:  make(map[core.ReqID]*pendingPut),
		gets:  make(map[core.ReqID]*pendingGet),
		seen:  make(map[core.ReqID]bool),
	}
}

// Start registers the node's handler on the Transport.
func (n *Node) Start() {
	n.deps.Transport.Register(n.id, n.Handle)
}

// Handle dispatches on the type of env.Msg:
//
//	ClientPut, ClientGet  -> coordinator.go (requests)
//	StoreResp, FetchResp  -> coordinator.go (replies from replicas)
//	StoreReq, FetchReq    -> replica.go
func (n *Node) Handle(env core.Envelope) {
	switch v := env.Msg.(type) {
	case core.ClientPut:
		n.handleClientPut(v)
	case core.ClientGet:
		n.handleClientGet(v)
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
