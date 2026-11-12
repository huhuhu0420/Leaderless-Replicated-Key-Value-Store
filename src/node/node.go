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
}

// New builds a node. epoch must be larger than in any earlier incarnation of
// the same id; the harness counts restarts to provide it.
func New(id core.NodeID, cfg core.Config, epoch uint64, deps Deps) *Node {
	panic("TODO")
}

// Start registers the node's handler on the Transport.
func (n *Node) Start() {
	panic("TODO")
}

// Handle dispatches on the type of env.Msg:
//
//	ClientPut, ClientGet  -> coordinator.go (requests)
//	StoreResp, FetchResp  -> coordinator.go (replies from replicas)
//	StoreReq, FetchReq    -> replica.go
func (n *Node) Handle(env core.Envelope) {
	panic("TODO")
}

// nextID returns a fresh ReqID for a request this node originates.
func (n *Node) nextID() core.ReqID {
	panic("TODO")
}
