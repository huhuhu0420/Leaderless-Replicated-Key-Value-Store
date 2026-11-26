// Package harness builds a whole cluster inside one process on top of simnet
// and provides crash/restart, failpoints, history recording, and the property
// checkers. Tests for the specification properties live in this package.
package harness

import (
	"fmt"

	"dynamo/client"
	"dynamo/core"
	"dynamo/node"
	"dynamo/ring"
	"dynamo/simnet"
	"dynamo/storage"
)

// vnodes is the number of ring positions per node.
const vnodes = 64

// Cluster owns every node, each node's Storage, and the network.
//
// A crash is simulated: the Node object and its timers are thrown away, the
// Storage is kept. Restart builds a fresh Node on the old Storage with the
// next epoch.
type Cluster struct {
	Cfg core.Config
	Net *simnet.Network

	ring     *ring.Ring                 // shared by all nodes; membership is static
	nodes    map[core.NodeID]*node.Node // nil entry while crashed
	storages map[core.NodeID]core.Storage
	hints    map[core.NodeID]core.Storage // sloppy quorum hints; kept on crash like storages
	epochs   map[core.NodeID]uint64       // epoch of the current (or last) incarnation
	fps      *failpoints
}

// NewCluster starts every node in cfg.Nodes. The same seed always produces
// the same run. It panics if cfg is invalid.
func NewCluster(cfg core.Config, seed int64) *Cluster {
	if err := cfg.Validate(); err != nil {
		panic(fmt.Sprintf("harness: invalid config: %v", err))
	}
	c := &Cluster{
		Cfg:      cfg,
		Net:      simnet.New(seed),
		ring:     ring.New(cfg.Nodes, vnodes),
		nodes:    make(map[core.NodeID]*node.Node),
		storages: make(map[core.NodeID]core.Storage),
		hints:    make(map[core.NodeID]core.Storage),
		epochs:   make(map[core.NodeID]uint64),
	}
	c.fps = &failpoints{
		cluster: c,
		hits:    make(map[fpKey]int),
		crashOn: make(map[fpKey]int),
	}
	for _, id := range cfg.Nodes { // a slice, so the start order is fixed
		c.storages[id] = storage.NewMem()
		c.hints[id] = storage.NewMem()
		c.start(id)
	}
	return c
}

// start builds a new incarnation of id on its existing Storage and
// registers it on the network.
func (c *Cluster) start(id core.NodeID) {
	c.epochs[id]++ // the first incarnation gets epoch 1
	n := node.New(id, c.Cfg, c.epochs[id], node.Deps{
		Ring:       c.ring,
		Transport:  c.Net,
		Storage:    c.storages[id],
		Hints:      c.hints[id],
		Failpoints: c.fps,
	})
	n.Start()
	c.nodes[id] = n
}

// Crash stops id immediately. In-flight messages to it are lost.
func (c *Cluster) Crash(id core.NodeID) {
	if c.nodes[id] == nil {
		panic(fmt.Sprintf("harness: Crash(%s): not running", id))
	}
	c.Net.Unregister(id) // drops its timers and messages already on the way
	c.nodes[id] = nil
}

// Restart brings a crashed node back on its old Storage.
func (c *Cluster) Restart(id core.NodeID) {
	if c.nodes[id] != nil {
		panic(fmt.Sprintf("harness: Restart(%s): already running", id))
	}
	c.start(id)
}

// CrashAt arranges for id to crash on the nth time (counting from 1) it
// reaches the named failpoint. Example: the coordinator dies after exactly
// one other replica stored the write:
//
//	c.CrashAt("n1", core.FPCoordAfterAck, 2) // hit 1 is n1's own local write
//
// Hits are counted from the moment CrashAt is called.
func (c *Cluster) CrashAt(id core.NodeID, failpoint string, nth int) {
	k := fpKey{id, failpoint}
	c.fps.crashOn[k] = c.fps.hits[k] + nth
}

// live returns the running nodes, in config order.
func (c *Cluster) live() []core.NodeID {
	var out []core.NodeID
	for _, id := range c.Cfg.Nodes {
		if c.nodes[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

// NewClient returns a client endpoint attached to the cluster's network.
//
// Its timeout is twice the cluster's Timeout. The coordinator waits up to
// Timeout for replicas and then replies with an error. The extra time is
// for the messages before and after that wait: the request may first be
// forwarded by a node that is not a replica, and the reply has to travel
// back. Tests should keep MaxDelay well below Timeout so that a
// coordinator's error reply arrives before the client gives up.
func (c *Cluster) NewClient(id core.NodeID) *client.Client {
	return client.New(id, c.Net, 2*c.Cfg.Timeout)
}

// Stored reads the Object for key directly from id's Storage, bypassing the
// network. For the checkers only. It works for a crashed node too.
func (c *Cluster) Stored(id core.NodeID, key string) (core.Object, bool) {
	return c.storages[id].Get(key)
}

// Up reports whether id is running (not crashed).
func (c *Cluster) Up(id core.NodeID) bool { return c.nodes[id] != nil }

// Hints returns every hint id holds as a stand-in, keyed by the hint key
// ("<replica>/<key>"), bypassing the network. For inspection (the demo's
// state view). It works for a crashed node too.
func (c *Cluster) Hints(id core.NodeID) map[string]core.Object {
	out := map[string]core.Object{}
	for _, k := range c.hints[id].Keys("") {
		if obj, ok := c.hints[id].Get(k); ok {
			out[k] = obj
		}
	}
	return out
}

// Replicas returns the N nodes responsible for key.
func (c *Cluster) Replicas(key string) []core.NodeID {
	return c.ring.PreferenceList(key, c.Cfg.N)
}
