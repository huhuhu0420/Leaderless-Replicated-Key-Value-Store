// Package harness builds a whole cluster inside one process on top of simnet
// and provides crash/restart, failpoints, history recording, and the property
// checkers. Tests for the specification properties live in this package.
package harness

import (
	"fmt"
	"math/rand/v2"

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
// A crash is simulated:
//   - The Node object and its timers are thrown away (its memory).
//   - Its disk is kept. Synced data survives; data written but not synced
//     yet may be partly lost.
//
// Restart builds a fresh Node on the same disk; it bumps its own epoch.
type Cluster struct {
	Cfg core.Config
	Net *simnet.Network

	ring     *ring.Ring                       // shared by all nodes; membership is static
	nodes    map[core.NodeID]*node.Node       // nil entry while crashed
	files    map[core.NodeID]*storage.MemFile // each node's simulated disk
	storages map[core.NodeID]core.Storage     // a storage.Log on files[id]; its index is lost on crash
	fps      *failpoints
	disk     *rand.Rand // decides how much unsynced data a crash keeps

	// Sloppy quorum hints.
	// Crash keeps them, as if they were on disk.
	// They use storage.Mem, not a Log: a Log would also hit the storage
	// failpoints, so CrashAt would count hint writes too.
	hints map[core.NodeID]core.Storage

	// Each node's own durable state (its epoch). Kept on crash, like hints,
	// and a Mem for the same reason.
	meta map[core.NodeID]core.Storage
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
		files:    make(map[core.NodeID]*storage.MemFile),
		storages: make(map[core.NodeID]core.Storage),
		hints:    make(map[core.NodeID]core.Storage),
		meta:     make(map[core.NodeID]core.Storage),
		// Separate from simnet's generator, so the disk does not
		// change the order of network events.
		disk: rand.New(rand.NewPCG(uint64(seed), 0)),
	}
	c.fps = &failpoints{
		cluster: c,
		hits:    make(map[fpKey]int),
		crashOn: make(map[fpKey]int),
	}
	for _, id := range cfg.Nodes { // a slice, so the start order is fixed
		c.files[id] = &storage.MemFile{}
		c.storages[id] = c.openLog(id)
		c.hints[id] = storage.NewMem()
		c.meta[id] = storage.NewMem()
		c.start(id)
	}
	return c
}

// openLog opens id's log on its disk, the way a starting node would.
// Dropped(truncate) all bytes after a incomplete record
func (c *Cluster) openLog(id core.NodeID) core.Storage {
	l, err := storage.OpenLog(c.files[id], id, c.fps)
	if err != nil {
		panic(fmt.Sprintf("harness: open log of %s: %v", id, err))
	}
	return l
}

// start builds a new incarnation of id on its existing Storage and
// registers it on the network.
func (c *Cluster) start(id core.NodeID) {
	// The node picks its epoch from Meta: one more than its last start.
	n := node.New(id, c.Cfg, 0, node.Deps{
		Ring:       c.ring,
		Transport:  c.Net,
		Storage:    c.storages[id],
		Hints:      c.hints[id],
		Meta:       c.meta[id],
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

	// Step 1: stop the node. Its timers and the messages already on the
	// way to it are dropped.
	c.Net.Unregister(id)
	c.nodes[id] = nil

	// Step 2: the disk loses part of what was not synced yet.
	// Put return before data synced to disk only when storage failpoints were set
	c.files[id].Crash(c.disk)

	// Step 3: reopen the log now(to let property checker read).
	// it shows what is really on the disk of a crashed node.
	c.storages[id] = c.openLog(id)
}

// Restart brings a crashed node back on its disk.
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
// network. For the checkers only. For a crashed node it shows what
// survived on its disk.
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
