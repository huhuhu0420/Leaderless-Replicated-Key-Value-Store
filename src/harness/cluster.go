// Package harness builds a whole cluster inside one process on top of simnet
// and provides crash/restart, failpoints, history recording, and the property
// checkers. Tests for the specification properties live in this package.
package harness

import (
	"dynamo/client"
	"dynamo/core"
	"dynamo/node"
	"dynamo/simnet"
)

// Cluster owns every node, each node's Storage, and the network.
//
// A crash is simulated: the Node object and its timers are thrown away, the
// Storage is kept. Restart builds a fresh Node on the old Storage with the
// next epoch.
type Cluster struct {
	Cfg core.Config
	Net *simnet.Network

	nodes    map[core.NodeID]*node.Node // nil entry while crashed
	storages map[core.NodeID]core.Storage
	epochs   map[core.NodeID]uint64
	fps      *failpoints
}

// NewCluster starts every node in cfg.Nodes. The same seed always produces
// the same run.
func NewCluster(cfg core.Config, seed int64) *Cluster {
	panic("TODO")
}

// Crash stops id immediately. In-flight messages to it are lost.
func (c *Cluster) Crash(id core.NodeID) { panic("TODO") }

// Restart brings a crashed node back on its old Storage.
func (c *Cluster) Restart(id core.NodeID) { panic("TODO") }

// CrashAt arranges for id to crash on the nth time (counting from 1) it
// reaches the named failpoint. Example: the coordinator dies after exactly
// one other replica stored the write:
//
//	c.CrashAt("n1", core.FPCoordAfterAck, 2) // hit 1 is n1's own local write
func (c *Cluster) CrashAt(id core.NodeID, failpoint string, nth int) { panic("TODO") }

// NewClient returns a client endpoint attached to the cluster's network.
func (c *Cluster) NewClient(id core.NodeID) *client.Client { panic("TODO") }

// Stored reads the Object for key directly from id's Storage, bypassing the
// network. For the checkers only.
func (c *Cluster) Stored(id core.NodeID, key string) (core.Object, bool) { panic("TODO") }

// Replicas returns the N nodes responsible for key.
func (c *Cluster) Replicas(key string) []core.NodeID { panic("TODO") }
