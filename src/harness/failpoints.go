package harness

import "dynamo/core"

type fpKey struct {
	node core.NodeID
	name string
}

// failpoints implements core.Failpoints for every node of one Cluster.
type failpoints struct {
	cluster *Cluster
	hits    map[fpKey]int // times each failpoint has been reached
	crashOn map[fpKey]int // armed by Cluster.CrashAt: crash on this hit
}

var _ core.Failpoints = (*failpoints)(nil)

// Hit counts the visit. If it is the armed one, it crashes the node through
// Cluster.Crash, disarms, and returns true.
func (f *failpoints) Hit(node core.NodeID, name string) bool {
	k := fpKey{node, name}
	f.hits[k]++
	if nth, armed := f.crashOn[k]; !armed || f.hits[k] != nth {
		return false
	}
	delete(f.crashOn, k)
	f.cluster.Crash(node)
	return true
}
