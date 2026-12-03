package harness

import (
	"slices"
	"testing"
	"time"

	"dynamo/client"
	"dynamo/core"
	"dynamo/simnet"
)

func cfg5() core.Config {
	return core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3", "n4", "n5"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: 50 * time.Millisecond,
	}
}

func newTestCluster(seed int64) *Cluster {
	c := NewCluster(cfg5(), seed)
	c.Net.SetFaults(simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
	return c
}

// nonReplica returns a node that does not hold key.
func nonReplica(t *testing.T, c *Cluster, key string) core.NodeID {
	t.Helper()
	reps := c.Replicas(key)
	for _, id := range c.Cfg.Nodes {
		if !slices.Contains(reps, id) {
			return id
		}
	}
	t.Fatalf("every node is a replica of %q", key)
	return ""
}

// putSync runs one Put to completion and returns its result.
func putSync(c *Cluster, cl *client.Client, to core.NodeID, key, value string) client.PutResult {
	var res client.PutResult
	cl.Put(to, key, []byte(value), nil, func(r client.PutResult) { res = r })
	c.Net.RunUntilIdle()
	return res
}

// getSync runs one Get to completion and returns its result.
func getSync(c *Cluster, cl *client.Client, to core.NodeID, key string) client.GetResult {
	var res client.GetResult
	cl.Get(to, key, func(r client.GetResult) { res = r })
	c.Net.RunUntilIdle()
	return res
}

// End to end, through a node that is not a replica (so it must forward).
func TestClusterPutThenGet(t *testing.T) {
	c := newTestCluster(1)
	cl := c.NewClient("c1")
	via := nonReplica(t, c, "cart")

	if p := putSync(c, cl, via, "cart", "apple"); p.Outcome != core.OK {
		t.Fatalf("put = %+v, want OK", p)
	}
	g := getSync(c, cl, via, "cart")
	if g.Outcome != core.OK || len(g.Siblings) != 1 || string(g.Siblings[0].Value) != "apple" {
		t.Fatalf("get = %+v, want OK with one sibling apple", g)
	}
}

// Once the network is idle, every replica holds the write and no other node does.
func TestClusterWriteLandsOnReplicasOnly(t *testing.T) {
	c := newTestCluster(1)
	p := putSync(c, c.NewClient("c1"), "n1", "cart", "apple")
	if p.Outcome != core.OK {
		t.Fatalf("put = %+v, want OK", p)
	}

	reps := c.Replicas("cart")
	if len(reps) != c.Cfg.N {
		t.Fatalf("Replicas = %v, want %d nodes", reps, c.Cfg.N)
	}
	for _, id := range c.Cfg.Nodes {
		obj, ok := c.Stored(id, "cart")
		holds := ok && obj.Clock.Covers(p.Dot)
		if want := slices.Contains(reps, id); holds != want {
			t.Errorf("%s holds the write = %v, want %v", id, holds, want)
		}
	}
}

// A crashed node keeps its Storage and comes back with the next epoch.
func TestClusterCrashAndRestart(t *testing.T) {
	c := newTestCluster(1)
	cl := c.NewClient("c1")
	reps := c.Replicas("cart")
	coord, victim := reps[0], reps[2]

	p := putSync(c, cl, coord, "cart", "apple")
	c.Crash(victim)
	if c.nodes[victim] != nil {
		t.Fatalf("%s still running after Crash", victim)
	}

	// N=3, W=2: the two live replicas are still a quorum.
	if q := putSync(c, cl, coord, "cart", "pear"); q.Outcome != core.OK {
		t.Fatalf("put with one replica down = %+v, want OK", q)
	}
	// The crashed node received nothing while down.
	if obj, _ := c.Stored(victim, "cart"); len(obj.Siblings) != 1 || !obj.Clock.Covers(p.Dot) {
		t.Fatalf("%s while down holds %+v, want only the first write", victim, obj)
	}

	c.Restart(victim)
	if got := c.nodes[victim].Epoch(); got != 2 {
		t.Fatalf("epoch after restart = %d, want 2", got)
	}
	if obj, ok := c.Stored(victim, "cart"); !ok || !obj.Clock.Covers(p.Dot) {
		t.Fatalf("%s lost its Storage across the restart: %+v", victim, obj)
	}
	// The restarted node answers again, as coordinator of a Get.
	if g := getSync(c, cl, victim, "cart"); g.Outcome != core.OK {
		t.Fatalf("get via restarted node = %+v, want OK", g)
	}
}

// Requests to a crashed node get no answer at all.
func TestClusterRequestToCrashedNodeIsUnknown(t *testing.T) {
	c := newTestCluster(1)
	c.Crash("n1")
	if p := putSync(c, c.NewClient("c1"), "n1", "cart", "apple"); p.Outcome != core.Unknown {
		t.Fatalf("put = %+v, want Unknown", p)
	}
}

// Same seed, same calls: same run.
func TestClusterDeterministic(t *testing.T) {
	run := func() (simnet.Stats, []client.GetResult) {
		c := NewCluster(cfg5(), 42)
		c.Net.SetFaults(simnet.Faults{DropRate: 0.2, DupRate: 0.2, MinDelay: time.Millisecond, MaxDelay: 20 * time.Millisecond})
		c1, c2 := c.NewClient("c1"), c.NewClient("c2")
		var gets []client.GetResult
		for i, key := range []string{"a", "b", "c", "a", "b"} {
			c1.Put(c.Cfg.Nodes[i], key, []byte{byte(i)}, nil, func(client.PutResult) {})
			c2.Get(c.Cfg.Nodes[4-i], key, func(r client.GetResult) { gets = append(gets, r) })
		}
		c.Net.RunUntilIdle()
		return c.Net.Stats(), gets
	}
	s1, g1 := run()
	s2, g2 := run()
	if s1 != s2 || !slices.EqualFunc(g1, g2, func(a, b client.GetResult) bool {
		return a.Outcome == b.Outcome && len(a.Siblings) == len(b.Siblings)
	}) {
		t.Fatalf("two runs differ:\n%+v %+v\n%+v %+v", s1, g1, s2, g2)
	}
}

// The armed hit crashes the node; hits before arming do not count.
func TestFailpointCrashesOnNthHit(t *testing.T) {
	c := newTestCluster(1)
	fp := core.FPCoordAfterAck

	c.fps.Hit("n1", fp) // before CrashAt: not counted toward nth
	c.CrashAt("n1", fp, 2)

	if c.fps.Hit("n1", fp) || c.nodes["n1"] == nil {
		t.Fatalf("hit 1 after arming crashed n1")
	}
	if c.fps.Hit("n2", fp) || c.fps.Hit("n1", core.FPReplicaBeforeAck) {
		t.Fatalf("a different node or failpoint triggered the crash")
	}
	if !c.fps.Hit("n1", fp) || c.nodes["n1"] != nil {
		t.Fatalf("hit 2 after arming did not crash n1")
	}

	c.Restart("n1")
	if c.fps.Hit("n1", fp) || c.nodes["n1"] == nil {
		t.Fatalf("failpoint fired again after it was disarmed")
	}
}
