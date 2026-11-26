package harness

import (
	"bytes"
	"testing"
	"time"

	"dynamo/client"
	"dynamo/core"
	"dynamo/simnet"
)

// Failure-injection tests. There is one test for each scenario in the
// proposal. Each test injects a fault, recovers, and runs the checkers.
// Most tests run once per seed, like the property tests.

// newFaultCluster returns a cluster with random delays and no message loss.
// Message loss is tested in the property tests. Here the fault under test
// is the only fault.
func newFaultCluster(cfg core.Config, seed int64) *Cluster {
	c := NewCluster(cfg, seed)
	c.Net.SetFaults(simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond})
	return c
}

// recoverAndRead ends a fault. After it, property 3a must hold.
// The reads go into h, so the checkers also see what is readable now.
func recoverAndRead(c *Cluster, h *History, keys []string) {
	// Step 1: heal the network and restart every crashed node.
	c.Net.Heal()
	for _, id := range c.Cfg.Nodes {
		if c.nodes[id] == nil {
			c.Restart(id)
		}
	}

	// Step 2: read each key once.
	// Send the read to the key's first replica. Then the coordinator is a
	// replica, so it asks all N replicas and read repair can fix them all.
	r := NewRecorder(h, "reader", c.NewClient("reader"), c.Net)
	for _, k := range keys {
		r.Get(c.Replicas(k)[0], k, func(client.GetResult) {})
	}
	c.Net.RunUntilIdle()
}

// report fails the test once for each violation.
func report(t *testing.T, vs []Violation) {
	t.Helper()
	for _, v := range vs {
		t.Errorf("property %s on key %q: %s", v.Property, v.Key, v.Detail)
	}
}

// hasValue reports whether one of the siblings holds value.
func hasValue(ss []core.Sibling, value []byte) bool {
	for _, s := range ss {
		if bytes.Equal(s.Value, value) {
			return true
		}
	}
	return false
}

// 1. Replica crash and recovery.
// One node crashes in the middle of the workload. N-W = 1, so this is
// within what the system tolerates. After recovery, properties 1, 2a,
// 4 and 3a must hold.
func TestFaultReplicaCrash(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg5(), seed)

		// Step 1: run the workload for 100ms. Some writes are done by now.
		h := defaultWorkload.start(c, seed)
		c.Net.RunFor(100 * time.Millisecond)

		// Step 2: crash one node, a different one for each seed.
		// Then let the workload finish without it.
		c.Crash(c.Cfg.Nodes[seed%5])
		c.Net.RunUntilIdle()

		// Step 3: recover and check.
		recoverAndRead(c, h, defaultWorkload.keys)
		checkStrict(t, h, c)
		report(t, CheckConverged(c, defaultWorkload.keys))
	})
}

// 1'. Replica crash with read repair off.
// Same fault as test 1. Properties 1, 2a and 4 do not need read repair, so
// they must still hold. But the crashed node missed the writes to its keys
// while it was down, and only read repair would copy them to it. So its
// keys stay different from the other replicas after recovery.
func TestFaultReplicaCrashNoReadRepair(t *testing.T) {
	cfg := cfg5()
	cfg.NoReadRepair = true
	diverged := 0
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg, seed)

		// Step 1: the same fault as test 1.
		h := defaultWorkload.start(c, seed)
		c.Net.RunFor(100 * time.Millisecond)
		c.Crash(c.Cfg.Nodes[seed%5])
		c.Net.RunUntilIdle()

		// Step 2: recover and check everything except 3a.
		recoverAndRead(c, h, defaultWorkload.keys)
		checkStrict(t, h, c)

		// Step 3: note if some key did not converge.
		if len(CheckConverged(c, defaultWorkload.keys)) > 0 {
			diverged++
		}
	})
	// A seed may have no write to the crashed node's keys while it is down,
	// so we only ask that some seed does not converge. If every seed
	// converged, the switch(on readRepair) does nothing.
	if diverged == 0 {
		t.Fatalf("every seed converged with read repair off; want some key to stay behind")
	}
	t.Logf("%d of %d seeds did not converge", diverged, seeds)
}

// Liveness (2b). One node is down for the whole run. Every key still has
// 2 live replicas, and W = R = 2. So every operation must succeed.
func TestFaultLivenessOneNodeDown(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg5(), seed)
		c.Crash(c.Cfg.Nodes[seed%5])
		h := defaultWorkload.run(c, seed)
		if ok, all := count(h, core.OK), len(h.Ops); ok != all {
			t.Errorf("%d of %d ops OK, want all", ok, all)
		}
	})
}

// 2. Too many failures.
// Key a has 3 replicas, and 2 of them are down. Only 1 replica is left,
// so W = 2 cannot be reached. Every Put must fail. None may return a
// false OK (2a).
func TestFaultTooManyFailures(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg5(), seed)

		// Step 1: crash 2 of the 3 replicas of key a.
		reps := c.Replicas("a")
		c.Crash(reps[1])
		c.Crash(reps[2])

		// Step 2: write only key a.
		h := workload{clients: 4, ops: 10, keys: []string{"a"}}.run(c, seed)

		// Step 3: no Put may be OK.
		if !IsUnavailable(h) {
			t.Errorf("a Put returned OK with only 1 of 3 replicas up")
		}
		// Make sure the test is not empty. Some op must end Failed. That
		// means the coordinator really replied "no". Unknown alone could
		// mean the request never arrived.
		if count(h, core.Failed) == 0 {
			t.Errorf("no op ended Failed; want the live coordinator to reply with an error")
		}
	})
}

// 3. Coordinator crash in the middle of a write.
// A node crashes inside a Put it coordinates, at a failpoint. It leaves a
// half-done write behind. That write may show up later, become a sibling,
// or never show up (2c). The checkers allow all three. After recovery,
// properties 1, 2a, 4 and 3a must hold.
func TestFaultCoordinatorCrashMidWrite(t *testing.T) {
	cases := []struct {
		name string
		fp   string // failpoint to crash at
		nth  int    // crash on this hit of the failpoint
	}{
		// Only the coordinator stored the write. Nothing was sent yet.
		{"after_local_persist", core.FPCoordAfterLocalPersist, 1},
		// The coordinator and one replica stored the write.
		// Hit 1 is the coordinator's own write, so hit 2 is the first replica.
		{"after_one_replica_ack", core.FPCoordAfterAck, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forEachSeed(t, func(t *testing.T, seed int64) {
				c := newFaultCluster(cfg5(), seed)

				// Step 1: arm the failpoint, then run the whole workload.
				// The node crashes by itself when it reaches the failpoint.
				victim := c.Cfg.Nodes[seed%5]
				c.CrashAt(victim, tc.fp, tc.nth)
				h := defaultWorkload.run(c, seed)

				// Make sure the test is not empty: the crash happened.
				if c.nodes[victim] != nil {
					t.Fatalf("%s never crashed at %s", victim, tc.fp)
				}

				// Step 2: recover and check.
				recoverAndRead(c, h, defaultWorkload.keys)
				checkStrict(t, h, c)
				report(t, CheckConverged(c, defaultWorkload.keys))
			})
		})
	}
}

// 3'. A restarted coordinator must not reuse a Dot (asked by the TA).
// The Dot counter is computed from the Object on disk, and the disk
// survives a crash. So the next Dot is new.
//
// The test runs one step at a time. Each step runs until the network is
// idle, so nothing is half done when the next step starts.
func TestFaultRestartedCoordinatorNewDot(t *testing.T) {
	const key = "a"
	c := newFaultCluster(cfg5(), 1)
	coord := c.Replicas(key)[0]
	h := &History{}
	w := NewRecorder(h, "writer", c.NewClient("writer"), c.Net)

	// Step 1: write once and finish.
	w.Put(coord, key, []byte("before-crash"), nil, func(client.PutResult) {})
	c.Net.RunUntilIdle()

	// Step 2: crash and restart the coordinator.
	c.Crash(coord)
	c.Restart(coord)

	// Step 3: write again through the same coordinator.
	// No context, so the two writes are concurrent and both must stay.
	w.Put(coord, key, []byte("after-restart"), nil, func(client.PutResult) {})
	c.Net.RunUntilIdle()

	// Step 4: both Puts are OK and got different Dots.
	p1, p2 := h.Ops[0], h.Ops[1]
	if p1.Outcome != core.OK || p2.Outcome != core.OK {
		t.Fatalf("Put outcomes = %v, %v, want both OK", p1.Outcome, p2.Outcome)
	}
	if p1.Dot == p2.Dot {
		t.Errorf("both Puts got Dot %v: the restarted coordinator reused it", p1.Dot)
	}

	// Step 5: a read returns both values as siblings.
	recoverAndRead(c, h, []string{key})
	got := h.Ops[2].Siblings
	if !hasValue(got, p1.Value) || !hasValue(got, p2.Value) {
		t.Errorf("Get returned %v, want both values as siblings", got)
	}
	checkStrict(t, h, c)
}

// 4. Lost response (asked by the TA).
// The write reaches W replicas. Then the coordinator crashes before it
// replies. The client gets Unknown, but the value was stored. So:
//   - a later read must return the value, and
//   - the checkers must not report the value as coming from nowhere.
func TestFaultLostResponse(t *testing.T) {
	const key = "a"
	value := []byte("reply-lost")
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg5(), seed)
		reps := c.Replicas(key)

		// Step 1: arm the failpoint: crash after W acks, before the reply.
		c.CrashAt(reps[0], core.FPCoordBeforeReply, 1)

		// Step 2: write once through that coordinator.
		// The reply is never sent, so the client must get Unknown.
		h := &History{}
		w := NewRecorder(h, "writer", c.NewClient("writer"), c.Net)
		w.Put(reps[0], key, value, nil, func(client.PutResult) {})
		c.Net.RunUntilIdle()
		if o := h.Ops[0].Outcome; o != core.Unknown {
			t.Fatalf("Put outcome = %v, want Unknown: the reply was never sent", o)
		}

		// Step 3: read through another replica. The coordinator is still
		// down. The other 2 replicas stored the write, and R = 2, so the
		// read must return it.
		r := NewRecorder(h, "reader", c.NewClient("reader"), c.Net)
		var got client.GetResult
		r.Get(reps[1], key, func(res client.GetResult) { got = res })
		c.Net.RunUntilIdle()
		if got.Outcome != core.OK || !hasValue(got.Siblings, value) {
			t.Errorf("Get = %v %v, want OK with %q", got.Outcome, got.Siblings, value)
		}

		// Step 4: recover and check. The checkers must accept the value.
		recoverAndRead(c, h, []string{key})
		checkStrict(t, h, c)
		report(t, CheckConverged(c, []string{key}))
	})
}

// 5. Partition and heal.
// The network is cut into {n1,n2,n3} and {n4,n5} while clients write.
// R = W = 1, so both sides can write the same key. With W = 2, only one
// side could write a key.
// After the heal, the writes from both sides must stay as siblings (4),
// and the replicas must converge (3a).
func TestFaultPartitionAndHeal(t *testing.T) {
	cfg := cfg5()
	cfg.R, cfg.W = 1, 1
	sawSiblings := false
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg, seed)

		// Step 1: cut the network and run the whole workload.
		// Clients are in no group, so they can reach both sides.
		c.Net.Partition([]core.NodeID{"n1", "n2", "n3"}, []core.NodeID{"n4", "n5"})
		h := defaultWorkload.run(c, seed)

		// Step 2: heal, read, and check. No property 1: R + W <= N.
		recoverAndRead(c, h, defaultWorkload.keys)
		report(t, CheckWriteSafety(h, c))
		report(t, CheckNoLostWrites(h))
		report(t, CheckConverged(c, defaultWorkload.keys))

		// Step 3: note if a read after the heal returned siblings.
		for _, op := range h.Ops {
			if op.Client == "reader" && len(op.Siblings) > 1 {
				sawSiblings = true
			}
		}
	})
	// Make sure the test is not empty. In some seed, both sides must have
	// written the same key. Otherwise property 4 was never tested here.
	if !sawSiblings {
		t.Fatalf("no read after a heal returned siblings; the two sides never wrote the same key")
	}
}

// 6. Sloppy quorum and hinted handoff.
// Key a has 2 of 3 replicas down, so other nodes take the writes as hints.
// When the replicas come back, the hints are handed back to them.
// Property 3 must then hold with no read at all (property 5).
func TestFaultSloppyHandoff(t *testing.T) {
	cfg := cfg5()
	cfg.Sloppy = true
	keys := []string{"a"}
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := newFaultCluster(cfg, seed)

		// Step 1: crash 2 of the 3 replicas of key a.
		reps := c.Replicas("a")
		c.Crash(reps[1])
		c.Crash(reps[2])

		// Step 2: run the workload for a fixed time.
		// Not RunUntilIdle: while a replica is down, its hints are resent
		// forever, so the network is never idle.
		h := workload{clients: 2, ops: 10, keys: keys}.start(c, seed)
		c.Net.RunFor(5 * time.Second)

		// Step 3: every op has ended, and every Put is OK.
		puts := 0
		for _, op := range h.Ops {
			if op.End == 0 {
				t.Fatalf("op still running after 5s: %+v", op)
			}
			if op.Kind == OpPut {
				puts++
				if op.Outcome != core.OK {
					t.Errorf("Put outcome = %v, want OK: other nodes should take the write", op.Outcome)
				}
			}
		}
		if puts == 0 {
			t.Fatalf("the workload issued no Put")
		}

		// Step 4: restart the replicas. The network goes idle once every
		// hint is handed back.
		c.Restart(reps[1])
		c.Restart(reps[2])
		c.Net.RunUntilIdle()

		// Step 5: no hints are left, and the properties hold.
		// No read here, so only handoff can make the replicas converge.
		for _, id := range c.Cfg.Nodes {
			if hs := c.hints[id].Keys(""); len(hs) > 0 { // return all the key with prefix("" means all)
				t.Errorf("%s still holds hints %v", id, hs)
			}
		}
		report(t, CheckWriteSafety(h, c))
		report(t, CheckNoLostWrites(h))
		report(t, CheckConverged(c, keys))
	})
}

// 7. Crash inside a storage write (asked by the TA).
// A replica crashes while it appends to its log: in the middle of a record,
// or after the record but before fsync. On restart, the log drops a record
// that was cut off. A replica acks only after its write is synced, so every
// OK Put must still be on W replicas.
//
// W = N here, so every ack is needed. If a replica acked a write and then
// lost it, property 2a would fail.
func TestFaultStorageCrash(t *testing.T) {
	cases := []struct {
		name string
		fp   string
	}{
		{"mid_record", core.FPStorageMidRecord},
		{"before_fsync", core.FPStorageBeforeFsync},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forEachSeed(t, func(t *testing.T, seed int64) {
				cfg := cfg5()
				cfg.R, cfg.W = 1, 3
				c := newFaultCluster(cfg, seed)

				// Step 1: crash a replica of "a" on one of its first writes.
				victim := c.Replicas("a")[seed%3]
				c.CrashAt(victim, tc.fp, 1+int(seed%5))
				h := defaultWorkload.run(c, seed)

				// Make sure the test is not empty: the crash happened.
				if c.nodes[victim] != nil {
					t.Fatalf("%s never crashed at %s", victim, tc.fp)
				}

				// Step 2: check 2a before recovery. The victim is still
				// down, so Stored shows what survived on its disk. After
				// recovery, read repair could hide a lost write.
				report(t, CheckWriteSafety(h, c))

				// Step 3: recover and check the rest.
				recoverAndRead(c, h, defaultWorkload.keys)
				checkStrict(t, h, c)
				report(t, CheckConverged(c, defaultWorkload.keys))
			})
		})
	}
}
