package harness

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"dynamo/client"
	"dynamo/core"
	"dynamo/simnet"
)

// Property tests: run a random workload on a real cluster, record the
// History, and run the checkers over it. Every scenario is repeated over
// many seeds, each as its own subtest. The same seed always gives exactly
// the same run, so a failing seed can be rerun alone, for example:
//
//	go test ./harness -run 'TestPropertiesMessageLoss/seed=17' -v

const seeds = 30

// forEachSeed runs f as one subtest per seed, named "seed=N".
func forEachSeed(t *testing.T, f func(t *testing.T, seed int64)) {
	for seed := int64(1); seed <= seeds; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) { f(t, seed) })
	}
}

// workload describes the operations each client issues.
type workload struct {
	clients int      // number of clients, all running at once
	ops     int      // operations per client, issued one after another
	keys    []string // keys to pick from; few keys means more contention
}

// run drives the workload on c until the network is idle and returns the
// History.
func (w workload) run(c *Cluster, seed int64) *History {
	h := w.start(c, seed)
	c.Net.RunUntilIdle()
	return h
}

// start issues each client's first op and returns the History, without
// running the network. Fault tests use it to crash nodes mid-run.
//
// Each client issues its next op from the done callback of the previous
// one, through a random live node. A Put is sent with the context of that
// client's latest Get on the key, and every Put writes a unique value
// ("c2-#5").
func (w workload) start(c *Cluster, seed int64) *History {
	rng := rand.New(rand.NewSource(seed))
	h := &History{}
	for i := 0; i < w.clients; i++ {
		id := core.NodeID(fmt.Sprintf("c%d", i+1))
		r := NewRecorder(h, id, c.NewClient(id), c.Net)
		ctxs := make(map[string]core.VClock) // latest Get context per key

		var next func(n int)
		next = func(n int) {
			if n == w.ops {
				return
			}
			key := w.keys[rng.Intn(len(w.keys))]
			// Any live node; it forwards if needed. A request to a
			// dead node is just lost, which tests nothing.
			live := c.live()
			via := live[rng.Intn(len(live))]
			if rng.Intn(2) == 0 {
				value := fmt.Appendf(nil, "%s-#%d", id, n)
				r.Put(via, key, value, ctxs[key], func(client.PutResult) { next(n + 1) })
			} else {
				r.Get(via, key, func(res client.GetResult) {
					if res.Outcome == core.OK {
						ctxs[key] = res.Ctx
					}
					next(n + 1)
				})
			}
		}
		next(0)
	}
	return h
}

var defaultWorkload = workload{clients: 4, ops: 30, keys: []string{"a", "b", "c"}}

// checkStrict runs the history checkers for a strict-quorum run (properties
// 1, 2a and 4) and reports every violation.
func checkStrict(t *testing.T, h *History, c *Cluster) {
	t.Helper()
	vs := CheckReadYourWrites(h)
	vs = append(vs, CheckWriteSafety(h, c)...)
	vs = append(vs, CheckNoLostWrites(h)...)
	for _, v := range vs {
		t.Errorf("property %s on key %q: %s", v.Property, v.Key, v.Detail)
	}
}

// count returns how many ops in h have the given outcome.
func count(h *History, o core.Outcome) int {
	n := 0
	for _, op := range h.Ops {
		if op.Outcome == o {
			n++
		}
	}
	return n
}

// No faults: every operation succeeds, and properties 1 and 2a hold.
func TestPropertiesNoFaults(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := NewCluster(cfg5(), seed)
		c.Net.SetFaults(simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond})
		h := defaultWorkload.run(c, seed)

		if ok, all := count(h, core.OK), len(h.Ops); ok != all {
			t.Errorf("%d of %d ops OK, want all", ok, all)
		}
		checkStrict(t, h, c)
	})
}

// Message loss, duplication and reordering: some operations fail, but
// properties 1 and 2a still hold for those that succeed.
func TestPropertiesMessageLoss(t *testing.T) {
	okOps := 0
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := NewCluster(cfg5(), seed)
		c.Net.SetFaults(simnet.Faults{
			DropRate: 0.1, DupRate: 0.1,
			MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond,
		})
		h := defaultWorkload.run(c, seed)
		okOps += count(h, core.OK)
		checkStrict(t, h, c)
	})
	// Guard against a vacuous pass: the checkers only look at OK ops.
	if okOps == 0 {
		t.Fatalf("no op succeeded in any seed; the checks above proved nothing")
	}
}

// The checkers have teeth: with R+W <= N, property 1 is not promised, and
// under heavy reordering the checker must catch a stale read in some seed.
func TestPropertyOneCatchesNonStrictQuorum(t *testing.T) {
	cfg := cfg5()
	cfg.R, cfg.W = 1, 1 // R+W = 2 <= N = 3
	for seed := int64(1); seed <= seeds; seed++ {
		c := NewCluster(cfg, seed)
		c.Net.SetFaults(simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 30 * time.Millisecond})
		if len(CheckReadYourWrites(defaultWorkload.run(c, seed))) > 0 {
			return // caught one, as expected
		}
	}
	t.Fatalf("no stale read found in %d seeds with R=W=1; the checker may be blind", seeds)
}

// Weak mode: with R+W <= N property 1 is not promised, but properties 2a
// and 4 still are, even under message loss and heavy reordering.
func TestPropertiesNonStrictQuorum(t *testing.T) {
	cfg := cfg5()
	cfg.R, cfg.W = 1, 1
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := NewCluster(cfg, seed)
		c.Net.SetFaults(simnet.Faults{
			DropRate: 0.1, DupRate: 0.1,
			MinDelay: time.Millisecond, MaxDelay: 30 * time.Millisecond,
		})
		h := defaultWorkload.run(c, seed)
		vs := append(CheckWriteSafety(h, c), CheckNoLostWrites(h)...)
		for _, v := range vs {
			t.Errorf("property %s on key %q: %s", v.Property, v.Key, v.Detail)
		}
	})
}
