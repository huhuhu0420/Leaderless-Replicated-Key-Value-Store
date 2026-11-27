// Package bench runs a fixed workload against a simulated cluster and
// reports the metrics named in the proposal.
package bench

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"time"

	"dynamo/client"
	"dynamo/core"
	"dynamo/harness"
	"dynamo/simnet"
)

// Params is one benchmark configuration. Sprint 1 runs a single Params;
// Sprint 2 sweeps (N, R, W), Clients, and the fault profile.
type Params struct {
	Cfg       core.Config
	Seed      int64
	Clients   int     // concurrent closed-loop clients
	Ops       int     // operations per client
	Keys      int     // size of the key space
	ReadRatio float64 // fraction of operations that are Gets
	ValueSize int     // bytes
	Faults    simnet.Faults
	Down      int // # of nodes crashed for the whole run: crashes Cfg.Nodes[:Down] nodes
}

// Result is what one run produces. Latencies are in simulated time, so they
// reflect message delays and round trips rather than CPU cost.
type Result struct {
	Params Params

	PutP50, PutP99 time.Duration
	GetP50, GetP99 time.Duration
	// Throughput is completed operations per simulated second.
	// Each client runs one op at a time, so it does 1 / latency ops per
	// second. Nothing in the simulator gets busy, so clients never slow each
	// other down, and Throughput ≈ Clients * (1 / mean latency).
	// It does not show how much load the cluster can take.
	Throughput  float64
	SuccessRate float64 // availability: fraction of operations that ended OK
	PutSuccess  float64 // the same for Puts only
	GetSuccess  float64 // the same for Gets only

	// StaleReadRate is the fraction of OK Gets that missed an OK Put.
	// That Put had already ended when the Get started (a property 1 miss).
	// It should be 0 when R + W > N.
	StaleReadRate float64
	Messages      uint64 // total sent, for repair overhead
}

// Run builds a fresh cluster, drives the workload to completion, and
// reports the metrics. The same Params always give the same Result.
//
// Each client is closed-loop: it issues its next operation as soon as the
// previous one ends. Keys are picked uniformly from "k0".."k<Keys-1>". A Put
// carries the context of that client's latest Get on the key, as an
// application updating a value would. Latencies count OK operations only;
// Failed and Unknown ones show up in SuccessRate and Throughput instead.
//
// Clients send only to live nodes because sending to dead nodes test only
// the client timeout not the cluster availability.
func Run(p Params) Result {
	c := harness.NewCluster(p.Cfg, p.Seed)
	h := &harness.History{} // every op, for the stale-read rate
	c.Net.SetFaults(p.Faults)
	for _, id := range p.Cfg.Nodes[:p.Down] {
		c.Crash(id)
	}
	live := p.Cfg.Nodes[p.Down:]
	rng := rand.New(rand.NewSource(p.Seed))
	value := make([]byte, p.ValueSize)

	var puts, gets []time.Duration // latencies of OK operations
	var putN, getN count           // ops ended, and ended OK, per kind
	var last time.Duration         // when the last operation ended

	finish := func(start time.Duration, o core.Outcome, lat *[]time.Duration, n *count) {
		n.done++
		last = c.Net.Now()
		if o == core.OK {
			n.ok++
			*lat = append(*lat, last-start)
		}
	}

	for i := 0; i < p.Clients; i++ {
		id := core.NodeID(fmt.Sprintf("c%d", i))
		cl := harness.NewRecorder(h, id, c.NewClient(id), c.Net)
		ctxs := make(map[string]core.VClock) // latest Get context per key

		var next func(n int)
		next = func(n int) {
			if n == p.Ops {
				return
			}
			key := fmt.Sprintf("k%d", rng.Intn(p.Keys))
			via := live[rng.Intn(len(live))]
			start := c.Net.Now()
			if rng.Float64() < p.ReadRatio {
				cl.Get(via, key, func(r client.GetResult) {
					if r.Outcome == core.OK {
						ctxs[key] = r.Ctx
					}
					finish(start, r.Outcome, &gets, &getN)
					next(n + 1)
				})
			} else {
				cl.Put(via, key, value, ctxs[key], func(r client.PutResult) {
					finish(start, r.Outcome, &puts, &putN)
					next(n + 1)
				})
			}
		}
		next(0)
	}
	// Stop when the last op ends, not when the network is idle.
	// Because with sloppy quorum, hints for a dead node are resent forever.
	for putN.done+getN.done < p.Clients*p.Ops && c.Net.Step() {
	}

	done, ok := putN.done+getN.done, putN.ok+getN.ok
	res := Result{Params: p, Messages: c.Net.Stats().Sent}
	res.PutP50, res.PutP99 = percentile(puts, 0.50), percentile(puts, 0.99)
	res.GetP50, res.GetP99 = percentile(gets, 0.50), percentile(gets, 0.99)
	res.SuccessRate = ratio(ok, done)
	res.PutSuccess, res.GetSuccess = putN.rate(), getN.rate()
	if last > 0 {
		res.Throughput = float64(done) / last.Seconds()
	}
	res.StaleReadRate = staleReadRate(h)
	return res
}

// count tracks how many ops of one kind ended, and how many ended OK.
type count struct{ done, ok int }

func (n count) rate() float64 { return ratio(n.ok, n.done) }

// ratio returns a / b, or 0 when b is 0.
func ratio(a, b int) float64 {
	if b == 0 {
		return 0
	}
	return float64(a) / float64(b)
}

// staleReadRate returns the fraction of OK Gets that missed an earlier OK
// Put on the same key. It reuses the property 1 checker.
func staleReadRate(h *harness.History) float64 {
	okGets := 0
	for _, op := range h.Ops {
		if op.Kind == harness.OpGet && op.Outcome == core.OK {
			okGets++
		}
	}
	if okGets == 0 {
		return 0
	}
	// One Get can miss several Puts, so count each Get once.
	// A client runs one op at a time, so client and start time name a Get.
	type getID struct {
		client core.NodeID
		start  time.Duration
	}
	stale := make(map[getID]bool)
	for _, v := range harness.CheckReadYourWrites(h) {
		g := v.Ops[1] // Ops is {the Put, the Get that missed it}
		stale[getID{g.Client, g.Start}] = true
	}
	return float64(len(stale)) / float64(okGets)
}

// percentile returns the q-th quantile (0 < q <= 1) of ds by the
// nearest-rank method: the smallest value with at least q of all values at
// or below it. It returns 0 for no values. ds is sorted in place.
func percentile(ds []time.Duration, q float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	slices.Sort(ds)
	rank := int(math.Ceil(q * float64(len(ds))))
	return ds[max(rank, 1)-1]
}
