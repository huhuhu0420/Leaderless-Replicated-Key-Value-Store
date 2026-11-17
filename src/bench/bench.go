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
}

// Result is what one run produces. Latencies are in simulated time, so they
// reflect message delays and round trips rather than CPU cost.
type Result struct {
	Params Params

	PutP50, PutP99 time.Duration
	GetP50, GetP99 time.Duration
	Throughput     float64 // completed operations per simulated second
	SuccessRate    float64 // availability: fraction of operations that ended OK

	// Sprint 2 and later.
	StaleReadRate float64 // only meaningful when R + W <= N
	Messages      uint64  // total sent, for repair overhead
}

// Run builds a fresh cluster, drives the workload to completion, and
// reports the metrics. The same Params always give the same Result.
//
// Each client is closed-loop: it issues its next operation as soon as the
// previous one ends. Keys are picked uniformly from "k0".."k<Keys-1>". A Put
// carries the context of that client's latest Get on the key, as an
// application updating a value would. Latencies count OK operations only;
// Failed and Unknown ones show up in SuccessRate and Throughput instead.
func Run(p Params) Result {
	c := harness.NewCluster(p.Cfg, p.Seed)
	c.Net.SetFaults(p.Faults)
	rng := rand.New(rand.NewSource(p.Seed))
	value := make([]byte, p.ValueSize)

	var puts, gets []time.Duration // latencies of OK operations
	done, ok := 0, 0               // operations ended, and ended OK
	var last time.Duration         // when the last operation ended

	finish := func(start time.Duration, o core.Outcome, lat *[]time.Duration) {
		done++
		last = c.Net.Now()
		if o == core.OK {
			ok++
			*lat = append(*lat, last-start)
		}
	}

	for i := 0; i < p.Clients; i++ {
		cl := c.NewClient(core.NodeID(fmt.Sprintf("c%d", i)))
		ctxs := make(map[string]core.VClock) // latest Get context per key

		var next func(n int)
		next = func(n int) {
			if n == p.Ops {
				return
			}
			key := fmt.Sprintf("k%d", rng.Intn(p.Keys))
			via := p.Cfg.Nodes[rng.Intn(len(p.Cfg.Nodes))]
			start := c.Net.Now()
			if rng.Float64() < p.ReadRatio {
				cl.Get(via, key, func(r client.GetResult) {
					if r.Outcome == core.OK {
						ctxs[key] = r.Ctx
					}
					finish(start, r.Outcome, &gets)
					next(n + 1)
				})
			} else {
				cl.Put(via, key, value, ctxs[key], func(r client.PutResult) {
					finish(start, r.Outcome, &puts)
					next(n + 1)
				})
			}
		}
		next(0)
	}
	c.Net.RunUntilIdle()

	res := Result{Params: p, Messages: c.Net.Stats().Sent}
	res.PutP50, res.PutP99 = percentile(puts, 0.50), percentile(puts, 0.99)
	res.GetP50, res.GetP99 = percentile(gets, 0.50), percentile(gets, 0.99)
	if done > 0 {
		res.SuccessRate = float64(ok) / float64(done)
	}
	if last > 0 {
		res.Throughput = float64(done) / last.Seconds()
	}
	return res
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
