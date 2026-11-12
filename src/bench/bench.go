// Package bench runs a fixed workload against a simulated cluster and
// reports the metrics named in the proposal.
package bench

import (
	"time"

	"dynamo/core"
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

func Run(p Params) Result {
	panic("TODO")
}
