// Command bench runs the benchmark and prints one line per configuration.
//
//	go run ./cmd/bench -n 3 -r 2 -w 2 -clients 8
//	go run ./cmd/bench -r 1 -w 1 -no-read-repair
//
// With -sweep it runs a fixed list of configs and prints markdown tables.
//
//	go run ./cmd/bench -sweep
package main

import (
	"flag"
	"fmt"
	"time"

	"dynamo/bench"
	"dynamo/core"
	"dynamo/simnet"
)

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	n := flag.Int("n", 3, "replicas per key")
	r := flag.Int("r", 2, "read quorum")
	w := flag.Int("w", 2, "write quorum")
	clients := flag.Int("clients", 8, "concurrent clients")
	ops := flag.Int("ops", 1000, "operations per client")
	seed := flag.Int64("seed", 1, "simulation seed")
	minDelay := flag.Duration("min-delay", time.Millisecond, "minimum one-way message delay")
	maxDelay := flag.Duration("max-delay", 10*time.Millisecond, "maximum one-way message delay")
	drop := flag.Float64("drop", 0, "probability a message is lost")
	noRepair := flag.Bool("no-read-repair", false, "turn read repair off")
	sweep := flag.Bool("sweep", false, "run the fixed sweep; only -ops and -seed apply")
	flag.Parse()

	if *sweep {
		runSweep(*ops, *seed)
		return
	}

	cfg := core.Config{N: *n, R: *r, W: *w, Timeout: 500 * time.Millisecond, NoReadRepair: *noRepair}
	for i := 0; i < *nodes; i++ {
		cfg.Nodes = append(cfg.Nodes, core.NodeID(fmt.Sprintf("n%d", i)))
	}
	if err := cfg.Validate(); err != nil {
		fmt.Println("bad config:", err)
		return
	}

	res := bench.Run(bench.Params{
		Cfg: cfg, Seed: *seed, Clients: *clients, Ops: *ops,
		Keys: 100, ReadRatio: 0.5, ValueSize: 64,
		Faults: simnet.Faults{DropRate: *drop, MinDelay: *minDelay, MaxDelay: *maxDelay},
	})
	fmt.Printf("N=%d R=%d W=%d clients=%d drop=%.2f | put p50=%v p99=%v | get p50=%v p99=%v | %.0f ops/s | success %.1f%% | stale reads %.1f%% | %d msgs\n",
		*n, *r, *w, *clients, *drop,
		res.PutP50.Round(time.Microsecond), res.PutP99.Round(time.Microsecond),
		res.GetP50.Round(time.Microsecond), res.GetP99.Round(time.Microsecond),
		res.Throughput, 100*res.SuccessRate, 100*res.StaleReadRate, res.Messages)
}

// runSweep prints one markdown table per group of the default sweep.
func runSweep(ops int, seed int64) {
	fmt.Printf("5 nodes, N=3, %d ops per client, 50%% reads, seed %d.\nUnless a row says otherwise: 8 clients, 100 keys, one-way delay %v to %v, no loss, no crashes.\n",
		ops, seed, bench.SweepMinDelay, bench.SweepMaxDelay)
	for _, g := range bench.DefaultSweep(ops, seed) {
		fmt.Printf("\n### %s\n\n%s", g.Name, bench.Table(bench.Sweep(g.Params)))
	}
}
