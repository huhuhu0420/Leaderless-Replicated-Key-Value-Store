// Command bench runs the benchmark and prints one line per configuration.
//
//	go run ./cmd/bench -n 3 -r 2 -w 2 -clients 8
package main

import (
	"flag"
	"fmt"
	"time"

	"dynamo/bench"
	"dynamo/core"
)

func main() {
	nodes := flag.Int("nodes", 5, "cluster size")
	n := flag.Int("n", 3, "replicas per key")
	r := flag.Int("r", 2, "read quorum")
	w := flag.Int("w", 2, "write quorum")
	clients := flag.Int("clients", 8, "concurrent clients")
	ops := flag.Int("ops", 1000, "operations per client")
	seed := flag.Int64("seed", 1, "simulation seed")
	flag.Parse()

	cfg := core.Config{N: *n, R: *r, W: *w, Timeout: 500 * time.Millisecond}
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
	})
	fmt.Printf("%+v\n", res)
}
