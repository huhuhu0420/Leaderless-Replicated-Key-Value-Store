package bench

import (
	"fmt"
	"strings"
	"time"

	"dynamo/core"
	"dynamo/simnet"
)

// Default sweep delays. The range is wide on purpose: with R + W <= N, a Get
// must be able to reach a replica before a Put does, or no stale read shows up.
const (
	SweepMinDelay = time.Millisecond
	SweepMaxDelay = 30 * time.Millisecond
)

// Group is a set of configs that differ in one parameter.
type Group struct {
	Name   string
	Params []Params
}

// DefaultSweep returns the Sprint 2 sweep: 5 nodes, N = 3, 8 clients.
// Each group varies one thing: quorum sizes, message loss, key count,
// message delay, crashed nodes, or read repair.
func DefaultSweep(ops int, seed int64) []Group {
	// base is the default config; each group changes one part of it.
	base := func(r, w int) Params {
		cfg := core.Config{N: 3, R: r, W: w, Timeout: 500 * time.Millisecond}
		for i := 0; i < 5; i++ {
			cfg.Nodes = append(cfg.Nodes, core.NodeID(fmt.Sprintf("n%d", i)))
		}
		return Params{
			Cfg: cfg, Seed: seed, Clients: 8, Ops: ops,
			Keys: 100, ReadRatio: 0.5, ValueSize: 64,
			Faults: simnet.Faults{MinDelay: SweepMinDelay, MaxDelay: SweepMaxDelay},
		}
	}

	quorum := Group{Name: "Quorum sizes"}
	for _, rw := range [][2]int{{1, 1}, {1, 2}, {2, 1}, {2, 2}, {1, 3}, {3, 1}, {3, 3}} {
		quorum.Params = append(quorum.Params, base(rw[0], rw[1]))
	}

	loss := Group{Name: "10% message loss"}
	for _, rw := range [][2]int{{2, 2}, {1, 1}} {
		p := base(rw[0], rw[1])
		p.Faults.DropRate = 0.1
		loss.Params = append(loss.Params, p)
	}

	// Stale reads need a Get soon after a Put on the same key.
	// So fewer keys means more stale reads.
	keys := Group{Name: "Key count (weak quorum)"}
	for _, n := range []int{100, 10, 3} {
		p := base(1, 1)
		p.Keys = n
		keys.Params = append(keys.Params, p)
	}

	// Proposal: measure the stale-read rate as injected delay increases.
	// Test hot(3) keys only because stale reads are too rare to compare with 100 keys.
	delay := Group{Name: "Message delay (weak quorum, 3 keys)"}
	for _, max := range []time.Duration{10, 30, 100, 200} {
		p := base(1, 1)
		p.Keys = 3
		p.Faults.MaxDelay = max * time.Millisecond
		delay.Params = append(delay.Params, p)
	}

	// Strict vs sloppy quorum with 0, 1, or 2 nodes crashed.
	down := Group{Name: "Crashed nodes"}
	for _, sloppy := range []bool{false, true} {
		for k := 0; k <= 2; k++ {
			p := base(2, 2)
			p.Cfg.Sloppy = sloppy
			p.Down = k
			down.Params = append(down.Params, p)
		}
	}

	// Read repair on and off, to see its cost and its benefit.
	// Repair messages come from two places:
	//   - a fault: a write was lost, so a replica is really behind.
	//   - timing: a Get reads a replica that a Put has not reached yet.
	// With R = W = 1, each op ends sooner, so there are more Puts per
	// second, and a Get more often comes while a Put is on its way.
	repair := Group{Name: "Read repair"}
	for _, f := range []struct {
		r, w int
		drop float64
	}{{2, 2, 0}, {1, 1, 0}, {2, 2, 0.1}} {
		for _, off := range []bool{false, true} {
			p := base(f.r, f.w)
			p.Faults.DropRate = f.drop
			p.Cfg.NoReadRepair = off
			repair.Params = append(repair.Params, p)
		}
	}

	return []Group{quorum, loss, keys, delay, down, repair}
}

// Sweep runs every config and returns one Result per config, in order.
func Sweep(ps []Params) []Result {
	out := make([]Result, len(ps))
	for i, p := range ps {
		out[i] = Run(p)
	}
	return out
}

// Table formats results as a markdown table, one row per Result.
// N is left out: the sweep header gives it.
func Table(rs []Result) string {
	var b strings.Builder
	b.WriteString("| R | W | sloppy | repair | down | clients | keys | max delay | drop | put p50 / p99 | get p50 / p99 | ops/s | put ok | get ok | stale reads | msgs |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rs {
		p := r.Params
		fmt.Fprintf(&b, "| %d | %d | %s | %s | %d | %d | %d | %v | %.0f%% | %s | %s | %.0f | %.1f%% | %.1f%% | %.1f%% | %d |\n",
			p.Cfg.R, p.Cfg.W, yesNo(p.Cfg.Sloppy), yesNo(!p.Cfg.NoReadRepair), p.Down, p.Clients, p.Keys, p.Faults.MaxDelay, 100*p.Faults.DropRate,
			pair(r.PutP50, r.PutP99), pair(r.GetP50, r.GetP99),
			r.Throughput, 100*r.PutSuccess, 100*r.GetSuccess, 100*r.StaleReadRate, r.Messages)
	}
	return b.String()
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

// pair prints two latencies in milliseconds, e.g. "21.9 / 36.4 ms".
func pair(p50, p99 time.Duration) string {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return fmt.Sprintf("%.1f / %.1f ms", ms(p50), ms(p99))
}
