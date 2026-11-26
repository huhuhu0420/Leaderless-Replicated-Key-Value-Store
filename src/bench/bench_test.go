package bench

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/simnet"
)

func params() Params {
	cfg := core.Config{N: 3, R: 2, W: 2, Timeout: 100 * time.Millisecond}
	for i := 0; i < 5; i++ {
		cfg.Nodes = append(cfg.Nodes, core.NodeID(fmt.Sprintf("n%d", i)))
	}
	return Params{
		Cfg: cfg, Seed: 1, Clients: 4, Ops: 50, Keys: 10, ReadRatio: 0.5, ValueSize: 8,
		Faults: simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond},
	}
}

func TestRunNoFaults(t *testing.T) {
	r := Run(params())
	if r.SuccessRate != 1 {
		t.Errorf("SuccessRate = %v, want 1", r.SuccessRate)
	}
	// A Put or Get takes at least two round trips' worth of one-way
	// delays (client -> coordinator -> replica -> coordinator -> client).
	for name, d := range map[string]time.Duration{"put p50": r.PutP50, "get p50": r.GetP50} {
		if d < 4*time.Millisecond {
			t.Errorf("%s = %v, want at least 4 one-way delays of 1ms", name, d)
		}
	}
	if r.PutP50 > r.PutP99 || r.GetP50 > r.GetP99 {
		t.Errorf("p50 above p99: %+v", r)
	}
	if r.Throughput <= 0 || r.Messages == 0 {
		t.Errorf("Throughput = %v, Messages = %d, want both > 0", r.Throughput, r.Messages)
	}
}

func TestRunMessageLossLowersSuccess(t *testing.T) {
	p := params()
	p.Faults.DropRate = 0.2
	if r := Run(p); r.SuccessRate >= 1 || r.SuccessRate <= 0 {
		t.Errorf("SuccessRate = %v, want strictly between 0 and 1", r.SuccessRate)
	}
}

func TestRunDeterministic(t *testing.T) {
	p := params()
	p.Faults.DropRate = 0.1
	if a, b := Run(p), Run(p); !reflect.DeepEqual(a, b) {
		t.Fatalf("same Params, different Results:\n%+v\n%+v", a, b)
	}
}

func TestPercentile(t *testing.T) {
	ms := func(xs ...int) []time.Duration {
		var out []time.Duration
		for _, x := range xs {
			out = append(out, time.Duration(x)*time.Millisecond)
		}
		return out
	}
	cases := []struct {
		in   []time.Duration
		q    float64
		want time.Duration
	}{
		{nil, 0.5, 0},
		{ms(7), 0.99, 7 * time.Millisecond},
		{ms(4, 1, 3, 2), 0.50, 2 * time.Millisecond}, // unsorted input
		{ms(1, 2, 3, 4), 0.99, 4 * time.Millisecond},
		{ms(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), 0.50, 5 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := percentile(tc.in, tc.q); got != tc.want {
			t.Errorf("percentile(%v, %v) = %v, want %v", tc.in, tc.q, got, tc.want)
		}
	}
}

// With R + W > N and no loss, every Get sees every Put that ended before it.
func TestStaleReadRateZeroForStrictQuorum(t *testing.T) {
	p := params()
	p.Faults.MaxDelay = 30 * time.Millisecond
	if r := Run(p); r.StaleReadRate != 0 {
		t.Errorf("StaleReadRate = %v, want 0 for R=W=2, N=3", r.StaleReadRate)
	}
}

// With R = W = 1, a Get may reach a replica the Put has not reached yet.
// A wide delay range and few keys make that happen often. The rate must
// stay in [0, 1] for every seed and be positive for at least one.
func TestStaleReadRatePositiveForWeakQuorum(t *testing.T) {
	const seeds = 10
	positive := false
	for seed := int64(1); seed <= seeds; seed++ {
		p := params()
		p.Seed = seed
		p.Cfg.R, p.Cfg.W = 1, 1
		p.Keys = 2
		p.Faults.MaxDelay = 30 * time.Millisecond
		r := Run(p)
		if r.StaleReadRate < 0 || r.StaleReadRate > 1 {
			t.Errorf("seed %d: StaleReadRate = %v, want in [0, 1]", seed, r.StaleReadRate)
		}
		positive = positive || r.StaleReadRate > 0
	}
	if !positive {
		t.Errorf("no stale read in %d seeds for R=W=1", seeds)
	}
}

func TestSweepOneResultPerConfig(t *testing.T) {
	a, b := params(), params()
	b.Cfg.R, b.Cfg.W = 1, 1
	rs := Sweep([]Params{a, b})
	if len(rs) != 2 {
		t.Fatalf("got %d results, want 2", len(rs))
	}
	if !reflect.DeepEqual(rs[0].Params, a) || !reflect.DeepEqual(rs[1].Params, b) {
		t.Errorf("results are not in config order")
	}
	// The table has a header, a separator, and one row per result.
	if lines := strings.Count(Table(rs), "\n"); lines != 4 {
		t.Errorf("table has %d lines, want 4", lines)
	}
}

// Every config in the default sweep is valid.
// Running the whole sweep is too slow for a test.
func TestDefaultSweepConfigsValid(t *testing.T) {
	n := 0
	for _, g := range DefaultSweep(10, 1) {
		for _, p := range g.Params {
			if err := p.Cfg.Validate(); err != nil {
				t.Errorf("%s: %v", g.Name, err)
			}
			n++
		}
	}
	if n != 26 {
		t.Errorf("default sweep has %d configs, want 26", n)
	}
}

// With 2 of 5 nodes down and W = 2, some keys have only 1 live replica.
// Strict quorum must fail some writes; sloppy quorum hands them to stand-ins.
// Sloppy runs also check that Run ends: hints for a dead node are resent forever.
func TestDownNodesStrictVsSloppy(t *testing.T) {
	p := params()
	p.Down = 2
	strict := Run(p)
	p.Cfg.Sloppy = true
	sloppy := Run(p)
	if strict.PutSuccess >= 1 {
		t.Errorf("strict PutSuccess = %v, want < 1 with 2 nodes down", strict.PutSuccess)
	}
	if sloppy.PutSuccess <= strict.PutSuccess {
		t.Errorf("sloppy PutSuccess = %v, want above strict %v", sloppy.PutSuccess, strict.PutSuccess)
	}
}

// Down = 0 must change nothing: every op succeeds.
func TestPutGetSuccessNoFaults(t *testing.T) {
	r := Run(params())
	if r.PutSuccess != 1 || r.GetSuccess != 1 {
		t.Errorf("PutSuccess = %v, GetSuccess = %v, want 1 and 1", r.PutSuccess, r.GetSuccess)
	}
}
