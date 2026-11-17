package bench

import (
	"fmt"
	"reflect"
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
