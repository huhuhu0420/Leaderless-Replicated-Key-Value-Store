package harness

import (
	"reflect"
	"testing"
	"time"

	"dynamo/core"
)

// The checker tests build Histories by hand, so they need no cluster.

const tick = time.Millisecond

// put is an OK Put on key k by c1 over [start, end], assigned dot n1:counter.
func put(k string, start, end int, counter uint64) Op {
	return Op{
		Kind: OpPut, Client: "c1", Key: k,
		Start: time.Duration(start) * tick, End: time.Duration(end) * tick,
		Outcome: core.OK, Dot: core.Dot{Node: "n1", Counter: counter},
	}
}

// get is an OK Get on key k by c2 over [start, end] that returned ctx.
func get(k string, start, end int, ctx core.VClock) Op {
	return Op{
		Kind: OpGet, Client: "c2", Key: k,
		Start: time.Duration(start) * tick, End: time.Duration(end) * tick,
		Outcome: core.OK, RetCtx: ctx,
	}
}

func with(op Op, o core.Outcome) Op { op.Outcome = o; return op }

func TestReadYourWrites_OK(t *testing.T) {
	cases := []struct {
		name string
		ops  []Op
	}{
		{"empty history", nil},
		{"get after put sees it",
			[]Op{put("k", 0, 10, 1), get("k", 20, 30, core.VClock{"n1": 1})}},
		{"get sees a later version, which covers the put",
			[]Op{put("k", 0, 10, 1), get("k", 20, 30, core.VClock{"n1": 5})}},
		{"get overlaps put, may miss it",
			[]Op{put("k", 0, 10, 1), get("k", 5, 30, nil)}},
		{"get before put, may miss it",
			[]Op{get("k", 0, 10, nil), put("k", 20, 30, 1)}},
		{"put on another key",
			[]Op{put("a", 0, 10, 1), get("b", 20, 30, nil)}},
		{"failed put promises nothing",
			[]Op{with(put("k", 0, 10, 1), core.Failed), get("k", 20, 30, nil)}},
		{"unknown put promises nothing",
			[]Op{with(put("k", 0, 10, 1), core.Unknown), get("k", 20, 30, nil)}},
		{"failed get returned nothing",
			[]Op{put("k", 0, 10, 1), with(get("k", 20, 30, nil), core.Failed)}},
		{"unknown get returned nothing",
			[]Op{put("k", 0, 10, 1), with(get("k", 20, 30, nil), core.Unknown)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if v := CheckReadYourWrites(&History{Ops: tc.ops}); len(v) != 0 {
				t.Fatalf("violations = %+v, want none", v)
			}
		})
	}
}

func TestReadYourWrites_GetAfterPutMissesIt(t *testing.T) {
	p := put("k", 0, 10, 2)
	g := get("k", 20, 30, core.VClock{"n1": 1}) // saw an older version only
	v := CheckReadYourWrites(&History{Ops: []Op{p, g}})

	if len(v) != 1 {
		t.Fatalf("violations = %+v, want exactly one", v)
	}
	if v[0].Property != "1" || v[0].Key != "k" || !reflect.DeepEqual(v[0].Ops, []Op{p, g}) {
		t.Fatalf("violation = %+v", v[0])
	}
}

// p.End == g.Start counts as "p precedes g".
func TestReadYourWrites_BoundaryCountsAsBefore(t *testing.T) {
	v := CheckReadYourWrites(&History{Ops: []Op{put("k", 0, 10, 1), get("k", 10, 20, nil)}})
	if len(v) != 1 {
		t.Fatalf("violations = %+v, want one", v)
	}
}

// Each (put, get) pair is judged on its own, in History order.
func TestReadYourWrites_ReportsEveryPair(t *testing.T) {
	p1, p2 := put("k", 0, 10, 1), put("k", 0, 10, 2)
	g1 := get("k", 20, 30, core.VClock{"n1": 1}) // sees p1, misses p2
	g2 := get("k", 40, 50, nil)                  // misses both
	v := CheckReadYourWrites(&History{Ops: []Op{p1, p2, g1, g2}})

	var got [][]Op
	for _, x := range v {
		got = append(got, x.Ops)
	}
	want := [][]Op{{p1, g2}, {p2, g1}, {p2, g2}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("violating pairs = %+v\nwant %+v", got, want)
	}
}

// ---- property 2a ----

// storeClock writes an Object with the given clock straight into id's
// Storage, as if the replica had stored those writes.
func storeClock(c *Cluster, id core.NodeID, key string, clock core.VClock) {
	if err := c.storages[id].Put(key, core.Object{Clock: clock}); err != nil {
		panic(err)
	}
}

func TestWriteSafety(t *testing.T) {
	p := put("k", 0, 10, 2) // OK put with dot n1:2
	cases := []struct {
		name    string
		op      Op
		holders int  // replicas of k that store the write
		other   bool // a non-replica stores it too
		newer   bool // holders store a newer clock instead
		want    int  // violations
	}{
		{"W replicas hold it", p, 2, false, false, 0},
		{"all N replicas hold it", p, 3, false, false, 0},
		{"only one replica holds it", p, 1, false, false, 1},
		{"nobody holds it", p, 0, false, false, 1},
		{"a non-replica does not count", p, 1, true, false, 1},
		{"a newer write covers it", p, 2, false, true, 0},
		{"failed put is not checked", with(p, core.Failed), 0, false, false, 0},
		{"unknown put is not checked", with(p, core.Unknown), 0, false, false, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCluster(cfg5(), 1) // W=2 of N=3
			clock := core.VClock{"n1": 2}
			if tc.newer {
				clock = core.VClock{"n1": 5}
			}
			reps := c.Replicas("k")
			for _, id := range reps[:tc.holders] {
				storeClock(c, id, "k", clock)
			}
			if tc.other {
				storeClock(c, nonReplica(t, c, "k"), "k", clock)
			}
			v := CheckWriteSafety(&History{Ops: []Op{tc.op}}, c)
			if len(v) != tc.want {
				t.Fatalf("violations = %+v, want %d", v, tc.want)
			}
			if tc.want > 0 && (v[0].Property != "2a" || v[0].Key != "k") {
				t.Fatalf("violation = %+v", v[0])
			}
		})
	}
}

// A replica that crashed after storing the write still holds it.
func TestWriteSafetyCountsCrashedReplica(t *testing.T) {
	c := NewCluster(cfg5(), 1)
	reps := c.Replicas("k")
	storeClock(c, reps[0], "k", core.VClock{"n1": 2})
	storeClock(c, reps[1], "k", core.VClock{"n1": 2})
	c.Crash(reps[1])
	if v := CheckWriteSafety(&History{Ops: []Op{put("k", 0, 10, 2)}}, c); len(v) != 0 {
		t.Fatalf("violations = %+v, want none", v)
	}
}
