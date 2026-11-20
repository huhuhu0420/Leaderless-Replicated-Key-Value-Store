package harness

import (
	"fmt"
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

// ---- property 3 ----

// storeObj writes obj straight into id's Storage.
func storeObj(c *Cluster, id core.NodeID, key string, obj core.Object) {
	if err := c.storages[id].Put(key, obj); err != nil {
		panic(err)
	}
}

// obj builds an Object holding one sibling per dot n1:counter, with a clock
// that covers exactly those dots.
func obj(counters ...uint64) core.Object {
	o := core.Object{Clock: core.VClock{}}
	for _, n := range counters {
		o.Siblings = append(o.Siblings, core.Sibling{
			Dot:   core.Dot{Node: "n1", Counter: n},
			Value: []byte(fmt.Sprintf("v%d", n)),
		})
		o.Clock["n1"] = max(o.Clock["n1"], n)
	}
	return o
}

func TestConverged(t *testing.T) {
	cases := []struct {
		name string
		objs []*core.Object // one per replica of k; nil means nothing stored
		want int
	}{
		{"never written", []*core.Object{nil, nil, nil}, 0},
		{"all equal", []*core.Object{ptr(obj(1, 2)), ptr(obj(1, 2)), ptr(obj(1, 2))}, 0},
		{"siblings in another order", []*core.Object{ptr(obj(1, 2)), ptr(obj(2, 1)), ptr(obj(1, 2))}, 0},
		{"one replica has nothing", []*core.Object{ptr(obj(1)), ptr(obj(1)), nil}, 1},
		{"one replica misses a sibling", []*core.Object{ptr(obj(1, 2)), ptr(obj(1, 2)), ptr(obj(1))}, 1},
		{"same siblings, different clock",
			[]*core.Object{ptr(obj(1)), ptr(obj(1)), {Siblings: obj(1).Siblings, Clock: core.VClock{"n1": 1, "n2": 4}}}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewCluster(cfg5(), 1)
			for i, id := range c.Replicas("k") {
				if tc.objs[i] != nil {
					storeObj(c, id, "k", *tc.objs[i])
				}
			}
			v := CheckConverged(c, []string{"k"})
			if len(v) != tc.want {
				t.Fatalf("violations = %+v, want %d", v, tc.want)
			}
			if tc.want > 0 && (v[0].Property != "3a" || v[0].Key != "k") {
				t.Fatalf("violation = %+v", v[0])
			}
		})
	}
}

func ptr(o core.Object) *core.Object { return &o }

// Only the key's N replicas must agree; other nodes may hold anything.
func TestConvergedIgnoresNonReplica(t *testing.T) {
	c := NewCluster(cfg5(), 1)
	for _, id := range c.Replicas("k") {
		storeObj(c, id, "k", obj(1))
	}
	storeObj(c, nonReplica(t, c, "k"), "k", obj(1, 2))
	if v := CheckConverged(c, []string{"k"}); len(v) != 0 {
		t.Fatalf("violations = %+v, want none", v)
	}
}

// A crashed replica is still judged by what its Storage holds.
func TestConvergedChecksCrashedReplica(t *testing.T) {
	c := NewCluster(cfg5(), 1)
	reps := c.Replicas("k")
	storeObj(c, reps[0], "k", obj(1, 2))
	storeObj(c, reps[1], "k", obj(1, 2))
	storeObj(c, reps[2], "k", obj(1))
	c.Crash(reps[2])
	if v := CheckConverged(c, []string{"k"}); len(v) != 1 {
		t.Fatalf("violations = %+v, want one", v)
	}
}

// One violation per divergent key, in the order the keys were given.
func TestConvergedReportsEachKeyInOrder(t *testing.T) {
	c := NewCluster(cfg5(), 1)
	for _, k := range []string{"a", "b", "c"} {
		reps := c.Replicas(k)
		storeObj(c, reps[0], k, obj(1))
		storeObj(c, reps[1], k, obj(1))
		if k != "b" { // only b converged
			storeObj(c, reps[2], k, obj(1, 2))
		} else {
			storeObj(c, reps[2], k, obj(1))
		}
	}
	v := CheckConverged(c, []string{"c", "b", "a"})
	var keys []string
	for _, x := range v {
		keys = append(keys, x.Key)
	}
	if !reflect.DeepEqual(keys, []string{"c", "a"}) {
		t.Fatalf("violating keys = %v, want [c a]", keys)
	}
}

// ---- property 4 ----

// sees returns g with one sibling per dot n1:counter.
func sees(g Op, counters ...uint64) Op {
	g.Siblings = obj(counters...).Siblings
	return g
}

// putCtx is put with the context the client sent.
func putCtx(k string, start, end int, counter uint64, ctx core.VClock) Op {
	p := put(k, start, end, counter)
	p.Ctx = ctx
	return p
}

func TestNoLostWrites_OK(t *testing.T) {
	both := core.VClock{"n1": 2}
	cases := []struct {
		name string
		ops  []Op
	}{
		{"empty history", nil},
		{"concurrent puts both returned",
			[]Op{put("k", 0, 10, 1), put("k", 0, 10, 2), sees(get("k", 20, 30, both), 1, 2)}},
		{"get that does not know the dot may miss it (staleness, not loss)",
			[]Op{put("k", 0, 10, 1), put("k", 0, 10, 2), sees(get("k", 20, 30, core.VClock{"n1": 0}))}},
		{"dropped after a put whose ctx covers it",
			[]Op{put("k", 0, 10, 1), putCtx("k", 20, 30, 2, core.VClock{"n1": 1}), sees(get("k", 40, 50, both), 2)}},
		{"a failed put with that ctx still counts",
			[]Op{put("k", 0, 10, 1), with(putCtx("k", 20, 30, 2, core.VClock{"n1": 1}), core.Failed), sees(get("k", 40, 50, both), 2)}},
		{"covering put overlaps the get",
			[]Op{put("k", 0, 10, 1), putCtx("k", 35, 60, 2, core.VClock{"n1": 1}), sees(get("k", 40, 50, both), 2)}},
		{"failed get returned nothing",
			[]Op{put("k", 0, 10, 1), put("k", 0, 10, 2), with(sees(get("k", 20, 30, both), 2), core.Failed)}},
		{"put on another key",
			[]Op{put("a", 0, 10, 1), sees(get("b", 20, 30, core.VClock{"n1": 1}))}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if v := CheckNoLostWrites(&History{Ops: tc.ops}); len(v) != 0 {
				t.Fatalf("violations = %+v, want none", v)
			}
		})
	}
}

func TestNoLostWrites_Lost(t *testing.T) {
	both := core.VClock{"n1": 2}
	cases := []struct {
		name    string
		ops     []Op
		witness int // index in ops of the op that revealed the lost dot
		get     int // index in ops of the get that lost it
	}{
		{"concurrent ok put dropped",
			[]Op{put("k", 0, 10, 1), put("k", 0, 10, 2), sees(get("k", 20, 30, both), 2)}, 0, 2},
		{"value of an unknown put, seen once, then dropped",
			[]Op{with(put("k", 0, 10, 0), core.Unknown), put("k", 0, 10, 2),
				sees(get("k", 20, 30, both), 1, 2), sees(get("k", 40, 50, both), 2)}, 2, 3},
		{"covering put on another key does not count",
			[]Op{put("k", 0, 10, 1), putCtx("x", 20, 30, 2, core.VClock{"n1": 1}), sees(get("k", 40, 50, both), 2)}, 0, 2},
		{"covering put issued only after the get ended",
			[]Op{put("k", 0, 10, 1), sees(get("k", 40, 50, both), 2), putCtx("k", 60, 70, 2, core.VClock{"n1": 1})}, 0, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := CheckNoLostWrites(&History{Ops: tc.ops})
			if len(v) != 1 {
				t.Fatalf("violations = %+v, want exactly one", v)
			}
			want := []Op{tc.ops[tc.witness], tc.ops[tc.get]}
			if v[0].Property != "4" || v[0].Key != "k" || !reflect.DeepEqual(v[0].Ops, want) {
				t.Fatalf("violation = %+v\nwant ops %+v", v[0], want)
			}
		})
	}
}

// A Put sent with a context must dominate every value in that context: a
// Get that returns the Put's value must not also return one of those.
func TestNoLostWrites_Dominates(t *testing.T) {
	ctx1 := core.VClock{"n1": 1}
	both := core.VClock{"n1": 3}
	unknown := func(value string, ctx core.VClock) Op {
		p := with(putCtx("k", 10, 20, 0, ctx), core.Unknown)
		p.Dot = core.Dot{}
		p.Value = []byte(value)
		return p
	}
	cases := []struct {
		name string
		ops  []Op
		want int
	}{
		{"new value alone", []Op{putCtx("k", 10, 20, 2, ctx1), sees(get("k", 30, 40, both), 2)}, 0},
		{"new value with a concurrent sibling", []Op{put("k", 0, 5, 3), putCtx("k", 10, 20, 2, ctx1), sees(get("k", 30, 40, both), 2, 3)}, 0},
		{"new value next to the value it replaced", []Op{putCtx("k", 10, 20, 2, ctx1), sees(get("k", 30, 40, both), 1, 2)}, 1},
		{"unknown put recognised by its value", []Op{unknown("v2", ctx1), sees(get("k", 30, 40, both), 1, 2)}, 1},
		{"unknown put whose value never shows up", []Op{unknown("zz", ctx1), sees(get("k", 30, 40, both), 1, 2)}, 0},
		{"put on another key", []Op{putCtx("x", 10, 20, 2, ctx1), sees(get("k", 30, 40, both), 1, 2)}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := CheckNoLostWrites(&History{Ops: tc.ops})
			if len(v) != tc.want {
				t.Fatalf("violations = %+v, want %d", v, tc.want)
			}
			if tc.want > 0 {
				want := []Op{tc.ops[0], tc.ops[len(tc.ops)-1]}
				if v[0].Property != "4" || !reflect.DeepEqual(v[0].Ops, want) {
					t.Fatalf("violation = %+v\nwant ops %+v", v[0], want)
				}
			}
		})
	}
}
