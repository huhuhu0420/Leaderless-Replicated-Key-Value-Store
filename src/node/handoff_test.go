package node

import (
	"slices"
	"testing"

	"dynamo/core"
	"dynamo/dvv"
)

func TestParseHintKey(t *testing.T) {
	cases := []struct {
		in      string
		replica core.NodeID
		key     string
		ok      bool
	}{
		{hintKey("n3", "k"), "n3", "k", true},
		{hintKey("n3", "a/b/c"), "n3", "a/b/c", true}, // keys may contain "/"
		{hintKey("n3", ""), "n3", "", true},
		{"n3", "", "", false}, // no separator
		{"/k", "", "", false}, // empty replica
	}
	for _, c := range cases {
		r, k, ok := parseHintKey(c.in)
		if r != c.replica || k != c.key || ok != c.ok {
			t.Errorf("parseHintKey(%q) = (%q, %q, %v), want (%q, %q, %v)", c.in, r, k, ok, c.replica, c.key, c.ok)
		}
	}
}

// handoffRound fires the handoff timer and returns the StoreReqs it sent.
func handoffRound(t *testing.T, n *testNode) ([]core.StoreReq, []core.Envelope) {
	t.Helper()
	if len(n.net.timers) != 1 {
		t.Fatalf("%d timers scheduled, want just the handoff timer", len(n.net.timers))
	}
	n.net.fireTimers()
	return msgsOf[core.StoreReq](n.net.take())
}

func handoffAck(n *testNode, from core.NodeID, id core.ReqID) {
	n.Handle(core.Envelope{From: from, To: n.id, Msg: core.StoreResp{ID: id}})
}

// With no hints stored, Start schedules nothing, so an idle cluster stays idle.
func TestHandoffIdleWithoutHints(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	n.Start()
	if len(n.net.timers) != 0 {
		t.Errorf("%d timers scheduled with no hints, want 0", len(n.net.timers))
	}
}

// Storing a hint schedules the timer once, however many hints follow.
func TestHandoffScheduledOnce(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	a, _ := dvv.Put(core.Object{}, "n1", nil, []byte("a"))
	storeHint(n, "k1", a, "n3")
	storeHint(n, "k2", a, "n3")
	storeHint(n, "k1", a, "n1")
	if len(n.net.timers) != 1 {
		t.Errorf("%d timers scheduled, want 1", len(n.net.timers))
	}
}

// Full cycle: the hint goes to its replica as a plain StoreReq on the real
// key, the ack deletes it, and once none are left the timer stops.
func TestHandoffDeliversAndDeletes(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	storeHint(n, "k", obj, "n3")

	reqs, envs := handoffRound(t, n)
	if len(reqs) != 1 || envs[0].To != "n3" {
		t.Fatalf("sent %+v, want one StoreReq to n3", envs)
	}
	if reqs[0].Key != "k" || reqs[0].Hint != "" || !dvv.Equal(reqs[0].Obj, obj) {
		t.Errorf("handoff = %+v, want key k, no Hint, the hinted object", reqs[0])
	}
	if reqs[0].ID.Origin != "n2" {
		t.Errorf("handoff ID %v, want one of n2's own", reqs[0].ID)
	}

	handoffAck(n, "n3", reqs[0].ID)
	if keys := n.hints.Keys(""); len(keys) != 0 {
		t.Errorf("hints after ack = %v, want none", keys)
	}

	// The round rescheduled the timer before the ack arrived; that last round
	// finds nothing and schedules nothing more.
	if reqs, _ := handoffRound(t, n); len(reqs) != 0 {
		t.Errorf("sent %+v with no hints left", reqs)
	}
	if len(n.net.timers) != 0 {
		t.Errorf("%d timers scheduled with no hints left, want 0", len(n.net.timers))
	}
}

// Hints for several replicas go out in one round, each to its own replica,
// in sorted key order.
func TestHandoffSeveralReplicas(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	storeHint(n, "b", obj, "n3")
	storeHint(n, "a", obj, "n3")
	storeHint(n, "a", obj, "n1")

	reqs, envs := handoffRound(t, n)
	got := []string{}
	for i, r := range reqs {
		got = append(got, string(envs[i].To)+":"+r.Key)
	}
	if want := []string{"n1:a", "n3:a", "n3:b"}; !slices.Equal(got, want) {
		t.Errorf("handoffs = %v, want %v", got, want)
	}
}

// No ack: the hint stays and is sent again next round.
func TestHandoffRetriesWithoutAck(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	storeHint(n, "k", obj, "n3")

	first, _ := handoffRound(t, n)
	second, envs := handoffRound(t, n)
	if len(second) != 1 || envs[0].To != "n3" || second[0].ID == first[0].ID {
		t.Fatalf("second round sent %+v, want a fresh StoreReq to n3", second)
	}
	if keys := n.hints.Keys(""); len(keys) != 1 {
		t.Errorf("hints = %v, want the one still undelivered", keys)
	}
}

// A new hinted write merged into the hint while the handoff was in flight:
// the ack covers only the old object, so the hint must stay, and the next
// round sends the merged one.
func TestHandoffKeepsHintUpdatedInFlight(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	a, _ := dvv.Put(core.Object{}, "n1", nil, []byte("a"))
	storeHint(n, "k", a, "n3")

	reqs, _ := handoffRound(t, n)
	b, _ := dvv.Put(core.Object{}, "n4", nil, []byte("b"))
	storeHint(n, "k", b, "n3")
	handoffAck(n, "n3", reqs[0].ID)

	if got := hintValues(n, "n3", "k"); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("hint after ack = %v, want [a b] kept", got)
	}
	next, _ := handoffRound(t, n)
	if len(next) != 1 || len(next[0].Obj.Siblings) != 2 {
		t.Errorf("next round sent %+v, want the merged object", next)
	}
}

// An ack from an earlier round arriving late does not delete the hint; it
// is not counted as a client-write ack either.
func TestHandoffIgnoresLateAck(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	storeHint(n, "k", obj, "n3")

	old, _ := handoffRound(t, n)
	handoffRound(t, n)
	handoffAck(n, "n3", old[0].ID)

	if keys := n.hints.Keys(""); len(keys) != 1 {
		t.Errorf("hints = %v, want the hint kept until the current round's ack", keys)
	}
	if out := n.net.take(); len(out) != 0 {
		t.Errorf("late ack produced %+v", out)
	}
}

// After a crash a new Node on the same Storage picks up the hints left
// behind as soon as it starts.
func TestHandoffResumesAfterRestart(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	storeHint(n, "k", obj, "n3")

	net := &fakeTransport{}
	restarted := New("n2", n.cfg, 2, Deps{
		Ring:       n.ring,
		Transport:  net,
		Storage:    n.store,
		Failpoints: core.NoFailpoints{},
		Hints:      n.hints,
	})
	restarted.Start()
	if len(net.timers) != 1 {
		t.Fatalf("%d timers scheduled after restart, want the handoff timer", len(net.timers))
	}
	net.fireTimers()
	reqs, envs := msgsOf[core.StoreReq](net.take())
	if len(reqs) != 1 || envs[0].To != "n3" || reqs[0].Key != "k" {
		t.Errorf("after restart sent %+v, want the hint to n3", envs)
	}
}
