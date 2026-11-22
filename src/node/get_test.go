package node

import (
	"slices"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/dvv"
)

// Three nodes with N=3 and the given read quorum.
func cfgR(r int) core.Config {
	cfg := cfg3(2)
	cfg.R = r
	return cfg
}

// As in clientPut, ReplyTo differs from ID.Origin on purpose.
func clientGet(key string) core.ClientGet {
	return core.ClientGet{
		ID:      core.ReqID{Origin: "c1", Epoch: 1, Seq: 9},
		ReplyTo: "c1-inbox",
		Key:     key,
	}
}

func get(n *testNode, msg core.ClientGet) []core.Envelope {
	n.Handle(core.Envelope{From: "c1", To: "n1", Msg: msg})
	return n.net.take()
}

// fetched delivers a FetchResp from a replica to the coordinator.
func fetched(n *testNode, from core.NodeID, id core.ReqID, obj core.Object) []core.Envelope {
	n.Handle(core.Envelope{From: from, To: "n1", Msg: core.FetchResp{ID: id, Obj: obj}})
	return n.net.take()
}

// fetchID returns the ReqID of the FetchReqs among envs, failing unless there
// is one FetchReq to each of n2 and n3 sharing a single ID.
func fetchID(t *testing.T, envs []core.Envelope, client core.ClientGet) core.ReqID {
	t.Helper()
	reqs, from := msgsOf[core.FetchReq](envs)
	if len(reqs) != 2 {
		t.Fatalf("got %d FetchReqs, want 2: %+v", len(reqs), envs)
	}
	to := []core.NodeID{from[0].To, from[1].To}
	slices.Sort(to)
	if !slices.Equal(to, []core.NodeID{"n2", "n3"}) {
		t.Errorf("FetchReqs sent to %v, want [n2 n3]", to)
	}
	for _, r := range reqs {
		if r.Key != client.Key {
			t.Errorf("FetchReq key = %q, want %q", r.Key, client.Key)
		}
		if r.ID == client.ID {
			t.Errorf("FetchReq reuses the client's ReqID %v; it needs its own (nextID)", r.ID)
		}
	}
	return reqs[0].ID
}

func wantNoGetReply(t *testing.T, when string, envs []core.Envelope) {
	t.Helper()
	if resps, _ := msgsOf[core.ClientGetResp](envs); len(resps) != 0 {
		t.Fatalf("%s: unexpected ClientGetResp %+v", when, resps)
	}
}

// wantGetReply fails unless envs holds exactly one ok ClientGetResp for msg,
// sent to ReplyTo, with the given sibling values. It returns the reply.
func wantGetReply(t *testing.T, when string, envs []core.Envelope, msg core.ClientGet, want ...string) core.ClientGetResp {
	t.Helper()
	resps, from := msgsOf[core.ClientGetResp](envs)
	if len(resps) != 1 {
		t.Fatalf("%s: got %d ClientGetResps, want 1: %+v", when, len(resps), envs)
	}
	r := resps[0]
	if from[0].To != msg.ReplyTo {
		t.Errorf("%s: reply sent to %q, want ReplyTo %q", when, from[0].To, msg.ReplyTo)
	}
	if r.ID != msg.ID || r.Err != "" {
		t.Errorf("%s: reply = %+v, want ID %v and no error", when, r, msg.ID)
	}
	got := []string{}
	for _, s := range r.Siblings {
		got = append(got, string(s.Value))
	}
	slices.Sort(got)
	if want == nil {
		want = []string{}
	}
	if !slices.Equal(got, want) {
		t.Errorf("%s: siblings = %v, want %v", when, got, want)
	}
	return r
}

// ---- coordinator ----

// Basic: fan out FetchReqs, count the local object as the first reply, and
// answer the client exactly once, when the R-th reply arrives.
func TestGetReachesQuorum(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	obj, dot := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	n.store.Put("k", obj)
	msg := clientGet("k")

	out := get(n, msg)
	id := fetchID(t, out, msg)
	wantNoGetReply(t, "before any remote reply", out)

	r := wantGetReply(t, "after R replies", fetched(n, "n2", id, obj), msg, "v1")
	if !r.Ctx.Covers(dot) {
		t.Errorf("Ctx %v does not cover the returned dot %v", r.Ctx, dot)
	}

	wantNoGetReply(t, "late reply", fetched(n, "n3", id, obj))
}

// R=1: the local object alone is a quorum.
func TestGetROne(t *testing.T) {
	n := newTestNode("n1", cfgR(1))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	n.store.Put("k", obj)
	msg := clientGet("k")

	wantGetReply(t, "R=1", get(n, msg), msg, "v1")
}

// The coordinator holds a stale value; the reply must be the newer one.
func TestGetReturnsNewerRemote(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1, _ := dvv.Put(core.Object{}, "n2", nil, []byte("v1"))
	v2, d2 := dvv.Put(v1, "n2", v1.Clock, []byte("v2"))
	n.store.Put("k", v1)
	msg := clientGet("k")

	id := fetchID(t, get(n, msg), msg)
	r := wantGetReply(t, "stale local", fetched(n, "n2", id, v2), msg, "v2")
	if !r.Ctx.Covers(d2) {
		t.Errorf("Ctx %v does not cover %v", r.Ctx, d2)
	}
}

// Abnormal: two replicas hold concurrent writes, so the client gets both
// siblings and a context covering both.
func TestGetReturnsConcurrentSiblings(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	a, da := dvv.Put(core.Object{}, "n1", nil, []byte("fromA"))
	b, db := dvv.Put(core.Object{}, "n2", nil, []byte("fromB"))
	n.store.Put("k", a)
	msg := clientGet("k")

	id := fetchID(t, get(n, msg), msg)
	r := wantGetReply(t, "concurrent", fetched(n, "n2", id, b), msg, "fromA", "fromB")
	if !r.Ctx.Covers(da) || !r.Ctx.Covers(db) {
		t.Errorf("Ctx %v does not cover both %v and %v", r.Ctx, da, db)
	}
}

// Abnormal: nobody has the key. A replica without it still counts as a
// reply, so the read succeeds with no siblings instead of timing out.
func TestGetMissingKey(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	msg := clientGet("nope")

	out := get(n, msg)
	id := fetchID(t, out, msg)
	wantNoGetReply(t, "before any remote reply", out)

	wantGetReply(t, "missing key", fetched(n, "n2", id, core.Object{}), msg)
}

// Abnormal: the same reply delivered twice counts once.
func TestGetDuplicateReply(t *testing.T) {
	n := newTestNode("n1", cfgR(3))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	n.store.Put("k", obj)
	msg := clientGet("k")

	id := fetchID(t, get(n, msg), msg)
	wantNoGetReply(t, "first reply from n2", fetched(n, "n2", id, obj))
	wantNoGetReply(t, "duplicate reply from n2", fetched(n, "n2", id, obj))
	wantGetReply(t, "after 3 distinct replies", fetched(n, "n3", id, obj), msg, "v1")
}

// Abnormal: a reply to a request this node never made is ignored.
func TestGetUnknownReply(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	get(n, clientGet("k"))

	stray := core.ReqID{Origin: "n9", Epoch: 4, Seq: 99}
	if out := fetched(n, "n2", stray, core.Object{}); len(out) != 0 {
		t.Errorf("stray reply produced %+v, want nothing", out)
	}
}

// Abnormal: a node that is not a replica of the key forwards the request
// unchanged to one that is.
func TestGetForwardedByNonReplica(t *testing.T) {
	cfg := core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3", "n4", "n5"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: time.Second,
	}
	msg := clientGet("k")

	replicas := newTestNode("n1", cfg).ring.PreferenceList("k", cfg.N)
	var outsider core.NodeID
	for _, id := range cfg.Nodes {
		if !slices.Contains(replicas, id) {
			outsider = id
			break
		}
	}

	n := newTestNode(outsider, cfg)
	n.Handle(core.Envelope{From: "c1", To: outsider, Msg: msg})
	out := n.net.take()

	if len(out) != 1 {
		t.Fatalf("%s sent %d messages, want exactly the forward: %+v", outsider, len(out), out)
	}
	if fwd, ok := out[0].Msg.(core.ClientGet); !ok || fwd != msg {
		t.Errorf("forwarded %+v, want the ClientGet unchanged", out[0].Msg)
	}
	if !slices.Contains(replicas, out[0].To) {
		t.Errorf("forwarded to %q, which is not a replica %v", out[0].To, replicas)
	}
}

// Abnormal: R replies never arrive, so the timeout answers with an error.
func TestGetTimeout(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	if len(n.net.timers) == 0 {
		t.Fatal("no timeout scheduled after ClientGet")
	}
	n.net.fireTimers()

	resps, from := msgsOf[core.ClientGetResp](n.net.take())
	if len(resps) != 1 {
		t.Fatalf("after timeout: got %d replies, want 1", len(resps))
	}
	if resps[0].Err == "" || resps[0].ID != msg.ID || from[0].To != msg.ReplyTo {
		t.Errorf("reply = %+v to %q, want an error for %v to %q", resps[0], from[0].To, msg.ID, msg.ReplyTo)
	}

	wantNoGetReply(t, "reply after timeout", fetched(n, "n2", id, core.Object{}))
}

// A get that already succeeded must not also report a timeout.
func TestGetNoTimeoutAfterSuccess(t *testing.T) {
	n := newTestNode("n1", cfgR(1))
	msg := clientGet("k")
	wantGetReply(t, "R=1", get(n, msg), msg)

	n.net.fireTimers()
	wantNoGetReply(t, "timer after success", n.net.take())
}

// ---- replica ----

func fetch(n *testNode, key string) []core.Envelope {
	n.Handle(core.Envelope{From: "n1", To: "n2", Msg: core.FetchReq{ID: storeID, Key: key}})
	return n.net.take()
}

// wantFetchResp fails unless envs is exactly one FetchResp for storeID sent
// from n2 back to n1, and returns the object it carries.
func wantFetchResp(t *testing.T, envs []core.Envelope) core.Object {
	t.Helper()
	if len(envs) != 1 {
		t.Fatalf("replica sent %d messages, want one FetchResp: %+v", len(envs), envs)
	}
	resp, ok := envs[0].Msg.(core.FetchResp)
	if !ok || resp.ID != storeID || envs[0].To != "n1" || envs[0].From != "n2" {
		t.Fatalf("got %+v, want FetchResp{%v} from n2 to n1", envs[0], storeID)
	}
	return resp.Obj
}

// Basic: the replica returns its local object.
func TestFetchBasic(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	n.store.Put("k", obj)

	if got := wantFetchResp(t, fetch(n, "k")); !dvv.Equal(got, obj) {
		t.Errorf("fetched %+v, want %+v", got, obj)
	}
}

// Abnormal: a replica without the key still replies, with the zero Object.
func TestFetchMissingKey(t *testing.T) {
	n := newTestNode("n2", cfg3(2))

	got := wantFetchResp(t, fetch(n, "nope"))
	if len(got.Siblings) != 0 || len(got.Clock) != 0 {
		t.Errorf("fetched %+v, want the zero Object", got)
	}
}
