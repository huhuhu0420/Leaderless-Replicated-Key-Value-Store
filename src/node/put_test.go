package node

import (
	"slices"
	"testing"
	"time"

	"dynamo/core"
)

// Three nodes with N=3: every node is a replica of every key, so n1 always
// coordinates what it is given.
func cfg3(w int) core.Config {
	return core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3"},
		N:       3,
		R:       2,
		W:       w,
		Timeout: time.Second,
	}
}

// The client's ReqID names the client as Origin but asks for the reply at a
// different endpoint, so a reply sent to Origin instead of ReplyTo is caught.
func clientPut(key, value string) core.ClientPut {
	return core.ClientPut{
		ID:      core.ReqID{Origin: "c1", Epoch: 1, Seq: 7},
		ReplyTo: "c1-inbox",
		Key:     key,
		Value:   []byte(value),
	}
}

func put(n *testNode, msg core.ClientPut) []core.Envelope {
	n.Handle(core.Envelope{From: "c1", To: "n1", Msg: msg})
	return n.net.take()
}

func ack(n *testNode, from core.NodeID, id core.ReqID) []core.Envelope {
	n.Handle(core.Envelope{From: from, To: "n1", Msg: core.StoreResp{ID: id}})
	return n.net.take()
}

// Basic: persist locally, fan out to the other replicas, and answer the
// client exactly once, when the W-th ack arrives.
func TestPutReachesQuorum(t *testing.T) {
	n := newTestNode("n1", cfg3(2))
	msg := clientPut("k", "v1")
	out := put(n, msg)

	// Persisted locally before anything was sent.
	obj, ok := n.store.Get("k")
	if !ok || len(obj.Siblings) != 1 || string(obj.Siblings[0].Value) != "v1" {
		t.Fatalf("local object = %+v (found %v), want one sibling v1", obj, ok)
	}
	wantDot := core.Dot{Node: "n1", Counter: 1}
	if obj.Siblings[0].Dot != wantDot {
		t.Errorf("stored dot = %v, want %v", obj.Siblings[0].Dot, wantDot)
	}

	// One StoreReq to each of the other two replicas, carrying the object.
	reqs, envs := msgsOf[core.StoreReq](out)
	if len(reqs) != 2 {
		t.Fatalf("got %d StoreReqs, want 2: %+v", len(reqs), out)
	}
	to := []core.NodeID{envs[0].To, envs[1].To}
	slices.Sort(to)
	if !slices.Equal(to, []core.NodeID{"n2", "n3"}) {
		t.Errorf("StoreReqs sent to %v, want [n2 n3]", to)
	}
	for _, r := range reqs {
		if r.Key != "k" || len(r.Obj.Siblings) != 1 || string(r.Obj.Siblings[0].Value) != "v1" {
			t.Errorf("StoreReq = %+v, want key k with one sibling v1", r)
		}
		if r.ID == msg.ID {
			t.Errorf("StoreReq reuses the client's ReqID %v; it needs its own (nextID)", r.ID)
		}
	}

	// Only the local write has acked so far: W=2 is not reached.
	wantNoReply(t, "before any remote ack", out)

	// The second ack reaches W: reply ok to ReplyTo with the client's ID.
	out = ack(n, "n2", reqs[0].ID)
	resps, envs := msgsOf[core.ClientPutResp](out)
	if len(resps) != 1 {
		t.Fatalf("after W acks: got %d ClientPutResps, want 1: %+v", len(resps), out)
	}
	if envs[0].To != msg.ReplyTo {
		t.Errorf("reply sent to %q, want ReplyTo %q", envs[0].To, msg.ReplyTo)
	}
	if resps[0].ID != msg.ID || resps[0].Err != "" || resps[0].Dot != wantDot {
		t.Errorf("reply = %+v, want ID %v, no error, dot %v", resps[0], msg.ID, wantDot)
	}

	// A late ack must not produce a second reply.
	wantNoReply(t, "late ack", ack(n, "n3", reqs[0].ID))
}

// W=1: the local write alone is a quorum, so the reply goes out at once.
func TestPutWOne(t *testing.T) {
	n := newTestNode("n1", cfg3(1))
	msg := clientPut("k", "v1")

	resps, _ := msgsOf[core.ClientPutResp](put(n, msg))
	if len(resps) != 1 || resps[0].Err != "" || resps[0].ID != msg.ID {
		t.Fatalf("got %+v, want one ok reply for %v", resps, msg.ID)
	}
}

// A second write that has seen the first replaces it and gets the next dot.
func TestPutOverwrite(t *testing.T) {
	n := newTestNode("n1", cfg3(1))
	put(n, clientPut("k", "v1"))
	first, _ := n.store.Get("k")

	second := clientPut("k", "v2")
	second.ID.Seq = 8
	second.Ctx = first.Clock
	resps, _ := msgsOf[core.ClientPutResp](put(n, second))

	obj, _ := n.store.Get("k")
	if len(obj.Siblings) != 1 || string(obj.Siblings[0].Value) != "v2" {
		t.Errorf("local object = %+v, want one sibling v2", obj)
	}
	wantDot := core.Dot{Node: "n1", Counter: 2}
	if len(resps) != 1 || resps[0].Dot != wantDot {
		t.Errorf("reply = %+v, want one reply with dot %v", resps, wantDot)
	}
}

// Abnormal: the same ack delivered twice counts once.
func TestPutDuplicateAck(t *testing.T) {
	n := newTestNode("n1", cfg3(3))
	reqs, _ := msgsOf[core.StoreReq](put(n, clientPut("k", "v1")))
	if len(reqs) != 2 {
		t.Fatalf("got %d StoreReqs, want 2", len(reqs))
	}

	wantNoReply(t, "first ack from n2", ack(n, "n2", reqs[0].ID))
	wantNoReply(t, "duplicate ack from n2", ack(n, "n2", reqs[0].ID))

	if resps, _ := msgsOf[core.ClientPutResp](ack(n, "n3", reqs[0].ID)); len(resps) != 1 {
		t.Errorf("after 3 distinct acks: got %d replies, want 1", len(resps))
	}
}

// Abnormal: an ack for a request this node never made is ignored.
func TestPutUnknownAck(t *testing.T) {
	n := newTestNode("n1", cfg3(2))
	put(n, clientPut("k", "v1"))

	stray := core.ReqID{Origin: "n9", Epoch: 4, Seq: 99}
	if out := ack(n, "n2", stray); len(out) != 0 {
		t.Errorf("stray ack produced %+v, want nothing", out)
	}
}

// Abnormal: a node that is not a replica of the key forwards the request
// unchanged to one that is, and stores nothing itself.
func TestPutForwardedByNonReplica(t *testing.T) {
	cfg := core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3", "n4", "n5"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: time.Second,
	}
	msg := clientPut("k", "v1")

	// Pick a node outside the key's preference list.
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
	fwd, ok := out[0].Msg.(core.ClientPut)
	if !ok || fwd.ID != msg.ID || fwd.ReplyTo != msg.ReplyTo || fwd.Key != msg.Key {
		t.Errorf("forwarded %+v, want the ClientPut unchanged", out[0].Msg)
	}
	if !slices.Contains(replicas, out[0].To) {
		t.Errorf("forwarded to %q, which is not a replica %v", out[0].To, replicas)
	}
	if _, ok := n.store.Get("k"); ok {
		t.Errorf("non-replica %s stored the key", outsider)
	}
}

// Abnormal: W acks never arrive, so the timeout answers with an error. The
// local write stays (nothing is rolled back).
func TestPutTimeout(t *testing.T) {
	n := newTestNode("n1", cfg3(2))
	msg := clientPut("k", "v1")
	reqs, _ := msgsOf[core.StoreReq](put(n, msg))

	if len(n.net.timers) == 0 {
		t.Fatal("no timeout scheduled after ClientPut")
	}
	n.net.fireTimers()

	resps, envs := msgsOf[core.ClientPutResp](n.net.take())
	if len(resps) != 1 {
		t.Fatalf("after timeout: got %d replies, want 1", len(resps))
	}
	if resps[0].Err == "" || resps[0].ID != msg.ID || envs[0].To != msg.ReplyTo {
		t.Errorf("reply = %+v to %q, want an error for %v to %q", resps[0], envs[0].To, msg.ID, msg.ReplyTo)
	}
	if _, ok := n.store.Get("k"); !ok {
		t.Error("local write was rolled back after timeout")
	}

	// An ack arriving after the failure reply changes nothing.
	if len(reqs) > 0 {
		wantNoReply(t, "ack after timeout", ack(n, "n2", reqs[0].ID))
	}
}
