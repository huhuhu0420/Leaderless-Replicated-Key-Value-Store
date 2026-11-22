package node

import (
	"slices"
	"testing"

	"dynamo/core"
	"dynamo/dvv"
)

// obj builds an Object holding one write of value, coordinated by node.
func obj(node core.NodeID, value string) core.Object {
	o, _ := dvv.Put(core.Object{}, node, nil, []byte(value))
	return o
}

// repairs returns the read-repair StoreReqs among envs, keyed by recipient.
// It fails if any is addressed to the coordinator itself or sent twice to
// the same node.
func repairs(t *testing.T, envs []core.Envelope) map[core.NodeID]core.Object {
	t.Helper()
	reqs, from := msgsOf[core.StoreReq](envs)
	out := map[core.NodeID]core.Object{}
	for i, r := range reqs {
		to := from[i].To
		if to == "n1" {
			t.Errorf("coordinator sent a repair to itself; it should write locally")
		}
		if _, dup := out[to]; dup {
			t.Errorf("two repairs sent to %s", to)
		}
		out[to] = r.Obj
	}
	return out
}

func wantRepairedTo(t *testing.T, got map[core.NodeID]core.Object, want ...core.NodeID) {
	t.Helper()
	to := []core.NodeID{}
	for id := range got {
		to = append(to, id)
	}
	slices.Sort(to)
	if want == nil {
		want = []core.NodeID{}
	}
	if !slices.Equal(to, want) {
		t.Errorf("repairs sent to %v, want %v", to, want)
	}
}

// All replicas agree: nothing to repair.
func TestRepairNothingWhenAllEqual(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n1", "v1")
	n.store.Put("k", v1)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, v1)
	out := fetched(n, "n3", id, v1)
	wantRepairedTo(t, repairs(t, out))
}

// One replica holds an overwritten version: only it is repaired, with the
// merge of all replies.
func TestRepairStaleReplica(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n1", "v1")
	v2, _ := dvv.Put(v1, "n1", v1.Clock, []byte("v2")) // replaces v1
	n.store.Put("k", v2)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, v2)
	got := repairs(t, fetched(n, "n3", id, v1))

	wantRepairedTo(t, got, "n3")
	if !dvv.Equal(got["n3"], v2) {
		t.Errorf("repair to n3 = %+v, want %+v", got["n3"], v2)
	}
}

// Two replicas each hold a different concurrent write and the coordinator
// holds neither: every replica ends up with both siblings.
func TestRepairConcurrentSiblings(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	a, b := obj("n2", "a"), obj("n3", "b")
	want := dvv.Sync(a, b)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, a)
	got := repairs(t, fetched(n, "n3", id, b))

	wantRepairedTo(t, got, "n2", "n3")
	for to, o := range got {
		if !dvv.Equal(o, want) {
			t.Errorf("repair to %s = %+v, want both siblings %+v", to, o, want)
		}
	}
	if local, _ := n.store.Get("k"); !dvv.Equal(local, want) {
		t.Errorf("coordinator stored %+v, want both siblings %+v", local, want)
	}
}

// The coordinator has never seen the key (e.g. it just recovered): it must
// repair its own storage, not only remote replicas.
func TestRepairCoordinatorMissingKey(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n2", "v1")
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, v1)
	out := fetched(n, "n3", id, v1)

	wantRepairedTo(t, repairs(t, out))
	if got := storedValues(n, "k"); !slices.Equal(got, []string{"v1"}) {
		t.Errorf("coordinator stored %v, want [v1]", got)
	}
}

// The coordinator's own copy is stale: it is merged into local storage, and
// a write that reached the coordinator after the Get started is kept.
func TestRepairCoordinatorKeepsNewerLocalWrite(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	old := obj("n1", "old")
	n.store.Put("k", old)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	// A concurrent write lands on the coordinator while the Get is running.
	n.store.Put("k", dvv.Sync(old, obj("n9", "late")))

	remote := obj("n2", "remote")
	fetched(n, "n2", id, remote)
	fetched(n, "n3", id, remote)

	got := storedValues(n, "k")
	for _, v := range []string{"late", "old", "remote"} {
		if !slices.Contains(got, v) {
			t.Errorf("coordinator stored %v, missing %q", got, v)
		}
	}
}

// Repair waits for all N replies, not just R: the client is answered at R,
// the repair goes out only when the last reply arrives.
func TestRepairWaitsForAllReplies(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n1", "v1")
	n.store.Put("k", v1)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	out := fetched(n, "n2", id, core.Object{}) // stale, and the R-th reply
	wantGetReply(t, "R-th reply", out, msg, "v1")
	wantRepairedTo(t, repairs(t, out))

	out = fetched(n, "n3", id, v1) // N-th reply
	wantRepairedTo(t, repairs(t, out), "n2")
}

// R = N: the client reply and the repair happen on the same reply, once each.
func TestRepairWithRequalsN(t *testing.T) {
	n := newTestNode("n1", cfgR(3))
	v1 := obj("n1", "v1")
	n.store.Put("k", v1)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, v1)
	out := fetched(n, "n3", id, core.Object{})
	wantGetReply(t, "N-th reply", out, msg, "v1")
	wantRepairedTo(t, repairs(t, out), "n3")
}

// On timeout, replicas that replied are repaired; one that never replied is
// left alone, since its state is unknown.
func TestRepairOnTimeoutOnlyRepliedReplicas(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n1", "v1")
	n.store.Put("k", v1)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, core.Object{}) // stale; n3 never answers
	n.net.fireTimers()
	out := n.net.take()

	wantNoGetReply(t, "timeout after success", out)
	wantRepairedTo(t, repairs(t, out), "n2")
}

// After the repair at N replies, the timeout and any late or duplicate reply
// do nothing: no second repair, no second client reply.
func TestRepairHappensOnce(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	v1 := obj("n1", "v1")
	n.store.Put("k", v1)
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, v1)
	fetched(n, "n3", id, core.Object{})

	if out := fetched(n, "n3", id, core.Object{}); len(out) != 0 {
		t.Errorf("duplicate reply after repair sent %+v", out)
	}
	n.net.fireTimers()
	if out := n.net.take(); len(out) != 0 {
		t.Errorf("timeout after repair sent %+v", out)
	}
}

// The ack for a repair is not mistaken for an ack of some Put.
func TestRepairAckIgnored(t *testing.T) {
	n := newTestNode("n1", cfgR(2))
	n.store.Put("k", obj("n1", "v1"))
	msg := clientGet("k")
	id := fetchID(t, get(n, msg), msg)

	fetched(n, "n2", id, core.Object{})
	reqs, _ := msgsOf[core.StoreReq](fetched(n, "n3", id, core.Object{}))
	if len(reqs) == 0 {
		t.Fatal("no repair sent")
	}
	if out := ack(n, "n2", reqs[0].ID); len(out) != 0 {
		t.Errorf("repair ack triggered %+v", out)
	}
}
