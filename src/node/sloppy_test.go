package node

import (
	"slices"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/ring"
)

// cfgSloppy has more nodes than N, so every key has fallback nodes.
func cfgSloppy(nodes, w int) core.Config {
	cfg := core.Config{N: 3, R: 2, W: w, Timeout: time.Second, Sloppy: true}
	for i := 1; i <= nodes; i++ {
		cfg.Nodes = append(cfg.Nodes, core.NodeID("n"+string(rune('0'+i))))
	}
	return cfg
}

// sloppySetup builds the key's first replica as coordinator and returns it
// with the key's replicas (first N) and fallback nodes (the rest).
func sloppySetup(t *testing.T, cfg core.Config) (n *testNode, replicas, fallback []core.NodeID) {
	t.Helper()
	all := ring.New(cfg.Nodes, 8).PreferenceList("k", len(cfg.Nodes))
	replicas, fallback = all[:cfg.N], all[cfg.N:]
	return newTestNode(replicas[0], cfg), replicas, fallback
}

// sloppyPut sends a ClientPut to n and returns the ReqID of its StoreReqs.
func sloppyPut(t *testing.T, n *testNode) core.ReqID {
	t.Helper()
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: clientPut("k", "v1")})
	reqs, _ := msgsOf[core.StoreReq](n.net.take())
	if len(reqs) != 2 {
		t.Fatalf("got %d StoreReqs, want 2", len(reqs))
	}
	return reqs[0].ID
}

func storeResp(n *testNode, from core.NodeID, id core.ReqID) []core.Envelope {
	n.Handle(core.Envelope{From: from, To: n.id, Msg: core.StoreResp{ID: id}})
	return n.net.take()
}

// A replica that has not acked by half the timeout is replaced by the first
// fallback node, which is told whom it stands in for, and whose ack counts
// toward W.
func TestSloppyHintsSilentReplica(t *testing.T) {
	n, replicas, fallback := sloppySetup(t, cfgSloppy(5, 3))
	id := sloppyPut(t, n)
	wantNoReply(t, "after first ack", storeResp(n, replicas[1], id))

	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	out := n.net.take()
	reqs, envs := msgsOf[core.StoreReq](out)
	if len(reqs) != 1 {
		t.Fatalf("got %d StoreReqs after hint timeout, want 1: %+v", len(reqs), out)
	}
	if envs[0].To != fallback[0] || reqs[0].Hint != replicas[2] || reqs[0].ID != id {
		t.Errorf("sent %+v to %s, want Hint=%s to %s with ID %v", reqs[0], envs[0].To, replicas[2], fallback[0], id)
	}
	if len(reqs[0].Obj.Siblings) != 1 || string(reqs[0].Obj.Siblings[0].Value) != "v1" {
		t.Errorf("stand-in got object %+v, want the written one", reqs[0].Obj)
	}

	resps, _ := msgsOf[core.ClientPutResp](storeResp(n, fallback[0], id))
	if len(resps) != 1 || resps[0].Err != "" {
		t.Fatalf("after stand-in ack: got %+v, want one successful ClientPutResp", resps)
	}
}

// Each silent replica gets its own stand-in, taken in ring order.
func TestSloppyHintsEverySilentReplica(t *testing.T) {
	n, replicas, fallback := sloppySetup(t, cfgSloppy(5, 3))
	sloppyPut(t, n)

	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	reqs, envs := msgsOf[core.StoreReq](n.net.take())
	got := map[core.NodeID]core.NodeID{}
	for i, r := range reqs {
		got[envs[i].To] = r.Hint
	}
	want := map[core.NodeID]core.NodeID{fallback[0]: replicas[1], fallback[1]: replicas[2]}
	if len(got) != 2 || got[fallback[0]] != want[fallback[0]] || got[fallback[1]] != want[fallback[1]] {
		t.Errorf("stand-in -> hint = %v, want %v", got, want)
	}
}

// With fewer fallback nodes than silent replicas, only as many hints as
// there are fallback nodes go out.
func TestSloppyRunsOutOfFallback(t *testing.T) {
	n, replicas, fallback := sloppySetup(t, cfgSloppy(4, 3))
	sloppyPut(t, n)

	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	reqs, envs := msgsOf[core.StoreReq](n.net.take())
	if len(reqs) != 1 || envs[0].To != fallback[0] || reqs[0].Hint != replicas[1] {
		t.Errorf("got %+v, want one hint for %s to %s", reqs, replicas[1], fallback[0])
	}
}

// Every replica acked in time: no stand-in is used.
func TestSloppyNoHintWhenAllAcked(t *testing.T) {
	n, replicas, _ := sloppySetup(t, cfgSloppy(5, 2))
	id := sloppyPut(t, n)
	storeResp(n, replicas[1], id)
	storeResp(n, replicas[2], id)

	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	if reqs, _ := msgsOf[core.StoreReq](n.net.take()); len(reqs) != 0 {
		t.Errorf("sent %+v, want no hints", reqs)
	}
}

// W was reached but one replica is still silent: stand-ins exist only to
// reach W, so none is used once the client has its answer.
func TestSloppyNoHintAfterQuorum(t *testing.T) {
	n, replicas, _ := sloppySetup(t, cfgSloppy(5, 2))
	id := sloppyPut(t, n)
	if resps, _ := msgsOf[core.ClientPutResp](storeResp(n, replicas[1], id)); len(resps) != 1 {
		t.Fatalf("W=2 not reached after one remote ack")
	}

	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	if reqs, _ := msgsOf[core.StoreReq](n.net.take()); len(reqs) != 0 {
		t.Errorf("sent %+v after W was reached, want no hints", reqs)
	}
}

// A duplicated stand-in ack counts once.
func TestSloppyDuplicateStandInAck(t *testing.T) {
	n, _, fallback := sloppySetup(t, cfgSloppy(5, 3))
	id := sloppyPut(t, n)
	n.net.fireTimersUpTo(n.cfg.Timeout / 2)
	n.net.take()

	wantNoReply(t, "first stand-in ack", storeResp(n, fallback[0], id))
	wantNoReply(t, "duplicate stand-in ack", storeResp(n, fallback[0], id))
}

// Without Sloppy no hint timer is scheduled: the only timer is the put timeout,
// and no StoreReq is ever sent to a node outside the first N.
func TestSloppyOffSendsNoHints(t *testing.T) {
	cfg := cfgSloppy(5, 3)
	cfg.Sloppy = false
	n, replicas, _ := sloppySetup(t, cfg)
	sloppyPut(t, n)

	if len(n.net.timers) != 1 {
		t.Errorf("%d timers scheduled, want only the put timeout", len(n.net.timers))
	}
	n.net.fireTimers()
	_, envs := msgsOf[core.StoreReq](n.net.take())
	for _, e := range envs {
		if !slices.Contains(replicas, e.To) {
			t.Errorf("StoreReq sent to %s, outside the replicas %v", e.To, replicas)
		}
	}
}
