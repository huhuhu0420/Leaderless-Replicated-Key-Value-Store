package node

import (
	"slices"
	"testing"
	"time"

	"dynamo/core"
)

func cfg5() core.Config {
	return core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3", "n4", "n5"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: time.Second,
	}
}

// forwarder returns a node outside key k's replicas, and the replicas.
func forwarder(t *testing.T) (*testNode, []core.NodeID) {
	t.Helper()
	cfg := cfg5()
	replicas := newTestNode("n1", cfg).ring.PreferenceList("k", cfg.N)
	for _, id := range cfg.Nodes {
		if !slices.Contains(replicas, id) {
			return newTestNode(id, cfg), replicas
		}
	}
	t.Fatal("every node is a replica")
	return nil, nil
}

// sentTo returns the destinations of the messages of type T in envs.
func sentTo[T any](envs []core.Envelope) []core.NodeID {
	_, es := msgsOf[T](envs)
	out := []core.NodeID{}
	for _, e := range es {
		out = append(out, e.To)
	}
	return out
}

// With no ForwardAck, each forward timeout moves on to the next replica in
// preference order; after the last one the forwarder gives up and
// schedules nothing more.
func TestForwardFailsOverInOrder(t *testing.T) {
	n, replicas := forwarder(t)
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: clientPut("k", "v1")})

	got := sentTo[core.ClientPut](n.net.take())
	for range replicas[1:] {
		n.net.fireTimers()
		got = append(got, sentTo[core.ClientPut](n.net.take())...)
	}
	if !slices.Equal(got, replicas) {
		t.Fatalf("forwarded to %v, want %v in order", got, replicas)
	}

	n.net.fireTimers() // the last replica's timeout
	if out := n.net.take(); len(out) != 0 {
		t.Errorf("after the last replica sent %+v, want nothing", out)
	}
	if len(n.net.timers) != 0 {
		t.Errorf("%d timers left after giving up, want 0", len(n.net.timers))
	}
}

// A ForwardAck stops the failover.
func TestForwardAckStopsFailover(t *testing.T) {
	n, replicas := forwarder(t)
	msg := clientPut("k", "v1")
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: msg})
	n.net.take()

	n.Handle(core.Envelope{From: replicas[0], To: n.id, Msg: core.ForwardAck{ID: msg.ID}})
	n.net.fireTimers()
	if out := n.net.take(); len(out) != 0 {
		t.Errorf("after the ack sent %+v, want nothing", out)
	}
}

// An ack that arrives late from a replica already given up on still stops
// the failover: that replica is coordinating.
func TestForwardLateAckStopsFailover(t *testing.T) {
	n, replicas := forwarder(t)
	msg := clientPut("k", "v1")
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: msg})
	n.net.take()
	n.net.fireTimers() // gives up on replicas[0], tries replicas[1]
	n.net.take()

	n.Handle(core.Envelope{From: replicas[0], To: n.id, Msg: core.ForwardAck{ID: msg.ID}})
	n.net.fireTimers()
	if out := n.net.take(); len(out) != 0 {
		t.Errorf("after the late ack sent %+v, want nothing", out)
	}
}

// A duplicate of a request already being forwarded is not forwarded again.
func TestForwardIgnoresDuplicate(t *testing.T) {
	n, _ := forwarder(t)
	msg := clientPut("k", "v1")
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: msg})
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: msg})
	if got := sentTo[core.ClientPut](n.net.take()); len(got) != 1 {
		t.Errorf("forwarded %d times, want 1", len(got))
	}
}

// Gets fail over the same way.
func TestForwardGetFailsOver(t *testing.T) {
	n, replicas := forwarder(t)
	n.Handle(core.Envelope{From: "c1", To: n.id, Msg: core.ClientGet{
		ID: core.ReqID{Origin: "c1", Seq: 1}, ReplyTo: "c1", Key: "k",
	}})
	n.net.take()
	n.net.fireTimers()
	if got := sentTo[core.ClientGet](n.net.take()); !slices.Equal(got, replicas[1:2]) {
		t.Errorf("after one timeout forwarded to %v, want [%s]", got, replicas[1])
	}
}

// A replica acks a forwarded request, also when it is a duplicate it has
// already coordinated, since the first ack may have been lost.
func TestReplicaAcksForward(t *testing.T) {
	_, replicas := forwarder(t)
	r := newTestNode(replicas[0], cfg5())
	msg := clientPut("k", "v1")

	for i := range 2 {
		r.Handle(core.Envelope{From: "n9", To: r.id, Msg: msg}) // not a cluster node: no ack
		r.Handle(core.Envelope{From: "n5", To: r.id, Msg: msg})
		acks, envs := msgsOf[core.ForwardAck](r.net.take())
		if len(acks) != 1 || envs[0].To != "n5" || acks[0].ID != msg.ID {
			t.Errorf("delivery %d: acks %+v, want one for %v to n5", i+1, envs, msg.ID)
		}
	}
	if len(r.puts) != 1 {
		t.Errorf("coordinated %d writes, want 1", len(r.puts))
	}
}

// A request straight from a client gets no ForwardAck.
func TestReplicaNoAckForClient(t *testing.T) {
	_, replicas := forwarder(t)
	r := newTestNode(replicas[0], cfg5())
	r.Handle(core.Envelope{From: "c1", To: r.id, Msg: clientPut("k", "v1")})
	if acks, _ := msgsOf[core.ForwardAck](r.net.take()); len(acks) != 0 {
		t.Errorf("sent %+v to a client", acks)
	}
}

// The last replica is tried by half the timeout, so it still has a full
// Timeout to coordinate before the client (2 * Timeout) gives up.
func TestForwardTimeoutBudget(t *testing.T) {
	for _, nrep := range []int{1, 2, 3, 5} {
		cfg := cfg5()
		cfg.N = nrep
		n := newTestNode("n1", cfg)
		if last := time.Duration(nrep-1) * n.forwardTimeout(); last > cfg.Timeout/2 {
			t.Errorf("N=%d: last replica tried at %v, want at most %v", nrep, last, cfg.Timeout/2)
		}
	}
}
