package node

import (
	"errors"
	"testing"

	"dynamo/core"
	"dynamo/ring"
	"dynamo/storage"
)

// A duplicate ClientPut within seenTTL is ignored; after it, the entry is
// gone and the same request would be coordinated again.
func TestSeenExpires(t *testing.T) {
	n := newTestNode("n1", cfg3(2))
	msg := clientPut("k", "v1")

	if reqs, _ := msgsOf[core.StoreReq](put(n, msg)); len(reqs) != 2 {
		t.Fatalf("first delivery sent %d StoreReqs, want 2", len(reqs))
	}
	if out := put(n, msg); len(out) != 0 {
		t.Errorf("duplicate within seenTTL sent %+v, want nothing", out)
	}

	n.net.fireTimersUpTo(2 * n.cfg.Timeout)
	n.net.take() // the put timeout's error reply
	if n.seen[msg.ID] {
		t.Fatalf("seen still holds %v after seenTTL", msg.ID)
	}
	if reqs, _ := msgsOf[core.StoreReq](put(n, msg)); len(reqs) != 2 {
		t.Errorf("after seenTTL sent %d StoreReqs, want the request coordinated again", len(reqs))
	}
}

// After the put timeout the write is forgotten, whether it reached W or not,
// and an ack arriving later produces nothing.
func TestPutForgottenAfterTimeout(t *testing.T) {
	for _, acked := range []bool{true, false} {
		n := newTestNode("n1", cfg3(2))
		reqs, _ := msgsOf[core.StoreReq](put(n, clientPut("k", "v1")))
		id := reqs[0].ID
		if acked {
			ack(n, "n2", id) // W=2 reached: client answered OK
		}

		n.net.fireTimersUpTo(n.cfg.Timeout)
		n.net.take()
		if len(n.puts) != 0 {
			t.Errorf("acked=%v: %d writes still pending after the timeout", acked, len(n.puts))
		}
		if out := ack(n, "n3", id); len(out) != 0 {
			t.Errorf("acked=%v: late ack produced %+v", acked, out)
		}
	}
}

// failOnce rejects the first Put and stores every later one.
type failOnce struct {
	*storage.Mem
	failed bool
}

func (f *failOnce) Put(key string, obj core.Object) error {
	if !f.failed {
		f.failed = true
		return errors.New("disk full")
	}
	return f.Mem.Put(key, obj)
}

// If the local persist fails, the request is not marked seen, so a duplicate
// of it gets another chance instead of being dropped for good.
func TestSeenNotMarkedWhenPersistFails(t *testing.T) {
	cfg := cfg3(2)
	net := &fakeTransport{}
	st := &failOnce{Mem: storage.NewMem()}
	n := New("n1", cfg, 1, Deps{
		Ring:       ring.New(cfg.Nodes, 8),
		Transport:  net,
		Storage:    st,
		Failpoints: core.NoFailpoints{},
	})
	msg := clientPut("k", "v1")

	n.Handle(core.Envelope{From: "c1", To: "n1", Msg: msg})
	if out := net.take(); len(out) != 0 {
		t.Fatalf("sent %+v after a failed persist, want nothing", out)
	}
	if n.seen[msg.ID] {
		t.Fatalf("request marked seen although it was never coordinated")
	}

	n.Handle(core.Envelope{From: "c1", To: "n1", Msg: msg})
	if reqs, _ := msgsOf[core.StoreReq](net.take()); len(reqs) != 2 {
		t.Errorf("duplicate after the failure sent %d StoreReqs, want 2", len(reqs))
	}
}
