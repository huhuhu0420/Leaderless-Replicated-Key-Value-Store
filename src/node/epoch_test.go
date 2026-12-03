package node

import (
	"errors"
	"testing"

	"dynamo/core"
	"dynamo/ring"
	"dynamo/storage"
)

// withMeta builds n1 on the given storages, as a restart would.
func withMeta(t *testing.T, data, meta core.Storage, net *fakeTransport) *Node {
	t.Helper()
	cfg := cfg3(2)
	return New("n1", cfg, 99, Deps{ // 99 is ignored: Meta decides
		Ring:       ring.New(cfg.Nodes, 8),
		Transport:  net,
		Storage:    data,
		Failpoints: core.NoFailpoints{},
		Meta:       meta,
	})
}

// Each start on the same Meta gets the next epoch, and stores it.
func TestEpochPersisted(t *testing.T) {
	data, meta := storage.NewMem(), storage.NewMem()
	for want := uint64(1); want <= 3; want++ {
		if got := withMeta(t, data, meta, &fakeTransport{}).Epoch(); got != want {
			t.Fatalf("start %d: epoch %d", want, got)
		}
	}
	if _, ok := meta.Get(epochKey); !ok {
		t.Error("epoch not stored")
	}
}

// Without Meta the caller's epoch is used (unit tests, as before).
func TestEpochWithoutMeta(t *testing.T) {
	if got := New("n1", cfg3(2), 7, Deps{Ring: ring.New(cfg3(2).Nodes, 8), Transport: &fakeTransport{},
		Storage: storage.NewMem(), Failpoints: core.NoFailpoints{}}).Epoch(); got != 7 {
		t.Errorf("epoch %d, want 7", got)
	}
}

// What the epoch is for: an ack for a write of the previous incarnation,
// arriving after the restart, must not count for the new incarnation's
// write, even though both are that incarnation's first request (Seq 1).
func TestEpochStaleAckIgnored(t *testing.T) {
	data, meta := storage.NewMem(), storage.NewMem()
	net := &fakeTransport{}
	old := withMeta(t, data, meta, net)
	old.Handle(core.Envelope{From: "c1", To: "n1", Msg: clientPut("k", "v1")})
	reqs, _ := msgsOf[core.StoreReq](net.take())
	oldID := reqs[0].ID

	// Crash and restart on the same disk: a new Node, a new epoch.
	net = &fakeTransport{}
	n := withMeta(t, data, meta, net)
	msg := clientPut("k", "v2")
	msg.ID.Seq = 8 // a different client request
	n.Handle(core.Envelope{From: "c1", To: "n1", Msg: msg})
	reqs, _ = msgsOf[core.StoreReq](net.take())
	if newID := reqs[0].ID; newID.Seq != oldID.Seq || newID == oldID {
		t.Fatalf("ReqIDs old %v new %v: want the same Seq, different epoch", oldID, newID)
	}

	// W = 2: the coordinator itself plus one ack. The stale ack must not
	// be that one.
	n.Handle(core.Envelope{From: "n2", To: "n1", Msg: core.StoreResp{ID: oldID}})
	if resps, _ := msgsOf[core.ClientPutResp](net.take()); len(resps) != 0 {
		t.Errorf("stale ack from the previous incarnation answered the client: %+v", resps)
	}
}

type failingMeta struct{ *storage.Mem }

func (failingMeta) Put(string, core.Object) error { return errors.New("disk full") }

// A node that cannot store its new epoch must not start.
func TestEpochPersistFailurePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("New did not panic")
		}
	}()
	withMeta(t, storage.NewMem(), failingMeta{storage.NewMem()}, &fakeTransport{})
}
