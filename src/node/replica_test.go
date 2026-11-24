package node

import (
	"errors"
	"slices"
	"testing"

	"dynamo/core"
	"dynamo/dvv"
	"dynamo/ring"
)

var storeID = core.ReqID{Origin: "n1", Epoch: 1, Seq: 1}

// store delivers a StoreReq from n1 to the replica and returns what it sent.
func store(n *testNode, key string, obj core.Object) []core.Envelope {
	n.Handle(core.Envelope{From: "n1", To: "n2", Msg: core.StoreReq{ID: storeID, Key: key, Obj: obj}})
	return n.net.take()
}

// wantAck fails unless envs is exactly one StoreResp for storeID sent to n1.
func wantAck(t *testing.T, envs []core.Envelope) {
	t.Helper()
	if len(envs) != 1 {
		t.Fatalf("replica sent %d messages, want one StoreResp: %+v", len(envs), envs)
	}
	resp, ok := envs[0].Msg.(core.StoreResp)
	if !ok || resp.ID != storeID || envs[0].To != "n1" || envs[0].From != "n2" {
		t.Errorf("got %+v, want StoreResp{%v} from n2 to n1", envs[0], storeID)
	}
}

func storedValues(n *testNode, key string) []string {
	obj, _ := n.store.Get(key)
	out := []string{}
	for _, s := range obj.Siblings {
		out = append(out, string(s.Value))
	}
	slices.Sort(out)
	return out
}

// Basic: a replica with nothing stored persists the object and acks with the
// same ReqID to whoever sent the request.
func TestStoreBasic(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	wantAck(t, store(n, "k", obj))

	got, ok := n.store.Get("k")
	if !ok || !dvv.Equal(got, obj) {
		t.Errorf("stored %+v (found %v), want %+v", got, ok, obj)
	}
}

// Abnormal: the incoming object is concurrent with the local one, so both
// values must be kept as siblings rather than one overwriting the other.
func TestStoreMergesConcurrent(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	local, _ := dvv.Put(core.Object{}, "n2", nil, []byte("local"))
	n.store.Put("k", local)
	remote, _ := dvv.Put(core.Object{}, "n1", nil, []byte("remote"))

	wantAck(t, store(n, "k", remote))

	if got := storedValues(n, "k"); !slices.Equal(got, []string{"local", "remote"}) {
		t.Errorf("stored values = %v, want [local remote]", got)
	}
}

// Abnormal: a duplicated StoreReq changes nothing but is still acked, since
// the first ack may have been lost.
func TestStoreDuplicate(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	wantAck(t, store(n, "k", obj))
	wantAck(t, store(n, "k", obj))

	if got, _ := n.store.Get("k"); !dvv.Equal(got, obj) {
		t.Errorf("after duplicate: stored %+v, want %+v", got, obj)
	}
}

// Abnormal: an old StoreReq arriving after a newer one (reordering) must not
// bring the overwritten value back.
func TestStoreStaleDoesNotRegress(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	v1, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))
	v2, _ := dvv.Put(v1, "n1", v1.Clock, []byte("v2"))

	wantAck(t, store(n, "k", v2))
	wantAck(t, store(n, "k", v1))

	if got := storedValues(n, "k"); !slices.Equal(got, []string{"v2"}) {
		t.Errorf("stored values = %v, want [v2]", got)
	}
}

// storeHint delivers a StoreReq from n1 asking n2 to stand in for replica.
func storeHint(n *testNode, key string, obj core.Object, replica core.NodeID) []core.Envelope {
	n.Handle(core.Envelope{From: "n1", To: "n2", Msg: core.StoreReq{ID: storeID, Key: key, Obj: obj, Hint: replica}})
	return n.net.take()
}

// A hinted write goes to the hint storage, not the data storage, so a Get on
// the stand-in does not see it, and it is still acked.
func TestStoreHintKeptApart(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	wantAck(t, storeHint(n, "k", obj, "n3"))

	if keys := n.store.Keys(""); len(keys) != 0 {
		t.Errorf("data storage has %v, want nothing", keys)
	}
	got, ok := n.hints.Get(hintKey("n3", "k"))
	if !ok || !dvv.Equal(got, obj) {
		t.Errorf("hint = %+v (found %v), want %+v", got, ok, obj)
	}
	if keys := n.hints.Keys(""); !slices.Equal(keys, []string{"n3/k"}) {
		t.Errorf("hint keys = %v, want [n3/k]", keys)
	}
}

// A client key that looks like a hint key is ordinary data: it lands in the
// data storage and the handoff never sees it.
func TestStoreHintLikeKeyIsData(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	wantAck(t, store(n, hintKey("n3", "k"), obj))

	if keys := n.hints.Keys(""); len(keys) != 0 {
		t.Errorf("hint keys = %v, want none", keys)
	}
	if len(n.net.timers) != 0 {
		t.Errorf("handoff timer scheduled for a client key")
	}
}

// A second hint for the same replica and key is merged into the first, so
// concurrent writes both survive until the handoff.
func TestStoreHintMerges(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	a, _ := dvv.Put(core.Object{}, "n1", nil, []byte("a"))
	b, _ := dvv.Put(core.Object{}, "n3", nil, []byte("b"))

	wantAck(t, storeHint(n, "k", a, "n4"))
	wantAck(t, storeHint(n, "k", b, "n4"))

	if got := hintValues(n, "n4", "k"); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("hint values = %v, want [a b]", got)
	}
}

// Hints for different replicas of the same key stay separate, and none of
// them touches the stand-in's own copy of the key.
func TestStoreHintPerReplica(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	own, _ := dvv.Put(core.Object{}, "n2", nil, []byte("own"))
	n.store.Put("k", own)
	a, _ := dvv.Put(core.Object{}, "n1", nil, []byte("a"))
	b, _ := dvv.Put(core.Object{}, "n1", nil, []byte("b"))

	wantAck(t, storeHint(n, "k", a, "n3"))
	wantAck(t, storeHint(n, "k", b, "n4"))

	if got := storedValues(n, "k"); !slices.Equal(got, []string{"own"}) {
		t.Errorf("own copy = %v, want [own]", got)
	}
	if got := hintValues(n, "n3", "k"); !slices.Equal(got, []string{"a"}) {
		t.Errorf("hint for n3 = %v, want [a]", got)
	}
	if got := hintValues(n, "n4", "k"); !slices.Equal(got, []string{"b"}) {
		t.Errorf("hint for n4 = %v, want [b]", got)
	}
}

// A hint naming the receiver itself is just a normal write: there is no one
// to hand it off to.
func TestStoreHintForSelf(t *testing.T) {
	n := newTestNode("n2", cfg3(2))
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	wantAck(t, storeHint(n, "k", obj, "n2"))

	if got := storedValues(n, "k"); !slices.Equal(got, []string{"v1"}) {
		t.Errorf("stored values = %v, want [v1]", got)
	}
	if keys := n.hints.Keys(""); len(keys) != 0 {
		t.Errorf("hint keys = %v, want none", keys)
	}
}

// failingStorage rejects every Put.
type failingStorage struct{}

func (failingStorage) Get(string) (core.Object, bool) { return core.Object{}, false }
func (failingStorage) Put(string, core.Object) error  { return errors.New("disk full") }
func (failingStorage) Keys(string) []string           { return nil }
func (failingStorage) Delete(string) error            { return errors.New("disk full") }

// Abnormal: if the object could not be persisted the replica must not ack.
func TestStoreNoAckOnStorageError(t *testing.T) {
	cfg := cfg3(2)
	net := &fakeTransport{}
	n := New("n2", cfg, 1, Deps{
		Ring:       ring.New(cfg.Nodes, 8),
		Transport:  net,
		Storage:    failingStorage{},
		Failpoints: core.NoFailpoints{},
	})
	obj, _ := dvv.Put(core.Object{}, "n1", nil, []byte("v1"))

	n.Handle(core.Envelope{From: "n1", To: "n2", Msg: core.StoreReq{ID: storeID, Key: "k", Obj: obj}})

	if out := net.take(); len(out) != 0 {
		t.Errorf("replica sent %+v after a failed Put, want nothing", out)
	}
}
