package node

import (
	"dynamo/core"
	"dynamo/dvv"
)

// handleStore merges msg.Obj into the local object with dvv.Sync, persists
// the result, and then acks (failpoint FPReplicaBeforeAck in between).
// It never acks if Storage.Put returned an error.
//
// A StoreReq with Hint set comes from a sloppy-quorum coordinator: this node
// is standing in for the replica Hint, so the object is merged into
// hintKey(Hint, Key) in Deps.Hints instead of Key in Deps.Storage.
func (n *Node) handleStore(from core.NodeID, msg core.StoreReq) {
	hinted := msg.Hint != "" && msg.Hint != n.id
	store, key := n.deps.Storage, msg.Key
	if hinted {
		store, key = n.deps.Hints, hintKey(msg.Hint, msg.Key) // use Hint as storage
	}
	obj, ok := store.Get(key)
	if !ok {
		obj = core.Object{}
	}
	new_obj := dvv.Sync(obj, msg.Obj)
	if err := store.Put(key, new_obj); err != nil {
		return
	}
	if n.hit(core.FPReplicaBeforeAck) {
		return
	}
	n.deps.Transport.Send(core.Envelope{
		From: n.id,
		To:   from,
		Msg: core.StoreResp{
			ID: msg.ID,
		},
	})
	if hinted {
		n.scheduleHandoff() // a new hint to deliver
	}
}

// handleFetch replies with the local object for the key.
func (n *Node) handleFetch(from core.NodeID, msg core.FetchReq) {
	result := core.Object{}
	if obj, ok := n.deps.Storage.Get(msg.Key); ok {
		result = obj
	}
	n.deps.Transport.Send(core.Envelope{
		From: n.id,
		To:   from,
		Msg: core.FetchResp{
			ID:  msg.ID,
			Obj: result,
		},
	})
}
