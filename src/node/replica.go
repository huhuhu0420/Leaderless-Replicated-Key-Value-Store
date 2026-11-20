package node

import (
	"dynamo/core"
	"dynamo/dvv"
)

// handleStore merges msg.Obj into the local object with dvv.Sync, persists
// the result, and then acks (failpoint FPReplicaBeforeAck in between).
// It never acks if Storage.Put returned an error.
func (n *Node) handleStore(from core.NodeID, msg core.StoreReq) {
	obj, ok := n.deps.Storage.Get(msg.Key)
	if !ok {
		obj = core.Object{}
	}
	new_obj := dvv.Sync(obj, msg.Obj)
	if err := n.deps.Storage.Put(msg.Key, new_obj); err != nil {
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
