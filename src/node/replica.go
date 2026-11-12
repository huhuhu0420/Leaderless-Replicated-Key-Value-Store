package node

import "dynamo/core"

// handleStore merges msg.Obj into the local object with dvv.Sync, persists
// the result, and then acks (failpoint FPReplicaBeforeAck in between).
// It never acks if Storage.Put returned an error.
func (n *Node) handleStore(from core.NodeID, msg core.StoreReq) {
	panic("TODO")
}

// handleFetch replies with the local object for the key.
func (n *Node) handleFetch(from core.NodeID, msg core.FetchReq) {
	panic("TODO")
}
