package node

import "dynamo/core"

// pendingPut is a write this node is coordinating. It is indexed by the
// ReqID of the StoreReqs it sent, which is distinct from the client's ReqID.
type pendingPut struct {
	client core.ClientPut
	dot    core.Dot
	acked  map[core.NodeID]bool // a set, so a duplicated StoreResp counts once
	done   bool                 // client already answered
}

// pendingGet is a read this node is coordinating.
type pendingGet struct {
	client  core.ClientGet
	replies map[core.NodeID]core.Object
	done    bool
}

// handleClientPut coordinates a write.
//
//  1. If this node is not among the first N of the key's preference list,
//     forward the ClientPut to one that is and stop.
//  2. obj, dot := dvv.Put(local object, n.id, msg.Ctx, msg.Value)
//  3. Persist obj locally. Failpoint FPCoordAfterLocalPersist.
//     The local write counts as the first ack.
//  4. Send StoreReq{obj} to the other N-1 replicas; arm the timeout.
//
// Step 3 must come before step 4: if a remote replica stored a Dot that this
// node then lost in a crash, the node would assign the same Dot again.
func (n *Node) handleClientPut(msg core.ClientPut) {
	panic("TODO")
}

// onStoreResp counts an ack (failpoint FPCoordAfterAck). At W acks it replies
// ok to the client (failpoint FPCoordBeforeReply). Late and duplicate acks
// are ignored.
func (n *Node) onStoreResp(from core.NodeID, msg core.StoreResp) {
	panic("TODO")
}

// onPutTimeout replies with an error if W acks have not arrived. Nothing is
// rolled back (property 2c).
func (n *Node) onPutTimeout(id core.ReqID) {
	panic("TODO")
}

// handleClientGet coordinates a read: forward if not a replica of the key,
// otherwise send FetchReq to the other N-1 replicas, count the local object
// as the first reply, and arm the timeout.
func (n *Node) handleClientGet(msg core.ClientGet) {
	panic("TODO")
}

// onFetchResp records a reply. At R replies it folds them with dvv.Sync and
// answers the client with the merged siblings and clock.
//
// Sprint 2 (read repair): keep collecting after R, and send StoreReq with the
// merged Object to every replica whose reply is not dvv.Equal to it.
func (n *Node) onFetchResp(from core.NodeID, msg core.FetchResp) {
	panic("TODO")
}

func (n *Node) onGetTimeout(id core.ReqID) {
	panic("TODO")
}
