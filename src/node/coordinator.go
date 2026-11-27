package node

import (
	"dynamo/core"
	"dynamo/dvv"
	"maps"
	"slices"
)

// pendingPut is a write this node is coordinating. It is indexed by the
// ReqID of the StoreReqs it sent, which is distinct from the client's ReqID.
type pendingPut struct {
	client core.ClientPut
	dot    core.Dot
	acked  map[core.NodeID]bool // a set, so a duplicated StoreResp counts once
	done   bool                 // client already answered

	// Sloppy quorum only.
	obj      core.Object   // what the replicas were sent, resent to stand-ins
	replicas []core.NodeID // the key's first N nodes
	fallback []core.NodeID // unused nodes after the first N, in ring order
}

// pendingGet is a read this node is coordinating.
type pendingGet struct {
	client  core.ClientGet
	replies map[core.NodeID]core.Object
	done    bool
}

// markSeen records that this node coordinated the client request id, so a
// duplicate of it is ignored.
// The entry expires after seenTTL so that seen does not grow forever. That
// is safe as long as no message is delayed longer than seenTTL.
func (n *Node) markSeen(id core.ReqID) {
	n.seen[id] = true
	n.deps.Transport.After(n.id, 2*n.cfg.Timeout, func() {
		delete(n.seen, id)
	})
}

func (n *Node) forward(to core.NodeID, msg any) {
	n.deps.Transport.Send(
		core.Envelope{
			From: n.id,
			To:   to,
			Msg:  msg,
		},
	)
}

// if received ack > w, response ok to client
func (n *Node) checkPendingPut(pending *pendingPut) {
	if pending.done == false && len(pending.acked) >= n.cfg.W {
		pending.done = true
		if n.hit(core.FPCoordBeforeReply) {
			return
		}
		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   pending.client.ReplyTo,
			Msg: core.ClientPutResp{
				ID:  pending.client.ID,
				Dot: pending.dot,
			},
		})
	}
}

// if received replies > r, response merged obj to client
func (n *Node) checkPendingGet(pending *pendingGet) {
	if pending.done == false && len(pending.replies) >= n.cfg.R {
		pending.done = true
		result := core.Object{}
		for _, id := range slices.Sorted(maps.Keys(pending.replies)) { // sort the replies first to make the result deterministic
			result = dvv.Sync(result, pending.replies[id])
		}

		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   pending.client.ReplyTo,
			Msg: core.ClientGetResp{
				ID:       pending.client.ID,
				Siblings: result.Siblings,
				Ctx:      result.Clock,
			},
		})
	}
}

// handleClientPut coordinates a write.
//
//  1. If this node is not among the first N of the key's preference list,
//     forward the ClientPut to one that is, failing over to the next if no
//     ForwardAck comes back, and stop. Otherwise ack the forwarder, if any.
//  2. obj, dot := dvv.Put(local object, n.id, msg.Ctx, msg.Value)
//  3. Persist obj locally. Failpoint FPCoordAfterLocalPersist.
//     The local write counts as the first ack.
//  4. Send StoreReq{obj} to the other N-1 replicas; schedule the timeout.
//
// Step 3 must come before step 4: if a remote replica stored a Dot that this
// node then lost in a crash, the node would assign the same Dot again.
func (n *Node) handleClientPut(from core.NodeID, msg core.ClientPut) {
	nodes := n.deps.Ring.PreferenceList(msg.Key, n.cfg.N)
	// 1 Check ownership
	if !slices.Contains(nodes, n.id) {
		n.forwardWithFailover(msg.ID, msg, nodes)
		return
	}
	n.ackForward(from, msg.ID)
	if n.seen[msg.ID] { // deduplicate msg
		return
	}
	// 2 Get dot of this request
	obj, ok := n.deps.Storage.Get(msg.Key)
	if !ok {
		obj = core.Object{}
	}
	newObj, dot := dvv.Put(obj, n.id, msg.Ctx, msg.Value)
	// 3 Write in storage
	if err := n.deps.Storage.Put(msg.Key, newObj); err != nil {
		return // not marked seen: a duplicate of this request may try again
	}
	n.markSeen(msg.ID)
	if n.hit(core.FPCoordAfterLocalPersist) {
		return
	}
	pending := pendingPut{
		client: msg,
		dot:    dot,
		acked:  make(map[core.NodeID]bool),
		done:   false,
	}
	// 4 Sends to replicas
	pending.acked[n.id] = true       // self ack
	if n.hit(core.FPCoordAfterAck) { // hit 1 is the coordinator's own write
		return
	}
	reqID := n.nextID()
	n.deps.Transport.After(n.id, n.cfg.Timeout, func() {
		n.onPutTimeout(reqID) // set timeout
	})
	if n.cfg.Sloppy {
		pending.obj = newObj
		pending.replicas = nodes
		pending.fallback = n.deps.Ring.PreferenceList(msg.Key, len(n.cfg.Nodes))[len(nodes):]
		n.deps.Transport.After(n.id, n.cfg.Timeout/2, func() {
			n.onHintTimeout(reqID)
		})
	}
	n.puts[reqID] = &pending
	for i := range len(nodes) {
		if nodes[i] == n.id {
			continue // skip self
		}
		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   nodes[i],
			Msg: core.StoreReq{
				ID:  reqID,
				Key: msg.Key,
				Obj: newObj,
			},
		})
	}
	n.checkPendingPut(&pending)
}

// onStoreResp counts an ack (failpoint FPCoordAfterAck). At W acks it replies
// ok to the client (failpoint FPCoordBeforeReply). Late and duplicate acks
// are ignored.
func (n *Node) onStoreResp(from core.NodeID, msg core.StoreResp) {
	if n.onHandoffAck(msg.ID) {
		return // the ack was for a hint this node handed off, not a client write
	}
	pending, ok := n.puts[msg.ID]
	if !ok || pending.acked[from] {
		return // unknown request, or a duplicate ack that must not count twice
	}
	pending.acked[from] = true
	if n.hit(core.FPCoordAfterAck) {
		return
	}
	n.checkPendingPut(pending)
}

// onPutTimeout forgets the write and replies with an error if W acks have
// not arrived. Nothing is rolled back (property 2c).
func (n *Node) onPutTimeout(id core.ReqID) {
	pending, ok := n.puts[id]
	if !ok {
		return
	}
	// Nothing needs the entry after the timeout
	delete(n.puts, id)
	if pending.done {
		return
	}
	pending.done = true
	n.deps.Transport.Send(core.Envelope{
		From: n.id,
		To:   pending.client.ReplyTo,
		Msg: core.ClientPutResp{
			ID:  pending.client.ID,
			Err: "Timeout",
		},
	})
}

// onHintTimeout runs halfway to the put timeout when Config.Sloppy is set.
// Every replica that has not acked by then is presumed down, and the write
// goes to the next unused fallback node instead.
func (n *Node) onHintTimeout(id core.ReqID) {
	pending, ok := n.puts[id]
	if !ok || pending.done {
		return
	}
	for _, replica := range pending.replicas {
		if pending.acked[replica] {
			continue
		}
		if len(pending.fallback) == 0 {
			return // every other node is already in use
		}
		standIn := pending.fallback[0]
		pending.fallback = pending.fallback[1:]
		n.forward(standIn, core.StoreReq{
			ID:   id,
			Key:  pending.client.Key,
			Obj:  pending.obj,
			Hint: replica, // standIn keeps the write for replica
		})
	}
}

// handleClientGet coordinates a read: forward with failover if not a replica
// of the key, otherwise ack the forwarder (if any), send FetchReq to the
// other N-1 replicas, count the local object as the first reply, and
// schedule the timeout.
func (n *Node) handleClientGet(from core.NodeID, msg core.ClientGet) {
	nodes := n.deps.Ring.PreferenceList(msg.Key, n.cfg.N)
	// 1 Check ownership
	if !slices.Contains(nodes, n.id) {
		n.forwardWithFailover(msg.ID, msg, nodes)
		return
	}
	n.ackForward(from, msg.ID)
	if n.seen[msg.ID] { // deduplicate msg
		return
	}
	n.markSeen(msg.ID)
	// 2 Get local result
	pending := pendingGet{
		client:  msg,
		replies: map[core.NodeID]core.Object{},
		done:    false,
	}
	pending.replies[n.id] = core.Object{}
	obj, ok := n.deps.Storage.Get(msg.Key)
	if ok {
		pending.replies[n.id] = obj
	}
	// 3 send to replicas
	reqID := n.nextID()
	n.gets[reqID] = &pending
	n.deps.Transport.After(n.id, n.cfg.Timeout, func() {
		n.onGetTimeout(reqID) // set timeout
	})
	for i := range n.cfg.N {
		if nodes[i] == n.id {
			continue // skip self
		}
		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   nodes[i],
			Msg: core.FetchReq{
				ID:  reqID,
				Key: msg.Key,
			},
		})
	}
	n.checkPendingGet(&pending)
}

// onFetchResp records a reply. At R replies it folds them with dvv.Sync and
// answers the client with the merged siblings and clock.
//
// Sprint 2 (read repair): keep collecting after R, and send StoreReq with the
// merged Object to every replica whose reply is not dvv.Equal to it.
func (n *Node) onFetchResp(from core.NodeID, msg core.FetchResp) {
	pending, ok := n.gets[msg.ID]
	if !ok {
		return
	}
	if _, ok := pending.replies[from]; ok {
		return
	}
	pending.replies[from] = msg.Obj
	n.checkPendingGet(pending)
	if len(pending.replies) == n.cfg.N {
		n.readRepair(pending)
		delete(n.gets, msg.ID)
	}
}

func (n *Node) onGetTimeout(id core.ReqID) {
	pending, ok := n.gets[id]
	if !ok {
		return
	}
	if !pending.done {
		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   pending.client.ReplyTo,
			Msg: core.ClientGetResp{
				ID:  pending.client.ID,
				Err: "Timeout",
			},
		})
	}
	pending.done = true
	n.readRepair(pending)
	delete(n.gets, id)
}

func (n *Node) readRepair(pending *pendingGet) {
	if n.cfg.NoReadRepair {
		return
	}
	ids := slices.Sorted(maps.Keys(pending.replies))
	merged := core.Object{}
	for _, id := range ids {
		merged = dvv.Sync(merged, pending.replies[id])
	}

	key := pending.client.Key
	reqID := n.nextID()
	for _, id := range ids {
		if dvv.Equal(pending.replies[id], merged) {
			continue // no need to repair if the node has full data
		}
		if id == n.id { // repair itself
			local, _ := n.deps.Storage.Get(key)
			n.deps.Storage.Put(key, dvv.Sync(local, merged))
			continue
		}
		n.deps.Transport.Send(core.Envelope{
			From: n.id,
			To:   id,
			Msg: core.StoreReq{
				ID:  reqID,
				Key: key,
				Obj: merged,
			},
		})
	}
}
