package node

import (
	"slices"
	"time"

	"dynamo/core"
)

// pendingForward is a client request this node, has forwarded and not yet
// seen a ForwardAck for. It is indexed by the client's ReqID.
type pendingForward struct {
	msg        any           // the ClientPut or ClientGet, unchanged
	candidates []core.NodeID // the key's N replicas, in preference order
	next       int           // index of the next candidate to try
}

// forwardTimeout is how long a forwarder waits for a ForwardAck before it
// tries the next replica. The last of the N replicas is tried after N-1
// waits, at most half of Config.Timeout in, so it still has a full Timeout
// to coordinate before the client (which waits 2 * Timeout) gives up.
//
// It should exceed a round trip, or a slow but live replica is skipped and
// the write is coordinated twice (harmless, see core.ForwardAck).
func (n *Node) forwardTimeout() time.Duration {
	return n.cfg.Timeout / time.Duration(2*max(n.cfg.N-1, 1))
}

// forwardWithFailover sends a client request to the key's first replica and
// keeps trying the next one each time forwardTimeout passes without a
// ForwardAck. A duplicate of a request already being forwarded is ignored.
// After the last replica it gives up, and the client times out (Unknown).
func (n *Node) forwardWithFailover(id core.ReqID, msg any, replicas []core.NodeID) {
	if _, ok := n.forwards[id]; ok {
		return
	}
	n.forwards[id] = &pendingForward{msg: msg, candidates: replicas}
	n.tryNextReplica(id)
}

// tryNextReplica sends the request to the next candidate and schedules the
// check for its ack.
func (n *Node) tryNextReplica(id core.ReqID) {
	f, ok := n.forwards[id]
	if !ok {
		return // acked meanwhile
	}
	if f.next == len(f.candidates) {
		delete(n.forwards, id)
		return
	}
	to := f.candidates[f.next]
	f.next++
	n.forward(to, f.msg)
	n.deps.Transport.After(n.id, n.forwardTimeout(), func() {
		n.tryNextReplica(id)
	})
}

// onForwardAck stops the failover: some replica is coordinating the request.
// An ack from any candidate counts, late or duplicate acks find nothing and
// are ignored.
func (n *Node) onForwardAck(msg core.ForwardAck) {
	delete(n.forwards, msg.ID)
}

// ackForward tells a forwarder that this replica got the request. It is
// sent before deduplication, so a forwarder whose first ack was lost still
// gets one.
func (n *Node) ackForward(from core.NodeID, id core.ReqID) {
	if from == n.id || !slices.Contains(n.cfg.Nodes, from) {
		return
	}
	n.forward(from, core.ForwardAck{ID: id})
}
