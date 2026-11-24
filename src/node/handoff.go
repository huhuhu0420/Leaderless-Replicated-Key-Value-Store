package node

import (
	"strings"

	"dynamo/core"
	"dynamo/dvv"
)

// handoff is a hint this node has sent back to its replica and is waiting
// for the ack of.
type handoff struct {
	hintKey string
	obj     core.Object // what was sent; the hint is deleted only if unchanged
}

// hintKey is the key in Deps.Hints.
func hintKey(replica core.NodeID, key string) string {
	return string(replica) + "/" + key
}

// parseHintKey splits a key made by hintKey back into replica and key.
func parseHintKey(hk string) (replica core.NodeID, key string, ok bool) {
	r, key, ok := strings.Cut(hk, "/")
	if !ok || r == "" {
		return "", "", false
	}
	return core.NodeID(r), key, true
}

// scheduleHandoff schedules the handoff timer if any hint is stored and the timer
// is not scheduled already. Called from Start, after storing a new hint, and at
// the end of every round.
func (n *Node) scheduleHandoff() {
	if n.deps.Hints == nil || n.handoffScheduled || len(n.deps.Hints.Keys("")) == 0 {
		return
	}
	n.handoffScheduled = true
	n.deps.Transport.After(n.id, n.cfg.Timeout, n.onHandoffTimer)
}

// onHandoffTimer sends every stored hint to its replica and schedules the next
// round.
func (n *Node) onHandoffTimer() {
	n.handoffScheduled = false
	n.handoffs = map[core.ReqID]handoff{}
	for _, hk := range n.deps.Hints.Keys("") {
		replica, key, ok := parseHintKey(hk)
		if !ok {
			continue
		}
		obj, ok := n.deps.Hints.Get(hk)
		if !ok {
			continue
		}
		id := n.nextID()
		n.handoffs[id] = handoff{hintKey: hk, obj: obj}
		n.forward(replica, core.StoreReq{ID: id, Key: key, Obj: obj})
	}
	n.scheduleHandoff()
}

// onHandoffAck deletes a hint once its replica has stored it. It reports
// whether id belonged to a handoff.
//
// The hint is deleted only if it is still dvv.Equal to what was sent: a new
// hinted write for the same key may have been merged into it meanwhile, and
// the replica does not have that one yet. That hint stays for the next round.
func (n *Node) onHandoffAck(id core.ReqID) bool {
	h, ok := n.handoffs[id]
	if !ok {
		return false
	}
	delete(n.handoffs, id)
	if cur, ok := n.deps.Hints.Get(h.hintKey); ok && dvv.Equal(cur, h.obj) {
		n.deps.Hints.Delete(h.hintKey) // on error the hint stays and is resent
	}
	return true
}
