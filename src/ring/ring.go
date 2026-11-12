// Package ring maps keys to replicas with consistent hashing.
package ring

import "dynamo/core"

// Ring is immutable after New (membership is static).
type Ring struct {
	// TODO: sorted tokens, token -> node
}

// New places each node at vnodes positions on the ring. The hash must be
// deterministic across processes (hash/fnv or crypto/sha256, never maphash),
// so that every node computes the same ring.
func New(nodes []core.NodeID, vnodes int) *Ring {
	panic("TODO")
}

// PreferenceList returns the first n distinct physical nodes clockwise from
// the key's position. The first cfg.N of them are the key's replicas; asking
// for more than N yields the fallback nodes hinted handoff will need.
// It returns fewer than n only if the ring has fewer than n nodes.
func (r *Ring) PreferenceList(key string, n int) []core.NodeID {
	panic("TODO")
}
