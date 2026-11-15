// Package ring maps keys to replicas with consistent hashing.
package ring

import (
	"cmp"
	"crypto/sha512"
	"dynamo/core"
	"encoding/binary"
	"slices"
	"sort"
	"strconv"
)

// Mapping from token to nodeID
type Point struct {
	token  uint64
	nodeID core.NodeID
}

// Ring is immutable after New (membership is static).
type Ring struct {
	points   []Point
	numNodes int
}

// Hash string to uint64. Get the first 8 bytes of sha512
func hash64(s string) uint64 {
	data := []byte(s)
	hash := sha512.Sum512(data)
	return binary.BigEndian.Uint64(hash[:8])
}

// New places each node at vnodes positions on the ring. The hash must be
// deterministic across processes), so that every node computes the same ring.
func New(nodes []core.NodeID, vnodes int) *Ring {
	if vnodes < 1 {
		vnodes = 1
	}
	ring := &Ring{}
	ring.numNodes = len(nodes)
	for _, node := range nodes {
		for i := range vnodes {
			s := string(node) + "#" + strconv.Itoa(i) // nodeID#code
			token := hash64(s)
			point := Point{token: token, nodeID: node}
			ring.points = append(ring.points, point)
		}
	}
	// Tie-break on node ID
	sort.Slice(ring.points, func(i, j int) bool {
		if ring.points[i].token != ring.points[j].token {
			return ring.points[i].token < ring.points[j].token
		}
		return ring.points[i].nodeID < ring.points[j].nodeID
	})
	return ring
}

// PreferenceList returns the first n distinct physical nodes clockwise from
// the key's position. The first cfg.N of them are the key's replicas; asking
// for more than N yields the fallback nodes hinted handoff will need.
// It returns fewer than n only if the ring has fewer than n nodes.
func (r *Ring) PreferenceList(key string, n int) []core.NodeID {
	if n <= 0 || len(r.points) == 0 {
		return nil
	}
	hash := hash64(key)
	idx, _ := slices.BinarySearchFunc(r.points, hash, func(p Point, target uint64) int {
		return cmp.Compare(p.token, target)
	})

	ringLen := len(r.points)
	if n > r.numNodes {
		n = r.numNodes
	}
	out := make([]core.NodeID, 0, n)
	seen := make(map[core.NodeID]bool, n)
	for i := range ringLen {
		p := r.points[(idx+i)%ringLen]
		if seen[p.nodeID] { // deduplicate nodes
			continue
		}
		seen[p.nodeID] = true
		out = append(out, p.nodeID)
		if len(out) == n {
			break
		}
	}
	return out
}
