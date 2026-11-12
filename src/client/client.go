// Package client is the library applications, tests and benchmarks use to
// talk to the cluster. A Client is an endpoint on the Transport like any
// node, so its requests and responses are subject to the same faults.
package client

import (
	"time"

	"dynamo/core"
)

type PutResult struct {
	Outcome core.Outcome
	Dot     core.Dot // valid only when Outcome == core.OK
	Err     string
}

type GetResult struct {
	Outcome  core.Outcome
	Siblings []core.Sibling // one entry normally, several on a conflict
	Ctx      core.VClock    // pass to the Put that resolves or updates the key
	Err      string
}

// Values returns just the sibling values, for applications.
func (r GetResult) Values() [][]byte {
	out := make([][]byte, len(r.Siblings))
	for i, s := range r.Siblings {
		out[i] = s.Value
	}
	return out
}

type Client struct {
	id      core.NodeID
	tr      core.Transport
	timeout time.Duration // after this long with no response: core.Unknown
	// TODO: seq, pending callbacks by ReqID
}

// New registers the client on the Transport under id. timeout should exceed
// the cluster's Config.Timeout so that a coordinator error arrives first.
func New(id core.NodeID, tr core.Transport, timeout time.Duration) *Client {
	panic("TODO")
}

// Put sends the write to node and calls done exactly once: with the
// coordinator's answer, or with core.Unknown on timeout. The API is
// callback-based because under simnet nothing may block.
func (c *Client) Put(node core.NodeID, key string, value []byte, ctx core.VClock, done func(PutResult)) {
	panic("TODO")
}

// Get is the read counterpart of Put.
func (c *Client) Get(node core.NodeID, key string, done func(GetResult)) {
	panic("TODO")
}
