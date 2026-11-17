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

	seq uint64 // sequence counter: Seq of the next request's ReqID

	// Requests still waiting for an answer, keyed by ReqID. An entry is
	// removed the moment its request ends (reply or timeout), so whatever
	// arrives later for that ReqID finds nothing and is ignored. This is
	// what guarantees each done callback runs exactly once.
	puts map[core.ReqID]func(PutResult)
	gets map[core.ReqID]func(GetResult)
}

// New registers the client on the Transport under id. timeout should exceed
// the cluster's Config.Timeout so that a coordinator error arrives first.
func New(id core.NodeID, tr core.Transport, timeout time.Duration) *Client {
	c := &Client{
		id:      id,
		tr:      tr,
		timeout: timeout,
		puts:    make(map[core.ReqID]func(PutResult)),
		gets:    make(map[core.ReqID]func(GetResult)),
	}
	tr.Register(id, c.handle)
	return c
}

// Put sends the write to node and calls done exactly once: with the
// coordinator's answer, or with core.Unknown on timeout. The API is
// callback-based because under simnet nothing may block.
func (c *Client) Put(node core.NodeID, key string, value []byte, ctx core.VClock, done func(PutResult)) {
	id := c.nextID()
	c.puts[id] = done
	c.tr.Send(core.Envelope{From: c.id, To: node, Msg: core.ClientPut{
		ID: id, ReplyTo: c.id, Key: key, Value: value, Ctx: ctx,
	}})
	// Set timeout event, trigger callback 'done' with err
	c.tr.After(c.id, c.timeout, func() {
		if done, ok := c.puts[id]; ok { // still waiting: no answer in time
			delete(c.puts, id)
			done(PutResult{Outcome: core.Unknown, Err: "timeout"})
		}
	})
}

// Get is the read counterpart of Put.
func (c *Client) Get(node core.NodeID, key string, done func(GetResult)) {
	id := c.nextID()
	c.gets[id] = done
	c.tr.Send(core.Envelope{From: c.id, To: node, Msg: core.ClientGet{
		ID: id, ReplyTo: c.id, Key: key,
	}})
	// Set timeout event, trigger callback 'done' with err
	c.tr.After(c.id, c.timeout, func() {
		if done, ok := c.gets[id]; ok {
			delete(c.gets, id)
			done(GetResult{Outcome: core.Unknown, Err: "timeout"})
		}
	})
}

// handle receives every message addressed to the client. A response whose
// ReqID is no longer pending (already answered, timed out, or a duplicate)
// is ignored.
func (c *Client) handle(env core.Envelope) {
	switch m := env.Msg.(type) {
	case core.ClientPutResp:
		done, ok := c.puts[m.ID]
		if !ok {
			return
		}
		delete(c.puts, m.ID) // before done, in case done issues a new request
		if m.Err != "" {
			done(PutResult{Outcome: core.Failed, Err: m.Err})
			return
		}
		done(PutResult{Outcome: core.OK, Dot: m.Dot})
	case core.ClientGetResp:
		done, ok := c.gets[m.ID]
		if !ok {
			return
		}
		delete(c.gets, m.ID)
		if m.Err != "" {
			done(GetResult{Outcome: core.Failed, Err: m.Err})
			return
		}
		done(GetResult{Outcome: core.OK, Siblings: m.Siblings, Ctx: m.Ctx})
	}
}

// nextID returns a fresh ReqID. A client never restarts, so Epoch stays 0.
func (c *Client) nextID() core.ReqID {
	c.seq++
	return core.ReqID{Origin: c.id, Seq: c.seq}
}
