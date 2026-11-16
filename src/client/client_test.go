package client

import (
	"reflect"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/simnet"
)

const ms = time.Millisecond

// fakeCoord stands in for a coordinator node. It records every request it
// receives and answers with whatever reply returns (nil means no answer).
type fakeCoord struct {
	got []any
}

func newFakeCoord(net *simnet.Network, id core.NodeID, reply func(req any) any) *fakeCoord {
	f := &fakeCoord{}
	net.Register(id, func(env core.Envelope) {
		f.got = append(f.got, env.Msg)
		if r := reply(env.Msg); r != nil {
			net.Send(core.Envelope{From: id, To: env.From, Msg: r})
		}
	})
	return f
}

// okPut answers every ClientPut with success and a Dot numbered by ReqID.Seq.
func okPut(req any) any {
	m := req.(core.ClientPut)
	return core.ClientPutResp{ID: m.ID, Dot: core.Dot{Node: "n1", Counter: m.ID.Seq}}
}

func TestPutOK(t *testing.T) {
	net := simnet.New(1)
	newFakeCoord(net, "n1", okPut)
	c := New("c1", net, 100*ms)

	var results []PutResult
	c.Put("n1", "k", []byte("v"), nil, func(r PutResult) { results = append(results, r) })
	net.RunUntilIdle()

	want := []PutResult{{Outcome: core.OK, Dot: core.Dot{Node: "n1", Counter: 1}}}
	if !reflect.DeepEqual(results, want) {
		t.Fatalf("results = %+v, want %+v", results, want)
	}
}

func TestPutSendsRequestFields(t *testing.T) {
	net := simnet.New(1)
	coord := newFakeCoord(net, "n1", okPut)
	c := New("c1", net, 100*ms)

	ctx := core.VClock{"n2": 3}
	c.Put("n1", "cart", []byte("apple"), ctx, func(PutResult) {})
	c.Put("n1", "cart", []byte("pear"), nil, func(PutResult) {})
	net.RunUntilIdle()

	if len(coord.got) != 2 {
		t.Fatalf("coordinator got %d requests, want 2", len(coord.got))
	}
	first, second := coord.got[0].(core.ClientPut), coord.got[1].(core.ClientPut)
	if first.ReplyTo != "c1" || first.Key != "cart" || string(first.Value) != "apple" || first.Ctx["n2"] != 3 {
		t.Fatalf("first request = %+v", first)
	}
	if first.ID == second.ID {
		t.Fatalf("two requests share ReqID %+v", first.ID)
	}
}

func TestPutFailed(t *testing.T) {
	net := simnet.New(1)
	newFakeCoord(net, "n1", func(req any) any {
		return core.ClientPutResp{ID: req.(core.ClientPut).ID, Err: "only 1 of 2 acks"}
	})
	c := New("c1", net, 100*ms)

	var results []PutResult
	c.Put("n1", "k", []byte("v"), nil, func(r PutResult) { results = append(results, r) })
	net.RunUntilIdle()

	want := []PutResult{{Outcome: core.Failed, Err: "only 1 of 2 acks"}}
	if !reflect.DeepEqual(results, want) {
		t.Fatalf("results = %+v, want %+v", results, want)
	}
}

// No answer at all: Unknown, reported exactly at the timeout.
func TestPutTimeoutIsUnknown(t *testing.T) {
	net := simnet.New(1)
	newFakeCoord(net, "n1", func(any) any { return nil })
	c := New("c1", net, 100*ms)

	var results []PutResult
	var at time.Duration
	c.Put("n1", "k", []byte("v"), nil, func(r PutResult) {
		results = append(results, r)
		at = net.Now()
	})
	net.RunUntilIdle()

	if len(results) != 1 || results[0].Outcome != core.Unknown {
		t.Fatalf("results = %+v, want one Unknown", results)
	}
	if at != 100*ms {
		t.Fatalf("Unknown reported at %v, want 100ms", at)
	}
}

// The reply arrives after the timeout: done must still run only once.
func TestLateReplyAfterTimeoutIsIgnored(t *testing.T) {
	net := simnet.New(1)
	net.SetFaults(simnet.Faults{MinDelay: 80 * ms, MaxDelay: 80 * ms}) // 160ms round trip
	newFakeCoord(net, "n1", okPut)
	c := New("c1", net, 100*ms)

	var results []PutResult
	c.Put("n1", "k", []byte("v"), nil, func(r PutResult) { results = append(results, r) })
	net.RunUntilIdle()

	if len(results) != 1 || results[0].Outcome != core.Unknown {
		t.Fatalf("results = %+v, want exactly one Unknown", results)
	}
}

// The reply arrives first: the timer still fires later but must do nothing.
func TestTimerAfterReplyDoesNothing(t *testing.T) {
	net := simnet.New(1)
	newFakeCoord(net, "n1", okPut)
	c := New("c1", net, 100*ms)

	var results []PutResult
	c.Put("n1", "k", []byte("v"), nil, func(r PutResult) { results = append(results, r) })
	net.RunUntilIdle() // runs past the 100ms timer too

	if len(results) != 1 || results[0].Outcome != core.OK {
		t.Fatalf("results = %+v, want exactly one OK", results)
	}
}

func TestDuplicateReplyIsIgnored(t *testing.T) {
	net := simnet.New(1)
	net.SetFaults(simnet.Faults{DupRate: 1}) // every message is delivered twice
	newFakeCoord(net, "n1", okPut)
	c := New("c1", net, 100*ms)

	calls := 0
	c.Put("n1", "k", []byte("v"), nil, func(PutResult) { calls++ })
	net.RunUntilIdle()

	if calls != 1 {
		t.Fatalf("done called %d times, want 1", calls)
	}
}

// Replies come back in the opposite order: each goes to its own callback.
func TestRepliesMatchedByReqID(t *testing.T) {
	net := simnet.New(1)
	var held []core.ClientPut
	net.Register("n1", func(env core.Envelope) {
		held = append(held, env.Msg.(core.ClientPut))
		if len(held) == 2 { // answer the second request first
			for i := 1; i >= 0; i-- {
				m := held[i]
				net.Send(core.Envelope{From: "n1", To: "c1", Msg: core.ClientPutResp{
					ID: m.ID, Dot: core.Dot{Node: "n1", Counter: uint64(10 + i)},
				}})
			}
		}
	})
	c := New("c1", net, 100*ms)

	var a, b PutResult
	c.Put("n1", "k", []byte("a"), nil, func(r PutResult) { a = r })
	c.Put("n1", "k", []byte("b"), nil, func(r PutResult) { b = r })
	net.RunUntilIdle()

	if a.Dot.Counter != 10 || b.Dot.Counter != 11 {
		t.Fatalf("a.Dot = %v, b.Dot = %v; replies went to the wrong callbacks", a.Dot, b.Dot)
	}
}

func TestGetOK(t *testing.T) {
	net := simnet.New(1)
	sibs := []core.Sibling{
		{Dot: core.Dot{Node: "n1", Counter: 1}, Value: []byte("apple")},
		{Dot: core.Dot{Node: "n2", Counter: 1}, Value: []byte("pear")},
	}
	ctx := core.VClock{"n1": 1, "n2": 1}
	coord := newFakeCoord(net, "n1", func(req any) any {
		return core.ClientGetResp{ID: req.(core.ClientGet).ID, Siblings: sibs, Ctx: ctx}
	})
	c := New("c1", net, 100*ms)

	var results []GetResult
	c.Get("n1", "cart", func(r GetResult) { results = append(results, r) })
	net.RunUntilIdle()

	if req := coord.got[0].(core.ClientGet); req.Key != "cart" || req.ReplyTo != "c1" {
		t.Fatalf("request = %+v", req)
	}
	want := []GetResult{{Outcome: core.OK, Siblings: sibs, Ctx: ctx}}
	if !reflect.DeepEqual(results, want) {
		t.Fatalf("results = %+v, want %+v", results, want)
	}
	if got := results[0].Values(); len(got) != 2 || string(got[0]) != "apple" || string(got[1]) != "pear" {
		t.Fatalf("Values() = %q", got)
	}
}

func TestGetFailedAndTimeout(t *testing.T) {
	net := simnet.New(1)
	newFakeCoord(net, "n1", func(req any) any {
		return core.ClientGetResp{ID: req.(core.ClientGet).ID, Err: "only 1 of 2 replies"}
	})
	newFakeCoord(net, "n2", func(any) any { return nil })
	c := New("c1", net, 100*ms)

	var failed, unknown []GetResult
	c.Get("n1", "k", func(r GetResult) { failed = append(failed, r) })
	c.Get("n2", "k", func(r GetResult) { unknown = append(unknown, r) })
	net.RunUntilIdle()

	if len(failed) != 1 || failed[0].Outcome != core.Failed {
		t.Fatalf("n1 results = %+v, want one Failed", failed)
	}
	if len(unknown) != 1 || unknown[0].Outcome != core.Unknown {
		t.Fatalf("n2 results = %+v, want one Unknown", unknown)
	}
}
