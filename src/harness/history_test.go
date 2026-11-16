package harness

import (
	"reflect"
	"testing"
	"time"

	"dynamo/client"
	"dynamo/core"
	"dynamo/simnet"
)

const ms = time.Millisecond

// fakeNode stands in for a coordinator: it answers each request with
// whatever reply returns (nil means no answer).
func fakeNode(net *simnet.Network, id core.NodeID, reply func(req any) any) {
	net.Register(id, func(env core.Envelope) {
		if r := reply(env.Msg); r != nil {
			net.Send(core.Envelope{From: id, To: env.From, Msg: r})
		}
	})
}

// okPut answers every ClientPut with success and a Dot numbered by ReqID.Seq.
func okPut(req any) any {
	m := req.(core.ClientPut)
	return core.ClientPutResp{ID: m.ID, Dot: core.Dot{Node: "n1", Counter: m.ID.Seq}}
}

// setup returns a network with 10ms per message and a recorder for client c1.
func setup(reply func(req any) any) (*simnet.Network, *History, *Recorder) {
	net := simnet.New(1)
	net.SetFaults(simnet.Faults{MinDelay: 10 * ms, MaxDelay: 10 * ms})
	fakeNode(net, "n1", reply)
	h := &History{}
	r := NewRecorder(h, "c1", client.New("c1", net, 100*ms), net)
	return net, h, r
}

func TestRecorderPutOK(t *testing.T) {
	net, h, r := setup(okPut)

	net.RunFor(5 * ms) // issue at t=5ms
	r.Put("n1", "k", []byte("v"), core.VClock{"n2": 1}, func(client.PutResult) {})
	net.RunUntilIdle()

	want := Op{
		Kind: OpPut, Client: "c1", Key: "k",
		Start: 5 * ms, End: 25 * ms, // 10ms there, 10ms back
		Outcome: core.OK,
		Value:   []byte("v"), Ctx: core.VClock{"n2": 1},
		Dot: core.Dot{Node: "n1", Counter: 1},
	}
	if len(h.Ops) != 1 || !reflect.DeepEqual(h.Ops[0], want) {
		t.Fatalf("ops = %+v\nwant  %+v", h.Ops, want)
	}
}

func TestRecorderGetOK(t *testing.T) {
	sibs := []core.Sibling{{Dot: core.Dot{Node: "n1", Counter: 1}, Value: []byte("v")}}
	ctx := core.VClock{"n1": 1}
	net, h, r := setup(func(req any) any {
		return core.ClientGetResp{ID: req.(core.ClientGet).ID, Siblings: sibs, Ctx: ctx}
	})

	r.Get("n1", "k", func(client.GetResult) {})
	net.RunUntilIdle()

	want := Op{
		Kind: OpGet, Client: "c1", Key: "k",
		Start: 0, End: 20 * ms, Outcome: core.OK,
		Siblings: sibs, RetCtx: ctx,
	}
	if len(h.Ops) != 1 || !reflect.DeepEqual(h.Ops[0], want) {
		t.Fatalf("ops = %+v\nwant  %+v", h.Ops, want)
	}
}

// A Put is in the History from the moment it is issued, as Unknown, and
// stays Unknown if no answer ever comes.
func TestRecorderInFlightPutIsUnknown(t *testing.T) {
	net, h, r := setup(func(any) any { return nil })

	r.Put("n1", "k", []byte("v"), nil, func(client.PutResult) {})
	net.RunFor(50 * ms) // before the 100ms client timeout
	if len(h.Ops) != 1 || h.Ops[0].Outcome != core.Unknown || h.Ops[0].End != 0 {
		t.Fatalf("in flight: ops = %+v, want one Unknown op with End 0", h.Ops)
	}

	net.RunUntilIdle()
	if h.Ops[0].Outcome != core.Unknown || h.Ops[0].End != 100*ms {
		t.Fatalf("after timeout: op = %+v, want Unknown with End 100ms", h.Ops[0])
	}
}

// While done runs, the History already shows the op as completed.
func TestRecorderDoneSeesCompletedOp(t *testing.T) {
	net, h, r := setup(okPut)

	r.Put("n1", "k", []byte("a"), nil, func(client.PutResult) {
		if h.Ops[0].Outcome != core.OK || h.Ops[0].End == 0 {
			t.Errorf("inside done: op = %+v, want it already completed", h.Ops[0])
		}
		r.Put("n1", "k", []byte("b"), nil, func(client.PutResult) {})
	})
	net.RunUntilIdle()

	if len(h.Ops) != 2 || h.Ops[0].End > h.Ops[1].Start {
		t.Fatalf("ops = %+v, want the second to start after the first ended", h.Ops)
	}
}

// Many ops in flight at once: each result must land in its own Op, even
// though appending them grows (and may move) the slice.
func TestRecorderManyConcurrentOps(t *testing.T) {
	net, h, r := setup(okPut)

	for i := 0; i < 20; i++ {
		r.Put("n1", "k", []byte{byte(i)}, nil, func(client.PutResult) {})
	}
	net.RunUntilIdle()

	for i, op := range h.Ops {
		if op.Value[0] != byte(i) || op.Dot.Counter != uint64(i+1) || op.Outcome != core.OK {
			t.Fatalf("op %d = %+v", i, op)
		}
	}
}

// The caller may reuse its buffers; the History must not change.
func TestRecorderKeepsOwnCopies(t *testing.T) {
	net, h, r := setup(okPut)

	value, ctx := []byte("v"), core.VClock{"n2": 1}
	r.Put("n1", "k", value, ctx, func(client.PutResult) {})
	value[0] = 'X'
	ctx["n2"] = 99
	net.RunUntilIdle()

	if string(h.Ops[0].Value) != "v" || h.Ops[0].Ctx["n2"] != 1 {
		t.Fatalf("op = %+v, want the values as issued", h.Ops[0])
	}
}
