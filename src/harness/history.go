package harness

import (
	"time"

	"dynamo/client"
	"dynamo/core"
)

type OpKind int

const (
	OpPut OpKind = iota
	OpGet
)

// Op is one client operation with its real-time interval. Op A precedes op B
// iff A.End <= B.Start; otherwise they overlap and no order may be assumed.
type Op struct {
	Kind       OpKind
	Client     core.NodeID
	Key        string
	Start, End time.Duration // Transport.Now() at invocation and at completion
	Outcome    core.Outcome

	// Put. Tests write a unique Value per Put so that a write whose Outcome
	// is Failed or Unknown (and whose Dot is therefore not known to the
	// client) can still be recognised if it shows up in a later Get.
	Value []byte
	Ctx   core.VClock
	Dot   core.Dot // only when Outcome == core.OK

	// Get.
	Siblings []core.Sibling
	RetCtx   core.VClock
}

// History is the record of every operation in a run.
type History struct {
	Ops []Op
}

// Recorder wraps a Client so that every operation is appended to a History.
type Recorder struct {
	h  *History
	c  *client.Client
	id core.NodeID
	tr core.Transport
}

func NewRecorder(h *History, id core.NodeID, c *client.Client, tr core.Transport) *Recorder {
	return &Recorder{h: h, c: c, id: id, tr: tr}
}

// Put sends a Put through the client and records it in the History.
//
// The op is added to the History right away, before any reply comes back.
// If it were added only on completion, a Put still waiting for its reply
// when the test ends would be missing, even though some replicas may
// already store its value. Before the reply or the timeout arrives, the
// op's Outcome is Unknown and its End is 0.
//
// value and ctx are copied, so the caller may reuse them afterwards.
func (r *Recorder) Put(node core.NodeID, key string, value []byte, ctx core.VClock, done func(client.PutResult)) {
	i := r.start(Op{
		Kind:  OpPut,
		Key:   key,
		Value: append([]byte(nil), value...), // copy each bytes for value
		Ctx:   ctx.Clone(),
	})
	r.c.Put(node, key, value, ctx, func(res client.PutResult) {
		op := &r.h.Ops[i] // by index: appends may have moved the slice
		op.End = r.tr.Now()
		op.Outcome = res.Outcome
		op.Dot = res.Dot
		done(res) // last, so the History is already up to date while done runs
	})
}

// Get records the operation like Put does.
func (r *Recorder) Get(node core.NodeID, key string, done func(client.GetResult)) {
	i := r.start(Op{Kind: OpGet, Key: key})
	r.c.Get(node, key, func(res client.GetResult) {
		op := &r.h.Ops[i]
		op.End = r.tr.Now()
		op.Outcome = res.Outcome
		op.Siblings = cloneSiblings(res.Siblings)
		op.RetCtx = res.Ctx.Clone()
		done(res)
	})
}

// start appends op as issued now and returns its index in the History.
// Outcome starts as Unknown because the zero Outcome is core.OK.
func (r *Recorder) start(op Op) int {
	op.Client = r.id
	op.Start = r.tr.Now()
	op.Outcome = core.Unknown
	r.h.Ops = append(r.h.Ops, op)
	return len(r.h.Ops) - 1
}

func cloneSiblings(ss []core.Sibling) []core.Sibling {
	if ss == nil {
		return nil
	}
	out := make([]core.Sibling, len(ss))
	for i, s := range ss {
		out[i] = s.Clone()
	}
	return out
}
