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
	panic("TODO")
}

func (r *Recorder) Put(node core.NodeID, key string, value []byte, ctx core.VClock, done func(client.PutResult)) {
	panic("TODO")
}

func (r *Recorder) Get(node core.NodeID, key string, done func(client.GetResult)) {
	panic("TODO")
}
