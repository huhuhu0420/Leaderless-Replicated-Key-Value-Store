package node

import (
	"slices"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/ring"
	"dynamo/storage"
)

// fakeTransport stands in for simnet in unit tests. Nothing is delivered:
// Send only records the envelope and After only records the timer, so the
// test decides what the node receives and when a timeout fires.
type fakeTransport struct {
	sent     []core.Envelope
	timers   []func()
	delays   []time.Duration // delays[i] is the d timers[i] was scheduled with
	handlers map[core.NodeID]core.Handler
}

var _ core.Transport = (*fakeTransport)(nil)

func (f *fakeTransport) Register(id core.NodeID, h core.Handler) {
	if f.handlers == nil {
		f.handlers = map[core.NodeID]core.Handler{}
	}
	f.handlers[id] = h
}

func (f *fakeTransport) Send(env core.Envelope) { f.sent = append(f.sent, env) }

func (f *fakeTransport) After(owner core.NodeID, d time.Duration, fn func()) {
	f.timers = append(f.timers, fn)
	f.delays = append(f.delays, d)
}

func (f *fakeTransport) Now() time.Duration { return 0 }

// take returns everything sent since the last call and forgets it.
func (f *fakeTransport) take() []core.Envelope {
	out := f.sent
	f.sent = nil
	return out
}

// fireTimers runs every pending timer, as if all timeouts had elapsed.
func (f *fakeTransport) fireTimers() {
	timers := f.timers
	f.timers, f.delays = nil, nil
	for _, fn := range timers {
		fn()
	}
}

// fireTimersUpTo runs, in scheduling order, only the pending timers
// scheduled with a delay of at most d, and keeps the rest.
func (f *fakeTransport) fireTimersUpTo(d time.Duration) {
	var due []func()
	var keptT []func()
	var keptD []time.Duration
	for i, fn := range f.timers {
		if f.delays[i] <= d {
			due = append(due, fn)
		} else {
			keptT, keptD = append(keptT, fn), append(keptD, f.delays[i])
		}
	}
	f.timers, f.delays = keptT, keptD
	for _, fn := range due {
		fn()
	}
}

// fakeFailpoints crashes the node on the nth hit of one failpoint. It only
// reports the crash; it is the test's job to check that nothing followed.
type fakeFailpoints struct {
	name    string
	nth     int
	hits    int
	crashed bool
}

func (f *fakeFailpoints) Hit(_ core.NodeID, name string) bool {
	if name != f.name || f.crashed {
		return false
	}
	f.hits++
	f.crashed = f.hits == f.nth
	return f.crashed
}

// crashAt makes n crash on the nth hit of the named failpoint.
func (n *testNode) crashAt(name string, nth int) *fakeFailpoints {
	fp := &fakeFailpoints{name: name, nth: nth}
	n.deps.Failpoints = fp
	return fp
}

// testNode is one Node wired to a fake transport and in-memory storages.
type testNode struct {
	*Node
	net   *fakeTransport
	store *storage.Mem
	hints *storage.Mem
	ring  *ring.Ring
}

func newTestNode(id core.NodeID, cfg core.Config) *testNode {
	tn := &testNode{
		net:   &fakeTransport{},
		store: storage.NewMem(),
		hints: storage.NewMem(),
		ring:  ring.New(cfg.Nodes, 8),
	}
	tn.Node = New(id, cfg, 1, Deps{
		Ring:       tn.ring,
		Transport:  tn.net,
		Storage:    tn.store,
		Failpoints: core.NoFailpoints{},
		Hints:      tn.hints,
	})
	return tn
}

// hintValues is storedValues for the hint n keeps for replica.
func hintValues(n *testNode, replica core.NodeID, key string) []string {
	obj, _ := n.hints.Get(hintKey(replica, key))
	out := []string{}
	for _, s := range obj.Siblings {
		out = append(out, string(s.Value))
	}
	slices.Sort(out)
	return out
}

// msgsOf returns the messages of type T among envs, with their envelopes.
func msgsOf[T any](envs []core.Envelope) (msgs []T, from []core.Envelope) {
	for _, env := range envs {
		if m, ok := env.Msg.(T); ok {
			msgs = append(msgs, m)
			from = append(from, env)
		}
	}
	return msgs, from
}

// wantNoReply fails if any ClientPutResp is among envs.
func wantNoReply(t *testing.T, when string, envs []core.Envelope) {
	t.Helper()
	if resps, _ := msgsOf[core.ClientPutResp](envs); len(resps) != 0 {
		t.Fatalf("%s: unexpected ClientPutResp %+v", when, resps)
	}
}
