package simnet

// Tests are grouped by feature. Run one group at a time:
//
//	go test ./simnet -run TestTimer_   // event queue, virtual time, timers
//	go test ./simnet -run TestSend_    // Send / Register, deep copy
//	go test ./simnet -run TestFault_   // faults, partition, crash, determinism

import (
	"reflect"
	"testing"
	"time"

	"dynamo/core"
)

const ms = time.Millisecond

// ---- helpers ----

// msg builds a small message from -> to that carries an id we can check.
func msg(from, to core.NodeID, id uint64) core.Envelope {
	return core.Envelope{From: from, To: to, Msg: core.StoreResp{ID: core.ReqID{Origin: from, Seq: id}}}
}

// arrival is one delivery seen by a recording handler.
type arrival struct {
	At       time.Duration
	From, To core.NodeID
	ID       uint64
}

// record registers id with a handler that appends every StoreResp to log.
func record(n *Network, id core.NodeID, log *[]arrival) {
	n.Register(id, func(env core.Envelope) {
		r := env.Msg.(core.StoreResp)
		*log = append(*log, arrival{n.Now(), env.From, env.To, r.ID.Seq})
	})
}

func noop(core.Envelope) {}

// ======================================================================
// Timers: event queue and virtual time (New, Now, After, push, Step,
// RunFor, RunUntilIdle)
// ======================================================================

func TestTimer_NowStartsAtZero(t *testing.T) {
	n := New(1)
	if got := n.Now(); got != 0 {
		t.Fatalf("Now() = %v, want 0", got)
	}
}

func TestTimer_StepOnEmptyQueueReturnsFalse(t *testing.T) {
	n := New(1)
	if n.Step() {
		t.Fatal("Step() on an empty queue returned true")
	}
}

func TestTimer_AfterFiresAtScheduledTime(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	firedAt := time.Duration(-1)
	n.After("a", 5*ms, func() { firedAt = n.Now() })

	if firedAt != -1 {
		t.Fatal("After ran f immediately; it must wait for Step")
	}
	if !n.Step() {
		t.Fatal("Step() returned false with a timer queued")
	}
	if firedAt != 5*ms {
		t.Fatalf("timer saw Now() = %v, want 5ms", firedAt)
	}
	if n.Now() != 5*ms {
		t.Fatalf("Now() after Step = %v, want 5ms", n.Now())
	}
}

func TestTimer_EventsRunInTimeOrder(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	var order []int
	n.After("a", 30*ms, func() { order = append(order, 30) })
	n.After("a", 10*ms, func() { order = append(order, 10) })
	n.After("a", 20*ms, func() { order = append(order, 20) })
	n.RunUntilIdle()

	if want := []int{10, 20, 30}; !reflect.DeepEqual(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

// Same virtual time: first scheduled runs first (decision D2).
func TestTimer_SameTimeRunsInScheduleOrder(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	var order []int
	for i := 1; i <= 5; i++ {
		n.After("a", 5*ms, func() { order = append(order, i) })
	}
	n.RunUntilIdle()

	if want := []int{1, 2, 3, 4, 5}; !reflect.DeepEqual(order, want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
}

// A timer callback may schedule another timer; it is relative to the new Now.
func TestTimer_TimerCanScheduleTimer(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	var times []time.Duration
	n.After("a", 10*ms, func() {
		times = append(times, n.Now())
		n.After("a", 10*ms, func() { times = append(times, n.Now()) })
	})
	n.RunUntilIdle()

	if want := []time.Duration{10 * ms, 20 * ms}; !reflect.DeepEqual(times, want) {
		t.Fatalf("times = %v, want %v", times, want)
	}
}

func TestTimer_RunForStopsAtDeadlineAndAdvancesClock(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	var fired []int
	n.After("a", 10*ms, func() { fired = append(fired, 10) })
	n.After("a", 30*ms, func() { fired = append(fired, 30) })

	n.RunFor(20 * ms)
	if want := []int{10}; !reflect.DeepEqual(fired, want) {
		t.Fatalf("after RunFor(20ms) fired = %v, want %v", fired, want)
	}
	if n.Now() != 20*ms {
		t.Fatalf("Now() = %v, want 20ms (clock moves to the deadline even with no event there)", n.Now())
	}

	n.RunFor(20 * ms)
	if want := []int{10, 30}; !reflect.DeepEqual(fired, want) {
		t.Fatalf("after second RunFor fired = %v, want %v", fired, want)
	}
	if n.Now() != 40*ms {
		t.Fatalf("Now() = %v, want 40ms", n.Now())
	}
}

func TestTimer_RunForIncludesEventExactlyAtDeadline(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	fired := false
	n.After("a", 20*ms, func() { fired = true })
	n.RunFor(20 * ms)
	if !fired {
		t.Fatal("event at exactly now+d was not run")
	}
}

// ======================================================================
// Send: Register / Send with no faults, deep copy
// ======================================================================

func TestSend_SendDeliversWithoutFaults(t *testing.T) {
	n := New(1)
	var log []arrival
	n.Register("a", noop)
	record(n, "b", &log)

	n.Send(msg("a", "b", 7))
	if len(log) != 0 {
		t.Fatal("Send delivered synchronously; delivery must wait for Step")
	}
	n.RunUntilIdle()

	want := []arrival{{At: 0, From: "a", To: "b", ID: 7}}
	if !reflect.DeepEqual(log, want) {
		t.Fatalf("log = %v, want %v", log, want)
	}
	if s := n.Stats(); s.Sent != 1 || s.Delivered != 1 || s.Dropped != 0 {
		t.Fatalf("stats = %+v, want Sent=1 Delivered=1 Dropped=0", s)
	}
}

func TestSend_SendToUnregisteredNodeIsDropped(t *testing.T) {
	n := New(1)
	n.Send(msg("a", "nobody", 1))
	n.RunUntilIdle()
	if s := n.Stats(); s.Sent != 1 || s.Delivered != 0 || s.Dropped != 1 {
		t.Fatalf("stats = %+v, want Sent=1 Delivered=0 Dropped=1", s)
	}
}

func TestSend_DelayStaysInRangeAndReorders(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{MinDelay: 1 * ms, MaxDelay: 10 * ms})
	var log []arrival
	record(n, "b", &log)

	const count = 200
	for i := 0; i < count; i++ {
		n.Send(msg("a", "b", uint64(i)))
	}
	n.RunUntilIdle()

	if len(log) != count {
		t.Fatalf("delivered %d, want %d", len(log), count)
	}
	reordered := false
	for i, a := range log {
		if a.At < 1*ms || a.At > 10*ms {
			t.Fatalf("message %d arrived at %v, outside [1ms, 10ms]", a.ID, a.At)
		}
		if a.ID != uint64(i) {
			reordered = true
		}
	}
	if !reordered {
		t.Fatal("200 messages with random delay arrived in send order; delay is not random")
	}
}

func TestSend_SendDeepCopiesStoreReq(t *testing.T) {
	n := New(1)
	var got core.StoreReq
	n.Register("b", func(env core.Envelope) { got = env.Msg.(core.StoreReq) })

	obj := core.Object{
		Siblings: []core.Sibling{{Dot: core.Dot{Node: "a", Counter: 1}, Value: []byte("apple")}},
		Clock:    core.VClock{"a": 1},
	}
	n.Send(core.Envelope{From: "a", To: "b", Msg: core.StoreReq{Key: "k", Obj: obj}})

	// The sender changes its object after sending. The receiver must not see it.
	obj.Siblings[0].Value[0] = 'X'
	obj.Clock["a"] = 99
	n.RunUntilIdle()

	if v := string(got.Obj.Siblings[0].Value); v != "apple" {
		t.Fatalf("receiver saw Value %q, want %q (Object not cloned)", v, "apple")
	}
	if c := got.Obj.Clock["a"]; c != 1 {
		t.Fatalf("receiver saw Clock[a] = %d, want 1 (Clock not cloned)", c)
	}
}

func TestSend_SendDeepCopiesClientMessages(t *testing.T) {
	n := New(1)
	var gotPut core.ClientPut
	var gotResp core.ClientGetResp
	n.Register("b", func(env core.Envelope) {
		switch m := env.Msg.(type) {
		case core.ClientPut:
			gotPut = m
		case core.ClientGetResp:
			gotResp = m
		}
	})

	put := core.ClientPut{Key: "k", Value: []byte("apple"), Ctx: core.VClock{"a": 1}}
	resp := core.ClientGetResp{
		Siblings: []core.Sibling{{Dot: core.Dot{Node: "a", Counter: 1}, Value: []byte("pear")}},
		Ctx:      core.VClock{"a": 1},
	}
	n.Send(core.Envelope{From: "a", To: "b", Msg: put})
	n.Send(core.Envelope{From: "a", To: "b", Msg: resp})

	put.Value[0] = 'X'
	put.Ctx["a"] = 99
	resp.Siblings[0].Value[0] = 'X'
	resp.Ctx["a"] = 99
	n.RunUntilIdle()

	if string(gotPut.Value) != "apple" || gotPut.Ctx["a"] != 1 {
		t.Fatalf("ClientPut not deep-copied: Value=%q Ctx=%v", gotPut.Value, gotPut.Ctx)
	}
	if string(gotResp.Siblings[0].Value) != "pear" || gotResp.Ctx["a"] != 1 {
		t.Fatalf("ClientGetResp not deep-copied: Siblings=%v Ctx=%v", gotResp.Siblings, gotResp.Ctx)
	}
}

func TestSend_SendUnknownMessageTypePanics(t *testing.T) {
	n := New(1)
	n.Register("b", noop)
	defer func() {
		if recover() == nil {
			t.Fatal("Send with an unknown message type did not panic")
		}
	}()
	n.Send(core.Envelope{From: "a", To: "b", Msg: "not a core message"})
}

// ======================================================================
// Fault: faults, partition, crash (Unregister), stats, determinism
// ======================================================================

func TestFault_DropAll(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{DropRate: 1})
	var log []arrival
	record(n, "b", &log)
	for i := 0; i < 100; i++ {
		n.Send(msg("a", "b", uint64(i)))
	}
	n.RunUntilIdle()

	if len(log) != 0 {
		t.Fatalf("DropRate=1 but %d messages arrived", len(log))
	}
	if s := n.Stats(); s.Sent != 100 || s.Dropped != 100 || s.Delivered != 0 {
		t.Fatalf("stats = %+v, want Sent=100 Dropped=100 Delivered=0", s)
	}
}

func TestFault_DropHalfRoughly(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{DropRate: 0.5})
	var log []arrival
	record(n, "b", &log)
	for i := 0; i < 1000; i++ {
		n.Send(msg("a", "b", uint64(i)))
	}
	n.RunUntilIdle()

	if len(log) < 400 || len(log) > 600 {
		t.Fatalf("DropRate=0.5 delivered %d of 1000, want roughly 500", len(log))
	}
}

func TestFault_DuplicateAll(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{DupRate: 1})
	var log []arrival
	record(n, "b", &log)
	for i := 0; i < 10; i++ {
		n.Send(msg("a", "b", uint64(i)))
	}
	n.RunUntilIdle()

	seen := map[uint64]int{}
	for _, a := range log {
		seen[a.ID]++
	}
	for i := uint64(0); i < 10; i++ {
		if seen[i] != 2 {
			t.Fatalf("message %d delivered %d times, want 2", i, seen[i])
		}
	}
	if s := n.Stats(); s.Sent != 10 || s.Duplicated != 10 || s.Delivered != 20 {
		t.Fatalf("stats = %+v, want Sent=10 Duplicated=10 Delivered=20", s)
	}
}

// A duplicate is a second independent copy, not the same object twice.
func TestFault_DuplicatesAreIndependentCopies(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{DupRate: 1})
	var values []string
	n.Register("b", func(env core.Envelope) {
		m := env.Msg.(core.StoreReq)
		values = append(values, string(m.Obj.Siblings[0].Value))
		m.Obj.Siblings[0].Value[0] = 'X' // receiver scribbles on its copy
	})
	obj := core.Object{Siblings: []core.Sibling{{Dot: core.Dot{Node: "a", Counter: 1}, Value: []byte("apple")}}}
	n.Send(core.Envelope{From: "a", To: "b", Msg: core.StoreReq{Key: "k", Obj: obj}})
	n.RunUntilIdle()

	if want := []string{"apple", "apple"}; !reflect.DeepEqual(values, want) {
		t.Fatalf("values = %v, want %v (duplicate shares memory with the original)", values, want)
	}
}

func TestFault_PartitionBlocksAcrossGroups(t *testing.T) {
	n := New(1)
	var log []arrival
	for _, id := range []core.NodeID{"a", "b", "c", "x"} {
		record(n, id, &log)
	}
	n.Partition([]core.NodeID{"a"}, []core.NodeID{"b", "c"}) // x is a client, in no group

	n.Send(msg("a", "b", 1)) // across groups: lost
	n.Send(msg("b", "a", 2)) // across groups: lost
	n.Send(msg("b", "c", 3)) // same group: ok
	n.Send(msg("x", "a", 4)) // unlisted endpoint: ok
	n.Send(msg("a", "x", 5)) // unlisted endpoint: ok
	n.RunUntilIdle()

	got := map[uint64]bool{}
	for _, a := range log {
		got[a.ID] = true
	}
	if want := map[uint64]bool{3: true, 4: true, 5: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("delivered ids = %v, want %v", got, want)
	}

	n.Heal()
	log = nil
	n.Send(msg("a", "b", 6))
	n.RunUntilIdle()
	if len(log) != 1 || log[0].ID != 6 {
		t.Fatalf("after Heal log = %v, want message 6 delivered", log)
	}
}

// The partition check happens at delivery time, not at send time (D4).
func TestFault_PartitionCheckedAtDelivery(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{MinDelay: 10 * ms, MaxDelay: 10 * ms})
	var log []arrival
	record(n, "a", &log)
	record(n, "b", &log)

	// Sent while connected, partitioned before it arrives: lost.
	n.Send(msg("a", "b", 1))
	n.RunFor(5 * ms)
	n.Partition([]core.NodeID{"a"}, []core.NodeID{"b"})
	n.RunUntilIdle()
	if len(log) != 0 {
		t.Fatalf("message arrived across a partition made while it was in flight: %v", log)
	}

	// Sent while partitioned, healed before it arrives: delivered.
	n.Send(msg("a", "b", 2))
	n.RunFor(5 * ms)
	n.Heal()
	n.RunUntilIdle()
	if len(log) != 1 || log[0].ID != 2 {
		t.Fatalf("log = %v, want message 2 delivered after Heal", log)
	}
}

func TestFault_UnregisterDiscardsTimers(t *testing.T) {
	n := New(1)
	n.Register("a", noop)
	n.Register("b", noop)
	aFired, bFired := false, false
	n.After("a", 10*ms, func() { aFired = true })
	n.After("b", 10*ms, func() { bFired = true })

	n.Unregister("a") // a crashes
	n.Register("a", noop)
	n.RunUntilIdle()

	if aFired {
		t.Fatal("timer of a crashed node fired after it restarted")
	}
	if !bFired {
		t.Fatal("timer of another node was discarded too")
	}
}

// A message in flight to b when b crashes is lost, even if b restarts
// before the message would have arrived (D3).
func TestFault_UnregisterLosesInFlightMessages(t *testing.T) {
	n := New(1)
	n.SetFaults(Faults{MinDelay: 10 * ms, MaxDelay: 10 * ms})
	var log []arrival
	record(n, "b", &log)

	n.Send(msg("a", "b", 1))
	n.RunFor(5 * ms)
	n.Unregister("b")    // crash at t=5ms
	record(n, "b", &log) // restart at t=5ms, before the t=10ms arrival
	n.RunUntilIdle()
	if len(log) != 0 {
		t.Fatalf("restarted node received a message sent to its previous incarnation: %v", log)
	}
	if s := n.Stats(); s.Dropped != 1 {
		t.Fatalf("Dropped = %d, want 1", s.Dropped)
	}

	// Messages sent after the restart are delivered normally.
	n.Send(msg("a", "b", 2))
	n.RunUntilIdle()
	if len(log) != 1 || log[0].ID != 2 {
		t.Fatalf("log = %v, want message 2 delivered", log)
	}
}

func TestFault_MessagesToDownNodeAreLost(t *testing.T) {
	n := New(1)
	var log []arrival
	record(n, "b", &log)
	n.Unregister("b")

	n.Send(msg("a", "b", 1))
	n.RunUntilIdle()
	record(n, "b", &log)
	n.RunUntilIdle()

	if len(log) != 0 {
		t.Fatalf("message sent while b was down arrived: %v", log)
	}
}

// scenario runs a fixed workload with every fault turned on and returns
// exactly what was delivered and when.
func scenario(seed int64) []arrival {
	n := New(seed)
	n.SetFaults(Faults{DropRate: 0.2, DupRate: 0.2, MinDelay: 1 * ms, MaxDelay: 10 * ms})
	var log []arrival
	nodes := []core.NodeID{"a", "b", "c"}
	for _, id := range nodes {
		record(n, id, &log)
	}
	for i := 0; i < 300; i++ {
		n.Send(msg(nodes[i%3], nodes[(i+1)%3], uint64(i)))
	}
	n.RunUntilIdle()
	return log
}

func TestFault_SameSeedSameRun(t *testing.T) {
	first, second := scenario(42), scenario(42)
	if !reflect.DeepEqual(first, second) {
		t.Fatal("two runs with seed 42 differ; something is not deterministic")
	}
	if reflect.DeepEqual(first, scenario(43)) {
		t.Fatal("seeds 42 and 43 gave identical runs; the seed is not used")
	}
}
