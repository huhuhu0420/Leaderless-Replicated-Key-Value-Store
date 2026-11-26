package demo

import (
	"errors"
	"slices"
	"testing"
	"time"

	"dynamo/core"
	"dynamo/harness"
	"dynamo/simnet"
)

// cluster3 is three nodes with N = 3, so every node is a replica of every
// cart, and R = W = 2.
func cluster3(t *testing.T) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: 50 * time.Millisecond,
	}, 1)
	c.Net.SetFaults(simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond})
	return c
}

func shopper(c *harness.Cluster, user string, device core.NodeID) *Shopper {
	return NewShopper(user, c.NewClient(device), c.Net)
}

func mustRead(t *testing.T, s *Shopper, node core.NodeID) Draft {
	t.Helper()
	d, err := s.Read(node)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return d
}

func wantCart(t *testing.T, d Draft, siblings int, items ...string) {
	t.Helper()
	if d.Siblings != siblings || !slices.Equal(d.Cart.Items(), items) {
		t.Errorf("read %v with %d siblings, want %v with %d", d.Cart.Items(), d.Siblings, items, siblings)
	}
}

// A cart nobody has written reads as empty, with no siblings.
func TestShopperReadEmpty(t *testing.T) {
	c := cluster3(t)
	wantCart(t, mustRead(t, shopper(c, "alice", "alice-phone"), "n1"), 0)
}

// Adds accumulate, and with nothing concurrent there is one version.
func TestShopperAddThenRead(t *testing.T) {
	c := cluster3(t)
	alice := shopper(c, "alice", "alice-phone")
	for _, item := range []string{"milk", "eggs"} {
		if err := alice.Add("n1", item); err != nil {
			t.Fatalf("Add(%s): %v", item, err)
		}
	}
	wantCart(t, mustRead(t, alice, "n1"), 1, "eggs", "milk")
}

// Write keeps what the draft already held and adds the new items to it.
func TestShopperWriteKeepsCart(t *testing.T) {
	c := cluster3(t)
	alice := shopper(c, "alice", "alice-phone")
	if err := alice.Add("n1", "milk"); err != nil {
		t.Fatalf("Add: %v", err)
	}
	d := mustRead(t, alice, "n1")
	if err := alice.Write("n1", d, "eggs", "bread"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	wantCart(t, mustRead(t, alice, "n1"), 1, "bread", "eggs", "milk")
}

// Two devices read before either writes: both writes go through the same
// coordinator, but neither context covers the other's write, so both are
// kept as siblings. Writing the merged draft back resolves the conflict.
func TestShopperInterleavedWritesConflict(t *testing.T) {
	c := cluster3(t)
	laptop := shopper(c, "alice", "alice-laptop")
	phone := shopper(c, "alice", "alice-phone")

	l := mustRead(t, laptop, "n1")
	p := mustRead(t, phone, "n1")
	if err := laptop.Write("n1", l, "jacket"); err != nil {
		t.Fatalf("laptop Write: %v", err)
	}
	if err := phone.Write("n1", p, "hat"); err != nil {
		t.Fatalf("phone Write: %v", err)
	}

	d := mustRead(t, phone, "n1")
	wantCart(t, d, 2, "hat", "jacket")

	if err := phone.Write("n1", d); err != nil {
		t.Fatalf("resolving Write: %v", err)
	}
	wantCart(t, mustRead(t, laptop, "n1"), 1, "hat", "jacket")
}

// With two of three replicas down, W = 2 cannot be reached: the coordinator
// answers with an error, and Write reports ErrFailed rather than success.
func TestShopperWriteFailsWithoutQuorum(t *testing.T) {
	c := cluster3(t)
	alice := shopper(c, "alice", "alice-phone")
	d := mustRead(t, alice, "n1")

	c.Crash("n2")
	c.Crash("n3")
	if err := alice.Write("n1", d, "milk"); !errors.Is(err, ErrFailed) {
		t.Errorf("Write with 1 of 3 replicas up = %v, want ErrFailed", err)
	}
}

// Add says which step failed: here the read, since R = 2 cannot be reached
// either, and so nothing was written.
func TestShopperAddReportsFailedStep(t *testing.T) {
	c := cluster3(t)
	alice := shopper(c, "alice", "alice-phone")
	c.Crash("n2")
	c.Crash("n3")

	err := alice.Add("n1", "milk")
	if !errors.Is(err, ErrFailed) {
		t.Fatalf("Add = %v, want ErrFailed", err)
	}
	if got := err.Error(); len(got) < len("add: read:") || got[:len("add: read:")] != "add: read:" {
		t.Errorf("Add error %q does not say the read failed (want prefix \"add: read:\")", got)
	}
}
