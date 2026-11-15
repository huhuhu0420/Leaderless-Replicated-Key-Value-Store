package dvv

import (
	"dynamo/core"
	"slices"
	"testing"
)

// values returns the sibling values of o as sorted strings.
func values(o core.Object) []string {
	out := []string{}
	for _, s := range o.Siblings {
		out = append(out, string(s.Value))
	}
	slices.Sort(out)
	return out
}

func wantValues(t *testing.T, what string, o core.Object, want ...string) {
	t.Helper()
	if got := values(o); !slices.Equal(got, want) {
		t.Errorf("%s: siblings = %v, want %v", what, got, want)
	}
}

// Basic: a write that has seen the previous one replaces it, and Sync brings
// a stale replica up to date.
func TestPutAndSyncBasic(t *testing.T) {
	// First write on an empty object.
	o1, d1 := Put(core.Object{}, "a", nil, []byte("v1"))
	if want := (core.Dot{Node: "a", Counter: 1}); d1 != want {
		t.Errorf("first dot = %v, want %v", d1, want)
	}
	wantValues(t, "first put", o1, "v1")

	// Second write carries the context of the first, so it overwrites it.
	o2, d2 := Put(o1, "a", o1.Clock, []byte("v2"))
	if want := (core.Dot{Node: "a", Counter: 2}); d2 != want {
		t.Errorf("second dot = %v, want %v", d2, want)
	}
	wantValues(t, "overwrite", o2, "v2")
	if !o2.Clock.Covers(d1) || !o2.Clock.Covers(d2) {
		t.Errorf("clock %v does not cover both dots", o2.Clock)
	}

	// A replica still holding o1 catches up to o2; v1 does not come back.
	synced := Sync(o1, o2)
	wantValues(t, "sync stale with new", synced, "v2")
	if !Equal(synced, o2) {
		t.Errorf("Sync(o1, o2) = %v, want %v", synced, o2)
	}
}

// base is an object holding a single write "v1" with dot (a,1).
func base() core.Object {
	o, _ := Put(core.Object{}, "a", nil, []byte("v1"))
	return o
}

// Two coordinators write concurrently with the same context: after Sync both
// values survive as siblings, and a write that has seen both resolves them.
func TestConcurrentWritesBecomeSiblings(t *testing.T) {
	b := base()
	oa, _ := Put(b, "a", b.Clock, []byte("fromA"))
	ob, _ := Put(b, "b", b.Clock, []byte("fromB"))
	merged := Sync(oa, ob)
	wantValues(t, "concurrent writes", merged, "fromA", "fromB")

	resolved, _ := Put(merged, "a", merged.Clock, []byte("resolved"))
	wantValues(t, "resolve", resolved, "resolved")
}

func TestSyncCommutativeIdempotent(t *testing.T) {
	b := base()
	oa, _ := Put(b, "a", b.Clock, []byte("fromA"))
	ob, _ := Put(b, "b", b.Clock, []byte("fromB"))
	merged := Sync(oa, ob)

	if got := Sync(ob, oa); !Equal(merged, got) {
		t.Errorf("Sync not commutative: %v vs %v", merged, got)
	}
	if got := Sync(merged, merged); !Equal(merged, got) {
		t.Errorf("Sync not idempotent: %v", got)
	}
	if got := Sync(merged, oa); !Equal(merged, got) {
		t.Errorf("re-syncing an old state changed the result: %v", got)
	}
}

// A blind write (nil context) has seen nothing, so it keeps the existing
// value as a sibling and still gets a fresh dot.
func TestBlindWriteKeepsSibling(t *testing.T) {
	blind, d := Put(base(), "a", nil, []byte("blind"))
	wantValues(t, "blind write", blind, "blind", "v1")
	if want := (core.Dot{Node: "a", Counter: 2}); d != want {
		t.Errorf("blind dot = %v, want %v", d, want)
	}
}

func TestSyncWithEmpty(t *testing.T) {
	b := base()
	if got := Sync(b, core.Object{}); !Equal(b, got) {
		t.Errorf("Sync(b, empty) = %v, want %v", got, b)
	}
	if got := Sync(core.Object{}, b); !Equal(b, got) {
		t.Errorf("Sync(empty, b) = %v, want %v", got, b)
	}
}

// Put and Sync must build new objects and leave their inputs untouched.
func TestInputsNotModified(t *testing.T) {
	b := base()
	other, _ := Put(b, "b", b.Clock, []byte("fromB"))
	Put(b, "a", b.Clock, []byte("v2"))
	Put(b, "a", nil, []byte("blind"))
	Sync(b, other)
	Sync(other, b)

	wantValues(t, "base after all operations", b, "v1")
	if len(b.Clock) != 1 || b.Clock["a"] != 1 {
		t.Errorf("base clock was modified: %v", b.Clock)
	}
}
