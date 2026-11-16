package ring

import (
	"dynamo/core"
	"slices"
	"testing"
)

var testNodes = []core.NodeID{"n1", "n2", "n3", "n4", "n5"}

// Basic: a preference list has n distinct member nodes and is deterministic.
func TestPreferenceListBasic(t *testing.T) {
	r := New(testNodes, 8)

	for _, key := range []string{"apple", "banana", "cherry", ""} {
		got := r.PreferenceList(key, 3)
		if len(got) != 3 {
			t.Fatalf("key %q: got %d nodes %v, want 3", key, len(got), got)
		}
		seen := map[core.NodeID]bool{}
		for _, id := range got {
			if !slices.Contains(testNodes, id) {
				t.Errorf("key %q: %q is not a ring member", key, id)
			}
			if seen[id] {
				t.Errorf("key %q: duplicate node %q in %v", key, id, got)
			}
			seen[id] = true
		}

		// A ring built independently (different input order) must agree.
		reversed := slices.Clone(testNodes)
		slices.Reverse(reversed)
		if again := New(reversed, 8).PreferenceList(key, 3); !slices.Equal(got, again) {
			t.Errorf("key %q: not deterministic: %v vs %v", key, got, again)
		}
	}
}

// Abnormal: degenerate arguments must not panic and must return sane results.
func TestPreferenceListAbnormal(t *testing.T) {
	r := New(testNodes, 8)

	// n larger than the ring: every node exactly once, no more.
	got := r.PreferenceList("apple", len(testNodes)+3)
	if len(got) != len(testNodes) {
		t.Errorf("n > nodes: got %d nodes %v, want %d", len(got), got, len(testNodes))
	}
	sorted := slices.Clone(got)
	slices.Sort(sorted)
	if !slices.Equal(sorted, testNodes) {
		t.Errorf("n > nodes: got %v, want every node once", got)
	}

	// Non-positive n.
	if got := r.PreferenceList("apple", 0); len(got) != 0 {
		t.Errorf("n = 0: got %v, want empty", got)
	}
	if got := r.PreferenceList("apple", -1); len(got) != 0 {
		t.Errorf("n = -1: got %v, want empty", got)
	}

	// Empty ring.
	if got := New(nil, 8).PreferenceList("apple", 3); len(got) != 0 {
		t.Errorf("empty ring: got %v, want empty", got)
	}

	// vnodes < 1 is clamped to 1, so the ring is still usable.
	if got := New(testNodes, 0).PreferenceList("apple", 3); len(got) != 3 {
		t.Errorf("vnodes = 0: got %d nodes %v, want 3", len(got), got)
	}
}
