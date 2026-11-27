package demo

import (
	"bytes"
	"slices"
	"testing"
)

func cartOf(items ...string) Cart {
	c := Cart{}
	for _, item := range items {
		c = c.Add(item)
	}
	return c
}

func TestKey(t *testing.T) {
	if got := Key("alice"); got != "cart:alice" {
		t.Errorf("Key(alice) = %q, want cart:alice", got)
	}
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	for _, items := range [][]string{nil, {"milk"}, {"milk", "eggs", "bread"}} {
		c, err := Decode(cartOf(items...).Encode())
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		want := slices.Sorted(slices.Values(items))
		if want == nil {
			want = []string{}
		}
		if got := c.Items(); !slices.Equal(got, want) {
			t.Errorf("round trip of %v = %v", items, got)
		}
	}
}

// The same items in any order encode to the same bytes.
func TestEncodeCanonical(t *testing.T) {
	a := cartOf("milk", "eggs", "bread").Encode()
	b := cartOf("bread", "milk", "eggs", "milk").Encode()
	if !bytes.Equal(a, b) {
		t.Errorf("encodings differ: %s vs %s", a, b)
	}
	if got := string(Cart{}.Encode()); got != "[]" {
		t.Errorf("empty cart encodes to %s, want []", got)
	}
}

func TestDecodeEmpty(t *testing.T) {
	for _, b := range [][]byte{nil, {}} {
		c, err := Decode(b)
		if err != nil || len(c.Items()) != 0 {
			t.Errorf("Decode(%q) = %v, %v; want an empty cart", b, c.Items(), err)
		}
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	for _, b := range []string{"milk", "{", `{"a":1}`, "[1,2]"} {
		if _, err := Decode([]byte(b)); err == nil {
			t.Errorf("Decode(%q) succeeded, want an error", b)
		}
	}
}

// Add never changes the cart it is called on, and adding twice is a no-op.
func TestAdd(t *testing.T) {
	c := cartOf("milk")
	d := c.Add("eggs")
	if got := c.Items(); !slices.Equal(got, []string{"milk"}) {
		t.Errorf("original changed to %v", got)
	}
	if got := d.Add("eggs").Items(); !slices.Equal(got, []string{"eggs", "milk"}) {
		t.Errorf("adding eggs twice = %v, want [eggs milk]", got)
	}
}

func TestMerge(t *testing.T) {
	a := cartOf("milk", "eggs").Encode()
	b := cartOf("milk", "bread").Encode()
	c := cartOf().Encode()

	cases := []struct {
		name     string
		siblings [][]byte
		want     []string
	}{
		{"no siblings", nil, []string{}},
		{"one", [][]byte{a}, []string{"eggs", "milk"}},
		{"union", [][]byte{a, b}, []string{"bread", "eggs", "milk"}},
		{"order does not matter", [][]byte{b, c, a}, []string{"bread", "eggs", "milk"}},
		{"equal siblings", [][]byte{a, a}, []string{"eggs", "milk"}},
	}
	for _, tc := range cases {
		got, err := Merge(tc.siblings)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !slices.Equal(got.Items(), tc.want) {
			t.Errorf("%s: Merge = %v, want %v", tc.name, got.Items(), tc.want)
		}
	}
}

func TestMergeRejectsBadSibling(t *testing.T) {
	if _, err := Merge([][]byte{cartOf("milk").Encode(), []byte("garbage")}); err == nil {
		t.Error("Merge with an undecodable sibling succeeded, want an error")
	}
}

// The merged cart shares no memory with the carts it came from.
func TestMergeDoesNotAlias(t *testing.T) {
	m, _ := Merge([][]byte{cartOf("milk").Encode()})
	m2 := m.Add("eggs")
	if got := m.Items(); !slices.Equal(got, []string{"milk"}) {
		t.Errorf("Add on the merge result changed it to %v", got)
	}
	_ = m2
}
