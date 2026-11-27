// Package demo is the shopping-cart application used in the presentation.
// It runs on the real node code over simnet, so every fault the harness can
// inject (partition, loss, crash) can be shown while people shop.
//
// A cart is an add-only set of item names. Concurrent updates come back from
// a Get as siblings, and the application resolves them by
// taking their union.
package demo

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

// Cart is a set of item names. The zero value is an empty cart. A Cart is
// never modified in place: Add returns a new one.
type Cart struct {
	items map[string]bool
}

// Key is the store key that holds user's cart.
func Key(user string) string { return "cart:" + user }

// Decode parses a value produced by Encode. An empty or nil b is an empty
// cart.
func Decode(b []byte) (Cart, error) {
	if len(b) == 0 {
		return Cart{}, nil
	}
	var items []string
	if err := json.Unmarshal(b, &items); err != nil {
		return Cart{}, fmt.Errorf("decode cart: %w", err)
	}
	set := make(map[string]bool, len(items))
	for _, item := range items {
		set[item] = true
	}
	return Cart{set}, nil
}

// Encode returns the value to store. Items are sorted first, so carts with
// the same items always encode to the same bytes. The format is a JSON
// array of strings, e.g. ["eggs","milk"]; an empty cart is [].
func (c Cart) Encode() []byte {
	b, err := json.Marshal(c.Items())
	if err != nil {
		panic(fmt.Sprintf("demo: encode cart: %v", err)) // a []string always marshals
	}
	return b
}

// Merge resolves the siblings of a Get (GetResult.Values) into one cart, the
// union of all of them. No siblings is an empty cart. The result does not
// depend on the order of siblings.
func Merge(siblings [][]byte) (Cart, error) {
	items := map[string]bool{}
	for i, b := range siblings {
		c, err := Decode(b)
		if err != nil {
			return Cart{}, fmt.Errorf("merge: sibling %d: %w", i, err)
		}
		maps.Copy(items, c.items) // union: set insertion is order-independent
	}
	return Cart{items}, nil
}

// Add returns a cart that also holds item. Adding an item already present
// returns an equal cart. c itself is not changed.
func (c Cart) Add(item string) Cart {
	out := make(map[string]bool, len(c.items))
	maps.Copy(out, c.items)
	out[item] = true
	return Cart{out}
}

// Items returns the items in sorted order, for display.
func (c Cart) Items() []string {
	out := []string{}
	for item := range c.items {
		out = append(out, item)
	}
	slices.Sort(out)
	return out
}
