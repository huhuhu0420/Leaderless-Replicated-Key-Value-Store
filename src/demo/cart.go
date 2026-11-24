// Package demo is the shopping-cart application used in the presentation.
// It runs on the real node code over simnet, so every fault the harness can
// inject (partition, loss, crash) can be shown while people shop.
//
// A cart is an add-only set of item names. Concurrent updates come back from
// a Get as siblings, and the application resolves them by
// taking their union.
package demo

import "maps"

// Cart is a set of item names. The zero value is an empty cart. A Cart is
// never modified in place: Add returns a new one.
type Cart struct {
	items map[string]bool
}

// Key is the store key that holds user's cart.
func Key(user string) string { panic("TODO") }

// Decode parses a value produced by Encode. An empty or nil b is an empty
// cart.
func Decode(b []byte) (Cart, error) { panic("TODO") }

// Encode returns the value to store. Items are sorted first, so carts with
// the same items always encode to the same bytes.
func (c Cart) Encode() []byte { panic("TODO") }

// Merge resolves the siblings of a Get (GetResult.Values) into one cart, the
// union of all of them. No siblings is an empty cart. The result does not
// depend on the order of siblings. Any sibling that fails to decode is an
// error: every value in the store was written by Encode, so it means a bug.
func Merge(siblings [][]byte) (Cart, error) { panic("TODO") }

// Add returns a cart that also holds item. Adding an item already present
// returns an equal cart. c itself is not changed.
func (c Cart) Add(item string) Cart {
	out := make(map[string]bool, len(c.items))
	maps.Copy(out, c.items)
	return Cart{out}
}

// Items returns the items in sorted order, for display.
func (c Cart) Items() []string { panic("TODO") }
