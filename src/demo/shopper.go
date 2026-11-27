package demo

import (
	"errors"
	"fmt"
	"time"

	"dynamo/client"
	"dynamo/core"
)

// Errors returned by Shopper, wrapped with the coordinator's message. They
// keep the two ways an operation can fail apart, since the demo shows both.
var (
	// ErrFailed: the coordinator answered with an error (for example fewer
	// than W acks under a partition). A failed Add may still have been
	// stored on some replicas (property 2c).
	ErrFailed = errors.New("demo: operation failed")
	// ErrUnknown: no answer arrived before the client's timeout. The
	// operation may have fully succeeded.
	ErrUnknown = errors.New("demo: outcome unknown")
)

// Runner advances the simulated network. *simnet.Network implements it.
// Shopper needs it because the client is callback-based: nothing happens
// until the network runs.
type Runner interface {
	RunFor(d time.Duration)
}

// Shopper is one user editing their own cart through the client library. It
// turns the client's callbacks into blocking calls, so the demo script can
// read top to bottom. Only one call runs at a time.
type Shopper struct {
	user   string
	client *client.Client
	net    Runner

	lastDot core.Dot // version assigned to the last successful write
}

// Draft is a cart that has been read but not yet written back: the merged
// siblings plus the context of the Get that returned them. Writing a Draft
// supersedes exactly the versions that Get saw, and nothing written after it.
type Draft struct {
	Cart     Cart
	Siblings int        // versions the Get returned; more than 1 means a conflict
	Dots     []core.Dot // the dot of each of those versions
	ctx      core.VClock
}

// NewShopper returns a shopper for user. c must be attached to the network
// that net runs (harness.Cluster.NewClient and Cluster.Net). Several
// shoppers may share a user, like one person on a laptop and a phone.
func NewShopper(user string, c *client.Client, net Runner) *Shopper {
	shopper := Shopper{
		user:   user,
		client: c,
		net:    net,
	}
	return &shopper
}

// Read gets the cart through node and merges its siblings. It writes nothing,
// so a conflict it sees is still in the store afterwards.
//
// Read and Write are separate so that the demo can interleave two shoppers:
//
//	l, _ := laptop.Read("n1")
//	p, _ := phone.Read("n1")         // neither has seen the other's write
//	laptop.Write("n1", l, "jacket")
//	phone.Write("n1", p, "hat")      // concurrent with jacket: two siblings
func (s *Shopper) Read(node core.NodeID) (Draft, error) {
	res, err := s.get(node)
	if err != nil {
		return Draft{}, fmt.Errorf("read: %w", err)
	}
	// union the concurrent results
	cart, err := Merge(res.Values())
	if err != nil {
		return Draft{}, fmt.Errorf("read: %w", err)
	}
	d := Draft{
		Cart:     cart,
		Siblings: len(res.Siblings),
		ctx:      res.Ctx,
	}
	for _, sib := range res.Siblings {
		d.Dots = append(d.Dots, sib.Dot)
	}
	return d, nil
}

// Write puts d's cart plus items through node, with d's context. With no
// items it just writes the merge back, which resolves the conflict d saw.
//
// It returns an error wrapping ErrFailed or ErrUnknown if the Put did not
// succeed.
func (s *Shopper) Write(node core.NodeID, d Draft, items ...string) error {
	cart := d.Cart
	for _, item := range items {
		cart = cart.Add(item)
	}
	if err := s.put(node, cart.Encode(), d.ctx); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

// Set writes a cart holding exactly items through node, with d's context:
// what a "remove" button would have to do, since Cart itself is add-only.
// It exists to show why: if another device wrote concurrently from an older
// read that still had the item, the two versions become siblings, and their
// union brings the removed item back.
func (s *Shopper) Set(node core.NodeID, d Draft, items ...string) error {
	var cart Cart
	for _, item := range items {
		cart = cart.Add(item)
	}
	if err := s.put(node, cart.Encode(), d.ctx); err != nil {
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

// LastDot is the version the coordinator assigned to this shopper's last
// successful write. Its Node is the replica that coordinated it.
func (s *Shopper) LastDot() core.Dot { return s.lastDot }

// Add is Read followed at once by Write: the usual "add to cart" button.
// Because nothing can happen in between, it never creates a conflict on its
// own; only a partition or an interleaved Read/Write can.
func (s *Shopper) Add(node core.NodeID, item string) error {
	d, err := s.Read(node)
	if err != nil {
		return fmt.Errorf("add: %w", err)
	}
	err = s.Write(node, d, item)
	if err != nil {
		return fmt.Errorf("add: %w", err)
	}
	return nil
}

// step is how far get and put advance virtual time between checks of the
// callback.
const (
	step    = time.Millisecond
	maxWait = time.Hour
)

// get and put run the network until the client's callback fires and return
// its result. The client always calls back, at the latest after its own
// timeout, so they terminate.
func (s *Shopper) get(node core.NodeID) (client.GetResult, error) {
	var res client.GetResult
	done := false
	s.client.Get(node, Key(s.user), func(r client.GetResult) {
		res, done = r, true // runs inside RunFor below, never concurrently
	})
	for waited := time.Duration(0); !done; waited += step {
		if waited >= maxWait {
			return client.GetResult{}, fmt.Errorf("%w: no callback after %v", ErrUnknown, maxWait)
		}
		s.net.RunFor(step)
	}
	return res, outcomeErr(res.Outcome, res.Err)
}

func (s *Shopper) put(node core.NodeID, value []byte, ctx core.VClock) error {
	var res client.PutResult
	done := false
	s.client.Put(node, Key(s.user), value, ctx, func(r client.PutResult) {
		res, done = r, true
	})
	for waited := time.Duration(0); !done; waited += step {
		if waited >= maxWait {
			return fmt.Errorf("%w: no callback after %v", ErrUnknown, maxWait)
		}
		s.net.RunFor(step)
	}
	if res.Outcome == core.OK {
		s.lastDot = res.Dot
	}
	return outcomeErr(res.Outcome, res.Err)
}

// outcomeErr maps a client outcome to this package's errors.
func outcomeErr(o core.Outcome, msg string) error {
	switch o {
	case core.OK:
		return nil
	case core.Failed:
		return fmt.Errorf("%w: %s", ErrFailed, msg)
	default:
		return fmt.Errorf("%w: %s", ErrUnknown, msg)
	}
}
