package demo

import (
	"errors"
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
}

// Draft is a cart that has been read but not yet written back: the merged
// siblings plus the context of the Get that returned them. Writing a Draft
// supersedes exactly the versions that Get saw, and nothing written after it.
type Draft struct {
	Cart     Cart
	Siblings int // versions the Get returned; more than 1 means a conflict
	ctx      core.VClock
}

// NewShopper returns a shopper for user. c must be attached to the network
// that net runs (harness.Cluster.NewClient and Cluster.Net). Several
// shoppers may share a user, like one person on a laptop and a phone.
func NewShopper(user string, c *client.Client, net Runner) *Shopper {
	panic("TODO")
}

// Read gets the cart through via and merges its siblings. It writes nothing,
// so a conflict it sees is still in the store afterwards.
//
// Read and Write are separate so that the demo can interleave two shoppers:
//
//	l, _ := laptop.Read("n1")
//	p, _ := phone.Read("n1")         // neither has seen the other's write
//	laptop.Write("n1", l, "jacket")
//	phone.Write("n1", p, "hat")      // concurrent with jacket: two siblings
func (s *Shopper) Read(via core.NodeID) (Draft, error) {
	panic("TODO")
}

// Write puts d's cart plus items through via, with d's context. With no
// items it just writes the merge back, which resolves the conflict d saw.
//
// It returns an error wrapping ErrFailed or ErrUnknown if the Put did not
// succeed.
func (s *Shopper) Write(via core.NodeID, d Draft, items ...string) error {
	panic("TODO")
}

// Add is Read followed at once by Write: the usual "add to cart" button.
// Because nothing can happen in between, it never creates a conflict on its
// own; only a partition or an interleaved Read/Write can.
func (s *Shopper) Add(via core.NodeID, item string) error {
	panic("TODO")
}

// get and put run the network until the client's callback fires and return
// its result. The client always calls back, at the latest after its own
// timeout, so they terminate.
func (s *Shopper) get(via core.NodeID) (client.GetResult, error) {
	panic("TODO")
}

func (s *Shopper) put(via core.NodeID, value []byte, ctx core.VClock) error {
	panic("TODO")
}
