// Package core is the shared contract between the two halves of the project:
// the node (ring, dvv, coordinator, replica, storage) and the test side
// (simnet, harness, bench). It holds only types and interfaces, and imports
// nothing else from this module. Change it only by agreement of both partners.
package core

import (
	"fmt"
	"time"
)

// NodeID names a server or a client endpoint on the Transport.
type NodeID string

// Config is the static cluster configuration, identical on every node.
type Config struct {
	Nodes   []NodeID      // static membership
	N, R, W int           // replicas per key, read quorum, write quorum
	Timeout time.Duration // coordinator gives up on an operation after this long
	Sloppy  bool          // enable sloppy quorum

	// NoReadRepair turns read repair off. Only benchmarks and tests set it,
	// to measure what read repair costs and what it fixes.
	NoReadRepair bool
}

// Strict reports whether R + W > N, i.e. whether property 1
// (read-your-latest-write) is expected to hold.
func (c Config) Strict() bool { return c.R+c.W > c.N }

func (c Config) Validate() error {
	switch {
	case c.N < 1 || c.N > len(c.Nodes):
		return fmt.Errorf("N=%d must be in [1, %d]", c.N, len(c.Nodes))
	case c.R < 1 || c.R > c.N:
		return fmt.Errorf("R=%d must be in [1, N=%d]", c.R, c.N)
	case c.W < 1 || c.W > c.N:
		return fmt.Errorf("W=%d must be in [1, N=%d]", c.W, c.N)
	case c.Timeout <= 0:
		return fmt.Errorf("Timeout must be positive")
	}
	return nil
}
