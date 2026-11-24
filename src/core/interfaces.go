package core

import "time"

// Handler receives every Envelope addressed to a registered NodeID.
// The Transport never calls the same node's Handler or timer callbacks
// concurrently, so a node needs no internal locking, and "read local object,
// assign the next Dot, persist" inside one Handler call is atomic per key.
// Handlers must not block.
type Handler func(env Envelope)

// Transport is the node's only access to the network and to time.
// Implemented by simnet.Network.
type Transport interface {
	// Register installs the handler for id, replacing any previous one.
	Register(id NodeID, h Handler)

	// Send is asynchronous and unreliable: the envelope may be dropped,
	// delayed, duplicated, or delivered out of order. The receiver gets a
	// deep copy taken at the time of the call, as if the message had been
	// serialized: later changes by the sender are not visible to it, and a
	// duplicated message is two independent copies.
	Send(env Envelope)

	// After runs f on behalf of owner once d has elapsed. The timer is
	// discarded if owner crashes first. All timeouts go through here so that
	// tests control time.
	After(owner NodeID, d time.Duration, f func())

	// Now is the time since the Transport was created (virtual in simnet).
	Now() time.Duration
}

// Storage is one node's durable state. It outlives the Node object: a crash
// discards the Node and builds a new one on the same Storage.
type Storage interface {
	// Get returns a copy; the caller may not reach stored state through it.
	Get(key string) (Object, bool)

	// Put stores a copy of obj and must not return nil until it is durable.
	// A replica acks, and a coordinator fans out, only after Put returns.
	Put(key string, obj Object) error

	// Keys returns every stored key that starts with prefix. Hinted handoff
	// uses it after a restart to find the hints it still has to deliver.
	Keys(prefix string) []string

	// Delete removes key and must not return nil until the removal is
	// durable. Deleting a key that is not stored is a no-op. Only hinted
	// handoff deletes; client data is never deleted.
	Delete(key string) error
}

// Failpoints lets a test crash a node at an exact step. Node and storage
// code call Hit at each named point; if it returns true the node has just
// been crashed and the caller must return immediately without sending,
// persisting, or scheduling anything further.
type Failpoints interface {
	Hit(node NodeID, name string) bool
}

// Failpoint names. Provisional: add one wherever a test needs a crash.
const (
	// Coordinator persisted the new version locally, nothing sent yet.
	FPCoordAfterLocalPersist = "coord.after_local_persist"
	// Hit once per StoreResp counted. "Crash after k replicas stored the
	// write" is a crash on the k-th hit.
	FPCoordAfterAck = "coord.after_ack"
	// W acks counted, ClientPutResp not yet sent.
	FPCoordBeforeReply = "coord.before_reply"
	// Replica persisted a StoreReq, StoreResp not yet sent.
	FPReplicaBeforeAck = "replica.before_ack"
	// Sprint 2: record written to the log file, not yet fsynced.
	FPStorageBeforeFsync = "storage.before_fsync"
	// Sprint 2: only part of the record written (torn final record).
	FPStorageMidRecord = "storage.mid_record"
)

// NoFailpoints never crashes anything. For benchmarks and the demo.
type NoFailpoints struct{}

func (NoFailpoints) Hit(NodeID, string) bool { return false }
