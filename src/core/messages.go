package core

// Envelope is the only thing that travels on a Transport. Msg is one of the
// message structs below, passed by value.
type Envelope struct {
	From, To NodeID
	Msg      any
}

// ReqID matches a response to its request. It must stay unique across
// restarts of Origin: otherwise a delayed StoreResp from before a crash could
// be counted as an ack for an unrelated write after it. Epoch is the
// incarnation number of Origin (bumped on every restart), Seq a counter
// within that incarnation.
type ReqID struct {
	Origin NodeID
	Epoch  uint64
	Seq    uint64
}

// ---- client <-> coordinator ----
//
// Client requests travel on the Transport too, so the harness can lose the
// success response of a write that did reach W replicas.

// ClientPut asks the receiver to coordinate a write. A node that is not in
// the key's preference list forwards the message unchanged to one that is;
// the reply always goes to ReplyTo.
type ClientPut struct {
	ID      ReqID
	ReplyTo NodeID
	Key     string
	Value   []byte
	Ctx     VClock // from an earlier Get; nil for a blind write
}

// ClientPutResp is sent only once the outcome is known to the coordinator.
// Err == "" means at least W replicas persisted the write. Dot is the version
// the coordinator assigned; the history checker uses it to track the write.
type ClientPutResp struct {
	ID  ReqID
	Dot Dot
	Err string
}

type ClientGet struct {
	ID      ReqID
	ReplyTo NodeID
	Key     string
}

// ClientGetResp carries every sibling of the merged result of R replicas.
// Ctx is the merged Clock and is what the client passes to its next Put.
type ClientGetResp struct {
	ID       ReqID
	Siblings []Sibling
	Ctx      VClock
	Err      string
}

// ForwardAck tells a node that forwarded a ClientPut or ClientGet that the
// replica received it and is coordinating it. ID is the client's ReqID.
// Without it within a short timeout, the forwarder tries the key's next
// replica. So if the request or this ack is lost or late, two replicas may
// coordinate the same Put; it then shows up as concurrent siblings with
// equal values.
type ForwardAck struct {
	ID ReqID
}

// ---- coordinator <-> replica ----

// StoreReq carries the coordinator's complete Object for the key, not just
// the new value. The replica merges it into its own state with dvv.Sync,
// persists the result, and only then replies. Because Sync is commutative,
// associative and idempotent, duplicated and reordered StoreReqs are harmless.
// Read repair reuses this message.
type StoreReq struct {
	ID   ReqID
	Key  string
	Obj  Object
	Hint NodeID
}

type StoreResp struct {
	ID ReqID
}

type FetchReq struct {
	ID  ReqID
	Key string
}

// FetchResp returns the replica's Object, or the zero Object if it has none.
type FetchResp struct {
	ID  ReqID
	Obj Object
}

// Outcome is how an operation ended from the client's point of view.
type Outcome int

const (
	// OK: the coordinator reported success.
	OK Outcome = iota
	// Failed: the coordinator reported an error. For a Put this does NOT mean
	// the write was rolled back (property 2c); fewer than W replicas acked in
	// time, but any number may hold the value.
	Failed
	// Unknown: no response arrived before the client's timeout. The operation
	// may have fully succeeded.
	Unknown
)
