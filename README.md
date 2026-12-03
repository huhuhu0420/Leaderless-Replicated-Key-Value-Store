# Leaderless Replicated Key-Value Store (Dynamo-style)

A key-value store with no leader, in the style of Amazon's Dynamo. Any node
can coordinate a request. Each key lives on N nodes. A write succeeds once W
of them have stored it, and a read waits for R of them. Concurrent writes are
kept side by side as *siblings*, not overwritten. Replicas converge through
repair, not through consensus.

All nodes run in one Go process on a simulated network. Every run is
repeatable from a seed, so a test can crash a node at an exact step and get
the same result every time.

## Key ideas

- **Consistent hashing.** A ring maps each key to a *preference list* of N
  nodes (`ring`). A node that is not on the list forwards the request to one
  that is. If that replica does not answer with a `ForwardAck` in time, it
  tries the next one.
- **Tunable quorums.** N, R and W are set per cluster. With R + W > N a read
  sees the latest successful write. With R + W ≤ N reads are faster and may be
  stale.
- **Dotted version vectors (DVV).** The coordinator gives each write a unique
  *dot* `(node, counter)`. The client passes back the context from its last
  read, so the store knows which values the write replaces. Values the
  context does not cover stay as siblings (`dvv`).
- **Merge, not overwrite.** A replica merges an incoming object with
  `dvv.Sync`. Sync is commutative, associative and idempotent, so duplicated
  or reordered messages need no special handling.
- **Durability.** Each node writes to an append-only log with a CRC per
  record. It fsyncs before it acks or fans out. On restart it replays the log
  and drops a torn last record (`storage`).
- **Crash safety of versions.** The dot counter is stored inside the key's
  own object, so a restarted coordinator never reuses a dot. Every request ID
  carries the node's *epoch*, which goes up on each restart, so a late reply
  to an old incarnation is never counted.
- **Repair.**
  - *Read repair:* after a read, the coordinator sends the merged object to
    replicas that were behind.
  - *Sloppy quorum and hinted handoff:* if replicas are down, the write goes
    to stand-in nodes. They keep it as a *hint* and hand it back when the
    replica returns.
- **Deterministic simulation.** A node is a single-threaded state machine. It
  starts no goroutines and reads no clock. All messages and timers go through
  `simnet`, which can drop, delay, duplicate and reorder messages, and
  partition the network, all from one seed.

**Failure model.** Tolerated: message loss, delay, duplication and
reordering; partitions that later heal; crash-recovery of nodes (memory is
lost, the disk is kept). Not tolerated: Byzantine nodes, disk corruption, and
losing all N replicas of a key. Membership is static.


## Architecture

```mermaid
flowchart LR
  subgraph CALLERS["Callers"]
    APP["Tests · benchmark · cart demo"]
    CLI["client library<br/>Put(key, value, ctx) · Get(key)<br/>result: OK · Failed · Unknown"]
    APP --> CLI
  end

  NET{{"simnet — the Transport<br/>seeded RNG, virtual time<br/>drop · delay · duplicate · reorder · partition"}}

  subgraph NODE["Node — same code on every server, one message at a time"]
    H["Handle: dispatch"]
    FWD["Forwarder<br/>not a replica: forward,<br/>try next replica if no ForwardAck"]
    CO["Coordinator<br/>new dot · persist · fan out<br/>wait for W or R · read repair<br/>sloppy quorum"]
    RE["Replica<br/>StoreReq: merge, persist, ack<br/>FetchReq: return object"]
    HO["Hinted handoff<br/>resend hints until acked"]
    RING["ring<br/>key → preference list"]
    DVV["dvv<br/>Put · Sync · Merge"]
    ST[("Storage<br/>append-only log + replay")]
    HI[("Hints")]
    ME[("Meta<br/>epoch")]
    H --> FWD & CO & RE
    FWD --> RING
    CO --> RING
    CO --> DVV
    RE --> DVV
    CO --> ST
    RE --> ST
    RE --> HI
    HO --> HI
  end

  OTHER["Other nodes<br/>(same structure)"]
  CLI <--> NET
  NET <--> H
  NET <--> OTHER

  subgraph HARNESS["Test harness — all nodes in one process"]
    CL["Cluster<br/>crash: drop the Node, keep its disk<br/>restart: rebuild from the log"]
    FP["Failpoints<br/>crash at an exact step"]
    HIS["History + property checkers"]
  end
  HARNESS -. "faults" .-> NET
  CL -.-> NODE
  FP -.-> NODE
```


### Request flow

For this example, `n5` is not a replica of the key, so it forwards to `n1`, the first node
of the preference list `[n1, n2, n3]`.

```
            hop 0: forwarder     hop 1: coordinator      hop 2: replicas
Put:
client ──ClientPut──► n5 ──ClientPut──► n1 ──StoreReq──► n2, n3
                      n5 ◄─ForwardAck── n1 ◄─StoreResp── n2, n3
client ◄───────────ClientPutResp─────── n1

Get:
client ──ClientGet──► n5 ──ClientGet──► n1 ──FetchReq──► n2, n3
                      n5 ◄─ForwardAck── n1 ◄─FetchResp── n2, n3
client ◄───────────ClientGetResp─────── n1
```

- **Put:** `n1` makes a new dot, stores the object on its own disk, then
  sends the whole object to the others. It replies OK after W acks (its own
  write counts as one).
- **Get:** `n1` replies after R answers. It keeps collecting until all N
  answer or time runs out, then sends the merged object to any replica that
  was behind (read repair, reusing `StoreReq`).
- The reply always goes straight to the client, not back through `n5`.

### Versioned data

What one node stores for one key:

```
Storage (one per node)
 └─ key "cart:alice" → Object                 ← all state of this key on this replica
                        ├─ Siblings: []Sibling          ← values still live (usually 1, more on conflict)
                        │    └─ Sibling
                        │         ├─ Dot{Node, Counter} ← which write made this value
                        │         └─ Value []byte       ← the data itself
                        └─ Clock: VClock = map[NodeID]uint64   ← every write this key has seen
```


## Running

### Requirements

- **Go 1.27.3 or later** 

### Commands

Run everything from `src/`:

```
cd src
go build ./...
```

**Tests**:

```
go test ./...              # all tests
go test -race ./...        # what CI runs, with go vet ./...
go test ./harness -run Fault -v    # only the failure-injection tests
```

**Benchmark** (virtual time, so latency counts network delay only):

```
go run ./cmd/bench                       # one setting: 5 nodes, N=3, R=2, W=2
go run ./cmd/bench -r 1 -w 1 -drop 0.1   # change quorums and message loss
go run ./cmd/bench -sweep                # all tables, one parameter per table
go run ./cmd/bench -h                    # every flag
```

**Demo:** a shopping cart on a 5-node cluster, with crashes and partitions you
can trigger live.

```
go run ./cmd/demo -serve :8080   # web view, open http://127.0.0.1:8080/
go run ./cmd/demo -step          # terminal: scripted story, Enter between scenes
go run ./cmd/demo -i             # terminal: type commands (help lists them)
```

Demo commands, scenes and failpoints: [`src/cmd/demo/README.md`](src/cmd/demo/README.md).

## Repository layout

| Path | Contents |
|---|---|
| `src/core` | Shared types, messages and the `Transport` / `Storage` / `Failpoints` interfaces |
| `src/ring` | Consistent hashing, preference lists |
| `src/dvv` | Dotted-version-vector operations |
| `src/node` | Coordinator, replica, forwarding, hinted handoff, epochs |
| `src/storage` | In-memory store and the append-only log with crash recovery |
| `src/client` | Client library |
| `src/simnet` | Deterministic simulated network |
| `src/harness` | In-process cluster, crash/restart, failpoints, history, property checkers and tests |
| `src/bench`, `src/cmd/bench` | Benchmark runner and CLI |
| `src/demo`, `src/cmd/demo` | Shopping-cart app and the demo (terminal and web) |
| `docs/` | Proposal, sprint summaries, design notes |
