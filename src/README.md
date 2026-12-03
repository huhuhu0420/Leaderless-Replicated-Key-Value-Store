# Source layout

Go module `dynamo`, standard library only. Run everything from `src/`:

```
go build ./...
go test ./...
go run ./cmd/bench
```

| Package | Contents | Owner | Sprint |
|---|---|---|---|
| `core` | Shared contract: `NodeID`, `Config`, version types (`Dot`, `VClock`, `Sibling`, `Object`), messages, and the `Transport`, `Storage`, `Failpoints` interfaces. No logic. | both | 1 |
| `dvv` | Dotted-version-vector operations: `Put`, `Sync`, `Merge`, `Equal`. Pure functions. | Partner 1 | 1 |
| `ring` | Consistent hashing, `PreferenceList(key, n)`. | Partner 1 | 1 |
| `node` | `node.go` dispatch, `coordinator.go` quorum Put/Get, `replica.go` store/fetch. | Partner 1 | 1 (read repair: 2) |
| `storage` | `Mem` (Sprint 1), `Log` with crash recovery (Sprint 2). | Partner 1 | 1 / 2 |
| `client` | Callback-based `Put` / `Get` with `OK` / `Failed` / `Unknown` outcomes. | both | 1 |
| `simnet` | Seeded, single-threaded event-queue network: drop, delay, duplicate, reorder, partition; virtual time. | Partner 2 | 1 |
| `harness` | In-process `Cluster` with crash/restart and failpoints, `History` recorder, property checkers. Property tests go here. | Partner 2 | 1 (crash tests: 2) |
| `bench`, `cmd/bench` | Workload runner and CLI. | Partner 2 | 1 skeleton, 2 sweeps |
| `demo`, `cmd/demo` | Shopping-cart app on the store, and the demo: a scripted story plus a live web view (`go run ./cmd/demo -serve :8080`). See [`cmd/demo/README.md`](cmd/demo/README.md). | both | final |


## Dependencies

```
core  <-  dvv, ring, storage, simnet
core, dvv, ring  <-  node
core  <-  client
everything  <-  harness  <-  bench
```

`node` never imports `simnet` or `harness`; it sees the outside world only
through the three interfaces in `core/interfaces.go`.

## Rules the code relies on

1. **A node is a state machine.** No goroutines, no `time.Now()`, no blocking
   in handlers; all sends and timers go through `core.Transport`. This is what
   makes a run repeatable from a seed.
2. **No shared memory between nodes**, enforced twice. `dvv` functions return
   new `Object`s and never modify their inputs (tested). Independently,
   `simnet.Send` and every `Storage` deep-copy with `Object.Clone()`, so the
   simulation behaves like a real network that serializes messages.
3. **Persist before fan-out, persist before ack.** The coordinator's dot
   counter is the `Clock[self]` entry of its stored object, so it survives a
   restart only if the local write is durable before any replica sees it.
4. **`StoreReq` carries the whole `Object`**, and replicas merge with
   `dvv.Sync`, so duplicates and reordering need no special handling.
5. **`ReqID` includes the sender's epoch**, so replies addressed to an earlier
   incarnation of a node are never counted.
