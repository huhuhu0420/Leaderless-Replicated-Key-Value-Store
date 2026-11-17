# P3 Sprint 1 Summary


| **Sprint** | 1 |
|---|---|
| **Partner 1** | Cheng-Hsuan Kuo, chenghsk |
| **Partner 2** | Bryan Lin, bryanlin |
| **Commit summarized** | dbbb166c278d9cc28b582aa58ee0c5cc1be941c8 |

## 1. Sprint goals and status


| **Goal** | **Status** |
|---|---|
| Finalize failure model and specification | Done |
| Simulated network layer with drop/delay/duplicate/reorder/partition controls | Done |
| Consistent-hashing partitioning and quorum Put/Merge on a static cluster | Done |
| Vector-clock versioning and Put/Merge with causal context | Done |
| Basic tests for properties 1 and 2 without failures and under message loss | Done |

Failure-injection tests for crash, partition, and heal are planned for Sprint2, so more complete tests of 2b and 2c remain.

## 2. Core component (Goal 1)




* Node
    * A node is a single-threaded state machine. It use a function `Handle` to process every message one at a time, so there is no concurrent read or write inside a node. 
    * The coordinator for a key must be one of its replicas, any other nodes receives the request will forward the message with the same request ID.
    * `Put`: the coordinator assigns a version, persist the object locally and sends the updated object to replicas. Each replicas merges it into its local and acks. The coordinator replies ok to client after receiving W ack, otherwise a timeout error. 
    * `Get`: the coordinator fetch from replicas and merge R results by dvv.
* Dotted version vector
    * Dotted version clock replaces vector clock mentioned in the proposol: Each write carries a dot and Put removes sibling whose dot is covered by the client's context. 
    * Replicas merge with `Sync`, which is commutative and idempotent, so duplicated and reordered messages need no special handling.
    * The dvv is unique accross concurrency: only the coordicanor can increment its own version, and it handles each update at a time.
    * Versions are unique after a restart: the counter is read from the stored object, and the coordinator persists before sending to any replica, so a restarted coordinator never reuses a dot.
* Client
    * Changed from the proposal: `Put` and `Get` end with one of three outcomes instead of (ok | error). OK and Failed are replies from the coordinator. Unknown means no reply arrived before the client's timeout.
    * Neither Failed nor Unknown means the write was lost. It may still be stored on some replicas (property 2c). Unknown only says that no reply arrived.
    * The API is callback-based. To keep tests deterministic, the whole cluster runs on a single thread in the simulator, so Put and Get cannot wait for the reply. They return at once, and the result is passed to a callback later.


**Goal Changes:** Move hinted handoff from stretch goal to Sprint 2

## 3. Correctness testing (Goal 2)


We test correctness on our own simulated network, simnet. It can delay, drop, duplicate and reorder messages. The delay range and the drop and duplicate rates are all configurable. It can also partition the network by putting nodes into separate groups. To crash a node, simnet removes it from the network and throws away every message and timer still on its way to it. The node keeps its storage, so it can be restarted later.

Everything runs on one thread with a virtual clock. All randomness comes from one seeded generator, so a given seed always produces exactly the same run. When a test fails, we can rerun that seed and see the same failure again.

The test harness starts a cluster of real nodes on simnet. Clients go through a recorder that wraps the client. It logs every operation into a history, with its start time, end time and result. Then checkers use the history to validate the properties. For property 1, every successful read must see every write that finished before the read began. For property 2(a), every successful write must be stored on at least W replicas.

We run a random workload over 30 seeds. Several clients compete for a few keys. We run it once with no faults, and once with 10% of messages dropped and 10% duplicated. Without faults, every operation must also succeed.

To make sure the checkers really catch violations of properties 1 and 2(a), we tested them on cases where we know a violation exists. We wrote small histories by hand that break each property. We broke parts of the code on purpose and made sure the tests caught it. We also ran one test with R = W = 1, where stale reads are expected.

Tests for crashes, partitions and the remaining properties come in Sprint 2.

## 4. Performance evaluation (Goal 2)


Our benchmark runs a fixed number of clients against a simulated cluster. Each client sends its next request as soon as the previous one finishes. We measure read and write latency (median and 99th percentile), throughput, success rate, and the number of messages sent. We can vary N, R and W, the number of clients, the drop rate and the network delay. The same settings always give the same numbers. Sweeping these parameters is planned for Sprint 2.

Time in the simulator is virtual, so latency reflects only network delays and round trips instead of CPU or disk cost. With the virtual time setting, the performance runs still show the trade-offs we expected. With 5 nodes and N = 3, R = W = 2 gives a median write latency of about 22 ms. R = W = 1 cuts it to about 13 ms, because the coordinator does not wait for other replicas. Dropping 10% of messages barely changes the latency of successful requests. But throughput falls from 360 to 29 requests per second, because each request that times out keeps its client waiting for a full second.

To run it: `cd src && go run ./cmd/bench -n 3 -r 2 -w 2 -clients 8 -drop 0.1`

## 5. Demonstration application (Goal 3)

Not started. The demo will be a shopping cart. Multiple clients add items to the same cart while the cluster is under failure, which includes message delay, loss, duplication, reorder and network partition. With the proper quorum setting, clients are allowed to add items even the network is partitioned. After the network healed, none of the updates will lost, and confilcting versions are merged by the application. A stricter setting will show the same operation become unavailible. 

## 6. Who did what


| **Partner** | **Main contributions this sprint** |
|---|---|
| 1 | consistent hashing, dotted version vector, in-memory storage, node(coordinator Put/Get, replica handlers, duplicate-request handling) |
| 2 | network simulation(simnet) with drop, delay and duplication, test harness(including recording operation history, cluster configuration for properties checkes), benchmark skeleton with simple cases |

## 7. Goals for the next sprint


| **Goal** | **Owner** |
|---|---|
| Crash-recovery with local durable storage | Cheng-Hsuan Kuo |
| Read repair | Cheng-Hsuan Kuo |
| Add falilpoints to nodes and storage | Cheng-Hsuan Kuo |
| Hinted handoff | Cheng-Hsuan Kuo |
| Failure injection test (Coordinate crash, replica crash, partition-and-heal, lost response) | Bryan |
| Benchmark for latency and throughput across different N,R,W | Bryan |
| Checkers for properties 3a and 4 | Bryan |
| Demo Started | Both |  

## 8. Risks and questions for course staff

Have no questions yet.