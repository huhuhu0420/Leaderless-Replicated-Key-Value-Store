# P3 Sprint 2 Summary

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Cheng-Hsuan Kuo, chenghsk |
| **Partner 2** | Bryan Lin, bryanlin |
| **Commit summarized** | TODO |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

*For any goal not done, say briefly why and what you will do about it.*

| **Goal** | **Owner** |
|---|---|
| Crash-recovery with local durable storage | Done |
| Read repair | Done |
| Add falilpoints to nodes and storage | Done |
| Hinted handoff | Done |
| Failure injection test (Coordinate crash, replica crash, partition-and-heal, lost response) | Done |
| Benchmark for latency and throughput across different N,R,W | Done |
| Checkers for properties 3a and 4 | Done |
| Demo Started | Not started |  

Notes & status
- The failure tests found a liveness bug, which should be fixed before the final.
- The test harness should switch to the local durable storage just implemented.
- The demo was left for the final.

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

**Failpoint.** Node and storage code call named failpoints, such as `coord.after_local_persist` and `storage.mid_record`. A test can crash a node exactly at one of them, for example after the coordinator persisted the write locally but before any replica stored it. When a failpoint fires, the caller returns immediately without sending or persisting anything else.

**Storage.** 
* Format: Each node stores data in an append-only log. A record is [length][crc32][payload]. The logs is for recovery only, the node also stores data in memory for read.
* Durability: Only after the data is synced in the disk the node can ack or fan out the message. 
* Recovery: The node replays the logs from the start, truncating it at the first incompleted record. Our failure model has no disk corruption, so a bad record can only be the last one, torn by a crash during the write.
* Test run on `Memfile`, which keeps synced and unsynced data apart. A crash keeps a random prefix of the unsynced bytes, which simulates crash in the middle of a write.
* Set a tombstone tag when deleting a record. Only hinted data should be deleted.

**Read repair.** Coordinator answers to client after receiving R replies. It keeps collecting replies until all N replies arrives or timeout, then it merges all the results and sends to all replicas which holds the behind result. Because Sync is idemponent, so the reorder or duplicated messages are harmless.

**Sloppy quorum and hinted handoff.** 
* Using config to enable sloppy quorum. If enabled and coordinator haven't received N replies for timeout/2, the coordinator sends the write request to the next node on the ring for each unacked message. 
* Hinted data is stored in a additional storage seperated from clients data, so hint keys can never collides with client's key. The node resend the hint to its replica periodically. The hint data can only be deleted if it receives ack and the hint is the same since it was sent, thus a newer hinted write merged in meanwhile is not lost.
* Only writes are sloppy, Get still asks the key's N replicas.

**Remaining.** If a node is not a replica of the key, it forwards the request to the first replica of the key, even when that node is down, so the request is lost (breaks property 2b). The fix: forward, wait for a short ack, and try the next replica if none comes.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

Add two property checkers in this sprint:
1. CheckConverged(3a): After recovery and one read per key, all N replicas should hold the same object. 
2. CheckNoLostWrites(4):
    - checkNotLost: a value must not disappear unless a Put that saw it replaced it.
    - checkDominates: a Put must replace the old values it saw.

Each failure test: injects one fault, recovers (heal, restart, read each key for read repair), then runs all the checkers. A crash is simulated by dropping the node object (its memory) and keeps its storage (its disk). The whole cluster runs on one thread with a virtual clock and a seeded random generator. We inesrt failpoints in the program to crash at an exact moment.

| Test | Fault | What it shows |
|---|---|---|
| Replica crash | crash N−W replicas| 1, 2a, 4 hold; 3a after restart |
| Too many failures | crash 2 of a key's 3 replicas | no Put responds OK (2a) |
| Coordinator crash mid-write | after its local write / after one replica acked | a half write is allowed (2c); 1, 2a, 4, 3a hold |
| Restarted coordinator | crash and restart the coordinator between two writes | the two dots differ, both values kept |
| Lost response | crash just before a OK reply | client gets Unknown, yet a read returns the value; not treated as rolled back |
| Partition and heal | {n1,n2,n3} / {n4,n5}, R=W=1 | both sides write, siblings kept (4), 3a after heal |
| Sloppy quorum | 2 replicas down | every Put OK; after restart hints are handed back and replicas converge without reads |
| One node down | 1 node down | every op succeeds (2b); skipped until #23 is fixed |

Message loss, duplication and reordering are covered by the Sprint 1 property tests (10% drop, 10% duplicate, random delay).

To check that the tests can fail, we broke the node code on purpose: no read repair, no handoff, replying OK after the coordinator's own write only, and a dot counter that ignores storage. Each test also checks that its fault really happened, so it cannot pass without testing anything. For example, the partition test fails if no seed ever produced siblings. One gap: a replica that replaces its value instead of merging is not caught, because the next read merges the value back from another replica.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

We measure put and get latency (p50, p99), throughput, success rate, stale-read rate and messages sent, and vary R, W, clients, keys, drop rate, delay, crashed nodes and sloppy quorum, one parameter per table.

5 nodes, N=3, 8 closed-loop clients, 1000 ops each, delay 1–30 ms, seed 1.

| Setting | put / get p50 | ops/s | put / get ok | stale reads |
|---|---|---|---|---|
| R=W=1 | 37 / 36 ms | 213 | 100 / 100% | 0.1% |
| R=W=2 | 61 / 60 ms | 128 | 100 / 100% | 0 |
| R=W=3 | 75 / 74 ms | 106 | 100 / 100% | 0 |
| R=W=2, 10% loss | 63 / 63 ms | 26 | 74 / 75% | 0 |
| R=W=2, 2 nodes down | 62 / 62 ms | 22 | 61 / 61% | 0 |
| R=W=2, 2 down, sloppy | 68 / 63 ms | 23 | 79 / 61% | 0 |

- Put latency depends only on W and get latency only on R. Stale reads appear only when R+W ≤ N.
- Stale reads rise with delay, but less than we expected. Clients slow down with the network in a closed loop, so the gap between a write and the next read grows too. On the other hand, the number of keys matters more.
- With 2 nodes down, sloppy quorum raises put success from 61% to 79%, but those writes wait half the timeout first (put p99 344 ms vs 106 ms).

Latency is virtual time: it includes network delay only, not CPU or disk cost.

To run: `cd src && go run ./cmd/bench -sweep` (all tables) or `go run ./cmd/bench -r 1 -w 1 -drop 0.1` (one setting).

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

Not started.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| 1 | log storage with crash recovery, failpoints in node and storage, read repair, sloppy quorum and hinted handoff |
| 2 | checkers for properties 3a and 4, failure-injection tests, benchmark sweep|

## 7. Goals for the final

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Fix forwarding to a crashed node (#23) and re-enable its test | Cheng-Hsuan Kuo |
| Merkle Tree (stretch goal) | Cheng-Hsuan Kuo |
| Run the harness on log storage and test crashes inside a log append | Bryan Lin |
| Benchmarks: convergence time after heal / restart, read-repair overhead | Bryan Lin |
| Measure the cost of persisting | Bryan Lin |
| Shopping-cart demo with a terminal view of each node | Both |
| Final test pass, presentation | Both |

If time runs short we cut Merkle-tree anti-entropy (property 3b) and measuring the cost of persisting before acking.

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

- The demo has not started; the fix for #23 changes the forwarding path, so all tests must pass again after it.
