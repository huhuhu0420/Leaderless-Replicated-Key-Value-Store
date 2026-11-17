# P3 Sprint 1 Summary

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Cheng-Hsuan Kuo, chenghsk |
| **Partner 2** | [Name, Andrew ID] |
| **Commit summarized** | [Commit hash of the state this summary describes] |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| Finalize failure model and specification | |
| Simulated network layer with drop/delay/duplicate/reorder/partition controls | 
| Consistent-hashing partitioning and quorum Put/Merge on a static cluster |
| Vector-clock versioning and Put/Merge with causal context | |
| Basic tests for properties 1 and 2 without failures and under message loss | |

*For any goal not done, say briefly why and what you will do about it.*

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

* **Goals Change:** Move hinted handoff from stretch goal to Sprint 2
* **Core Component:**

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

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

Not started. The demo will be a shopping cart. Multiple clients add items to the same cart while the cluster is under failure, which includes message delay, loss, duplication, reorder and network partition. With the proper quorum setting, clients are allowed to add items even the network is partitioned. After the network healed, none of the updates will lost, and confilcting versions are merged by the application. A stricter setting will show the same operation become unavailible. 

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| 1 | consistent hashing, dotted version vector, in-memory storage, node(coordinator Put/Get, replica handlers, duplicate-request handling) |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Crash-recovery with local durable storage | Cheng-Hsuan Kuo |
| Read repair | Cheng-Hsuan Kuo |
| Add falilpoints to nodes and storage | Cheng-Hsuan Kuo |
| Hinted handoff | Cheng-Hsuan Kuo |
| Failure injection test | Bryan |
| Benchmark for latency and throughput across different N,R,W | Bryan |
| Demo Started | Both |  

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*
