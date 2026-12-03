# Demo: a shopping cart on the store

The demo runs the real node code on the simulated network, so partitions,
crashes and failpoints can be shown live and every node's copy can be seen.
The cart logic is in [`src/demo`](../../demo); the scenarios prepared for the
interview are in [`docs/demo-scenarios.md`](../../../docs/demo-scenarios.md).

## Run it

From `src/`:

```
go run ./cmd/demo -serve :8080     # web view: open http://127.0.0.1:8080/
go run ./cmd/demo -i               # same commands in the terminal
go run ./cmd/demo -step            # terminal: the script, Enter between scenes
```

| Flag | Meaning |
|---|---|
| `-serve :8080` | web view on that address. A bare port listens on 127.0.0.1 only: anyone who can open the page can run commands |
| `-i` | type commands in the terminal (`help` lists them) |
| `-step` | play the script, pausing before each scene |
| `-strict` | terminal script with strict quorums (R=2, W=2, no sloppy quorum) |
| `-scene N` | terminal: show only scene N (earlier scenes run silently) |
| `-seed N` | simulation seed (default 1); a seed always gives the same run |
| `-color=false` | no ANSI colors |

## The cluster

Five nodes `n1`–`n5`, N = 3. Alice's cart (`cart:alice`) lives on `n5 n1 n2`;
`n3 n4` can only hold it as hints. Two devices, `alice-laptop` and
`alice-phone`, edit the same cart.

In commands, `$r0 $r1 $r2` stand for the cart's replicas in preference order
(`n5 n1 n2`) and `$o0 $o1` for the other nodes (`n3 n4`).

## The web view

**Setup** (header; each one starts over):

| Button | Quorums | Script |
|---|---|---|
| Script · sloppy | R=1, W=2, sloppy quorum | yes |
| Script · strict | R=2, W=2, strict | yes, same story |
| Basic | N=3, R=2, W=2, strict; editable N, R, W, sloppy, read repair, seed | no |

In Basic mode, change the settings and press **Apply** (it rebuilds the
cluster); **Defaults** puts N=3, R=2, W=2, strict, read repair on, seed 1
back in the form.

**Controls:**
- **Next ▶** (or → / Space): one step of the script. While looking at an
  earlier step, Next only moves the view forward.
- **Slider, ←**: look back through every step.
- **Acting on an earlier step** (any button or command while the slider is
  back) drops the later steps and carries on from that step.
- **Click a node**: crash it; click again to restart it.
- **Device · node · item** row: Add, Read, Write, Remove, Blind.
- **Crash · at · hit · Arm**: crash a node at a failpoint (see `crashat`).
- **Partition / Heal / Run 500ms / Drop**: network buttons. *Partition* is
  the script's split: `$r0,$r1,alice-laptop | $r2,$o0,$o1,alice-phone`.
- **Command box**: any command below; ↑/↓ recall earlier ones.
- **Back to script** appears after you change the cluster during the
  script: it replays the script up to where it was, without your changes.
- **T**: light / dark / system theme.

**Reading the view:** ★ and a thick ring mark the cart's replicas; one card
per sibling, with its dot `(node,counter)`; dashed cards are hints; orange
cards mean concurrent versions; ⚑ marks an armed failpoint. Results are
**OK**, **FAILED** (the coordinator said no) or **UNKNOWN** (no reply before
the client's timeout). Neither of the last two means the write is gone.

## Commands

The same in the web command box and in `-i`.

| Command | Does |
|---|---|
| `add <device> <node> <item>` | read the cart through node, add item, write it back with the read's context |
| `read <device> <node>` | read and merge the cart; remembered for `write` and `remove` |
| `write <device> <node> [items]` | write the last read cart plus items; no items = write the merge back (resolves the conflict it saw) |
| `remove <device> <node> <item>` | write the last read cart without item |
| `blind <device> <node> <item>` | write `[item]` with no context and no read: a new sibling |
| `crash <node>` / `restart <node>` | stop a node (its unsynced disk writes may be lost) / start it on its disk |
| `crashat <node> <failpoint> [nth]` | crash the node the nth time (default 1) it reaches the failpoint |
| `partition a,b,dev \| c,d,dev2` | split the network into groups. **List the devices too**: an endpoint in no group reaches everyone |
| `heal` | remove the partition |
| `run <duration>` | let virtual time pass, e.g. `run 500ms` (handoff, repair, retries happen) |
| `drop <rate>` | lose this fraction of messages from now on, e.g. `drop 0.2` |
| `device <name> <user>` | add a client device for user's cart |
| `where <user>` | which nodes store user's cart |
| `show` | every node's copy and hints (terminal table) |
| `say <text>` | narration |
| `help` / `quit` | |

Failpoints for `crashat`:

| Failpoint | Where the node crashes |
|---|---|
| `coord.after_local_persist` | coordinator stored the write locally, sent nothing yet |
| `coord.after_ack` | each ack counted; hit 1 is the coordinator's own write |
| `coord.before_reply` | W acks counted, client not answered yet |
| `replica.before_ack` | replica stored a StoreReq, not acked yet |
| `storage.mid_record` | half a log record written (torn tail) |
| `storage.before_fsync` | record written, not fsynced |

## Examples

```
# failover: first replica down, request to a non-replica
crash $r0
add alice-phone $o0 scarf

# coordinator crashes after storing the write locally (property 2c)
crashat $r0 coord.after_local_persist
add alice-phone $r0 tea          # UNKNOWN
restart $r0
read alice-laptop $r0            # tea is there

# concurrent versions without a partition
add alice-phone $r0 milk
blind alice-laptop $r0 tea
read alice-phone $r0             # 2 concurrent versions
write alice-phone $r0            # back to one
```

More, with expected output and the matching tests: [`docs/demo-scenarios.md`](../../../docs/demo-scenarios.md).

## The script

| Scene | Shows |
|---|---|
| 1 Normal operation | a write reaches all three replicas |
| 2 Network partition | both sides write; stand-ins keep hints (strict: the phone's side fails) |
| 3 Heal: hinted handoff | hints delivered; two versions as siblings |
| 4 A removed item comes back | partition again: the laptop removes milk, the phone adds tea; after the heal the union brings the milk back (strict: the phone is refused, the removal holds) |
| 5 Conflict resolution | a read returns both, the cart merges, writing back converges |
| 6 Concurrent writes at one coordinator | two devices read, then both write: siblings |
| 7 Crash and recovery | a replica crashes, restarts from its log, read repair catches it up |
| 8 Forwarding failover | a non-replica forwards past a dead first replica |

The script is in [`script.go`](script.go): one command per line, so it can be
changed without touching anything else.

## Tests

```
go test ./cmd/demo ./demo
```
