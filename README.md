# micro-redis-cluster

A sharded key-value store that speaks the Redis protocol (RESP2). Keys are
spread over several storage nodes with a consistent hash ring. Nodes can be
added and removed while clients keep reading and writing, and no acknowledged
write is lost.

```
redis-cli ──RESP──► router(s) ──RESP──► storage nodes  ◄── coordinator ◄── cluster-ctl
                       │   ▲                 │  ▲              │
                       │   └── MOVED/TRYAGAIN┘  └─ internal ───┘
                       └──── "give me the ring" ──────────────►┘
```

| Crate | Role |
|---|---|
| `storage` | One storage node: GET, SET, EXISTS, LPUSH, RPUSH, LRANGE, LLEN, plus the internal `MRC.*` commands. Checks ownership of every key itself. |
| `router` | What clients connect to. Forwards each command to the key's owner and retries on `-MOVED`, `-TRYAGAIN` and broken connections. |
| `coordinator` | Holds the ring, runs `ADDNODE` and `REMOVENODE`. `cluster-ctl` is its command-line client. |
| `common` | The hash ring, the RESP parser and a RESP client, shared by all of the above. |
| `experiments` | The measurements in [Experiments](#experiments). |
| `mrc-check` | The course's correctness checker. A separate package, outside the workspace. |

## Running it

You need Rust (stable) and `redis-cli`. The experiments also use
`redis-benchmark` and Python with matplotlib (`brew install redis`,
`pip3 install matplotlib`).

### Start a cluster

```bash
./scripts/cluster.sh    # builds, then starts 1 coordinator, 3 storage nodes, 2 routers
./scripts/stop.sh       # stops everything cluster.sh and start-node.sh started
```

| Process | Address |
|---|---|
| Coordinator | `127.0.0.1:7000` |
| Storage nodes | `127.0.0.1:7001` to `7003` |
| Routers | `127.0.0.1:6379` and `127.0.0.1:6380` |
| Nodes from `start-node.sh` | `127.0.0.1:7100 + MRC_NODE_SEQ` |

Logs and PID files go to `logs/`. `cluster.sh` reads `NODE_PORTS`,
`ROUTER_PORTS`, `COORDINATOR_PORT` and `VNODES` (default 128) to change the
layout, for example `ROUTER_PORTS=6379 ./scripts/cluster.sh` for one router.

> **macOS:** AirPlay Receiver listens on port 7000, so `cluster.sh` reports
> `127.0.0.1:7000 is already in use`. Turn it off in System Settings > General >
> AirDrop & Handoff, or use another port: `COORDINATOR_PORT=7010 ./scripts/cluster.sh`,
> and pass `--coordinator 127.0.0.1:7010` to `cluster-ctl`. Every script reads
> `COORDINATOR_PORT`.

### Talk to it

Any router serves any key:

```bash
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting              # "hello", through the other router
redis-cli -p 6379 RPUSH queue a b c
redis-cli -p 6379 LRANGE queue 0 -1
```

Supported: `PING`, `SELECT 0`, `GET`, `SET`, `EXISTS` (keys may be on
different nodes), `LPUSH`, `RPUSH`, `LRANGE`, `LLEN`. `BLPOP` and `BRPOP` are
refused: a client blocked on one node couldn't be woken by a push that went to
another.

### Add and remove nodes

```bash
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 status
MRC_NODE_SEQ=1 ./scripts/start-node.sh      # a fresh, empty node: prints 127.0.0.1:7101
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 add-node 127.0.0.1:7101
./target/release/cluster-ctl --coordinator 127.0.0.1:7000 remove-node 127.0.0.1:7001
./scripts/stop-node.sh 127.0.0.1:7001       # only once remove-node has finished
```

`add-node` and `remove-node` exit 0 only once the change has fully finished
(keys copied, every node on the new ring). `status` shows the ring epoch, each
node's key count and the change that is running, if any.

### Check correctness with mrc-check

```bash
./scripts/check.sh            # one run on a fresh cluster
./scripts/check.sh -n 10      # ten runs; a race usually shows up only once in a while
./scripts/check.sh -n 3 -- --strict
```

Each run starts a fresh cluster, runs mrc-check through both routers with the
default schedule (pause the second router with `SIGSTOP`, add a node while it is
paused, resume it, remove a node and shut it down), then stops everything.
Arguments after `--` go to mrc-check. `check.sh` builds `mrc-check/` into
`target/release/mrc-check` unless `mrc-check` is on your PATH. Each run's output
goes to `logs/checks/run-<n>.txt`, and the history of a failed run to
`run-<n>.jsonl` (re-check it with `mrc-check check <file>`).

To run mrc-check by hand against a cluster started with `cluster.sh`:

```bash
./target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node ./scripts/start-node.sh --stop-node ./scripts/stop-node.sh \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7000' \
  --router-pid @logs/router-6380.pid
```

For the demo, add `--schedule "" --duration 120` so mrc-check only drives
traffic, and run `cluster-ctl add-node` and `remove-node` by hand in another
terminal while it runs.

### Tests and experiments

```bash
cargo test --workspace         # unit and integration tests, on real nodes over TCP
cargo clippy --workspace --all-targets
./scripts/run-experiments.sh   # every experiment; results and plots in experiments/results/
```

## Migration protocol

This section describes how keys move between storage nodes when a node is
added or removed, and why no acknowledged write is lost while they move. It was
written before the migration code (Steps 6 and 7), so the code follows it.

### Background: what moves and what can't

- Every key is placed on a 64-bit ring by its xxh3 hash (seed 0). Every node
  gets `vnodes` fixed points on the same ring (128 by default), at
  `xxh3("{addr}#{i}")`. A key belongs to the first node point at or after its
  own position, wrapping around.
- Adding a node drops 128 new points onto the ring. Each new point takes over
  only the arc just before it, so only keys in those arcs move, about `1/N` of
  all keys. Removing a node hands its arcs to the next point along. Every other
  key stays where it is.
- There are no replicas: each key lives on exactly one node. If a node crashes,
  its keys are gone, and nothing can migrate them. Migration only covers
  *planned* changes (`cluster-ctl add-node` and `remove-node`), where the source
  is alive and can hand its keys over.

### Vocabulary

- **Ring**: the consistent-hash ring in `common::ring`. It is built
  deterministically from `(epoch, vnodes_per_node, sorted node list)`, so the
  coordinator, every router and every storage node compute the same owner for
  the same key.
- **Epoch**: the ring's version number. Every membership change makes a new
  ring at epoch `e+1`. A node only installs a ring whose epoch is newer than its
  own, so a delayed message can never roll it back (an older one is refused).
- **Owner**: the node a key hashes to in a given ring. Only the owner may
  answer a command on that key.
- **Moving key**: a key whose owner in the old ring `R` (epoch `e`) differs
  from its owner in the new ring `R'` (epoch `e+1`).
- **Source**: a node that loses keys in `R'`. **Destination**: a node that
  gains keys in `R'`. With consistent hashing, adding `N` only moves keys *to*
  `N`, and removing `X` only moves keys *from* `X`. So in one change, no node is
  both a source and a destination.
- **Frozen**: a moving key on a source after `MRC.FREEZE`. Writes to it are
  refused with `-TRYAGAIN` until the change finishes.

- **Names used below**: `k` is one example key that moves. `O` (the letter,
  for *old* owner) is the source node that owns `k` in `R`. `N` (for *new*
  owner) is the destination node that owns `k` in `R'`, for example the node
  being added. `e` is the current epoch, so `e+1` is the new one.

### Ground rules

1. **Storage nodes are the only safety net.** Routers can be stale or paused
   (`SIGSTOP`), so a node checks ownership itself on every keyed command,
   against its own ring. It never trusts the router to send it the right keys.
2. **Check and act under one lock.** A node checks "do I own this key, and is it
   frozen?" and then reads or writes, while holding the ring lock
   (`storage::cluster::with_owned_keys`). `MRC.SETRING` and `MRC.FREEZE` need
   that lock in write mode, so they can only happen before the check or after
   the command, never between them. Without this, a ring change could land
   right after the check and the write would go to a node that no longer owns
   the key.
3. **One change at a time.** The coordinator holds a membership lock for the
   whole add or remove and rejects a second change while one runs.
4. **Freeze, copy, flip.** Moving keys stop taking writes, are copied to their
   new owner, and only then does ownership switch. Moving keys may stall briefly
   (the spec allows this); keys that don't move are never affected.

### Internal commands

All of these are RESP commands. Only the coordinator (and a source node, for
`MRC.IMPORT`) sends them.

| Command | Sent by → to | What the receiver does |
|---|---|---|
| `MRC.SETRING <epoch> <vnodes> <node>...` | coordinator → node | If `epoch` is newer than its ring: installs the ring, deletes every key it no longer owns, and clears any frozen state. Same epoch: no-op (safe to retry). Older: refused with `-ERR stale ring`, so a late message can't roll it back. (Step 4 already does the epoch part; Step 6 adds the delete and the frozen state.) Replies `+OK`. |
| `MRC.FREEZE <epoch> <vnodes> <node>...` | coordinator → source | Under the ring lock, records the pending ring `R'`. From now on, a write to a key whose owner in `R'` is another node gets `-TRYAGAIN`. Reads are still served. Replies with the number of frozen keys. Repeating the same freeze is a no-op. |
| `MRC.MIGRATE` | coordinator → source | For each frozen key, sends `MRC.IMPORT` to the key's owner in `R'` and waits for its `+OK`. Replies `+OK` only after every key was acknowledged. No target argument: in remove-node the keys go to several destinations. Safe to repeat. |
| `MRC.IMPORT <epoch> <key> string <value>` / `MRC.IMPORT <epoch> <key> list <item>...` | source → destination | Overwrites `key` with the given value, skipping the ownership check. Refused if the destination's ring epoch is already `>= epoch` (it has flipped and may hold newer writes). The epoch check and the write happen under the ring lock in read mode (ground rule 2), so `MRC.SETRING` can't flip the ring, and a client write can't land, between them. Replies `+OK`. |
| `MRC.UNFREEZE` | coordinator → source | Drops the pending ring, so frozen keys take writes again. Only used to abort a change before the commit point. |
| `MRC.KEYCOUNT` | coordinator → node | Already exists (Step 4): number of keys, for `cluster-ctl status`. |

Coordinator commands (`RING`, `STATUS`, `ADDNODE <addr>`, `REMOVENODE <addr>`)
are unchanged from Step 4, except that `ADDNODE` and `REMOVENODE` now run the
protocol below and reply `+OK` only once it has fully finished.

### Error replies and how the router reacts

| Reply | Sent when | Router reaction |
|---|---|---|
| `-MOVED <epoch>` | The node doesn't own the key in its ring, which has epoch `<epoch>`. | Refetch the ring from the coordinator (only if `<epoch>` is newer than the router's), then retry at the new owner. |
| `-TRYAGAIN` | The key is frozen on this node because a migration is running. | Sleep a few ms (backoff, for example 5 ms doubling up to 100 ms) and retry. No refetch: the ring hasn't changed yet. If the node later answers `-MOVED`, refetch then. |

Both replies mean "the command did nothing", so retrying is always safe, even
for `RPUSH`. The router keeps retrying for up to about 20 s per command, below
mrc-check's 30 s `--op-timeout`, and only passes the error to the client when
that runs out. The budget is long on purpose: a slow migration can keep a key
frozen for several seconds, and mrc-check fails a run if any client sees an
error reply (`--max-failed-ops` defaults to 0). Failing early is strictly worse
than waiting out the migration.

**Connection errors.** If the router can't reach a node (connection refused,
reset, or EOF), it **refetches the ring from the coordinator, even without a
newer epoch to ask for**, and retries at the owner in that ring, inside the
same budget. The usual cause is a node that was removed and shut down while
this router was paused, so retrying the same address would never work.
Retrying is safe here too: a node is only shut down after `remove-node`
finished, and from step 4 on it answers `-MOVED` to everything, so it can't
have executed a write and then vanished before replying. To keep it that way,
storage nodes never close idle router connections.

### Add-node `N`

Current ring `R` at epoch `e`. The coordinator takes the membership lock and
computes `R'` = `R` plus `N`, at epoch `e+1`. The coordinator treats **every
member of `R`** as a possible source and sends it the freeze and the copy. It
does not pick sources by which keys they currently store: a node holding no key
in a moving arc today could accept a brand-new key there during the copy, and
that key would never be copied. A node whose arcs don't change simply freezes
0 keys.
`N` was started fresh with `scripts/start-node.sh`, so its ring is empty and it
owns nothing.

1. **Freeze.**
   *Why:* the copy in the next step (step 2, Copy) must be complete. If a source kept taking writes
   to a moving key while copying it, a write could land after that key was
   sent, be acknowledged, and then be left behind on the source.
   *What:* `MRC.FREEZE e+1 R'` to every source. Under the ring lock, each one
   records `R'` as its pending ring. Writes to keys whose owner in `R'` is
   another node now get `-TRYAGAIN`; everything else works as before.
2. **Copy.**
   *Why:* `N` has to hold the latest value of every moving key before anyone is
   allowed to send it those keys.
   *What:* `MRC.MIGRATE` to every source. Each one sends `MRC.IMPORT e+1 ...` to
   `N` for every frozen key and replies `+OK` only once all are acknowledged.
3. **Flip the destination (commit point).**
   *Why:* someone has to start serving the moved keys, and it must be `N`
   first. If the sources flipped first, they would answer `-MOVED` and routers
   would go to an `N` that still refuses the keys.
   *What:* `MRC.SETRING e+1 R'` to `N`. From here on, `N` serves the moved keys.
   The coordinator then sets its own ring to `R'`, so routers that ask from now
   on get epoch `e+1`. After this point the change only goes forward.
4. **Flip the sources.**
   *Why:* the sources still hold copies of the moved keys and are still
   frozen. They need to drop the copies and send routers to `N` with
   `-MOVED e+1`, which also makes stale routers refetch.
   *What:* `MRC.SETRING e+1 R'` to every source. Each deletes the moved keys,
   clears its frozen state, and answers `-MOVED e+1` for them. Then send the
   same `MRC.SETRING` to every remaining node, so all nodes agree on `e+1`.
5. **Done.**
   *Why:* mrc-check and the spec treat exit 0 as "the change has fully finished".
   *What:* release the membership lock and reply `+OK`. `cluster-ctl add-node`
   exits 0.

### Remove-node `X`

Same five steps, with `R'` = `R` minus `X`. `X` is the only source, and the
destinations are every node that gains one of `X`'s keys. In step 2, `X` sends
each key to its owner in `R'`. In step 3, every destination gets `MRC.SETRING`
before the coordinator updates its ring. After step 4, `X` owns nothing and
can be shut down.

The coordinator refuses to add a node that is already a member, remove an
unknown node, or remove the last node.

### One key moving from O to N

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant O as Source O (epoch e)
    participant N as New node N (epoch 0)
    participant R as Router

    Note over O: key k: owner O in R, owner N in R'
    R->>O: SET k v1
    O-->>R: +OK
    C->>O: MRC.FREEZE e+1 R'
    O-->>C: :frozen count
    R->>O: SET k v2
    O-->>R: -TRYAGAIN
    Note over R: sleep, retry later
    C->>O: MRC.MIGRATE
    O->>N: MRC.IMPORT e+1 k string v1
    N-->>O: +OK
    O-->>C: +OK
    C->>N: MRC.SETRING e+1 R'  (commit point)
    N-->>C: +OK
    Note over C: coordinator ring = R' (epoch e+1)
    R->>O: SET k v2 (retry)
    O-->>R: -TRYAGAIN
    C->>O: MRC.SETRING e+1 R'
    O-->>C: +OK (k deleted on O)
    R->>O: SET k v2 (retry)
    O-->>R: -MOVED e+1
    R->>C: RING
    C-->>R: epoch e+1 ...
    R->>N: SET k v2
    N-->>R: +OK
```

### Why no acknowledged write is lost

**Only the owner acknowledges a write.** A node accepts a write only if, under
the ring lock, the key is its own in its current ring and not frozen.

**No lost write.** Take any write to a moving key `k` that a source `O`
acknowledged. The freeze takes the ring lock in write mode, so the write ran
either completely before the freeze or completely after it. After the freeze,
`O` refuses writes to `k` with `-TRYAGAIN`, so the write ran before it and is in
`O`'s data. `MIGRATE` copies the data as it is after the freeze, so the write
reaches `N`. `N` takes no client writes for `k` until step 3, so nothing can
overwrite the copy before then. A write that was refused did nothing, and the
router retries it at the new owner later. Keys that don't move are never
frozen or copied, and nobody else ever owns them.

**Never two owners accepting writes.** Look at `k` through the change:

| Window | `O` | `N` |
|---|---|---|
| before step 1 | accepts | refuses (`-MOVED`, not the owner in its ring) |
| steps 1 to 3 | refuses (`-TRYAGAIN`, frozen) | refuses (`-MOVED`) |
| between steps 3 and 4 | refuses (`-TRYAGAIN`, still frozen) | accepts |
| after step 4 | refuses (`-MOVED e+1`) | accepts |

At most one node accepts writes to `k` at any moment.

**A late import can't overwrite a newer write.** `MRC.IMPORT` skips the
ownership check, so it is the one way to change a key you don't own. It carries
the epoch of the change, and `N` refuses it once its own ring is at that epoch
or newer. So an import that arrives late (for example, a retry after a timeout)
can't clobber a write `N` accepted after the flip.

**Stale or paused routers are harmless.** A router with ring `e` sends `k` to
`O`. `O` checks against *its* ring when the command runs, not when it was sent.
It answers `-TRYAGAIN` while frozen and `-MOVED e+1` after step 4, so the stale
router never writes to the wrong node. On `-MOVED e+1` it refetches, and the
coordinator already has `e+1` because it switched in step 3, before any source
could send `-MOVED e+1`.

**Routers never see `e+1` too early.** The coordinator only publishes `R'`
after every destination has installed it (step 3). So any router that routes
`k` to `N` finds `N` already owning it.

**One change at a time.** The membership lock means there is never more than
one pending ring, so a node is never frozen for two different changes.

**Reads during the freeze.** Sources keep serving reads of frozen keys until
step 4. Between steps 3 and 4, a read through a stale router can return the
old value while `N` already has a newer one. That is a stale read, not a lost
write: the spec doesn't require linearizability, and mrc-check only reports it
with `--strict`. Refusing reads of frozen keys too would close that gap at the
cost of a slightly longer stall.

### Walkthroughs on paper

Each case uses one moving key `k` (owner `O` in `R`, owner `N` in `R'`).

1. **Write reaches `O` just before the freeze.** It holds the ring lock in read
   mode, so `FREEZE` waits for it. The write is in `O`'s data before `k` is
   frozen, `MIGRATE` copies it, and the final read at `N` returns it.
2. **Write reaches `O` during the freeze (steps 1 to 3).** `O` answers
   `-TRYAGAIN`. Nothing changed, so the router sleeps and retries. Once step 4
   is done it gets `-MOVED e+1`, refetches, and the write succeeds at `N`.
3. **Write reaches `O` after step 4.** `O` answers `-MOVED e+1`. The router
   refetches, gets `e+1` from the coordinator, and retries at `N`.
4. **Router paused before the change, woken after step 4.** It still has ring
   `e` and a `SET k` in hand. It sends it to `O`, which no longer owns `k` and
   answers `-MOVED e+1`. The router refetches and retries at `N`.
5. **Router fetches the ring during the change.** Before step 3, the
   coordinator still serves `e`, so the router sends `k` to `O` and gets
   `-TRYAGAIN` until the flip. After step 3 it gets `e+1` and goes straight
   to `N`, which already owns `k`. A router can never hold `e+1` while `N`
   still refuses `k`.
6. **Router paused, a node removed and shut down, router woken.** The
   router still has ring `e`, which includes the removed node `X`, and sends
   `SET k` there. The connection fails because `X` is gone. The router
   refetches the ring (now without `X`) and retries at `k`'s new owner, which
   has had `k` since the flip. The client only sees a slower `+OK`.
7. **A source dies, or `MIGRATE` returns an error, before step 3.** (Not
   slowness: the coordinator waits for a slow `MIGRATE` and never aborts on a
   timeout, since the network is reliable but may be slow.) Nothing has flipped,
   so the change can be undone: the coordinator sends `MRC.UNFREEZE` to the
   sources that are still up, keeps ring `e`, and `cluster-ctl` exits non-zero.
   Partial imports on `N` are harmless, because `N` doesn't own those keys and
   a later `SETRING` from a successful change deletes or overwrites them.
8. **Something fails after step 3 started.** Past the commit point, the change
   only goes forward: the coordinator keeps retrying `MRC.SETRING e+1`, which
   is safe to repeat, until every node has it. Going back would mean two
   owners for the keys `N` may already have written.
9. **`MRC.MIGRATE` is sent twice.** The second run imports the same frozen
   values again (nothing could change them while frozen), so the result is the
   same. A straggling import from the first run that reaches `N` after step 3
   is refused by the epoch check. Because that check and the write share the
   ring lock, the import can't slip in between `N` flipping and a new client
   write and overwrite it.
10. **Second `cluster-ctl add-node` while one is running.** The coordinator's
   membership lock is taken, so it replies with an error at once and
   `cluster-ctl` exits non-zero.

Not handled: the coordinator itself crashing mid-change. Its ring lives only
in memory, so recovering would need it to read the epoch back from the nodes.
That is outside what this project needs.

### What Steps 6 and 7 build from this

- **Storage (Step 6):** a pending ring in `NodeView`, set by `MRC.FREEZE` and
  cleared by `MRC.SETRING` / `MRC.UNFREEZE`; the write path returns `-TRYAGAIN`
  for frozen keys inside `with_owned_keys`; `MRC.MIGRATE` and `MRC.IMPORT`;
  `MRC.SETRING` deletes keys the node no longer owns.
- **Coordinator (Step 7):** the membership lock (`try_lock`, reject a second
  change); `ADDNODE` / `REMOVENODE` running freeze, copy, flip destinations,
  update its own ring, flip sources, flip everyone else; freeze and migrate on
  every member, not just nodes that store keys; wait for slow replies instead
  of timing out; `UNFREEZE` on an error before the commit point; progress for
  `status`.
- **Router (Step 7):** retry `-TRYAGAIN` with backoff and no refetch; on a
  connection error, force a ring refetch and retry; all of it inside one
  ~20 s budget per command, shared with the existing `-MOVED` retries.

## Ownership checks and stale routers

The migration protocol above relies on one property: **a storage node decides
for itself whether it may run a command**, using its own ring. Routers are only
a fast path. This section shows how that check is built and how a router that
is behind, or was paused, catches up.

### On the storage node

- Every node keeps a `NodeView`: its current ring and, during a change, the
  pending ring from `MRC.FREEZE`. It sits behind one `RwLock`.
- Every keyed command goes through `storage::cluster::with_owned_keys` (reads)
  or `with_writable_keys` (writes). Each takes the read lock, checks every key
  (`-MOVED <epoch>` if the node doesn't own it, `-TRYAGAIN` if a write hits a
  frozen key), and runs the command **while still holding the lock**. The
  command itself is a plain closure, so it can't `.await` and stretch the
  critical section.
- `MRC.SETRING` and `MRC.FREEZE` take the write lock. So a ring change or a
  freeze lands either before the check or after the command, never between
  them. This closes the check-then-act race: without it, a node could say
  "I own this key", have the ring flip, and then write a key it no longer owns.
- `EXISTS` with several keys is refused as a whole if any key isn't the node's.
  The router splits it by owner first, so this only happens with a stale ring.
- A freshly started node has an empty ring and refuses every key until the
  coordinator gives it one, so it can't serve data by accident.

### On the router

- Each router keeps a `RingCache`: the latest ring it fetched from the
  coordinator (`RING`). Every command routes with one snapshot of it, so the
  owner can't change halfway through a command.
- When a node answers `-MOVED <epoch>` with an epoch newer than the router's,
  the router refetches the ring and retries at once. Many connections that hit
  `-MOVED` together share a single fetch.
- On `-TRYAGAIN` the router waits (5 ms, doubling up to 100 ms) and retries at
  the same node. The ring hasn't changed yet, so there is nothing to fetch.
- If a node can't be reached (refused, reset, EOF), the router refetches the
  ring even without a newer epoch to ask for. This is the paused-router case: a
  node was removed and shut down while the router was stopped, so no node will
  ever send it `-MOVED`.
- All retries for one command share a budget of 20 s (`--retry-budget-ms`),
  below mrc-check's 30 s operation timeout. Only when it runs out does the
  client see the last error.

### Why a paused router is harmless

A router stopped with `SIGSTOP` wakes up with an old ring and requests already
in hand. It sends them to the owners in that old ring. Each node checks the key
against its own, newer ring when the command runs, so it answers `-TRYAGAIN`
(still migrating) or `-MOVED` (moved away), and the write lands nowhere wrong.
If the old owner is gone altogether, the connection error makes the router
refetch. The client only sees a slower reply. `scripts/check.sh` tests exactly
this: mrc-check pauses one of two routers, adds a node while it is paused,
resumes it, then removes a node and shuts it down.

## Experiments

All numbers below come from `./scripts/run-experiments.sh` on a MacBook Pro
(Apple silicon), everything on loopback. The raw CSVs and plots are in
[`experiments/results/`](experiments/results/).

### 1. Balance: how evenly keys spread

`ring-stats` places 100,000 keys (`key:0` to `key:99999`) on rings with 1, 10,
100 and 1,000 vnodes per node, using the cluster's own `common::Ring`.
"max/avg" is the busiest node's key count divided by the average (1.00 is
perfect).

| vnodes | 3 nodes | 5 nodes | 10 nodes |
|---:|---:|---:|---:|
| 1 | 2.12 | 1.75 | 3.50 |
| 10 | 1.22 | 1.22 | 1.85 |
| 100 | 1.05 | 1.13 | 1.17 |
| 1,000 | 1.03 | 1.05 | 1.04 |

![Balance](experiments/results/balance.png)

With one point per node, a node's share is just the gap before its point, so
one node can get 3.5 times its fair share. More points average the gaps out:
the spread shrinks roughly like 1/√vnodes. The cluster uses 128, which keeps
the busiest node within about 15% of the average. 1,000 would be within 5%,
but every ring rebuild and lookup table gets 8 times bigger.

### 2. Movement: how many keys change owner

The fraction of the 100,000 keys whose owner changes when one node is added
(removing it again moves exactly the same keys back):

| Change | ring, 1 vnode | ring, 100 vnodes | ring, 1,000 vnodes | `hash mod N` | ideal |
|---|---:|---:|---:|---:|---:|
| 3 → 4 nodes | 0.390 | 0.263 | 0.244 | 0.746 | 0.250 |
| 5 → 6 nodes | 0.132 | 0.151 | 0.162 | 0.834 | 0.167 |
| 10 → 11 nodes | 0.012 | 0.087 | 0.085 | 0.909 | 0.091 |

![Movement](experiments/results/movement.png)

The ideal is `1/(N+1)`: only the keys the new node should own. With enough
vnodes the ring stays close to that. `hash mod N` moves almost everything,
`1 - 1/(N+1)` of the keys, because changing N changes nearly every key's
remainder. With 1 vnode the result is luck: the new point may land in a big
gap (0.39) or a tiny one (0.012).

### 3. Latency during add-node

`migration-latency` writes 100,000 keys of 100 bytes through a router, runs
16 clients doing GET/SET at 4,000 requests/s, and sends `ADDNODE` after 5 s.
It knows from the rings which 27,964 keys move. The add-node took 235 ms.

| Phase | Keys | Requests | p50 | p99 | max | Errors |
|---|---|---:|---:|---:|---:|---:|
| before | moved | 5,516 | 0.36 ms | 0.85 ms | 1.6 ms | 0 |
| before | unmoved | 14,488 | 0.36 ms | 0.84 ms | 1.6 ms | 0 |
| during | moved | 40 | 2.7 ms | 269 ms | 269 ms | 0 |
| during | unmoved | 87 | 0.21 ms | 5.2 ms | 5.2 ms | 0 |
| after | moved | 5,534 | 0.26 ms | 1.0 ms | 4.1 ms | 0 |
| after | unmoved | 14,259 | 0.26 ms | 0.91 ms | 4.2 ms | 0 |

![Latency during add-node](experiments/results/latency.png)

Only writes to moving keys wait: they get `-TRYAGAIN` until the key's new owner
takes over, so they can take as long as the whole copy (here up to 269 ms).
Keys that don't move are never frozen and stay at sub-millisecond latency. No
client saw an error. The clients are closed-loop (each waits for its reply
before sending the next), so a client stuck on a frozen key sends nothing
else. That is why the "during" rows have few requests.

### 4. Router overhead

`scripts/bench-overhead.sh` runs `redis-benchmark -n 100000 -c 50` on a
one-node cluster, once straight to the node and once through a router:

| Command | Direct (req/s) | Router (req/s) | Direct p50 | Router p50 |
|---|---:|---:|---:|---:|
| SET | 224,215 | 121,359 | 0.11 ms | 0.33 ms |
| GET | 208,768 | 122,699 | 0.11 ms | 0.33 ms |
| LPUSH | 234,192 | 121,655 | 0.11 ms | 0.31 ms |
| RPUSH | 235,849 | 122,249 | 0.11 ms | 0.33 ms |

![Router overhead](experiments/results/overhead.png)

The router roughly halves throughput and adds about 0.2 ms per request: every
command now crosses two TCP hops instead of one, and the router parses each
request to find its key. The router sends one command at a time per client
connection and waits for the reply, so it doesn't batch pipelined requests to
the node. That is the next thing to improve if throughput mattered.

### Correctness: mrc-check

`./scripts/check.sh -n 10` passed 10 of 10 runs: two routers, about 117,000
operations per run, one router paused while a node is added, then a node
removed and shut down. Every run had 0 error replies, 0 timeouts and no safety
violations. The max latency in each run, about 2.5 s, is a request that waited
in the paused router for the whole 2 s pause plus the add-node.

## Where AI got it wrong

I used an AI assistant throughout this project. These are the places where it
was wrong and I caught it, starting with the one that mattered most.

### The first migration plan would have lost writes

Before writing any migration code, the AI drafted the migration protocol in
this README. I reviewed it against the failure model (no crashes, a reliable
but slow network, routers that can be paused) and mrc-check's rules, and found
four real gaps:

1. **A paused router plus remove-node failed the client.** The plan said the
   router refetches the ring only on `-MOVED`, and on a broken connection it
   "reconnects once and retries". But if node `X` is removed and shut down while
   a router is paused, the router wakes up and sends to `X`, which is gone. It
   gets a connection error, never a `-MOVED`, so it retried the dead address and
   then returned an error. With `--max-failed-ops 0`, that fails mrc-check.
   **Fix:** on any connection error, refetch the ring even without a newer
   epoch and retry at the new owner. Storage nodes also never close idle router
   connections, so a broken connection always means the node is really gone,
   and a retried `RPUSH` can't run twice.
2. **Sources were chosen by the keys they stored.** For add-node, the plan froze
   only "the nodes that own at least one key" that moves. A node with no key in
   a moving arc yet wasn't frozen, so a client could write a brand-new key into
   that arc during the copy and get `+OK`. That key was never copied, and the
   source deleted it at the flip: an acknowledged write lost, with no crash
   needed. **Fix:** the coordinator freezes and migrates on every member. A node
   whose arcs don't change just freezes 0 keys.
3. **`MRC.IMPORT` didn't hold the ring lock.** `IMPORT` skips the ownership
   check and refuses only if the destination's epoch is already new. Without
   the lock, a slow or retried import could pass that check, then `SETRING`
   could flip the node and a client write land, and only then the import would
   overwrite the newer value. **Fix:** the epoch check and the write happen
   under the ring read lock, like every client command.
4. **The router's retry budget was "a few seconds".** A slow migration keeps
   keys frozen for longer than that, so the router would give up and show the
   client an error while it still had most of mrc-check's 30 s timeout left.
   **Fix:** a 20 s budget per command, shared by `-TRYAGAIN`, `-MOVED` and
   connection-error retries.

All four went into the plan before Step 6 started, so the code was written
against the fixed design. The first one is exactly what Step 8 tests: mrc-check
pauses a router, a node is removed and shut down with `scripts/stop-node.sh`,
and the router has to recover. It passes 10 runs out of 10.

What I took from it: the AI's plan read convincingly and covered the happy
path, but it had not been checked against the failure model case by case.
Walking through each failure (paused router, slow copy, retried message, empty
node) on paper is what found the gaps.

### Smaller mistakes

- **A wrong claim about epochs.** While I added node 7003 by hand, the
  AI said a router still on epoch 1 "would log a mismatch" against nodes on
  epoch 2. That's not how the ring works: owners depend only on the node list
  and the vnode count, and the epoch is just a version number. Nothing logs a
  mismatch. A node only refuses a key it doesn't own (`-MOVED`). I questioned
  it, and the claim was withdrawn.
