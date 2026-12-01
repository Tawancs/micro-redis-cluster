# micro-redis-cluster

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
