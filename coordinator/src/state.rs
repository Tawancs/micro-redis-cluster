//! What the coordinator remembers.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex, RwLock};

use common::Ring;
use tokio::sync::Mutex;

use crate::nodes::{self, PushError, push_to_all};

/// How far the running ring change has got, for `STATUS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// What the change is doing right now, e.g. "pushing ring epoch 2".
    pub phase: String,
    /// Keys copied to their new owner so far, and how many have to move.
    /// A source's keys count as moved once its whole MIGRATE has finished.
    pub keys_moved: u64,
    pub keys_total: u64,
}

impl fmt::Display for Progress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.phase)?;
        if self.keys_total > 0 {
            write!(f, " ({}/{} keys moved)", self.keys_moved, self.keys_total)?;
        }
        Ok(())
    }
}

/// The coordinator's shared state, one per process.
pub struct Coordinator {
    /// The authoritative ring. An `Arc` inside the lock so a reader can take
    /// a snapshot and drop the lock at once, even if it then does network I/O.
    ring: RwLock<Arc<Ring>>,
    /// Held for the whole of a ring change (ADDNODE, REMOVENODE, SETRING), so
    /// two changes never overlap and a node is never frozen for two rings.
    change_lock: Mutex<()>,
    /// The running change, if any. Only `STATUS` reads it.
    progress: StdMutex<Option<Progress>>,
}

impl Coordinator {
    pub fn new(ring: Ring) -> Self {
        Coordinator {
            ring: RwLock::new(Arc::new(ring)),
            change_lock: Mutex::new(()),
            progress: StdMutex::new(None),
        }
    }

    /// The current ring.
    pub fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap())
    }

    /// The running change, if any.
    pub fn progress(&self) -> Option<Progress> {
        self.progress.lock().unwrap().clone()
    }

    fn set_progress(&self, progress: Option<Progress>) {
        *self.progress.lock().unwrap() = progress;
    }

    /// Replaces the ring with `new` as is, without moving any keys: keys whose
    /// owner changes are left behind on their old node. Only for setting up
    /// tests by hand (e.g. the stale-router test). Real membership changes are
    /// ADDNODE / REMOVENODE.
    ///
    /// Nodes are told first and the coordinator last, so a router that fetches
    /// the new ring finds the nodes already following it. If any node can't be
    /// told, the coordinator keeps the old ring; the nodes that did get it keep
    /// it, so sending the same SETRING again finishes the job.
    pub async fn set_ring(&self, new: Ring) -> Result<(), String> {
        let _change = self.lock_for_change()?;

        let old = self.ring();
        if new.epoch() <= old.epoch() {
            return Err(format!(
                "ERR stale ring: epoch {} is not newer than current epoch {}",
                new.epoch(),
                old.epoch()
            ));
        }
        if new.is_empty() {
            return Err("ERR the ring needs at least one node and one vnode".into());
        }

        // Members of either ring: new ones learn which keys are theirs, and
        // ones that left learn they own nothing (so they answer MOVED).
        let targets: BTreeSet<String> = old.nodes().iter().chain(new.nodes()).cloned().collect();
        self.set_progress(Some(Progress {
            phase: format!("SETRING: pushing ring epoch {}", new.epoch()),
            keys_moved: 0,
            keys_total: 0,
        }));
        let failures = push_to_all(targets, &new).await;
        self.set_progress(None);
        if !failures.is_empty() {
            let list: Vec<String> = failures.iter().map(|(n, e)| format!("{n} {e}")).collect();
            return Err(format!(
                "ERR ring epoch {} not installed, could not update: {}",
                new.epoch(),
                list.join(", ")
            ));
        }

        println!("SETRING: ring epoch {} -> {} over {:?}", old.epoch(), new.epoch(), new.nodes());
        *self.ring.write().unwrap() = Arc::new(new);
        Ok(())
    }

    /// `ADDNODE <addr>`: moves the keys `addr` owns in the next ring to it,
    /// then makes it a member. `Ok` only once every node follows the new ring.
    pub async fn add_node(&self, addr: &str) -> Result<(), String> {
        let _change = self.lock_for_change()?;
        // Checked under the lock, so the ring can't change between check and act.
        let old = self.ring();
        let new = old.with_node_added(addr).map_err(|_| format!("ERR {addr} is already a member"))?;
        // Without this, an address with nothing behind it would only fail
        // after every member has frozen keys for it.
        nodes::ping(addr).await.map_err(|e| format!("ERR cannot add {addr}: {e}"))?;
        self.change(&format!("add-node {addr}"), &old, new).await
    }

    /// `REMOVENODE <addr>`: moves every key off `addr`, then drops it from the
    /// ring. Afterwards it owns nothing and can be shut down.
    pub async fn remove_node(&self, addr: &str) -> Result<(), String> {
        let _change = self.lock_for_change()?;
        let old = self.ring();
        if !old.contains(addr) {
            return Err(format!("ERR {addr} is not a member"));
        }
        if old.nodes().len() == 1 {
            return Err(format!("ERR cannot remove {addr}: it is the last node"));
        }
        let new = old.with_node_removed(addr).map_err(|e| format!("ERR {e}"))?;
        self.change(&format!("remove-node {addr}"), &old, new).await
    }

    /// Takes the membership lock, or says another change is running. Never
    /// waits: `cluster-ctl` should fail at once, not queue behind a change.
    fn lock_for_change(&self) -> Result<tokio::sync::MutexGuard<'_, ()>, String> {
        self.change_lock.try_lock().map_err(|_| "ERR another ring change is in progress".to_string())
    }

    /// Moves the cluster from `old` to `new` without losing a write: the
    /// protocol in the README ("Add-node", "Remove-node"). The caller holds
    /// the membership lock.
    ///
    /// 1. Freeze: every member of `old` gets `MRC.FREEZE new`.
    /// 2. Copy: every member of `old` gets `MRC.MIGRATE`.
    /// 3. Flip the destinations (commit point), then the coordinator's ring.
    /// 4. Flip the sources and everyone else.
    ///
    /// An error in steps 1 or 2 aborts: nothing has flipped, so `MRC.UNFREEZE`
    /// puts every node back as it was. From step 3 on it only goes forward.
    async fn change(&self, label: &str, old: &Ring, new: Ring) -> Result<(), String> {
        let _clear = ClearProgress(self);
        let epoch = new.epoch();
        // Every member is a possible source, not only nodes that store keys
        // in a moving arc today: one could take a new key there meanwhile.
        let members: Vec<String> = old.nodes().to_vec();

        // Step 1: freeze.
        self.report(label, "freezing moving keys", 0, 0);
        let mut frozen = Vec::new();
        let mut failures = Vec::new();
        for (node, result) in nodes::on_all(members.clone(), |node| {
            let new = new.clone();
            async move { nodes::freeze(&node, &new).await }
        })
        .await
        {
            match result {
                Ok(count) => frozen.push((node, count)),
                Err(e) => failures.push((node, e)),
            }
        }
        if !failures.is_empty() {
            return Err(self.abort(label, old, &members, "freeze", failures).await);
        }
        let total: u64 = frozen.iter().map(|(_, count)| count).sum();

        // Step 2: copy. Sources run their MIGRATE side by side; each one's
        // keys count as moved when it finishes.
        self.report(label, "copying keys", 0, total);
        let mut copies = tokio::task::JoinSet::new();
        for (node, count) in frozen {
            copies.spawn(async move { (node.clone(), count, nodes::migrate(&node).await) });
        }
        let mut moved = 0;
        let mut failures = Vec::new();
        while let Some(joined) = copies.join_next().await {
            let (node, count, result) = joined.expect("migrate task panicked");
            match result {
                Ok(()) => {
                    moved += count;
                    self.report(label, "copying keys", moved, total);
                }
                Err(e) => failures.push((node, e)),
            }
        }
        if !failures.is_empty() {
            failures.sort_by(|a, b| a.0.cmp(&b.0));
            return Err(self.abort(label, old, &members, "copy", failures).await);
        }

        // Step 3: the commit point. Destinations first, so that by the time
        // anyone is sent to them (by a source's -MOVED, or by a router that
        // fetched the new ring) they already own the keys.
        let destinations: BTreeSet<String> = old.moves(&new).into_iter().map(|m| m.to).collect();
        self.report(label, &format!("installing ring epoch {epoch} on the new owners"), moved, total);
        let refused = push_until_all_done(destinations.iter().cloned(), &new).await;
        if !refused.is_empty() {
            return Err(format!("ERR {label}: new owners refused ring epoch {epoch}: {}", describe(&refused)));
        }
        // From here on, routers that ask get the new ring.
        *self.ring.write().unwrap() = Arc::new(new.clone());

        // Step 4: the sources drop the copies they still hold and start
        // answering -MOVED; then every other node catches up.
        self.report(label, &format!("installing ring epoch {epoch} on the other nodes"), moved, total);
        let rest: BTreeSet<String> =
            old.nodes().iter().chain(new.nodes()).filter(|n| !destinations.contains(*n)).cloned().collect();
        let refused = push_until_all_done(rest, &new).await;
        if !refused.is_empty() {
            return Err(format!("ERR {label}: ring epoch {epoch} is in use, but refused by: {}", describe(&refused)));
        }

        println!("{label}: ring epoch {} -> {epoch} over {:?}, {total} keys moved", old.epoch(), new.nodes());
        Ok(())
    }

    /// Undoes step 1 on every member and returns the error for `cluster-ctl`.
    /// UNFREEZE is harmless on a node that never froze, so every member gets
    /// it. A member that can't be reached keeps its freeze until the next
    /// change; that only delays writes to its moving keys, it loses none.
    async fn abort(
        &self,
        label: &str,
        old: &Ring,
        members: &[String],
        step: &str,
        failures: Vec<(String, PushError)>,
    ) -> String {
        self.report(label, &format!("{step} failed, unfreezing"), 0, 0);
        let still_frozen: Vec<String> = nodes::on_all(members.to_vec(), |node| async move { nodes::unfreeze(&node).await })
            .await
            .into_iter()
            .filter_map(|(node, result)| result.err().map(|e| format!("{node} {e}")))
            .collect();
        let mut message = format!(
            "ERR {label} aborted, ring stays at epoch {}: {step} failed on {}",
            old.epoch(),
            describe(&failures)
        );
        if !still_frozen.is_empty() {
            message.push_str(&format!(" (could not unfreeze: {})", still_frozen.join(", ")));
        }
        eprintln!("{message}");
        message
    }

    /// Sets the progress `STATUS` shows.
    fn report(&self, label: &str, phase: &str, keys_moved: u64, keys_total: u64) {
        self.set_progress(Some(Progress { phase: format!("{label}: {phase}"), keys_moved, keys_total }));
    }
}

/// Clears the progress when a change ends, on every return path.
struct ClearProgress<'a>(&'a Coordinator);

impl Drop for ClearProgress<'_> {
    fn drop(&mut self) {
        self.0.set_progress(None);
    }
}

/// [`nodes::push_until_done`] on every node at once. Returns the nodes that
/// refused (retrying can't fix those).
async fn push_until_all_done(targets: impl IntoIterator<Item = String>, ring: &Ring) -> Vec<(String, PushError)> {
    nodes::on_all(targets, |node| {
        let ring = ring.clone();
        async move { nodes::push_until_done(&node, &ring).await }
    })
    .await
    .into_iter()
    .filter_map(|(node, result)| result.err().map(|e| (node, e)))
    .collect()
}

/// `node1 error1, node2 error2` for error messages.
fn describe(failures: &[(String, PushError)]) -> String {
    failures.iter().map(|(node, e)| format!("{node} {e}")).collect::<Vec<_>>().join(", ")
}
