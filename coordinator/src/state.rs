//! What the coordinator remembers.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex, RwLock};

use common::Ring;
use tokio::sync::Mutex;

use crate::nodes::push_to_all;

/// How far the running ring change has got, for `STATUS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    /// What the change is doing right now, e.g. "pushing ring epoch 2".
    pub phase: String,
    /// Keys copied to their new owner so far, and how many have to move.
    /// Both stay 0 until Step 7 moves keys.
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
    /// Held for the whole of a ring change, so two changes never overlap.
    /// Step 7's ADDNODE / REMOVENODE take it too.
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
        let _change = self
            .change_lock
            .try_lock()
            .map_err(|_| "ERR another ring change is in progress".to_string())?;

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
}
