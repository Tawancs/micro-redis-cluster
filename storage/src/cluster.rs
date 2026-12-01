//! What this storage node knows about the cluster: who it is, and which ring
//! it currently believes in.
//!
//! The node never trusts the router to send it only its own keys. Before every
//! keyed command it asks this view "do I own this key?", and refuses with
//! `-MOVED <epoch>` if not. The router reacts to that by fetching a newer ring
//! and retrying somewhere else.
//!
//! During a migration the view also holds a *pending* ring (set by
//! `MRC.FREEZE`). Keys this node owns now but not in the pending ring are
//! "frozen": they can still be read, but writes get `-TRYAGAIN` until the new
//! ring is installed with `MRC.SETRING`.

use std::sync::{Arc, RwLock};

use bytes::Bytes;
use common::Ring;

/// The only namespace the cluster uses. The router answers SELECT itself, so
/// keys always land in DB 0, and migration only ever looks there.
pub const CLUSTER_DB: usize = 0;

/// Shared by every connection task on this node.
///
/// `RwLock` because every keyed command reads it but only `MRC.SETRING`
/// writes it. It is `std::sync`, not `tokio::sync`, because we only hold it
/// around quick, synchronous work and never across an `.await`.
pub type SharedView = Arc<RwLock<NodeView>>;

#[derive(Debug)]
pub struct NodeView {
    self_addr: String,
    /// The ring this node currently follows. Starts empty, so a fresh node owns nothing.
    ring: Ring,
    /// The ring a running migration is moving to, set by `MRC.FREEZE` and
    /// cleared by `MRC.SETRING` or `MRC.UNFREEZE`. `None` when nothing moves.
    pending: Option<Ring>,
}

/// What happened when someone tried to install a ring.
#[derive(Debug, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The ring was newer than ours and is now in use.
    Installed,
    /// Same epoch as ours: nothing to do (e.g. a coordinator retry).
    AlreadyCurrent,
    /// Older than ours: ignored, so a delayed message can't roll us back.
    Stale { current: u64 },
}

/// What happened when the coordinator asked us to freeze for a new ring.
#[derive(Debug, PartialEq, Eq)]
pub enum FreezeOutcome {
    /// The pending ring is now recorded (or it was already, a retry).
    Frozen,
    /// Refused: the reason goes back to the coordinator as an error.
    Refused(String),
}

impl NodeView {
    /// A fresh node: knows its own address, has the empty ring at epoch 0.
    pub fn new(self_addr: impl Into<String>) -> Self {
        NodeView { self_addr: self_addr.into(), ring: Ring::default(), pending: None }
    }

    /// Same as [`NodeView::new`], wrapped ready to share between tasks.
    pub fn shared(self_addr: impl Into<String>) -> SharedView {
        Arc::new(RwLock::new(NodeView::new(self_addr)))
    }

    /// A view whose ring holds only this node, so it owns every key.
    /// Handy for tests, or for running one node on its own.
    pub fn single_node(self_addr: impl Into<String>) -> SharedView {
        let self_addr = self_addr.into();
        let ring = Ring::new(1, 1, [self_addr.clone()]);
        Arc::new(RwLock::new(NodeView { self_addr, ring, pending: None }))
    }

    pub fn self_addr(&self) -> &str {
        &self.self_addr
    }

    pub fn ring(&self) -> &Ring {
        &self.ring
    }

    pub fn epoch(&self) -> u64 {
        self.ring.epoch()
    }

    /// The ring a running migration is moving to, if any.
    pub fn pending(&self) -> Option<&Ring> {
        self.pending.as_ref()
    }

    /// True if this node owns `key` now but a running migration moves it to
    /// another node. Writes to such a key must wait (`-TRYAGAIN`).
    pub fn is_frozen(&self, key: &[u8]) -> bool {
        match &self.pending {
            Some(pending) => {
                self.ring.is_owner(key, &self.self_addr) && !pending.is_owner(key, &self.self_addr)
            }
            None => false,
        }
    }

    /// `Ok(())` if this node owns `key` in its current ring, otherwise the
    /// error message to send back (`MOVED <epoch>`, sent as `-MOVED <epoch>`).
    ///
    /// Only meaningful while you still hold the lock you read `self` through:
    /// the caller must do the read or write under that same guard.
    pub fn check_owner(&self, key: &[u8]) -> Result<(), String> {
        if self.ring.is_owner(key, &self.self_addr) {
            Ok(())
        } else {
            Err(moved_error(self.ring.epoch()))
        }
    }

    /// Like [`NodeView::check_owner`], but for a write: a key that is ours
    /// but frozen is refused with `TRYAGAIN` (sent as `-TRYAGAIN`).
    ///
    /// MOVED wins over TRYAGAIN: a key that isn't ours at all is never frozen.
    pub fn check_writable(&self, key: &[u8]) -> Result<(), String> {
        self.check_owner(key)?;
        if self.is_frozen(key) {
            return Err(TRYAGAIN.to_string());
        }
        Ok(())
    }

    /// Records `ring` as the pending ring, which freezes every key that moves
    /// away from this node in it.
    ///
    /// The pending ring must be newer than the current one. The same pending
    /// ring again is a harmless retry. A *different* pending ring while one is
    /// already set is refused: only one change runs at a time.
    pub fn freeze(&mut self, ring: Ring) -> FreezeOutcome {
        let current = self.ring.epoch();
        if ring.epoch() <= current {
            return FreezeOutcome::Refused(format!(
                "ERR stale freeze: epoch {} is not newer than current epoch {current}",
                ring.epoch()
            ));
        }
        match &self.pending {
            Some(pending) if *pending == ring => FreezeOutcome::Frozen,
            Some(pending) => FreezeOutcome::Refused(format!(
                "ERR already frozen for epoch {}",
                pending.epoch()
            )),
            None => {
                self.pending = Some(ring);
                FreezeOutcome::Frozen
            }
        }
    }

    /// Drops the pending ring, so frozen keys take writes again. Used to abort
    /// a change before its commit point. Returns whether anything was frozen.
    pub fn unfreeze(&mut self) -> bool {
        self.pending.take().is_some()
    }

    /// Installs `ring` only if its epoch is newer than the current one.
    ///
    /// Installing a ring finishes any migration up to that epoch, so the
    /// pending ring is dropped and frozen keys are no longer frozen (they now
    /// belong to someone else, and get `-MOVED`).
    pub fn install_ring(&mut self, ring: Ring) -> InstallOutcome {
        let current = self.ring.epoch();
        if ring.epoch() > current {
            if self.pending.as_ref().is_some_and(|p| p.epoch() <= ring.epoch()) {
                self.pending = None;
            }
            self.ring = ring;
            InstallOutcome::Installed
        } else if ring.epoch() == current {
            InstallOutcome::AlreadyCurrent
        } else {
            InstallOutcome::Stale { current }
        }
    }
}

/// Runs `f` only if this node owns every key in `keys`, and keeps holding the
/// ring's read lock until `f` returns.
///
/// Every keyed command touches data through this. `MRC.SETRING` needs the
/// write lock, so it can only happen before the check or after `f` is done,
/// never in between. Without that, a ring change could land right after we
/// said "yes, I own this key" and the write would go to a node that no longer
/// owns it (rule 3 in the roadmap).
///
/// `f` is a plain closure, not async, so it can't `.await` while holding the
/// lock. Lock order is always ring first, then namespace (inside `f`).
pub fn with_owned_keys<R>(view: &SharedView, keys: &[Bytes], f: impl FnOnce() -> R) -> Result<R, String> {
    let view = view.read().unwrap();
    for key in keys {
        view.check_owner(key)?;
    }
    Ok(f())
    // `view` (the read guard) is dropped here, after `f` has finished.
}

/// Same as [`with_owned_keys`], but for commands that change data: every key
/// must also not be frozen by a running migration.
///
/// The frozen check happens under the same read lock as `f`, and `MRC.FREEZE`
/// needs the write lock. So a write either finishes before the freeze (and is
/// in the data that `MRC.MIGRATE` copies) or starts after it and is refused.
/// That is what makes sure no acknowledged write is left behind.
pub fn with_writable_keys<R>(view: &SharedView, keys: &[Bytes], f: impl FnOnce() -> R) -> Result<R, String> {
    let view = view.read().unwrap();
    for key in keys {
        view.check_writable(key)?;
    }
    Ok(f())
}

/// The error a node sends for a write to a frozen key. The command did
/// nothing, so the router can sleep briefly and send it again.
pub const TRYAGAIN: &str = "TRYAGAIN";

/// The error a node sends for a key it doesn't own.
pub fn moved_error(epoch: u64) -> String {
    format!("MOVED {epoch}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";

    /// First key (key0, key1, ...) whose owner in `ring` is `addr`.
    fn key_owned_by(ring: &Ring, addr: &str) -> Vec<u8> {
        (0..)
            .map(|i| format!("key{i}").into_bytes())
            .find(|k| ring.is_owner(k, addr))
            .unwrap()
    }

    #[test]
    fn test_fresh_node_owns_nothing() {
        let view = NodeView::new(A);
        assert_eq!(view.epoch(), 0);
        assert_eq!(view.check_owner(b"foo"), Err("MOVED 0".to_string()));
    }

    #[test]
    fn test_accepts_own_key_and_refuses_others() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(1, 128, [A, B]));

        let mine = key_owned_by(view.ring(), A);
        let theirs = key_owned_by(view.ring(), B);
        assert_eq!(view.check_owner(&mine), Ok(()));
        assert_eq!(view.check_owner(&theirs), Err("MOVED 1".to_string()));
    }

    #[test]
    fn test_with_owned_keys_refuses_if_any_key_is_not_ours() {
        let view = NodeView::shared(A);
        view.write().unwrap().install_ring(Ring::new(1, 128, [A, B]));
        let mine = Bytes::from(key_owned_by(view.read().unwrap().ring(), A));
        let theirs = Bytes::from(key_owned_by(view.read().unwrap().ring(), B));

        assert_eq!(with_owned_keys(&view, std::slice::from_ref(&mine), || "ran"), Ok("ran"));
        assert_eq!(with_owned_keys(&view, &[mine, theirs], || "ran"), Err("MOVED 1".to_string()));
    }

    #[test]
    fn test_ring_cannot_change_while_a_command_runs() {
        let view = NodeView::single_node(A);
        with_owned_keys(&view, &[Bytes::from("k")], || {
            // This is where the read or write happens. A SETRING needs the
            // write lock, and it can't get it until we're done.
            assert!(view.try_write().is_err());
        })
        .unwrap();
        // Once the command is finished, the ring can change again.
        assert!(view.try_write().is_ok());
    }

    #[test]
    fn test_freeze_blocks_writes_to_moving_keys_only() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(1, 128, [A]));
        let new_ring = Ring::new(2, 128, [A, B]);
        let staying = key_owned_by(&new_ring, A);
        let moving = key_owned_by(&new_ring, B);

        assert_eq!(view.freeze(new_ring), FreezeOutcome::Frozen);
        assert!(view.is_frozen(&moving));
        assert!(!view.is_frozen(&staying));

        // Writes: the moving key waits, the staying key is untouched.
        assert_eq!(view.check_writable(&moving), Err("TRYAGAIN".to_string()));
        assert_eq!(view.check_writable(&staying), Ok(()));
        // Reads of a frozen key are still served.
        assert_eq!(view.check_owner(&moving), Ok(()));

        // Unfreezing gives the moving key back its writes.
        assert!(view.unfreeze());
        assert_eq!(view.check_writable(&moving), Ok(()));
        assert!(!view.unfreeze());
    }

    #[test]
    fn test_moved_wins_over_tryagain() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(1, 128, [A, B]));
        let theirs = key_owned_by(view.ring(), B);
        view.freeze(Ring::new(2, 128, [B]));
        // Not ours in the current ring: MOVED, not TRYAGAIN.
        assert_eq!(view.check_writable(&theirs), Err("MOVED 1".to_string()));
    }

    #[test]
    fn test_freeze_retry_is_ok_but_a_second_change_is_refused() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(1, 128, [A]));
        assert_eq!(view.freeze(Ring::new(2, 128, [A, B])), FreezeOutcome::Frozen);
        // The coordinator retrying the same freeze: fine.
        assert_eq!(view.freeze(Ring::new(2, 128, [A, B])), FreezeOutcome::Frozen);
        // A different change while one is running: refused.
        assert!(matches!(view.freeze(Ring::new(2, 128, [A, C])), FreezeOutcome::Refused(e) if e.starts_with("ERR already frozen")));
        assert_eq!(view.pending(), Some(&Ring::new(2, 128, [A, B])));
    }

    #[test]
    fn test_freeze_must_be_newer_than_the_current_ring() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(3, 128, [A]));
        for epoch in [2, 3] {
            assert!(matches!(view.freeze(Ring::new(epoch, 128, [A, B])), FreezeOutcome::Refused(e) if e.starts_with("ERR stale freeze")));
        }
        assert_eq!(view.pending(), None);
    }

    #[test]
    fn test_with_writable_keys_refuses_frozen_keys() {
        let view = NodeView::shared(A);
        view.write().unwrap().install_ring(Ring::new(1, 128, [A]));
        let new_ring = Ring::new(2, 128, [A, B]);
        let staying = Bytes::from(key_owned_by(&new_ring, A));
        let moving = Bytes::from(key_owned_by(&new_ring, B));
        view.write().unwrap().freeze(new_ring);

        assert_eq!(with_writable_keys(&view, std::slice::from_ref(&staying), || "ran"), Ok("ran"));
        assert_eq!(with_writable_keys(&view, std::slice::from_ref(&moving), || "ran"), Err("TRYAGAIN".to_string()));
        // Reads go through with_owned_keys and still work.
        assert_eq!(with_owned_keys(&view, &[moving], || "ran"), Ok("ran"));
    }

    #[test]
    fn test_installing_the_new_ring_ends_the_freeze() {
        let mut view = NodeView::new(A);
        view.install_ring(Ring::new(1, 128, [A]));
        let new_ring = Ring::new(2, 128, [A, B]);
        let moving = key_owned_by(&new_ring, B);
        view.freeze(new_ring.clone());

        assert_eq!(view.install_ring(new_ring), InstallOutcome::Installed);
        assert_eq!(view.pending(), None);
        assert!(!view.is_frozen(&moving));
        // The key moved away, so it is MOVED now, not TRYAGAIN.
        assert_eq!(view.check_writable(&moving), Err("MOVED 2".to_string()));
    }

    #[test]
    fn test_only_newer_epoch_is_installed() {
        let mut view = NodeView::new(A);
        assert_eq!(view.install_ring(Ring::new(2, 128, [A])), InstallOutcome::Installed);

        // Same epoch again (a retry) changes nothing.
        assert_eq!(view.install_ring(Ring::new(2, 128, [A, B])), InstallOutcome::AlreadyCurrent);
        assert_eq!(view.ring().nodes(), [A]);

        // An older ring arriving late is ignored.
        assert_eq!(view.install_ring(Ring::new(1, 128, [B])), InstallOutcome::Stale { current: 2 });
        assert_eq!(view.epoch(), 2);
        assert_eq!(view.ring().nodes(), [A]);
    }
}