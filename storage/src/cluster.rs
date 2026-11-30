//! What this storage node knows about the cluster: who it is, and which ring
//! it currently believes in.
//!
//! The node never trusts the router to send it only its own keys. Before every
//! keyed command it asks this view "do I own this key?", and refuses with
//! `-MOVED <epoch>` if not. The router reacts to that by fetching a newer ring
//! and retrying somewhere else.

use std::sync::{Arc, RwLock};

use bytes::Bytes;
use common::Ring;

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

impl NodeView {
    /// A fresh node: knows its own address, has the empty ring at epoch 0.
    pub fn new(self_addr: impl Into<String>) -> Self {
        NodeView { self_addr: self_addr.into(), ring: Ring::default() }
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
        Arc::new(RwLock::new(NodeView { self_addr, ring }))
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

    /// Installs `ring` only if its epoch is newer than the current one.
    pub fn install_ring(&mut self, ring: Ring) -> InstallOutcome {
        let current = self.ring.epoch();
        if ring.epoch() > current {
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

/// The error a node sends for a key it doesn't own.
pub fn moved_error(epoch: u64) -> String {
    format!("MOVED {epoch}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";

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

        assert_eq!(with_owned_keys(&view, &[mine.clone()], || "ran"), Ok("ran"));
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