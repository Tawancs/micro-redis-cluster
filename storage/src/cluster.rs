//! What this storage node knows about the cluster: who it is, and which ring
//! it currently believes in.
//!
//! The node never trusts the router to send it only its own keys. Before every
//! keyed command it asks this view "do I own this key?", and refuses with
//! `-MOVED <epoch>` if not. The router reacts to that by fetching a newer ring
//! and retrying somewhere else.

use std::sync::{Arc, RwLock};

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