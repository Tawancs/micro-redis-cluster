//! What the coordinator remembers.

use std::sync::{Arc, RwLock};

use common::Ring;

/// The coordinator's shared state, one per process.
pub struct Coordinator {
    /// The authoritative ring. An `Arc` inside the lock so a reader can take
    /// a snapshot and drop the lock at once, even if it then does network I/O.
    ring: RwLock<Arc<Ring>>,
}

impl Coordinator {
    pub fn new(ring: Ring) -> Self {
        Coordinator { ring: RwLock::new(Arc::new(ring)) }
    }

    /// The current ring.
    pub fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap())
    }
}
