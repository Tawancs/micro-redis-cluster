//! The router's copy of the ring, fetched from the coordinator.

use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common::{Client, Ring};
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, timeout};

/// How long the coordinator gets to accept the connection and to answer.
const COORDINATOR_TIMEOUT: Duration = Duration::from_secs(2);

/// How long startup keeps trying a coordinator that isn't up yet.
const STARTUP_WAIT: Duration = Duration::from_secs(10);

/// Asks the coordinator for its ring (`RING`).
pub async fn fetch_ring(coordinator: &str) -> io::Result<Ring> {
    let ask = async {
        let mut client = Client::connect(coordinator).await?;
        client.command(["RING"]).await
    };
    let reply = match timeout(COORDINATOR_TIMEOUT, ask).await {
        Ok(reply) => reply?,
        Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "coordinator did not answer in time")),
    };
    Ring::from_frame(&reply)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("bad RING reply {reply:?}: {e}")))
}

/// The ring every client connection of this router routes with.
///
/// Shared by all connections. Each command takes a snapshot with
/// [`RingCache::current`] and routes with it, so a ring swapped in meanwhile
/// never changes the owner halfway through one command.
pub struct RingCache {
    coordinator: String,
    ring: RwLock<Arc<Ring>>,
    /// Held while asking the coordinator, so that when many connections hit
    /// `MOVED` at once, only one of them asks.
    refreshing: Mutex<()>,
}

impl RingCache {
    /// A cache that starts with `ring` (tests use this to start with any ring).
    pub fn new(coordinator: impl Into<String>, ring: Ring) -> Self {
        RingCache {
            coordinator: coordinator.into(),
            ring: RwLock::new(Arc::new(ring)),
            refreshing: Mutex::new(()),
        }
    }

    /// Fetches the first ring, waiting up to 10s for the coordinator to come up.
    pub async fn connect(coordinator: impl Into<String>) -> io::Result<Self> {
        let coordinator = coordinator.into();
        let deadline = Instant::now() + STARTUP_WAIT;
        loop {
            match fetch_ring(&coordinator).await {
                Ok(ring) => return Ok(RingCache::new(coordinator, ring)),
                Err(e) if Instant::now() >= deadline => {
                    return Err(io::Error::new(e.kind(), format!("cannot get the ring from {coordinator}: {e}")));
                }
                Err(_) => sleep(Duration::from_millis(100)).await,
            }
        }
    }

    pub fn coordinator(&self) -> &str {
        &self.coordinator
    }

    /// The ring to route with right now.
    pub fn current(&self) -> Arc<Ring> {
        Arc::clone(&self.ring.read().unwrap())
    }

    /// Makes sure this router has a ring at least as new as `epoch` (the
    /// epoch a node sent with `-MOVED <epoch>`), asking the coordinator if it
    /// doesn't. Returns the ring to retry with.
    ///
    /// - Never goes back to an older ring.
    /// - If we already have `epoch` or newer, the node is the one behind (it
    ///   hasn't been given the new ring yet), so there is nothing to fetch.
    /// - If the coordinator is down or still has the old ring (it tells the
    ///   nodes first and updates itself last), we keep the ring we have; the
    ///   caller backs off and tries again.
    pub async fn refresh(&self, epoch: u64) -> Arc<Ring> {
        let _one_at_a_time = self.refreshing.lock().await;
        // Whoever held the lock before us may already have fetched it.
        let current = self.current();
        if current.epoch() >= epoch {
            return current;
        }

        match fetch_ring(&self.coordinator).await {
            Ok(ring) if ring.epoch() > current.epoch() => {
                println!("ring epoch {} -> {} from coordinator {}", current.epoch(), ring.epoch(), self.coordinator);
                let ring = Arc::new(ring);
                *self.ring.write().unwrap() = Arc::clone(&ring);
                ring
            }
            Ok(_) => current,
            Err(e) => {
                eprintln!("cannot refresh the ring from coordinator {}: {e}", self.coordinator);
                current
            }
        }
    }

    /// Asks the coordinator for its ring even though no node told us about a
    /// newer epoch: a node on our ring (epoch `seen`) can't be reached, which
    /// usually means it was removed while we weren't looking. If another
    /// connection already fetched a ring newer than `seen` meanwhile, that one
    /// is used and the coordinator isn't asked again.
    pub async fn refetch(&self, seen: u64) -> Arc<Ring> {
        // "Make sure we have something newer than `seen`" is exactly refresh.
        self.refresh(seen + 1).await
    }
}
