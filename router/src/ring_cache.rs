//! The router's copy of the ring, fetched from the coordinator.

use std::io;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use common::{Client, Ring};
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
}

impl RingCache {
    /// A cache that starts with `ring` (tests use this to start with any ring).
    pub fn new(coordinator: impl Into<String>, ring: Ring) -> Self {
        RingCache {
            coordinator: coordinator.into(),
            ring: RwLock::new(Arc::new(ring)),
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
}
