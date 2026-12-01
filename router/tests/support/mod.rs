//! Helpers shared by the router's integration tests: real storage nodes, a
//! coordinator and routers on random ports, wired up the same way
//! `scripts/cluster.sh` does it.

// Each test file uses a different subset of these.
#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{Client, Frame, Ring};
use coordinator::{nodes, state::Coordinator};
use router::{ring_cache::RingCache, session::DEFAULT_RETRY_BUDGET};
use storage::{cluster::NodeView, db::Db};
use tokio::net::TcpListener;

/// A whole cluster in one test.
pub struct TestCluster {
    pub nodes: Vec<String>,
    /// The ring the coordinator started with (epoch 1).
    pub ring: Ring,
    pub coordinator: String,
    pub router: String,
}

/// Helper: starts a fresh storage node (empty ring) and returns its address.
pub async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(addr.clone())));
    addr
}

/// Helper: gives a node a ring with MRC.SETRING, bypassing the coordinator.
pub async fn set_ring(node: &str, ring: &Ring) {
    let mut client = Client::connect(node).await.unwrap();
    let mut args = vec![Bytes::from("MRC.SETRING")];
    args.extend(ring.to_args());
    assert_eq!(client.command(args).await.unwrap(), Frame::ok());
}

/// Helper: starts a coordinator with `ring` the way its `main` does (push to
/// the nodes, then listen) and returns its address.
pub async fn start_coordinator(ring: Ring) -> String {
    nodes::push_initial(&ring).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(coordinator::server::run(listener, Arc::new(Coordinator::new(ring))));
    addr
}

/// Helper: starts a router that gets its ring from `coordinator`, as `main`
/// does, and returns its address.
pub async fn start_router(coordinator: &str) -> String {
    let ring = RingCache::connect(coordinator).await.unwrap();
    serve_router(ring, DEFAULT_RETRY_BUDGET).await
}

/// Helper: starts a router that routes with `ring` and whose coordinator
/// isn't running, so it can never learn a different ring. It gives up on a
/// command after 1 s instead of 20 s, so tests where retrying can't help
/// stay quick.
pub async fn start_router_with_ring(ring: Ring) -> String {
    serve_router(RingCache::new(dead_addr().await, ring), Duration::from_secs(1)).await
}

/// Helper: starts a router that asks `coordinator` for rings, but starts
/// with `ring`, as if it had been paused while the cluster moved on.
pub async fn start_stale_router(coordinator: &str, ring: Ring) -> String {
    serve_router(RingCache::new(coordinator, ring), DEFAULT_RETRY_BUDGET).await
}

async fn serve_router(ring: RingCache, retry_budget: Duration) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(router::server::run(listener, Arc::new(ring), retry_budget));
    addr
}

/// Helper: an address with nothing listening on it.
pub async fn dead_addr() -> String {
    TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string()
}

/// Helper: a command as owned bytes, so keys built at runtime can be used.
pub fn args(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
}

/// Helper: first key (key0, key1, ...) that `ring` gives to `node`.
pub fn key_owned_by(ring: &Ring, node: &str) -> String {
    (0..).map(|i| format!("key{i}")).find(|k| ring.is_owner(k.as_bytes(), node)).unwrap()
}

/// Helper: `n` nodes, a coordinator giving them ring epoch 1, and a router.
pub async fn cluster(n: usize) -> TestCluster {
    let mut nodes = Vec::new();
    for _ in 0..n {
        nodes.push(start_node().await);
    }
    let ring = Ring::new(1, 64, nodes.clone());
    let coordinator = start_coordinator(ring.clone()).await;
    let router = start_router(&coordinator).await;
    TestCluster { nodes, ring, coordinator, router }
}

/// Helper: the number a node reports for MRC.KEYCOUNT.
pub async fn key_count(node: &str) -> i64 {
    let mut client = Client::connect(node).await.unwrap();
    match client.command(["MRC.KEYCOUNT"]).await.unwrap() {
        Frame::Integer(n) => n,
        other => panic!("MRC.KEYCOUNT on {node} replied {other:?}"),
    }
}
