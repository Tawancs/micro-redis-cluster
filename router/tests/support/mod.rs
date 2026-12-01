//! Helpers shared by the router's integration tests: real storage nodes and
//! routers on random ports, wired up the same way `scripts/cluster.sh` does it.

// Each test file uses a different subset of these.
#![allow(dead_code)]

use std::sync::Arc;

use bytes::Bytes;
use common::{Client, Frame, Ring};
use storage::{cluster::NodeView, db::Db};
use tokio::net::TcpListener;

/// Helper: starts a fresh storage node (empty ring) and returns its address.
pub async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(addr.clone())));
    addr
}

/// Helper: gives a node a ring with MRC.SETRING, as cluster.sh does.
pub async fn set_ring(node: &str, ring: &Ring) {
    let mut client = Client::connect(node).await.unwrap();
    let mut args = vec![Bytes::from("MRC.SETRING")];
    args.extend(ring.to_args());
    assert_eq!(client.command(args).await.unwrap(), Frame::ok());
}

/// Helper: starts a router using `ring` and returns its address.
pub async fn start_router(ring: Ring) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(router::server::run(listener, Arc::new(ring)));
    addr
}

/// Helper: a command as owned bytes, so keys built at runtime can be used.
pub fn args(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
}

/// Helper: first key (key0, key1, ...) that `ring` gives to `node`.
pub fn key_owned_by(ring: &Ring, node: &str) -> String {
    (0..).map(|i| format!("key{i}")).find(|k| ring.is_owner(k.as_bytes(), node)).unwrap()
}

/// Helper: `n` nodes sharing one ring, and a router using the same ring.
pub async fn cluster(n: usize) -> (Vec<String>, Ring, String) {
    let mut nodes = Vec::new();
    for _ in 0..n {
        nodes.push(start_node().await);
    }
    let ring = Ring::new(1, 64, nodes.clone());
    for node in &nodes {
        set_ring(node, &ring).await;
    }
    let router = start_router(ring.clone()).await;
    (nodes, ring, router)
}

/// Helper: the number a node reports for MRC.KEYCOUNT.
pub async fn key_count(node: &str) -> i64 {
    let mut client = Client::connect(node).await.unwrap();
    match client.command(["MRC.KEYCOUNT"]).await.unwrap() {
        Frame::Integer(n) => n,
        other => panic!("MRC.KEYCOUNT on {node} replied {other:?}"),
    }
}
