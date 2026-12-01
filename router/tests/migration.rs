//! The router while keys migrate: frozen keys, nodes that disappear, and
//! whole add-node / remove-node changes under traffic.

mod support;

use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Client, Frame, Ring};

use support::{args, cluster, dead_addr, key_owned_by, start_coordinator, start_node, start_stale_router};

/// Helper: sends a ring command (`MRC.FREEZE`, ...) straight to a node.
async fn send_ring(node: &str, cmd: &'static str, ring: &Ring) -> Frame {
    let mut client = Client::connect(node).await.unwrap();
    let mut request = vec![Bytes::from(cmd)];
    request.extend(ring.to_args());
    client.command(request).await.unwrap()
}

#[tokio::test]
async fn test_write_to_a_frozen_key_waits_instead_of_failing() {
    let c = cluster(1).await;
    let a = c.nodes[0].clone();
    // Freeze A for a ring that gives some of its keys to another node.
    let next = Ring::new(2, 64, [a.clone(), dead_addr().await]);
    let other = next.nodes().iter().find(|n| **n != a).unwrap().clone();
    let moving = key_owned_by(&next, &other);
    let staying = key_owned_by(&next, &a);
    assert!(matches!(send_ring(&a, "MRC.FREEZE", &next).await, Frame::Integer(_)));

    let mut client = Client::connect(&c.router).await.unwrap();
    // Keys that don't move are not held up.
    assert_eq!(client.command(args(&["SET", &staying, "s"])).await.unwrap(), Frame::ok());

    // The moving key gets -TRYAGAIN from A until the freeze ends. The router
    // keeps retrying, so the client only sees a slower +OK.
    let unfreeze_after = Duration::from_millis(300);
    let late_a = a.clone();
    tokio::spawn(async move {
        tokio::time::sleep(unfreeze_after).await;
        let mut client = Client::connect(&late_a).await.unwrap();
        client.command(["MRC.UNFREEZE"]).await.unwrap();
    });
    let started = Instant::now();
    assert_eq!(client.command(args(&["RPUSH", &moving, "x"])).await.unwrap(), Frame::Integer(1));
    assert!(started.elapsed() >= unfreeze_after);
    // Retried, not run twice.
    assert_eq!(client.command(args(&["LLEN", &moving])).await.unwrap(), Frame::Integer(1));
}

/// Helper: a "node" that reads each request and hangs up without answering,
/// like a node that went away while the router was talking to it.
async fn start_vanishing_node() -> String {
    use tokio::io::AsyncReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 1024];
            let _ = socket.read(&mut buf).await;
        }
    });
    addr
}

#[tokio::test]
async fn test_router_refetches_the_ring_when_a_removed_node_is_gone() {
    for gone in [dead_addr().await, start_vanishing_node().await] {
        let a = start_node().await;
        // The cluster is at a new epoch without `gone` (it was removed and
        // shut down); the router still has a ring with it.
        let old = Ring::new(1, 64, [a.clone(), gone.clone()]);
        let new = Ring::new(2, 64, [a.clone()]);
        let coordinator = start_coordinator(new).await;
        let router = start_stale_router(&coordinator, old.clone()).await;

        // No node can tell this router about epoch 2 with a -MOVED: the one
        // it asks isn't there. It has to go and fetch the ring itself.
        let mut client = Client::connect(&router).await.unwrap();
        let key = key_owned_by(&old, &gone);
        assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::ok(), "{gone}");
        assert_eq!(client.command(args(&["GET", &key])).await.unwrap(), Frame::bulk("v"));
        let on_a = key_owned_by(&old, &a);
        assert_eq!(client.command(args(&["EXISTS", &key, &on_a])).await.unwrap(), Frame::Integer(1));
    }
}
