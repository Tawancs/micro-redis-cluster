//! The router while keys migrate: frozen keys, nodes that disappear, and
//! whole add-node / remove-node changes under traffic.

mod support;

use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Client, Frame, Ring};

use support::{args, cluster, dead_addr, key_owned_by};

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
