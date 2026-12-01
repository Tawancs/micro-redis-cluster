//! Routers whose ring is out of date: they must catch up, not error.
//! The in-process version of the stale-router check in ROADMAP Step 4.

mod support;

use std::time::Duration;

use bytes::Bytes;
use common::{Client, Frame, Ring};

use support::{
    args, key_count, key_owned_by, set_ring, start_coordinator, start_node, start_router, start_router_with_ring,
};

/// Helper: `SETRING` on the coordinator, which pushes the ring to the nodes.
async fn coordinator_set_ring(coordinator: &str, ring: &Ring) {
    let mut client = Client::connect(coordinator).await.unwrap();
    let mut request = vec![Bytes::from("SETRING")];
    request.extend(ring.to_args());
    assert_eq!(client.command(request).await.unwrap(), Frame::ok());
}

#[tokio::test]
async fn test_stale_router_refetches_and_retries() {
    let (a, b, c) = (start_node().await, start_node().await, start_node().await);
    let ring1 = Ring::new(1, 64, [a.clone(), b.clone()]);
    let coordinator = start_coordinator(ring1.clone()).await;
    let router = start_router(&coordinator).await; // has epoch 1

    // Epoch 2 adds C. The router isn't told; it finds out from a MOVED.
    let ring2 = Ring::new(2, 64, [a.clone(), b.clone(), c.clone()]);
    coordinator_set_ring(&coordinator, &ring2).await;

    let mut client = Client::connect(&router).await.unwrap();
    let key = key_owned_by(&ring2, &c);
    assert_ne!(ring1.owner(key.as_bytes()), Some(c.as_str()));
    assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::ok());
    assert_eq!(key_count(&c).await, 1);
    assert_eq!(client.command(args(&["GET", &key])).await.unwrap(), Frame::bulk("v"));

    // EXISTS with keys on several nodes works with the new ring as well.
    let on_a = key_owned_by(&ring2, &a);
    client.command(args(&["SET", &on_a, "v"])).await.unwrap();
    assert_eq!(client.command(args(&["EXISTS", &on_a, &key, "nope"])).await.unwrap(), Frame::Integer(2));
}

#[tokio::test]
async fn test_many_clients_on_a_stale_router_all_succeed() {
    let (a, b) = (start_node().await, start_node().await);
    let coordinator = start_coordinator(Ring::new(1, 64, [a.clone()])).await;
    let router = start_router(&coordinator).await;
    coordinator_set_ring(&coordinator, &Ring::new(2, 64, [a.clone(), b.clone()])).await;

    // 20 clients hit MOVED at about the same time; every command must succeed.
    let mut tasks = Vec::new();
    for c in 0..20 {
        let router = router.clone();
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&router).await.unwrap();
            for i in 0..20 {
                let key = format!("c{c}-{i}");
                assert_eq!(client.command(args(&["SET", &key, &key])).await.unwrap(), Frame::ok());
                assert_eq!(client.command(args(&["GET", &key])).await.unwrap(), Frame::bulk(key));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(key_count(&a).await + key_count(&b).await, 400);
    assert!(key_count(&b).await > 0);
}

#[tokio::test]
async fn test_router_waits_for_a_node_that_is_behind() {
    let (a, b) = (start_node().await, start_node().await);
    // The router already has epoch 2, which gives B some keys, but B is still
    // on epoch 0 (owns nothing), as if the coordinator hadn't reached it yet.
    let ring2 = Ring::new(2, 64, [a.clone(), b.clone()]);
    set_ring(&a, &ring2).await;
    let router = start_router_with_ring(ring2.clone()).await;

    let late_b = b.clone();
    let late_ring = ring2.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        set_ring(&late_b, &late_ring).await;
    });

    // B answers MOVED 0. Our ring is newer, so the router just waits a little
    // and retries until B catches up.
    let mut client = Client::connect(&router).await.unwrap();
    let key = key_owned_by(&ring2, &b);
    assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::ok());
    assert_eq!(key_count(&b).await, 1);
}
