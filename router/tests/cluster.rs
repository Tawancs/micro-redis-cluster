//! Whole-cluster behaviour: several nodes, several routers, many clients.
//! These are the in-process versions of the checks in ROADMAP Step 3.

mod support;

use common::{Client, Frame};
use router::ring_cache::RingCache;

use support::{args, cluster, key_count, start_router};

#[tokio::test]
async fn test_router_starts_with_the_coordinators_ring() {
    let cluster = cluster(2).await;
    let cache = RingCache::connect(cluster.coordinator.as_str()).await.unwrap();
    assert_eq!(*cache.current(), cluster.ring);
}

#[tokio::test]
async fn test_two_routers_see_the_same_data() {
    let cluster = cluster(3).await;
    let router_a = cluster.router;
    // A second router gets the same ring from the same coordinator.
    let router_b = start_router(&cluster.coordinator).await;
    let mut a = Client::connect(&router_a).await.unwrap();
    let mut b = Client::connect(&router_b).await.unwrap();

    for i in 0..50 {
        let key = format!("k{i}");
        let value = format!("v{i}");
        assert_eq!(a.command(args(&["SET", &key, &value])).await.unwrap(), Frame::ok());
        assert_eq!(b.command(args(&["GET", &key])).await.unwrap(), Frame::bulk(value));
    }
    assert_eq!(b.command(args(&["RPUSH", "shared", "x"])).await.unwrap(), Frame::Integer(1));
    assert_eq!(a.command(args(&["RPUSH", "shared", "y"])).await.unwrap(), Frame::Integer(2));
    assert_eq!(
        b.command(args(&["LRANGE", "shared", "0", "-1"])).await.unwrap(),
        Frame::Array(vec![Frame::bulk("x"), Frame::bulk("y")])
    );
}

#[tokio::test]
async fn test_keys_are_spread_over_every_node() {
    let cluster = cluster(3).await;
    let mut client = Client::connect(&cluster.router).await.unwrap();
    for i in 0..300 {
        let key = format!("spread{i}");
        assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::ok());
    }

    let mut total = 0;
    for node in &cluster.nodes {
        let count = key_count(node).await;
        // With 64 vnodes each node gets roughly a third; just check nobody is left out.
        assert!(count > 30, "{node} holds only {count} of 300 keys");
        total += count;
    }
    // Every key landed on exactly one node.
    assert_eq!(total, 300);
}

#[tokio::test]
async fn test_pipelined_replies_come_back_in_order() {
    let router = cluster(3).await.router;
    let mut client = Client::connect(&router).await.unwrap();

    // Send 100 requests without reading, so the router has a backlog. They
    // go to different nodes, but the replies must still come back in order.
    for i in 0..100 {
        let request = Frame::Array(args(&["SET", &format!("p{i}"), &i.to_string()]).into_iter().map(Frame::Bulk).collect());
        client.write_frame(&request).await.unwrap();
    }
    for _ in 0..100 {
        assert_eq!(client.read_frame().await.unwrap(), Some(Frame::ok()));
    }

    for i in 0..100 {
        let request = Frame::Array(args(&["GET", &format!("p{i}")]).into_iter().map(Frame::Bulk).collect());
        client.write_frame(&request).await.unwrap();
    }
    for i in 0..100 {
        assert_eq!(client.read_frame().await.unwrap(), Some(Frame::bulk(i.to_string())));
    }
}

#[tokio::test]
async fn test_many_clients_at_once() {
    let router = cluster(3).await.router;

    // 20 clients each push 50 items onto one shared list, and also write and
    // read back keys of their own. Nothing may be lost or mixed up.
    let mut tasks = Vec::new();
    for c in 0..20 {
        let router = router.clone();
        tasks.push(tokio::spawn(async move {
            let mut client = Client::connect(&router).await.unwrap();
            for i in 0..50 {
                let reply = client.command(args(&["RPUSH", "busy", &format!("{c}-{i}")])).await.unwrap();
                assert!(matches!(reply, Frame::Integer(_)), "{reply:?}");

                let key = format!("c{c}-k{i}");
                client.command(args(&["SET", &key, &key])).await.unwrap();
                assert_eq!(client.command(args(&["GET", &key])).await.unwrap(), Frame::bulk(key));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    let mut client = Client::connect(&router).await.unwrap();
    assert_eq!(client.command(args(&["LLEN", "busy"])).await.unwrap(), Frame::Integer(1000));
}

#[tokio::test]
async fn test_a_client_hanging_up_does_not_affect_others() {
    let router = cluster(2).await.router;
    let mut stays = Client::connect(&router).await.unwrap();
    {
        let mut leaves = Client::connect(&router).await.unwrap();
        leaves.command(args(&["SET", "left", "1"])).await.unwrap();
    } // `leaves` is dropped here, closing its connection.

    assert_eq!(stays.command(args(&["GET", "left"])).await.unwrap(), Frame::bulk("1"));
    let mut again = Client::connect(&router).await.unwrap();
    assert_eq!(again.command(args(&["GET", "left"])).await.unwrap(), Frame::bulk("1"));
}
