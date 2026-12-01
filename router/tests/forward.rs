//! A router in front of real storage nodes, all on random ports.

mod support;

use common::{Client, Frame, Ring};
use tokio::net::TcpListener;

use support::{TestCluster, args, cluster, key_owned_by, set_ring, start_node, start_router_with_ring};

#[tokio::test]
async fn test_each_command_reaches_the_owner() {
    let TestCluster { nodes, ring, router, .. } = cluster(2).await;
    let mut client = Client::connect(&router).await.unwrap();

    for node in &nodes {
        let key = key_owned_by(&ring, node);
        let list = format!("{key}-list");
        let list_owner = ring.owner(list.as_bytes()).unwrap().to_string();

        assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::ok());
        assert_eq!(client.command(args(&["GET", &key])).await.unwrap(), Frame::bulk("v"));
        assert_eq!(client.command(args(&["RPUSH", &list, "b", "c"])).await.unwrap(), Frame::Integer(2));
        assert_eq!(client.command(args(&["LPUSH", &list, "a"])).await.unwrap(), Frame::Integer(3));
        assert_eq!(client.command(args(&["LLEN", &list])).await.unwrap(), Frame::Integer(3));
        assert_eq!(
            client.command(args(&["LRANGE", &list, "0", "-1"])).await.unwrap(),
            Frame::Array(vec![Frame::bulk("a"), Frame::bulk("b"), Frame::bulk("c")])
        );

        // The value really is on the owner: asking that node directly finds it.
        let mut direct = Client::connect(node.as_str()).await.unwrap();
        assert_eq!(direct.command(args(&["GET", &key])).await.unwrap(), Frame::bulk("v"));
        let mut direct = Client::connect(list_owner.as_str()).await.unwrap();
        assert_eq!(direct.command(args(&["LLEN", &list])).await.unwrap(), Frame::Integer(3));
    }
}

#[tokio::test]
async fn test_node_errors_come_back_unchanged() {
    let router = cluster(2).await.router;
    let mut client = Client::connect(&router).await.unwrap();

    client.command(args(&["SET", "s", "v"])).await.unwrap();
    assert_eq!(
        client.command(args(&["LPUSH", "s", "x"])).await.unwrap(),
        Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
    // Argument checking is the node's job: the router just forwards.
    assert_eq!(
        client.command(args(&["GET", "a", "b"])).await.unwrap(),
        Frame::error("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(client.command(args(&["GET", "missing"])).await.unwrap(), Frame::Null);
}

#[tokio::test]
async fn test_exists_counts_keys_across_nodes() {
    let TestCluster { nodes, ring, router, .. } = cluster(3).await;
    let mut client = Client::connect(&router).await.unwrap();

    // One key on each node, so a single EXISTS has to ask all three.
    let keys: Vec<String> = nodes.iter().map(|n| key_owned_by(&ring, n)).collect();
    for key in &keys {
        client.command(args(&["SET", key, "v"])).await.unwrap();
    }

    let mut request = vec!["EXISTS"];
    request.extend(keys.iter().map(String::as_str));
    request.push("nope");
    assert_eq!(client.command(args(&request)).await.unwrap(), Frame::Integer(3));

    // Duplicates count once per mention, as in Redis.
    assert_eq!(client.command(args(&["EXISTS", &keys[0], &keys[0], &keys[1]])).await.unwrap(), Frame::Integer(3));
    assert_eq!(client.command(args(&["EXISTS", "nope", "nada"])).await.unwrap(), Frame::Integer(0));
}

#[tokio::test]
async fn test_moved_comes_back_if_no_newer_ring_can_be_found() {
    let a = start_node().await;
    let b = start_node().await;
    // The router thinks A and B share the keys, but the nodes were given a
    // newer ring where A owns everything. B refuses its keys with MOVED, and
    // this router's coordinator is down, so retrying can't help.
    let router_ring = Ring::new(1, 64, [a.clone(), b.clone()]);
    let node_ring = Ring::new(2, 64, [a.clone()]);
    set_ring(&a, &node_ring).await;
    set_ring(&b, &node_ring).await;
    let router = start_router_with_ring(router_ring.clone()).await;

    let mut client = Client::connect(&router).await.unwrap();
    let key = key_owned_by(&router_ring, &b);
    assert_eq!(client.command(args(&["SET", &key, "v"])).await.unwrap(), Frame::error("MOVED 2"));

    // EXISTS fails as a whole if one of its owners refuses: a partial count
    // would be wrong.
    let on_a = key_owned_by(&router_ring, &a);
    assert_eq!(client.command(args(&["EXISTS", &on_a, &key])).await.unwrap(), Frame::error("MOVED 2"));
}

#[tokio::test]
async fn test_node_down_is_an_error_and_the_client_stays_connected() {
    // Reserve a port, then free it, so nothing is listening there.
    let dead = TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string();
    let router = start_router_with_ring(Ring::new(1, 64, [dead.clone()])).await;

    let mut client = Client::connect(&router).await.unwrap();
    match client.command(args(&["GET", "k"])).await.unwrap() {
        Frame::Error(e) => assert!(e.starts_with(&format!("ERR storage node {dead} is unavailable")), "{e}"),
        other => panic!("expected an error, got {other:?}"),
    }
    assert_eq!(client.command(args(&["PING"])).await.unwrap(), Frame::Simple("PONG".into()));
}
