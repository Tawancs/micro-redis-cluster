//! A router in front of real storage nodes, all on random ports.

use std::sync::Arc;

use bytes::Bytes;
use common::{Client, Frame, Ring};
use storage::{cluster::NodeView, db::Db};
use tokio::net::TcpListener;

/// Helper: starts a fresh storage node (empty ring) and returns its address.
async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(addr.clone())));
    addr
}

/// Helper: gives a node a ring with MRC.SETRING, as cluster.sh does.
async fn set_ring(node: &str, ring: &Ring) {
    let mut client = Client::connect(node).await.unwrap();
    let mut args = vec![Bytes::from("MRC.SETRING")];
    args.extend(ring.to_args());
    assert_eq!(client.command(args).await.unwrap(), Frame::ok());
}

/// Helper: starts a router using `ring` and returns its address.
async fn start_router(ring: Ring) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(router::server::run(listener, Arc::new(ring)));
    addr
}

/// Helper: a command as owned bytes, so keys built at runtime can be used.
fn args(parts: &[&str]) -> Vec<Bytes> {
    parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
}

/// Helper: first key (key0, key1, ...) that `ring` gives to `node`.
fn key_owned_by(ring: &Ring, node: &str) -> String {
    (0..).map(|i| format!("key{i}")).find(|k| ring.is_owner(k.as_bytes(), node)).unwrap()
}

/// Helper: `n` nodes sharing one ring, and a router using the same ring.
async fn cluster(n: usize) -> (Vec<String>, Ring, String) {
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

#[tokio::test]
async fn test_each_command_reaches_the_owner() {
    let (nodes, ring, router) = cluster(2).await;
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
    let (_, _, router) = cluster(2).await;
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
    let (nodes, ring, router) = cluster(3).await;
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
async fn test_moved_is_passed_back_to_the_client() {
    let a = start_node().await;
    let b = start_node().await;
    // The router thinks A and B share the keys, but the nodes were given a
    // newer ring where A owns everything. B refuses its keys with MOVED.
    let router_ring = Ring::new(1, 64, [a.clone(), b.clone()]);
    let node_ring = Ring::new(2, 64, [a.clone()]);
    set_ring(&a, &node_ring).await;
    set_ring(&b, &node_ring).await;
    let router = start_router(router_ring.clone()).await;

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
    let router = start_router(Ring::new(1, 64, [dead.clone()])).await;

    let mut client = Client::connect(&router).await.unwrap();
    match client.command(args(&["GET", "k"])).await.unwrap() {
        Frame::Error(e) => assert!(e.starts_with(&format!("ERR storage node {dead} is unavailable")), "{e}"),
        other => panic!("expected an error, got {other:?}"),
    }
    assert_eq!(client.command(args(&["PING"])).await.unwrap(), Frame::Simple("PONG".into()));
}
