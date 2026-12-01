//! The coordinator against real storage nodes, all on random ports.

use std::sync::Arc;

use common::{Client, Frame, Ring};
use coordinator::{nodes, server, state::Coordinator};
use storage::{cluster::NodeView, db::Db};
use tokio::net::TcpListener;

/// Helper: starts a fresh storage node (empty ring) and returns its address.
async fn start_node() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(addr.clone())));
    addr
}

/// Helper: a free port with nothing listening on it.
async fn dead_addr() -> String {
    TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap().to_string()
}

/// Helper: starts a coordinator the way `main` does and returns its address.
async fn start_coordinator(ring: Ring) -> String {
    nodes::push_initial(&ring).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(server::run(listener, Arc::new(Coordinator::new(ring))));
    addr
}

/// Helper: the ring a node follows, from `MRC.RING`.
async fn node_ring(node: &str) -> Ring {
    let mut client = Client::connect(node).await.unwrap();
    Ring::from_frame(&client.command(["MRC.RING"]).await.unwrap()).unwrap()
}

async fn coordinator_ring(coordinator: &str) -> Ring {
    let mut client = Client::connect(coordinator).await.unwrap();
    Ring::from_frame(&client.command(["RING"]).await.unwrap()).unwrap()
}

/// Helper: `SETRING` on the coordinator with `ring`'s values.
async fn set_ring(coordinator: &str, ring: &Ring) -> Frame {
    let mut client = Client::connect(coordinator).await.unwrap();
    let mut args = vec![bytes::Bytes::from("SETRING")];
    args.extend(ring.to_args());
    client.command(args).await.unwrap()
}

#[tokio::test]
async fn test_startup_gives_every_node_epoch_1() {
    let nodes = vec![start_node().await, start_node().await];
    let ring = Ring::new(1, 32, nodes.clone());
    let coordinator = start_coordinator(ring.clone()).await;

    for node in &nodes {
        assert_eq!(node_ring(node).await, ring);
    }
    assert_eq!(coordinator_ring(&coordinator).await, ring);
}

#[tokio::test]
async fn test_startup_waits_for_a_node_that_starts_late() {
    // Pick a port, start pushing, and only then start the node on it.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let late = listener.local_addr().unwrap().to_string();
    drop(listener);
    let ring = Ring::new(1, 32, [late.clone()]);
    let push = tokio::spawn(async move { nodes::push_initial(&ring).await });

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let listener = TcpListener::bind(&late).await.unwrap();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(late.clone())));

    push.await.unwrap().unwrap();
    assert_eq!(node_ring(&late).await.epoch(), 1);
}

#[tokio::test]
async fn test_startup_fails_if_a_node_follows_a_newer_ring() {
    let node = start_node().await;
    nodes::push_ring(&node, &Ring::new(5, 32, [node.clone()])).await.unwrap();

    let err = nodes::push_initial(&Ring::new(1, 32, [node.clone()])).await.unwrap_err();
    assert!(err.contains("refused"), "{err}");
    assert_eq!(node_ring(&node).await.epoch(), 5);
}

#[tokio::test]
async fn test_setring_pushes_to_old_and_new_members() {
    let (a, b, c) = (start_node().await, start_node().await, start_node().await);
    let coordinator = start_coordinator(Ring::new(1, 32, [a.clone(), b.clone()])).await;

    // Epoch 2 swaps B for C. B must hear about it too, so it stops taking keys.
    let ring2 = Ring::new(2, 32, [a.clone(), c.clone()]);
    assert_eq!(set_ring(&coordinator, &ring2).await, Frame::ok());
    for node in [&a, &b, &c] {
        assert_eq!(node_ring(node).await, ring2);
    }
    assert_eq!(coordinator_ring(&coordinator).await, ring2);
}

#[tokio::test]
async fn test_setring_refuses_old_epochs_and_empty_rings() {
    let a = start_node().await;
    let coordinator = start_coordinator(Ring::new(1, 32, [a.clone()])).await;

    let reply = set_ring(&coordinator, &Ring::new(1, 32, [a.clone()])).await;
    assert_eq!(reply, Frame::error("ERR stale ring: epoch 1 is not newer than current epoch 1"));
    let reply = set_ring(&coordinator, &Ring::new(2, 32, Vec::<String>::new())).await;
    assert_eq!(reply, Frame::error("ERR the ring needs at least one node and one vnode"));
    assert_eq!(coordinator_ring(&coordinator).await.epoch(), 1);
}

#[tokio::test]
async fn test_setring_keeps_old_ring_if_a_node_is_down() {
    let a = start_node().await;
    let dead = dead_addr().await;
    let coordinator = start_coordinator(Ring::new(1, 32, [a.clone()])).await;

    let ring2 = Ring::new(2, 32, [a.clone(), dead.clone()]);
    match set_ring(&coordinator, &ring2).await {
        Frame::Error(e) => assert!(e.contains(&dead) && e.contains("unreachable"), "{e}"),
        other => panic!("expected an error, got {other:?}"),
    }
    // The coordinator didn't move on, but A did; sending it again is harmless.
    assert_eq!(coordinator_ring(&coordinator).await.epoch(), 1);
    assert_eq!(node_ring(&a).await, ring2);
}

/// Helper: `STATUS` from the coordinator, as text.
async fn status(coordinator: &str) -> String {
    let mut client = Client::connect(coordinator).await.unwrap();
    match client.command(["STATUS"]).await.unwrap() {
        Frame::Bulk(text) => String::from_utf8(text.to_vec()).unwrap(),
        other => panic!("STATUS replied {other:?}"),
    }
}

#[tokio::test]
async fn test_status_shows_epoch_and_key_counts() {
    let a = start_node().await;
    let ring = Ring::new(1, 32, [a.clone()]);
    let coordinator = start_coordinator(ring).await;
    assert_eq!(status(&coordinator).await, format!("epoch: 1\nvnodes: 32\nnodes: 1\n  {a} keys=0\nchange: none\n"));

    // Counts follow writes.
    let mut client = Client::connect(&a).await.unwrap();
    client.command(["SET", "x", "1"]).await.unwrap();
    client.command(["RPUSH", "l", "a", "b"]).await.unwrap();
    assert!(status(&coordinator).await.contains(&format!("  {a} keys=2\n")));
}

#[tokio::test]
async fn test_status_reports_a_node_that_is_down() {
    let a = start_node().await;
    let dead = dead_addr().await;
    // Build the coordinator by hand: startup would refuse a dead node.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = listener.local_addr().unwrap().to_string();
    let ring = Ring::new(1, 32, [a.clone(), dead.clone()]);
    tokio::spawn(server::run(listener, Arc::new(Coordinator::new(ring))));

    let text = status(&coordinator).await;
    assert!(text.contains(&format!("  {a} keys=0\n")), "{text}");
    assert!(text.contains(&format!("  {dead} unreachable (")), "{text}");
}

/// Helper: runs the real `cluster-ctl` binary and returns (exit ok, stdout, stderr).
async fn cluster_ctl(args: &[&str]) -> (bool, String, String) {
    let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(env!("CARGO_BIN_EXE_cluster-ctl")).args(&args).output().unwrap()
    })
    .await
    .unwrap();
    (
        output.status.success(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[tokio::test]
async fn test_cluster_ctl_status_prints_the_report() {
    let a = start_node().await;
    let coordinator = start_coordinator(Ring::new(1, 32, [a.clone()])).await;

    let (ok, out, _) = cluster_ctl(&["--coordinator", &coordinator, "status"]).await;
    assert!(ok);
    assert_eq!(out, status(&coordinator).await);
}

#[tokio::test]
async fn test_cluster_ctl_fails_unless_the_change_finished() {
    let a = start_node().await;
    let coordinator = start_coordinator(Ring::new(1, 32, [a.clone()])).await;

    // Not implemented yet, so it must not report success.
    let (ok, _, err) = cluster_ctl(&["--coordinator", &coordinator, "add-node", "127.0.0.1:1"]).await;
    assert!(!ok);
    assert_eq!(err, "cluster-ctl: ERR ADDNODE is not implemented yet\n");

    let dead = dead_addr().await;
    let (ok, _, err) = cluster_ctl(&["--coordinator", &dead, "status"]).await;
    assert!(!ok);
    assert!(err.contains("cannot reach the coordinator"), "{err}");
}

/// Helper: the first `n` keys (key0, key1, ...) that `ring` gives to `node`.
fn keys_owned_by(ring: &Ring, node: &str, n: usize) -> Vec<String> {
    (0..).map(|i| format!("key{i}")).filter(|k| ring.is_owner(k.as_bytes(), node)).take(n).collect()
}

#[tokio::test]
async fn test_freeze_migrate_and_unfreeze_on_real_nodes() {
    let (a, b) = (start_node().await, start_node().await);
    let ring1 = Ring::new(1, 32, [a.clone()]);
    nodes::push_ring(&a, &ring1).await.unwrap();
    let mut client = Client::connect(&a).await.unwrap();
    for i in 0..50 {
        client.command(["SET".to_string(), format!("k{i}"), "v".to_string()]).await.unwrap();
    }

    // Epoch 2 adds B: every key B owns in it is frozen on A, then copied.
    let ring2 = Ring::new(2, 32, [a.clone(), b.clone()]);
    let moving = (0..50).filter(|i| ring2.is_owner(format!("k{i}").as_bytes(), &b)).count() as u64;
    assert!(moving > 0);
    assert_eq!(nodes::freeze(&a, &ring2).await, Ok(moving));
    nodes::migrate(&a).await.unwrap();
    assert_eq!(nodes::key_count(&b).await, Ok(moving as i64));

    // Unfreezing gives A its writes back.
    nodes::unfreeze(&a).await.unwrap();
    let key = keys_owned_by(&ring2, &b, 1).remove(0);
    assert_eq!(client.command(["SET".to_string(), key, "w".to_string()]).await.unwrap(), Frame::ok());
}

#[tokio::test]
async fn test_migrate_needs_a_freeze_first() {
    let a = start_node().await;
    match nodes::migrate(&a).await {
        Err(nodes::PushError::Refused(e)) => assert!(e.contains("not frozen"), "{e}"),
        other => panic!("expected a refusal, got {other:?}"),
    }
    let dead = dead_addr().await;
    assert!(matches!(nodes::freeze(&dead, &Ring::new(2, 32, [a])).await, Err(nodes::PushError::Unreachable(_))));
}

#[tokio::test]
async fn test_push_until_done_waits_for_a_node_that_is_down() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let late = listener.local_addr().unwrap().to_string();
    drop(listener);
    let ring = Ring::new(3, 32, [late.clone()]);
    let push = {
        let (late, ring) = (late.clone(), ring.clone());
        tokio::spawn(async move { nodes::push_until_done(&late, &ring).await })
    };

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let listener = TcpListener::bind(&late).await.unwrap();
    tokio::spawn(storage::server::run(listener, Db::new(), NodeView::shared(late.clone())));

    push.await.unwrap().unwrap();
    assert_eq!(node_ring(&late).await, ring);
}
