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

    // Nothing listens on the new node's address, so the change can't happen.
    let missing = dead_addr().await;
    let (ok, _, err) = cluster_ctl(&["--coordinator", &coordinator, "add-node", &missing]).await;
    assert!(!ok);
    assert!(err.starts_with(&format!("cluster-ctl: ERR cannot add {missing}: unreachable")), "{err}");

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

/// Helper: `ADDNODE` / `REMOVENODE` (or any command) on the coordinator.
async fn ask(coordinator: &str, args: &[&str]) -> Frame {
    let mut client = Client::connect(coordinator).await.unwrap();
    client.command(args.iter().map(|a| a.to_string())).await.unwrap()
}

/// Helper: writes `n` string keys and `n` list keys, each to its owner in
/// `ring`, and returns them with the value a GET or LRANGE should give back.
async fn write_keys(ring: &Ring, n: usize) -> Vec<(String, Frame)> {
    let mut written = Vec::new();
    for i in 0..n {
        let (s, l) = (format!("s{i}"), format!("l{i}"));
        let mut owner = Client::connect(ring.owner(s.as_bytes()).unwrap()).await.unwrap();
        assert_eq!(owner.command(["SET".into(), s.clone(), format!("v{i}")]).await.unwrap(), Frame::ok());
        written.push((s, Frame::bulk(format!("v{i}"))));
        let mut owner = Client::connect(ring.owner(l.as_bytes()).unwrap()).await.unwrap();
        owner.command(["RPUSH".into(), l.clone(), "a".into(), format!("b{i}")]).await.unwrap();
        written.push((l, Frame::Array(vec![Frame::bulk("a"), Frame::bulk(format!("b{i}"))])));
    }
    written
}

/// Helper: checks every key reads back from its owner in `ring`, and that the
/// nodes hold exactly those keys between them (no copy left behind).
async fn assert_all_keys_at_owners(ring: &Ring, written: &[(String, Frame)]) {
    for (key, expected) in written {
        let mut owner = Client::connect(ring.owner(key.as_bytes()).unwrap()).await.unwrap();
        let reply = if key.starts_with('s') {
            owner.command(["GET".to_string(), key.clone()]).await.unwrap()
        } else {
            owner.command(["LRANGE".to_string(), key.clone(), "0".into(), "-1".into()]).await.unwrap()
        };
        assert_eq!(&reply, expected, "{key}");
    }
    let mut total = 0;
    for count in nodes::key_counts(ring.nodes()).await {
        total += count.unwrap();
    }
    assert_eq!(total, written.len() as i64);
}

#[tokio::test]
async fn test_add_node_and_remove_node_move_every_key() {
    let (a, b, c) = (start_node().await, start_node().await, start_node().await);
    let ring1 = Ring::new(1, 32, [a.clone(), b.clone()]);
    let coordinator = start_coordinator(ring1.clone()).await;
    let written = write_keys(&ring1, 100).await;

    // Add C: its keys move to it, from both A and B.
    let (ok, out, err) = cluster_ctl(&["--coordinator", &coordinator, "add-node", &c]).await;
    assert!(ok, "{err}");
    assert_eq!(out, format!("added {c}\n"));
    let ring2 = Ring::new(2, 32, [a.clone(), b.clone(), c.clone()]);
    assert_eq!(coordinator_ring(&coordinator).await, ring2);
    for node in [&a, &b, &c] {
        assert_eq!(node_ring(node).await, ring2);
    }
    assert!(nodes::key_count(&c).await.unwrap() > 0);
    assert_all_keys_at_owners(&ring2, &written).await;

    // Remove A: its keys go to B and C, and A ends up empty.
    let (ok, out, err) = cluster_ctl(&["--coordinator", &coordinator, "remove-node", &a]).await;
    assert!(ok, "{err}");
    assert_eq!(out, format!("removed {a}\n"));
    let ring3 = Ring::new(3, 32, [b.clone(), c.clone()]);
    assert_eq!(coordinator_ring(&coordinator).await, ring3);
    for node in [&a, &b, &c] {
        assert_eq!(node_ring(node).await, ring3);
    }
    assert_eq!(nodes::key_count(&a).await, Ok(0));
    assert_all_keys_at_owners(&ring3, &written).await;
    assert!(status(&coordinator).await.ends_with("change: none\n"));
}

#[tokio::test]
async fn test_add_node_aborts_and_unfreezes_when_the_copy_fails() {
    let (a, n) = (start_node().await, start_node().await);
    let ring1 = Ring::new(1, 32, [a.clone()]);
    let coordinator = start_coordinator(ring1.clone()).await;
    write_keys(&ring1, 20).await;
    // N already follows a newer ring, so it refuses every import: a real
    // error from MIGRATE, not slowness.
    nodes::push_ring(&n, &Ring::new(9, 32, [n.clone()])).await.unwrap();

    match ask(&coordinator, &["ADDNODE", &n]).await {
        Frame::Error(e) => {
            assert!(e.starts_with(&format!("ERR add-node {n} aborted, ring stays at epoch 1: copy failed on {a}")), "{e}");
            assert!(e.contains("stale import"), "{e}");
        }
        other => panic!("expected an error, got {other:?}"),
    }
    // Nothing changed: same ring everywhere, and A takes writes to the keys
    // that would have moved (no -TRYAGAIN left behind).
    assert_eq!(coordinator_ring(&coordinator).await, ring1);
    assert_eq!(node_ring(&a).await, ring1);
    let moving = keys_owned_by(&Ring::new(2, 32, [a.clone(), n.clone()]), &n, 1).remove(0);
    let mut client = Client::connect(&a).await.unwrap();
    assert_eq!(client.command(["SET".to_string(), moving, "w".into()]).await.unwrap(), Frame::ok());
    assert!(status(&coordinator).await.ends_with("change: none\n"));
}

#[tokio::test]
async fn test_remove_node_aborts_when_the_leaving_node_is_down() {
    let a = start_node().await;
    let dead = dead_addr().await;
    // Built by hand: startup would refuse a dead node.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = listener.local_addr().unwrap().to_string();
    let ring1 = Ring::new(1, 32, [a.clone(), dead.clone()]);
    nodes::push_ring(&a, &ring1).await.unwrap();
    tokio::spawn(server::run(listener, Arc::new(Coordinator::new(ring1.clone()))));

    match ask(&coordinator, &["REMOVENODE", &dead]).await {
        Frame::Error(e) => {
            assert!(e.contains("aborted, ring stays at epoch 1: freeze failed on"), "{e}");
            assert!(e.contains(&dead), "{e}");
        }
        other => panic!("expected an error, got {other:?}"),
    }
    assert_eq!(coordinator_ring(&coordinator).await, ring1);
    assert_eq!(node_ring(&a).await, ring1);
}

/// Helper: a "node" that answers PING but never answers anything else, like a
/// destination on a very slow network.
async fn start_silent_node() -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                let mut buf = vec![0; 4096];
                while let Ok(n) = socket.read(&mut buf).await {
                    if n == 0 {
                        return;
                    }
                    if buf[..n].windows(4).any(|w| w == b"PING") {
                        let _ = socket.write_all(b"+PONG\r\n").await;
                    }
                }
            });
        }
    });
    addr
}

#[tokio::test]
async fn test_a_slow_copy_is_waited_for_and_blocks_a_second_change() {
    let a = start_node().await;
    let slow = start_silent_node().await;
    let ring1 = Ring::new(1, 32, [a.clone()]);
    let coordinator = start_coordinator(ring1.clone()).await;
    write_keys(&ring1, 20).await;

    let change = {
        let (coordinator, slow) = (coordinator.clone(), slow.clone());
        tokio::spawn(async move { ask(&coordinator, &["ADDNODE", &slow]).await })
    };
    // Longer than any node timeout: the coordinator is still waiting.
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
    assert!(!change.is_finished());

    let text = status(&coordinator).await;
    assert!(text.contains(&format!("change: add-node {slow}: copying keys (0/")), "{text}");
    // Keys moving to the slow node are frozen, the others still take writes.
    let ring2 = Ring::new(2, 32, [a.clone(), slow.clone()]);
    let mut client = Client::connect(&a).await.unwrap();
    let moving = keys_owned_by(&ring2, &slow, 1).remove(0);
    let staying = keys_owned_by(&ring2, &a, 1).remove(0);
    assert_eq!(client.command(["SET".to_string(), moving, "w".into()]).await.unwrap(), Frame::error("TRYAGAIN"));
    assert_eq!(client.command(["SET".to_string(), staying, "w".into()]).await.unwrap(), Frame::ok());

    // One change at a time.
    let other = start_node().await;
    assert_eq!(ask(&coordinator, &["ADDNODE", &other]).await, Frame::error("ERR another ring change is in progress"));
    assert_eq!(ask(&coordinator, &["REMOVENODE", &a]).await, Frame::error("ERR another ring change is in progress"));
    change.abort();
}
