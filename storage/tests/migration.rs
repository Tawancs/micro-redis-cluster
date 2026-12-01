//! The migration commands on real nodes: freeze, import, migrate, and the
//! final `MRC.SETRING` flip. Every node listens on a random port.

use std::net::SocketAddr;
use std::sync::Arc;

use common::{Client, Frame, Ring};
use storage::{cluster::{NodeView, SharedView}, db::Db, server};
use tokio::net::TcpListener;

/// Another node in the ring. Nothing listens there; we only need its keys.
const OTHER: &str = "127.0.0.1:1";

/// A running storage node.
struct Node {
    addr: String,
    view: SharedView,
}

impl Node {
    /// Starts a node with an empty ring, like `storage --port 0`.
    async fn start() -> Node {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        let view = NodeView::shared(addr.to_string());
        let db: Arc<Db> = Db::new();
        tokio::spawn(server::run(listener, db, Arc::clone(&view)));
        Node { addr: addr.to_string(), view }
    }

    async fn client(&self) -> Client {
        Client::connect(&self.addr).await.unwrap()
    }
}

/// Sends one command. Args are copied into Strings, so they can borrow locals.
async fn send(client: &mut Client, args: &[&str]) -> Frame {
    client.command(args.iter().map(|a| a.to_string())).await.unwrap()
}

/// `MRC.SETRING` / `MRC.FREEZE` arguments for `ring`, after the command name.
fn ring_args(cmd: &str, ring: &Ring) -> Vec<String> {
    let mut args = vec![cmd.to_string(), ring.epoch().to_string(), ring.vnodes().to_string()];
    args.extend(ring.nodes().iter().cloned());
    args
}

async fn send_ring(client: &mut Client, cmd: &str, ring: &Ring) -> Frame {
    client.command(ring_args(cmd, ring)).await.unwrap()
}

/// The first `n` keys (key0, key1, ...) whose owner in `ring` is `addr`.
fn keys_owned_by(ring: &Ring, addr: &str, n: usize) -> Vec<String> {
    (0..)
        .map(|i| format!("key{i}"))
        .filter(|k| ring.is_owner(k.as_bytes(), addr))
        .take(n)
        .collect()
}

fn tryagain() -> Frame {
    Frame::Error("TRYAGAIN".into())
}

fn is_err_starting(frame: &Frame, prefix: &str) -> bool {
    matches!(frame, Frame::Error(e) if e.starts_with(prefix))
}

#[tokio::test]
async fn test_freeze_refuses_writes_to_moving_keys_only() {
    let a = Node::start().await;
    let mut client = a.client().await;
    let old = Ring::new(1, 128, [a.addr.as_str()]);
    let new = Ring::new(2, 128, [a.addr.as_str(), OTHER]);
    send_ring(&mut client, "MRC.SETRING", &old).await;

    let staying = &keys_owned_by(&new, &a.addr, 1)[0];
    let moving = keys_owned_by(&new, OTHER, 3);
    let (moving_str, moving_list, moving_new) = (&moving[0], &moving[1], &moving[2]);
    send(&mut client, &["SET", staying, "s"]).await;
    send(&mut client, &["SET", moving_str, "m"]).await;
    send(&mut client, &["RPUSH", moving_list, "x", "y"]).await;

    // Two of the keys we hold move away (moving_new doesn't exist yet).
    assert_eq!(send_ring(&mut client, "MRC.FREEZE", &new).await, Frame::Integer(2));

    // Writes to moving keys wait, even for a key that doesn't exist yet:
    // it would land in a range that is being handed over.
    for args in [
        &["SET", moving_str, "m2"][..],
        &["LPUSH", moving_list, "z"],
        &["RPUSH", moving_list, "z"],
        &["SET", moving_new, "n"],
    ] {
        assert_eq!(send(&mut client, args).await, tryagain(), "{args:?}");
    }

    // Reads of moving keys still work, and nothing above changed them.
    assert_eq!(send(&mut client, &["GET", moving_str]).await, Frame::bulk("m"));
    assert_eq!(send(&mut client, &["LLEN", moving_list]).await, Frame::Integer(2));
    assert_eq!(send(&mut client, &["EXISTS", moving_new]).await, Frame::Integer(0));

    // Keys that stay are not affected at all.
    assert_eq!(send(&mut client, &["SET", staying, "s2"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["GET", staying]).await, Frame::bulk("s2"));
}

#[tokio::test]
async fn test_unfreeze_gives_writes_back() {
    let a = Node::start().await;
    let mut client = a.client().await;
    let new = Ring::new(2, 128, [a.addr.as_str(), OTHER]);
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;
    let moving = &keys_owned_by(&new, OTHER, 1)[0];

    send_ring(&mut client, "MRC.FREEZE", &new).await;
    assert_eq!(send(&mut client, &["SET", moving, "v"]).await, tryagain());

    // Abort: the change never happened, the ring is still epoch 1.
    assert_eq!(send(&mut client, &["MRC.UNFREEZE"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["SET", moving, "v"]).await, Frame::ok());
    assert_eq!(a.view.read().unwrap().epoch(), 1);

    // Unfreezing twice is fine (the coordinator may retry).
    assert_eq!(send(&mut client, &["MRC.UNFREEZE"]).await, Frame::ok());
}

#[tokio::test]
async fn test_freeze_refuses_stale_rings_and_a_second_change() {
    let a = Node::start().await;
    let mut client = a.client().await;
    send_ring(&mut client, "MRC.SETRING", &Ring::new(2, 128, [a.addr.as_str()])).await;

    // Not newer than the current ring.
    let same = Ring::new(2, 128, [a.addr.as_str(), OTHER]);
    assert!(is_err_starting(&send_ring(&mut client, "MRC.FREEZE", &same).await, "ERR stale freeze"));

    // The same freeze twice is a retry; a different one is a second change.
    let new = Ring::new(3, 128, [a.addr.as_str(), OTHER]);
    assert!(matches!(send_ring(&mut client, "MRC.FREEZE", &new).await, Frame::Integer(_)));
    assert!(matches!(send_ring(&mut client, "MRC.FREEZE", &new).await, Frame::Integer(_)));
    let other = Ring::new(3, 128, [a.addr.as_str(), "127.0.0.1:2"]);
    assert!(is_err_starting(&send_ring(&mut client, "MRC.FREEZE", &other).await, "ERR already frozen"));

    // Bad arguments.
    for args in [&["MRC.FREEZE"][..], &["MRC.FREEZE", "3"], &["MRC.FREEZE", "x", "128", "a:1"]] {
        assert!(is_err_starting(&send(&mut client, args).await, "ERR"), "{args:?}");
    }
    assert!(is_err_starting(&send(&mut client, &["MRC.UNFREEZE", "x"]).await, "ERR"));
}

#[tokio::test]
async fn test_import_overwrites_without_the_ownership_check() {
    // A fresh node owns nothing, like a node just started for add-node.
    let n = Node::start().await;
    let mut client = n.client().await;

    assert_eq!(send(&mut client, &["MRC.IMPORT", "2", "s", "string", "v1"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["MRC.IMPORT", "2", "l", "list", "a", "b", "c"]).await, Frame::ok());
    // Sending the same key again overwrites it (a retry, or MIGRATE twice).
    assert_eq!(send(&mut client, &["MRC.IMPORT", "2", "s", "string", "v2"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["MRC.KEYCOUNT"]).await, Frame::Integer(2));

    // It still refuses clients: it doesn't own anything until the flip.
    assert_eq!(send(&mut client, &["GET", "s"]).await, Frame::Error("MOVED 0".into()));

    // After the flip, the imported values are there, lists in order.
    send_ring(&mut client, "MRC.SETRING", &Ring::new(2, 128, [n.addr.as_str()])).await;
    assert_eq!(send(&mut client, &["GET", "s"]).await, Frame::bulk("v2"));
    assert_eq!(
        send(&mut client, &["LRANGE", "l", "0", "-1"]).await,
        Frame::Array(vec![Frame::bulk("a"), Frame::bulk("b"), Frame::bulk("c")])
    );
}

#[tokio::test]
async fn test_import_is_refused_once_the_node_has_flipped() {
    let n = Node::start().await;
    let mut client = n.client().await;
    send_ring(&mut client, "MRC.SETRING", &Ring::new(2, 128, [n.addr.as_str()])).await;
    send(&mut client, &["SET", "k", "new"]).await;

    // A late import for epoch 2 must not clobber a write accepted at epoch 2.
    for epoch in ["1", "2"] {
        let reply = send(&mut client, &["MRC.IMPORT", epoch, "k", "string", "old"]).await;
        assert!(is_err_starting(&reply, "ERR stale import"), "{reply:?}");
    }
    assert_eq!(send(&mut client, &["GET", "k"]).await, Frame::bulk("new"));
}

#[tokio::test]
async fn test_import_rejects_bad_arguments() {
    let n = Node::start().await;
    let mut client = n.client().await;
    for args in [
        &["MRC.IMPORT"][..],
        &["MRC.IMPORT", "2", "k"],
        &["MRC.IMPORT", "x", "k", "string", "v"],
        &["MRC.IMPORT", "2", "k", "string"],
        &["MRC.IMPORT", "2", "k", "string", "a", "b"],
        &["MRC.IMPORT", "2", "k", "list"],
        &["MRC.IMPORT", "2", "k", "hash", "f", "v"],
    ] {
        assert!(is_err_starting(&send(&mut client, args).await, "ERR"), "{args:?}");
    }
    assert_eq!(send(&mut client, &["MRC.KEYCOUNT"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn test_migrate_copies_frozen_keys_to_their_new_owner() {
    let (a, b) = (Node::start().await, Node::start().await);
    let (mut ca, mut cb) = (a.client().await, b.client().await);
    let new = Ring::new(2, 128, [a.addr.as_str(), b.addr.as_str()]);
    send_ring(&mut ca, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;

    let staying = &keys_owned_by(&new, &a.addr, 1)[0];
    let moving = keys_owned_by(&new, &b.addr, 2);
    send(&mut ca, &["SET", staying, "s"]).await;
    send(&mut ca, &["SET", &moving[0], "m"]).await;
    send(&mut ca, &["RPUSH", &moving[1], "x", "y", "z"]).await;

    assert_eq!(send_ring(&mut ca, "MRC.FREEZE", &new).await, Frame::Integer(2));
    assert_eq!(send(&mut ca, &["MRC.MIGRATE"]).await, Frame::ok());

    // B got exactly the moving keys, nothing else.
    assert_eq!(send(&mut cb, &["MRC.KEYCOUNT"]).await, Frame::Integer(2));
    // A still has its copies until it is flipped (Step 6.4 deletes them).
    assert_eq!(send(&mut ca, &["GET", &moving[0]]).await, Frame::bulk("m"));

    send_ring(&mut cb, "MRC.SETRING", &new).await;
    assert_eq!(send(&mut cb, &["GET", &moving[0]]).await, Frame::bulk("m"));
    assert_eq!(
        send(&mut cb, &["LRANGE", &moving[1], "0", "-1"]).await,
        Frame::Array(vec![Frame::bulk("x"), Frame::bulk("y"), Frame::bulk("z")])
    );
}

#[tokio::test]
async fn test_migrate_needs_a_freeze_first() {
    let a = Node::start().await;
    let mut client = a.client().await;
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;
    assert!(is_err_starting(&send(&mut client, &["MRC.MIGRATE"]).await, "ERR not frozen"));
    assert!(is_err_starting(&send(&mut client, &["MRC.MIGRATE", "x"]).await, "ERR"));
}

#[tokio::test]
async fn test_migrate_reports_an_unreachable_destination() {
    let a = Node::start().await;
    let mut client = a.client().await;
    let new = Ring::new(2, 128, [a.addr.as_str(), OTHER]);
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;
    send(&mut client, &["SET", &keys_owned_by(&new, OTHER, 1)[0], "v"]).await;

    send_ring(&mut client, "MRC.FREEZE", &new).await;
    // Nothing listens on OTHER, so the coordinator must hear about it.
    let reply = send(&mut client, &["MRC.MIGRATE"]).await;
    assert!(is_err_starting(&reply, &format!("ERR migrate to {OTHER} failed")), "{reply:?}");
}

#[tokio::test]
async fn test_migrate_with_nothing_to_move_is_ok() {
    let (a, b) = (Node::start().await, Node::start().await);
    let mut client = a.client().await;
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;
    let new = Ring::new(2, 128, [a.addr.as_str(), b.addr.as_str()]);
    assert_eq!(send_ring(&mut client, "MRC.FREEZE", &new).await, Frame::Integer(0));
    assert_eq!(send(&mut client, &["MRC.MIGRATE"]).await, Frame::ok());
}

#[tokio::test]
async fn test_setring_drops_keys_the_node_no_longer_owns() {
    let a = Node::start().await;
    let mut client = a.client().await;
    let new = Ring::new(2, 128, [a.addr.as_str(), OTHER]);
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [a.addr.as_str()])).await;

    let staying = keys_owned_by(&new, &a.addr, 5);
    let moving = keys_owned_by(&new, OTHER, 5);
    for key in staying.iter().chain(&moving) {
        send(&mut client, &["SET", key, "v"]).await;
    }
    assert_eq!(send_ring(&mut client, "MRC.FREEZE", &new).await, Frame::Integer(5));

    assert_eq!(send_ring(&mut client, "MRC.SETRING", &new).await, Frame::ok());
    assert_eq!(send(&mut client, &["MRC.KEYCOUNT"]).await, Frame::Integer(5));
    for key in &moving {
        // Gone, and the freeze is over: MOVED, not TRYAGAIN.
        assert_eq!(send(&mut client, &["SET", key, "v2"]).await, Frame::Error("MOVED 2".into()));
    }
    for key in &staying {
        assert_eq!(send(&mut client, &["GET", key]).await, Frame::bulk("v"));
    }
    assert_eq!(a.view.read().unwrap().pending(), None);
}

#[tokio::test]
async fn test_setring_retry_and_stale_ring_delete_nothing() {
    let a = Node::start().await;
    let mut client = a.client().await;
    let ring = Ring::new(2, 128, [a.addr.as_str()]);
    send_ring(&mut client, "MRC.SETRING", &ring).await;
    send(&mut client, &["SET", "k", "v"]).await;

    // Same epoch (a retry) and an older one: no keys are touched.
    send_ring(&mut client, "MRC.SETRING", &Ring::new(2, 128, [OTHER])).await;
    send_ring(&mut client, "MRC.SETRING", &Ring::new(1, 128, [OTHER])).await;
    assert_eq!(send(&mut client, &["GET", "k"]).await, Frame::bulk("v"));
}
