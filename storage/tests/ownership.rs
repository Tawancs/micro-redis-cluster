//! A real node with a two-node ring: it serves its own keys and answers
//! `-MOVED <epoch>` for everything else, whoever sent the request.
 
use std::net::SocketAddr;
use std::sync::Arc;
 
use common::{Client, Frame, Ring};
use storage::{cluster::{NodeView, SharedView}, db::Db, server};
use tokio::net::TcpListener;
 
/// Another node in the ring. Nothing listens there; we only need its keys.
const OTHER: &str = "127.0.0.1:1";
 
/// Starts a node and lets `ring_for` decide its ring from its own address.
async fn start_node(ring_for: impl FnOnce(&str) -> Option<Ring>) -> (SocketAddr, SharedView) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let view = NodeView::shared(addr.to_string());
    if let Some(ring) = ring_for(&addr.to_string()) {
        view.write().unwrap().install_ring(ring);
    }
    let db: Arc<Db> = Db::new();
    tokio::spawn(server::run(listener, db, Arc::clone(&view)));
    (addr, view)
}
 
/// First key (key0, key1, ...) that `addr` owns in `view`'s ring.
fn key_owned_by(view: &SharedView, addr: &str) -> String {
    let view = view.read().unwrap();
    (0..)
        .map(|i| format!("key{i}"))
        .find(|k| view.ring().is_owner(k.as_bytes(), addr))
        .unwrap()
}
 
/// Sends one command. Args are copied into Strings, so they can borrow locals.
async fn send(client: &mut Client, args: &[&str]) -> Frame {
    client.command(args.iter().map(|a| a.to_string())).await.unwrap()
}
 
fn moved(epoch: u64) -> Frame {
    Frame::Error(format!("MOVED {epoch}"))
}
 
#[tokio::test]
async fn test_fresh_node_refuses_every_key() {
    let (addr, _) = start_node(|_| None).await;
    let mut client = Client::connect(addr).await.unwrap();
 
    assert_eq!(client.command(["GET", "foo"]).await.unwrap(), moved(0));
    assert_eq!(client.command(["SET", "foo", "bar"]).await.unwrap(), moved(0));
    // Commands without a key still work.
    assert_eq!(client.command(["PING"]).await.unwrap(), Frame::Simple("PONG".into()));
}
 
#[tokio::test]
async fn test_node_serves_its_keys_and_refuses_the_others() {
    let (addr, view) = start_node(|me| Some(Ring::new(1, 128, [me, OTHER]))).await;
    let me = addr.to_string();
    let mine = key_owned_by(&view, &me);
    let theirs = key_owned_by(&view, OTHER);
    let mut client = Client::connect(addr).await.unwrap();
 
    // Our key: normal Redis behaviour.
    assert_eq!(send(&mut client, &["SET", &mine, "v"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["GET", &mine]).await, Frame::bulk("v"));
    assert_eq!(send(&mut client, &["EXISTS", &mine]).await, Frame::Integer(1));
 
    // Their key: every keyed command is refused, and nothing is stored.
    let refused: [&[&str]; 7] = [
        &["SET", &theirs, "v"],
        &["GET", &theirs],
        &["EXISTS", &theirs],
        &["LPUSH", &theirs, "a"],
        &["RPUSH", &theirs, "a"],
        &["LRANGE", &theirs, "0", "-1"],
        &["LLEN", &theirs],
    ];
    for args in refused {
        assert_eq!(send(&mut client, args).await, moved(1), "{args:?}");
    }
 
    // One foreign key is enough to refuse a multi-key command.
    assert_eq!(send(&mut client, &["EXISTS", &mine, &theirs]).await, moved(1));
}
 
 #[tokio::test]
async fn test_setring_turns_a_fresh_node_on() {
    let (addr, _) = start_node(|_| None).await;
    let me = addr.to_string();
    let mut client = Client::connect(addr).await.unwrap();

    // Fresh: refuses everything.
    assert_eq!(send(&mut client, &["SET", "foo", "bar"]).await, moved(0));

    // The coordinator gives it a ring where it is the only node.
    assert_eq!(send(&mut client, &["MRC.SETRING", "1", "128", &me]).await, Frame::ok());
    assert_eq!(send(&mut client, &["SET", "foo", "bar"]).await, Frame::ok());
    assert_eq!(send(&mut client, &["GET", "foo"]).await, Frame::bulk("bar"));

    // MRC.RING shows what was installed.
    let ring = Ring::from_frame(&send(&mut client, &["MRC.RING"]).await).unwrap();
    assert_eq!(ring, Ring::new(1, 128, [me.as_str()]));
}

#[tokio::test]
async fn test_setring_ignores_older_epochs_and_accepts_retries() {
    let (addr, view) = start_node(|me| Some(Ring::new(2, 128, [me]))).await;
    let me = addr.to_string();
    let mut client = Client::connect(addr).await.unwrap();

    // Same epoch again (a coordinator retry): OK, nothing changes.
    assert_eq!(send(&mut client, &["MRC.SETRING", "2", "128", &me, OTHER]).await, Frame::ok());
    assert_eq!(view.read().unwrap().ring().nodes(), std::slice::from_ref(&me));

    // An older ring arriving late is refused and ignored.
    assert!(matches!(
        send(&mut client, &["MRC.SETRING", "1", "128", OTHER]).await,
        Frame::Error(e) if e.starts_with("ERR stale ring")
    ));
    assert_eq!(view.read().unwrap().epoch(), 2);
    assert_eq!(send(&mut client, &["SET", "foo", "bar"]).await, Frame::ok());
}

#[tokio::test]
async fn test_setring_can_hand_every_key_away() {
    let (addr, _) = start_node(|me| Some(Ring::new(1, 128, [me]))).await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(send(&mut client, &["SET", "foo", "bar"]).await, Frame::ok());

    // The node is removed: the new ring doesn't contain it, so it owns nothing.
    assert_eq!(send(&mut client, &["MRC.SETRING", "2", "128", OTHER]).await, Frame::ok());
    assert_eq!(send(&mut client, &["GET", "foo"]).await, moved(2));
}

#[tokio::test]
async fn test_setring_rejects_bad_arguments() {
    let (addr, _) = start_node(|_| None).await;
    let mut client = Client::connect(addr).await.unwrap();

    for args in [&["MRC.SETRING"][..], &["MRC.SETRING", "1"], &["MRC.SETRING", "x", "128", "a:1"]] {
        assert!(matches!(send(&mut client, args).await, Frame::Error(e) if e.starts_with("ERR")), "{args:?}");
    }
    // Nothing was installed.
    assert_eq!(send(&mut client, &["GET", "foo"]).await, moved(0));
}

#[tokio::test]
async fn test_keycount_counts_the_keys_the_node_holds() {
    let (addr, _) = start_node(|me| Some(Ring::new(1, 128, [me]))).await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(send(&mut client, &["MRC.KEYCOUNT"]).await, Frame::Integer(0));

    send(&mut client, &["SET", "a", "1"]).await;
    send(&mut client, &["SET", "b", "2"]).await;
    send(&mut client, &["RPUSH", "list", "x", "y"]).await;
    send(&mut client, &["SET", "a", "3"]).await; // overwrite: still one key
    assert_eq!(send(&mut client, &["MRC.KEYCOUNT"]).await, Frame::Integer(3));

    // It takes no arguments.
    assert!(matches!(send(&mut client, &["MRC.KEYCOUNT", "x"]).await, Frame::Error(_)));
}