//! End-to-end: a real storage server on a random port, driven by common::Client
//! the same way the router (or another node) will drive it.

use std::sync::Arc;

use common::{Client, Frame};
use storage::{db::Db, server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Helper: Starts a storage server on a free port and returns its address.
async fn start_server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let db: Arc<Db> = Db::new();
    tokio::spawn(server::run(listener, db));
    addr
}

#[tokio::test]
async fn test_client_round_trips_against_storage() {
    let addr = start_server().await;
    let mut client = Client::connect(addr).await.unwrap();

    assert_eq!(client.command(["PING"]).await.unwrap(), Frame::Simple("PONG".into()));
    assert_eq!(client.command(["SET", "k", "v"]).await.unwrap(), Frame::ok());
    assert_eq!(client.command(["GET", "k"]).await.unwrap(), Frame::bulk("v"));
    assert_eq!(client.command(["GET", "missing"]).await.unwrap(), Frame::Null);
    assert_eq!(client.command(["RPUSH", "l", "a", "b"]).await.unwrap(), Frame::Integer(2));
    assert_eq!(
        client.command(["LRANGE", "l", "0", "-1"]).await.unwrap(),
        Frame::Array(vec![Frame::bulk("a"), Frame::bulk("b")])
    );
    assert!(matches!(
        client.command(["GET", "l"]).await.unwrap(),
        Frame::Error(e) if e.starts_with("WRONGTYPE")
    ));
}

#[tokio::test]
async fn test_blpop_timeout_reaches_client_as_null_array() {
    let addr = start_server().await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(client.command(["BLPOP", "empty", "0.05"]).await.unwrap(), Frame::NullArray);
}

#[tokio::test]
async fn test_inline_commands_over_tcp() {
    let addr = start_server().await;
    let mut socket = TcpStream::connect(addr).await.unwrap();
    // An empty line is skipped; each command gets one reply.
    socket.write_all(b"\r\nSET k v\r\nGET k\r\n").await.unwrap();

    let expected = b"+OK\r\n$1\r\nv\r\n";
    let mut reply = vec![0; expected.len()];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(&reply, expected);
}
