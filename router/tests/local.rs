//! A real router on a random port, talked to over TCP. These commands never
//! reach a node, so no storage node is running.

use std::sync::Arc;

use common::{Client, Frame, Ring};
use router::ring_cache::RingCache;
use router::server;
use router::session::DEFAULT_RETRY_BUDGET;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Helper: starts a router whose ring points at a node that isn't running.
async fn start_router() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ring = Arc::new(RingCache::new("127.0.0.1:1", Ring::new(1, 16, ["127.0.0.1:1"])));
    tokio::spawn(server::run(listener, ring, DEFAULT_RETRY_BUDGET));
    addr
}

/// Helper: reads exactly `len` bytes of reply.
async fn read_exactly(socket: &mut TcpStream, len: usize) -> Vec<u8> {
    let mut reply = vec![0; len];
    socket.read_exact(&mut reply).await.unwrap();
    reply
}

#[tokio::test]
async fn test_ping_and_select_over_tcp() {
    let mut client = Client::connect(start_router().await).await.unwrap();
    assert_eq!(client.command(["PING"]).await.unwrap(), Frame::Simple("PONG".into()));
    assert_eq!(client.command(["SELECT", "0"]).await.unwrap(), Frame::ok());
    assert_eq!(client.command(["SELECT", "1"]).await.unwrap(), Frame::error("ERR DB index is out of range"));
    // An error doesn't close the connection.
    assert_eq!(client.command(["PING", "still here"]).await.unwrap(), Frame::bulk("still here"));
}

#[tokio::test]
async fn test_pipelined_and_inline_requests() {
    let mut socket = TcpStream::connect(start_router().await).await.unwrap();
    // Two RESP requests, an empty inline line, and an inline PING, all in one write.
    socket.write_all(b"*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nPING\r\n$2\r\nhi\r\n\r\nPING\r\n").await.unwrap();
    let expected = b"+PONG\r\n$2\r\nhi\r\n+PONG\r\n";
    assert_eq!(read_exactly(&mut socket, expected.len()).await, expected);
}

#[tokio::test]
async fn test_bad_resp_gets_an_error_then_hang_up() {
    let mut socket = TcpStream::connect(start_router().await).await.unwrap();
    socket.write_all(b"*1\r\n$4\r\nPING\r\n*1\r\n$x\r\n").await.unwrap();
    let mut reply = Vec::new();
    socket.read_to_end(&mut reply).await.unwrap(); // returns once the router hangs up
    let reply = String::from_utf8(reply).unwrap();
    assert!(reply.starts_with("+PONG\r\n-ERR Protocol error"), "got {reply:?}");
}
