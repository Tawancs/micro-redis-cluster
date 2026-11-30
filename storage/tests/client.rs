//! End-to-end: a real storage server on a random port, driven by common::Client
//! the same way the router (or another node) will drive it.

use std::sync::Arc;

use common::{Client, Frame, Ring};
use storage::{cluster::NodeView, db::Db, server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Helper: Starts a storage server on a free port and returns its address.
async fn start_server() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let db: Arc<Db> = Db::new();
    // A one-node ring: this server owns every key.
    let view = NodeView::single_node(addr.to_string());
    tokio::spawn(server::run(listener, db, view));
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

#[tokio::test]
async fn test_pipelined_commands_get_every_reply_in_order() {
    let addr = start_server().await;
    let mut socket = TcpStream::connect(addr).await.unwrap();
 
    // Many commands in one write: replies are buffered and flushed together.
    let mut request = Vec::new();
    let mut expected = Vec::new();
    for i in 0..100 {
        request.extend_from_slice(format!("SET k{i} v{i}\r\nGET k{i}\r\n").as_bytes());
        let value = format!("v{i}");
        expected.extend_from_slice(format!("+OK\r\n${}\r\n{value}\r\n", value.len()).as_bytes());
    }
    socket.write_all(&request).await.unwrap();
 
    let mut reply = vec![0; expected.len()];
    socket.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, expected);
}
 
#[tokio::test]
async fn test_replies_before_a_blocking_command_are_not_held_back() {
    let addr = start_server().await;
    let mut socket = TcpStream::connect(addr).await.unwrap();
    // BLPOP with timeout 0 blocks forever; PONG must still arrive.
    socket.write_all(b"PING\r\nBLPOP empty 0\r\n").await.unwrap();
 
    let mut reply = [0; 7];
    tokio::time::timeout(std::time::Duration::from_secs(1), socket.read_exact(&mut reply))
        .await
        .expect("PONG was held back by the blocking command")
        .unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
}
 
#[tokio::test]
async fn test_replies_before_a_protocol_error_are_delivered() {
    let addr = start_server().await;
    let mut socket = TcpStream::connect(addr).await.unwrap();
    // A good command, then garbage: we get PONG, then the server hangs up.
    socket.write_all(b"PING\r\n*1\r\n?x\r\n").await.unwrap();
 
    let mut reply = Vec::new();
    socket.read_to_end(&mut reply).await.unwrap();
    assert_eq!(reply, b"+PONG\r\n");
}
 
 #[tokio::test]
async fn test_mrc_ring_reports_the_nodes_ring() {
    let addr = start_server().await;
    let mut client = Client::connect(addr).await.unwrap();
    let reply = client.command(["MRC.RING"]).await.unwrap();
    let ring = Ring::from_frame(&reply).unwrap();
    assert_eq!(ring.epoch(), 1);
    assert_eq!(ring.nodes(), [addr.to_string()]);
}