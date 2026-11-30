use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::Client;
use crate::frame::Frame;

/// Helper: Starts a fake server that reads one request, checks it, and
/// answers with `reply` (written in two pieces to exercise buffering).
async fn fake_server(expected_request: Vec<u8>, reply: Vec<u8>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = vec![0; expected_request.len()];
        socket.read_exact(&mut request).await.unwrap();
        assert_eq!(request, expected_request);
        let (first, second) = reply.split_at(reply.len() / 2);
        socket.write_all(first).await.unwrap();
        socket.flush().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        socket.write_all(second).await.unwrap();
    });
    addr
}

#[tokio::test]
async fn test_command_sends_bulk_array_and_reads_reply() {
    let addr = fake_server(
        b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n".to_vec(),
        b"+OK\r\n".to_vec(),
    )
    .await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(client.command(["SET", "k", "v"]).await.unwrap(), Frame::ok());
}

#[tokio::test]
async fn test_error_reply_is_ok_frame() {
    let addr = fake_server(b"*1\r\n$4\r\nNOPE\r\n".to_vec(), b"-ERR unknown command 'NOPE'\r\n".to_vec()).await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(
        client.command(["NOPE"]).await.unwrap(),
        Frame::error("ERR unknown command 'NOPE'")
    );
}

#[tokio::test]
async fn test_reads_nested_array_reply() {
    let reply = Frame::Array(vec![Frame::bulk("a"), Frame::Null, Frame::Integer(3)]);
    let addr = fake_server(b"*1\r\n$1\r\nX\r\n".to_vec(), reply.serialize()).await;
    let mut client = Client::connect(addr).await.unwrap();
    assert_eq!(client.command(["X"]).await.unwrap(), reply);
}

#[tokio::test]
async fn test_server_hanging_up_is_an_error() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        // Read the request, then hang up without answering.
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0; 14];
        socket.read_exact(&mut request).await.unwrap();
        drop(socket);
    });
    let mut client = Client::connect(addr).await.unwrap();
    let err = client.command(["PING"]).await.unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
}
