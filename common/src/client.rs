//! A tiny RESP client: enough for the router to talk to a storage node, or
//! for one node to talk to another (e.g. during key migration).
 
use std::io::{self, Cursor};
 
use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, ToSocketAddrs};
 
use crate::frame::{Frame, ParseError};
 
/// One connection to a Redis-compatible server. Commands are sent one at a
/// time: each call waits for its reply.
pub struct Client {
    stream: TcpStream,
    buffer: BytesMut,
}
 
impl Client {
    pub async fn connect(addr: impl ToSocketAddrs) -> io::Result<Client> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Client {
            stream,
            buffer: BytesMut::with_capacity(4096),
        })
    }
 
    /// Send a command and wait for its reply. An error reply from the server
    /// comes back as `Ok(Frame::Error(..))`; `Err` means the connection failed.
    ///
    /// ```no_run
    /// # async fn demo() -> std::io::Result<()> {
    /// let mut client = common::Client::connect("127.0.0.1:6379").await?;
    /// client.command(["SET", "greeting", "hello"]).await?;
    /// # Ok(()) }
    /// ```
    pub async fn command<I, A>(&mut self, args: I) -> io::Result<Frame>
    where
        I: IntoIterator<Item = A>,
        A: Into<Bytes>,
    {
        let request = Frame::Array(args.into_iter().map(|a| Frame::Bulk(a.into())).collect());
        self.write_frame(&request).await?;
        match self.read_frame().await? {
            Some(reply) => Ok(reply),
            None => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "server closed the connection")),
        }
    }
 
    /// Send any frame as-is (e.g. a request the router is forwarding untouched).
    pub async fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        self.stream.write_all(&frame.serialize()).await?;
        self.stream.flush().await
    }
 
    /// Read one reply frame.
    ///
    /// Returns `Ok(None)` if the server closed the connection cleanly.
    /// Malformed input is reported as an error of kind [`io::ErrorKind::InvalidData`].
    pub async fn read_frame(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if let Some(frame) = self.parse_frame()? {
                return Ok(Some(frame));
            }
            // Wait for more data to arrive on the socket
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "connection closed in the middle of a frame",
                    ))
                };
            }
        }
    }
 
    fn parse_frame(&mut self) -> io::Result<Option<Frame>> {
        let mut cursor = Cursor::new(&self.buffer[..]);
 
        match Frame::parse(&mut cursor) {
            Ok(frame) => {
                let bytes_consumed = cursor.position() as usize;
                self.buffer.advance(bytes_consumed);
                Ok(Some(frame))
            }
            Err(ParseError::Incomplete) => Ok(None),
            Err(ParseError::Malformed(e)) => Err(io::Error::new(io::ErrorKind::InvalidData, e)),
        }
    }
}
 
#[cfg(test)]
mod tests {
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
}
 