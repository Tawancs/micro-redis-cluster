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
mod test;
