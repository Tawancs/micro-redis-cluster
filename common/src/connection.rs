//! The server side of one client connection: reads requests, buffers replies.
//! Used by every process that accepts RESP clients (router, coordinator).

use std::io::{self, Cursor};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;

use crate::frame::{Frame, ParseError};

/// A client talking RESP to this server.
///
/// Same idea as the storage node's connection: replies are buffered and sent
/// right before we have to wait for the client again. A client that pipelines
/// many commands (redis-benchmark does) gets its replies in a few large writes
/// instead of one tiny write per command.
pub struct ClientConnection {
    stream: BufWriter<TcpStream>,
    buffer: BytesMut,
}

impl ClientConnection {
    pub fn new(socket: TcpStream) -> Self {
        ClientConnection {
            stream: BufWriter::new(socket),
            buffer: BytesMut::with_capacity(4096),
        }
    }

    /// Reads the next request. Accepts inline commands too (`PING\r\n` from nc).
    ///
    /// Returns `Ok(None)` when the client hung up between requests. Bad RESP is
    /// an error of kind [`io::ErrorKind::InvalidData`].
    pub async fn read_request(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if let Some(frame) = self.parse_request()? {
                return Ok(Some(frame));
            }
            // Nothing complete is buffered, so we're about to wait for the
            // client. Send the replies it's waiting for first.
            self.flush().await?;
            if self.stream.read_buf(&mut self.buffer).await? == 0 {
                return if self.buffer.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, "client closed in the middle of a request"))
                };
            }
        }
    }

    /// Queues a reply. It goes out on the next flush.
    pub async fn write_frame(&mut self, frame: &Frame) -> io::Result<()> {
        self.stream.write_all(&frame.serialize()).await
    }

    /// Sends every queued reply now.
    pub async fn flush(&mut self) -> io::Result<()> {
        self.stream.flush().await
    }

    fn parse_request(&mut self) -> io::Result<Option<Frame>> {
        let mut cursor = Cursor::new(&self.buffer[..]);
        match Frame::parse_request(&mut cursor) {
            Ok(frame) => {
                let consumed = cursor.position() as usize;
                self.buffer.advance(consumed);
                Ok(Some(frame))
            }
            Err(ParseError::Incomplete) => Ok(None),
            Err(ParseError::Malformed(e)) => Err(io::Error::new(io::ErrorKind::InvalidData, e)),
        }
    }
}
