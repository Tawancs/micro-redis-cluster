use std::sync::Arc;
use std::io::Cursor;
use bytes::{BytesMut, Buf};
use tokio::net::TcpStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::time::{timeout, Duration}; 

use crate::db::Db;
use common::frame::{Frame, ParseError};
use crate::cmd::command::Command;
use crate::cluster::SharedView;
 
/// A client connection that speaks RESP.
///
/// Writes are buffered. They're flushed automatically right before a read has
/// to wait for the network (and before a blocking command waits), so a client
/// that pipelines several commands gets all their replies in one go, and a
/// client that sends one command at a time still gets each reply right away.
/// Call [`Connection::flush`] if you write without reading afterward.
pub struct Connection {
    stream: BufWriter<TcpStream>,
    buffer: BytesMut,
    current_db: usize,
    is_new_session: bool,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream: BufWriter::new(stream),
            buffer: BytesMut::with_capacity(4096),
            current_db: 0,
            is_new_session: true,
        }
    }

    pub async fn handle(&mut self, db: Arc<Db>, view: SharedView) {
        loop {
            // Parse a frame from the existing buffer
            match self.parse_frame() {
                // An empty inline line is ignored, as in Redis.
                Ok(Some(Frame::Array(args))) if args.is_empty() => continue,
                Ok(Some(frame)) => {    
                    let response = match Command::from_frame(frame) {
                        Ok(cmd) => {
                            // A blocking command may wait a long time, so send
                            // the replies to earlier pipelined commands first.
                            if matches!(cmd, Command::BlPop(_) | Command::BrPop(_)) {
                                if let Err(e) = self.flush().await {
                                    eprintln!("Client disconnected or fail to write response: {:?}", e);
                                    return;
                                }
                            }
                            let is_exempt = cmd.is_exempt_from_session_lock();
                            let resp = cmd.execute(&db, &view, &mut self.current_db, self.is_new_session).await;
                            if !is_exempt {
                                self.is_new_session = false;
                            }
                            resp
                        }
                        Err(e) => {
                            self.is_new_session = false;
                            Frame::Error(e)
                        }
                    };
                                
                    if let Err(e) = self.write_response(&response).await {
                        eprintln!("Client disconnected or fail to write response: {:?}", e);
                        return; // Drop the connection to prevent buffer corruption
                    }
                }
                Ok(None) => {
                    // Wait for more data to arrive on the socket
                    if !self.read_from_socket().await {
                        return; // Drop the connection to prevent buffer corruption
                    }
                }
                Err(e) => {
                    eprintln!("Protocol error: {:?}", e); // Invalid RESP data.
                    // Still deliver the replies to the commands before the bad one.
                    let _ = self.flush().await;
                    return; // Drop the connection to prevent buffer corruption
                }
            }
        }
    }

    async fn read_from_socket(&mut self) -> bool {
        // Nothing complete is buffered, so we're about to wait.
        // Send any pending replies first.
        if let Err(e) = self.flush().await {
            eprintln!("Client disconnected or fail to write response: {:?}", e);
            return false;
        }
 
        let read_future = self.stream.read_buf(&mut self.buffer);

        match timeout(Duration::from_secs(300), read_future).await {
            Ok(Ok(0)) => {
                println!("Client disconnected cleanly.");
                false
            }
            Ok(Ok(_bytes_read)) => true, // Data read successfully
            Ok(Err(e)) => {
                eprintln!("Socket read error: {:?}", e);
                false 
            }
            Err(_) => {
                println!("Connection timed out after 300s of inactivity. Disconnecting.");
                false // Timeout occurred
            }
        }
    }

    /// Queue a response to be sent. It goes out on the next flush.
    async fn write_response(&mut self, response: &Frame) -> std::io::Result<()> {
        let response_bytes = response.serialize();
        self.stream.write_all(&response_bytes).await?;
        Ok(())
    }

    /// Send every queued response now.
    pub async fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush().await
    }

    fn parse_frame(&mut self) -> Result<Option<Frame>, ParseError> {
        let mut cursor = Cursor::new(&self.buffer[..]);
        
        // parse_request also accepts inline commands like `PING\r\n` (for nc/telnet).
        match Frame::parse_request(&mut cursor) {
            Ok(frame) => {
                // Read the exact integer distance the cursor moved.
                let bytes_consumed = cursor.position() as usize;
                // Advance to the next unread byte in the buffer
                self.buffer.advance(bytes_consumed);
                
                Ok(Some(frame))
            }
            Err(ParseError::Incomplete) => Ok(None),
            Err(ParseError::Malformed(e)) => Err(ParseError::Malformed(e)),
        }
    }
}