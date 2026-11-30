use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Ping {
    message: Option<Bytes>,
}

impl Ping {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        // doesn't require any arguments, but if there is one, it should be a single message
        let message = match iter.next() {
            Some(frame) => Some(Command::extract_bytes(frame)?),
            None => None,
        };

        if message.is_some() && iter.next().is_some() {
            return Err(Command::wrong_args("PING"));
        }

        Ok(Ping { message })
    }

    pub async fn execute(self) -> Frame {
        match self.message {
            Some(msg) => Frame::Bulk(msg),
            None => Frame::Simple("PONG".to_string()),
        }
    }
}