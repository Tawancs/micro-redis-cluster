use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Exists {
    keys: Vec<Bytes>,
}

impl Exists {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let mut keys = Vec::new();
        // Check at least one key is provided
        keys.push(Command::require_arg(iter, "EXISTS", Command::extract_bytes)?);

        while let Some(frame) = iter.next() {
            keys.push(Command::extract_bytes(frame)?);
        }

        Ok(Exists { keys })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        let mut count = 0;
        for key in self.keys {
            if db.exists(current_db, &key) {
                count += 1;
            }
        }
        Frame::Integer(count)
    }
}