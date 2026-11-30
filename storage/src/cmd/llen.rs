use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;

/// LLEN key
/// Returns the length of the list, or 0 if the key does not exist.
#[derive(Debug)]
pub struct LLen {
    key: Bytes,
}

impl LLen {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "LLEN", Command::extract_bytes)?;

        // Strict check: The iterator must be empty now
        if iter.next().is_some() {
            return Err(Command::wrong_args("LLEN"));
        }

        Ok(LLen { key })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        match db.llen(current_db, &self.key) {
            Ok(len) => Frame::Integer(len as i64),
            Err(err_msg) => Frame::Error(err_msg),
        }
    }
}
