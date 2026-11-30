use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;

pub struct RPush {
    key: Bytes,
    values: Vec<Bytes>,
}

impl RPush {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "RPUSH", Command::extract_bytes)?;
        let values = Command::collect_remaining_args(iter)?;
        
        if values.is_empty() {
            return Err(Command::wrong_args("RPUSH"));
        }

        Ok(Self { key, values })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        match db.rpush(current_db, self.key, self.values) {
            Ok(len) => Frame::Integer(len as i64),
            Err(e) => Frame::Error(e),
        }
    }
}