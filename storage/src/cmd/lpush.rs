use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;

pub struct LPush {
    key: Bytes,
    values: Vec<Bytes>,
}

impl LPush {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "LPUSH", Command::extract_bytes)?;
        let values = Command::collect_remaining_args(iter)?;

        if values.is_empty() {
            return Err(Command::wrong_args("LPUSH"));
        }

        Ok(Self { key, values })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        match db.lpush(current_db, self.key, self.values) {
            Ok(len) => Frame::Integer(len as i64),
            Err(e) => Frame::Error(e),
        }
    }
}