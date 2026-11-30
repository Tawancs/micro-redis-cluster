use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::{Db};
use crate::cmd::command::Command;

#[derive(Debug)]
pub struct Get {
    key: Bytes,
}

impl Get {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "GET", Command::extract_bytes)?;

        // Strict check: The iterator must be empty now
        if iter.next().is_some() {
            return Err(Command::wrong_args("GET"));
        }

        Ok(Get { key })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        match db.get(current_db, &self.key) {
            Ok(Some(value)) => Frame::Bulk(value),
            Ok(None) => Frame::Null,
            Err(err_msg) => Frame::Error(err_msg),
        }
    }
}