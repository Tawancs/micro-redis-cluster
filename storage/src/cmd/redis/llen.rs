use bytes::Bytes;
use std::vec::IntoIter;
use std::slice;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;
use crate::cluster::{SharedView, with_owned_keys};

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

    pub async fn execute(self, db: &Db, view: &SharedView, current_db: usize) -> Frame {
        let result = with_owned_keys(view, slice::from_ref(&self.key), || db.llen(current_db, &self.key));
        match result.and_then(|r| r) {
            Ok(len) => Frame::Integer(len as i64),
            Err(err_msg) => Frame::Error(err_msg),
        }
    }
}
