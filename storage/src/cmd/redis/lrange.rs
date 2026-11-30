use bytes::Bytes;
use std::vec::IntoIter;
use std::slice;

use common::frame::Frame;
use crate::db::Db;
use crate::db::errors::ERR_NOT_INTEGER;
use crate::cmd::command::Command;
use crate::cluster::{SharedView, with_owned_keys};

/// LRANGE key start stop
/// Returns the elements of the list between `start` and `stop` (both inclusive).
/// Negative indices count from the end of the list (-1 is the last element).
#[derive(Debug)]
pub struct LRange {
    key: Bytes,
    start: i64,
    stop: i64,
}

impl LRange {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "LRANGE", Command::extract_bytes)?;
        let start = Command::require_arg(iter, "LRANGE", Self::extract_index)?;
        let stop = Command::require_arg(iter, "LRANGE", Self::extract_index)?;

        // Strict check: exactly 3 arguments
        if iter.next().is_some() {
            return Err(Command::wrong_args("LRANGE"));
        }

        Ok(LRange { key, start, stop })
    }

    pub async fn execute(self, db: &Db, view: &SharedView, current_db: usize) -> Frame {
        let result = with_owned_keys(view, slice::from_ref(&self.key), || {
            db.lrange(current_db, &self.key, self.start, self.stop)
        });
        match result.and_then(|r| r) {
            Ok(items) => Frame::Array(items.into_iter().map(Frame::Bulk).collect()),
            Err(err_msg) => Frame::Error(err_msg),
        }
    }

    /// Helper: Parses a bulk string like "-1" into an i64 index.
    fn extract_index(frame: Frame) -> Result<i64, String> {
        let bytes = Command::extract_bytes(frame)?;
        std::str::from_utf8(&bytes)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or_else(|| ERR_NOT_INTEGER.to_string())
    }
}
