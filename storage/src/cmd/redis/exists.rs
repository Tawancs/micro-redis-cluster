use bytes::Bytes;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::db::Db;
use crate::cmd::command::Command;
use crate::cluster::{SharedView, with_owned_keys};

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

    pub async fn execute(self, db: &Db, view: &SharedView, current_db: usize) -> Frame {
        // Every key must be ours. The router sends each key to its own owner.
        let result = with_owned_keys(view, &self.keys, || {
            self.keys.iter().filter(|key| db.exists(current_db, key)).count()
        });
        match result {
            Ok(count) => Frame::Integer(count as i64),
            Err(e) => Frame::Error(e),
        }
    }
}