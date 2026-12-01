use bytes::Bytes;
use std::vec::IntoIter;
use std::slice;

use crate::db::{Db};
use common::frame::Frame;
use crate::cmd::command::Command;
use crate::cluster::{SharedView, with_writable_keys};

#[derive(Debug)]
pub struct Set {
    key: Bytes,
    value: Bytes,
}

impl Set {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let key = Command::require_arg(iter, "SET", Command::extract_bytes)?;
        let value = Command::require_arg(iter, "SET", Command::extract_bytes)?;

        if iter.next().is_some() {
            return Err(Command::wrong_args("SET"));
        }

        Ok(Set { key, value })
    }

    pub async fn execute(self, db: &Db, view: &SharedView, current_db: usize) -> Frame {
        let Set { key, value } = self;
        match with_writable_keys(view, slice::from_ref(&key), || db.set(current_db, key.clone(), value)) {
            Ok(()) => Frame::Simple("OK".to_string()),
            Err(e) => Frame::Error(e),
        }
    }
}