use bytes::Bytes;
use std::vec::IntoIter;

use crate::db::{Db};
use common::frame::Frame;
use crate::cmd::command::Command;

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

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {        
        db.set(current_db, self.key, self.value);
        Frame::Simple("OK".to_string())
    }
}