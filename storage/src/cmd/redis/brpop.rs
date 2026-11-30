use bytes::Bytes;
use std::vec::IntoIter;

use crate::cmd::command::Command;

use crate::db::Db;

use common::frame::Frame;

pub struct BrPop {
    keys: Vec<Bytes>,
    timeout: f64,
}

impl BrPop {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let keys = Command::collect_remaining_args(iter)?;
        let (keys, timeout) = Command::parse_blocking_pop_args(keys, "BRPOP")?;
        Ok(Self { keys, timeout })
    }

    pub async fn execute(self, db: &Db, current_db: usize) -> Frame {
        let action = match db.prepare_blocking_pop(current_db, &self.keys, |val| val.rpop()) {
            Ok(action) => action,
            Err(e) => return Frame::Error(e),
        };

        Command::execute_blocking_pop(action, self.timeout).await        
    }
}