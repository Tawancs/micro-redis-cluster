use std::str;
use std::vec::IntoIter;

use common::frame::Frame;
use crate::cmd::command::Command;
use crate::db::{Db, errors};

#[derive(Debug)]
pub struct Select {
    db_index: usize,
}

impl Select {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let db_bytes = Command::require_arg(iter, "SELECT", Command::extract_bytes)?;
        // validate that it can be converted to a valid usize
        let db_str = str::from_utf8(&db_bytes)
                    .map_err(|_| errors::ERR_INVALID_DB_INDEX.to_string())?;
        let db_index = db_str
                    .parse::<usize>()
                    .map_err(|_| errors::ERR_INVALID_DB_INDEX.to_string())?;
        Ok(Select { db_index })
    }

    pub async fn execute(self, db: &Db, current_db: &mut usize, is_new_session: bool) -> Frame {
        if !is_new_session {
            return Frame::Error(errors::ERR_SELECT_NOT_ALLOWED.to_string());
        }

        if !db.is_valid_index(self.db_index) {
            return Frame::Error(errors::ERR_DB_INDEX_OUT_OF_RANGE.to_string());
        }
        *current_db = self.db_index;
        Frame::Simple("OK".to_string())
    }
}