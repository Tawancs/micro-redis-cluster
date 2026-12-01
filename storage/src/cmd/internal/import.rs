use std::collections::VecDeque;
use std::vec::IntoIter;

use bytes::Bytes;
use common::frame::Frame;
use crate::cluster::{SharedView, CLUSTER_DB};
use crate::cmd::command::Command;
use crate::db::{Db, RedisValue};

/// `MRC.IMPORT <epoch> <key> string <value>` or
/// `MRC.IMPORT <epoch> <key> list <item>...`: step 2 of a migration. A source
/// node hands one key to its new owner.
///
/// The key is overwritten with exactly the value sent, so sending it twice
/// gives the same result (safe to retry). It skips the ownership check: the
/// destination doesn't own the key yet, that only happens at the flip.
///
/// `epoch` is the epoch of the ring the cluster is moving to. Once this node
/// has installed that ring (or a newer one), it may already have accepted new
/// writes to the key, so a late import is refused instead of overwriting them.
#[derive(Debug)]
pub struct MrcImport {
    epoch: u64,
    key: Bytes,
    value: RedisValue,
}

impl MrcImport {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let epoch = Command::require_arg(iter, "MRC.IMPORT", Command::extract_string)?;
        let epoch: u64 = epoch.parse().map_err(|_| format!("ERR invalid epoch '{epoch}'"))?;
        let key = Command::require_arg(iter, "MRC.IMPORT", Command::extract_bytes)?;
        let kind = Command::require_arg(iter, "MRC.IMPORT", Command::extract_string)?;
        let items = Command::collect_remaining_args(iter)?;

        let value = match (kind.to_lowercase().as_str(), items.len()) {
            ("string", 1) => RedisValue::String(items.into_iter().next().unwrap()),
            // An empty list doesn't exist in Redis, so there's nothing to send.
            ("list", n) if n > 0 => RedisValue::List(VecDeque::from(items)),
            ("string" | "list", _) => return Err(Command::wrong_args("MRC.IMPORT")),
            _ => return Err(format!("ERR unknown import type '{kind}'")),
        };
        Ok(MrcImport { epoch, key, value })
    }

    /// The arguments (command name included) that import `key` with `value`
    /// at `epoch`. `MRC.MIGRATE` uses this, so both sides share one format.
    pub fn args(epoch: u64, key: &Bytes, value: &RedisValue) -> Result<Vec<Bytes>, String> {
        let mut args = vec![Bytes::from("MRC.IMPORT"), Bytes::from(epoch.to_string()), key.clone()];
        match value {
            RedisValue::String(v) => {
                args.push(Bytes::from("string"));
                args.push(v.clone());
            }
            RedisValue::List(items) => {
                args.push(Bytes::from("list"));
                args.extend(items.iter().cloned());
            }
            // No command creates these yet, so they can't be moved yet either.
            RedisValue::Set(_) | RedisValue::Hash(_) => {
                return Err("ERR cannot migrate this value type".to_string());
            }
        }
        Ok(args)
    }

    pub fn execute(self, db: &Db, view: &SharedView) -> Frame {
        // Hold the ring lock while writing, so an MRC.SETRING to this epoch
        // can't land between the epoch check and the write.
        let view = view.read().unwrap();
        let current = view.epoch();
        if current >= self.epoch {
            return Frame::Error(format!(
                "ERR stale import: epoch {} is not newer than current epoch {current}",
                self.epoch
            ));
        }
        db.with_data(CLUSTER_DB, |entries| entries.insert(self.key, self.value));
        Frame::ok()
    }
}
