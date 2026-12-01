use std::vec::IntoIter;

use common::frame::Frame;
use common::Ring;
use crate::cluster::{FreezeOutcome, SharedView, CLUSTER_DB};
use crate::cmd::command::Command;
use crate::db::Db;

/// `MRC.FREEZE <epoch> <vnodes> <node>...`: step 1 of a migration. The
/// coordinator tells a source node which ring the cluster is moving to.
///
/// From now on, writes to keys this node owns but won't own in that ring get
/// `-TRYAGAIN`. Reads still work, and keys that stay here are untouched.
/// Replies with how many keys are frozen, so the coordinator (and you, in
/// `redis-cli`) can see how much is about to move.
#[derive(Debug)]
pub struct MrcFreeze {
    ring: Ring,
}

impl MrcFreeze {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let args: Vec<Frame> = iter.collect();
        if args.len() < 2 {
            return Err(Command::wrong_args("MRC.FREEZE"));
        }
        let ring = Ring::from_args(&args).map_err(|e| format!("ERR {e}"))?;
        Ok(MrcFreeze { ring })
    }

    pub fn execute(self, db: &Db, view: &SharedView) -> Frame {
        // The write lock waits for every command still running (they hold the
        // read lock). So every write acknowledged before this point is
        // already in the data, and every write after it sees the freeze.
        let mut view = view.write().unwrap();
        if let FreezeOutcome::Refused(e) = view.freeze(self.ring) {
            return Frame::Error(e);
        }
        // Still under the ring lock, so the count matches what MIGRATE will send.
        let frozen = db.with_data(CLUSTER_DB, |entries| {
            entries.keys().filter(|key| view.is_frozen(key)).count()
        });
        Frame::Integer(frozen as i64)
    }
}
