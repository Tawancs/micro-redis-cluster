use std::vec::IntoIter;

use common::frame::Frame;
use common::Ring;
use crate::cluster::{InstallOutcome, SharedView, CLUSTER_DB};
use crate::cmd::command::Command;
use crate::db::Db;

/// `MRC.SETRING <epoch> <vnodes> <node>...`: the coordinator telling this node
/// which ring to follow from now on.
///
/// Only a newer epoch is installed. The same epoch again is a harmless retry
/// and gets `+OK`. An older epoch is refused, so a message that arrives late
/// can never roll the node back to a ring it has already moved past.
///
/// Installing a ring is also the last step of a migration on this node: keys
/// it no longer owns are deleted (they were copied to their new owner by
/// `MRC.MIGRATE`), and the freeze ends.
#[derive(Debug)]
pub struct MrcSetRing {
    ring: Ring,
}

impl MrcSetRing {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        let args: Vec<Frame> = iter.collect();
        if args.len() < 2 {
            return Err(Command::wrong_args("MRC.SETRING"));
        }
        // Same decoder the router and coordinator use, so all sides agree.
        let ring = Ring::from_args(&args).map_err(|e| format!("ERR {e}"))?;
        Ok(MrcSetRing { ring })
    }

    pub fn execute(self, db: &Db, view: &SharedView) -> Frame {
        let new_epoch = self.ring.epoch();
        // The write lock waits for every keyed command that is still running
        // (they hold the read lock), and new ones wait for us. So no command
        // ever sees half of the old ring and half of the new one.
        let mut view = view.write().unwrap();
        match view.install_ring(self.ring) {
            InstallOutcome::Installed => {
                // Still under the ring lock: no command can read a key we
                // are about to drop, and no write can recreate one.
                let ring = view.ring();
                let me = view.self_addr();
                db.with_data(CLUSTER_DB, |entries| entries.retain(|key, _| ring.is_owner(key, me)));
                Frame::ok()
            }
            InstallOutcome::AlreadyCurrent => Frame::ok(),
            InstallOutcome::Stale { current } => Frame::Error(format!(
                "ERR stale ring: epoch {new_epoch} is older than current epoch {current}"
            )),
        }
    }
}
