use std::collections::BTreeMap;
use std::vec::IntoIter;

use bytes::Bytes;
use common::frame::Frame;
use common::Client;

use crate::cluster::{SharedView, CLUSTER_DB};
use crate::cmd::command::Command;
use crate::cmd::internal::import::MrcImport;
use crate::db::Db;

/// `MRC.MIGRATE`: step 2 of a migration. Sends every frozen key to its owner
/// in the pending ring with `MRC.IMPORT`, and replies `+OK` only after every
/// destination acknowledged every key.
///
/// It takes no target: the pending ring already says where each key goes,
/// and in a remove-node the keys go to several destinations.
///
/// Running it twice sends the same values again (frozen keys can't change),
/// and imports overwrite, so the result is the same.
///
/// There is no timeout: the network may be slow but is reliable, and giving
/// up on a slow destination would abort a change that was going to succeed.
/// Only a real failure (refused connection, error reply) is reported.
#[derive(Debug)]
pub struct MrcMigrate;

/// One `MRC.IMPORT` command, as its arguments.
type ImportArgs = Vec<Bytes>;

impl MrcMigrate {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        if iter.next().is_some() {
            return Err(Command::wrong_args("MRC.MIGRATE"));
        }
        Ok(MrcMigrate)
    }

    pub async fn execute(self, db: &Db, view: &SharedView) -> Frame {
        let batches = match Self::snapshot(db, view) {
            Ok(batches) => batches,
            Err(e) => return Frame::Error(e),
        };
        // The locks are released now: sending is network I/O, and the
        // frozen keys can't change while we send them.
        for (dest, imports) in batches {
            if let Err(e) = Self::send_all(&dest, imports).await {
                return Frame::Error(format!("ERR migrate to {dest} failed: {e}"));
            }
        }
        Frame::ok()
    }

    /// Copies out every frozen key as an `MRC.IMPORT`, grouped by the node it
    /// moves to. Done under the ring lock and the data lock, so it is one
    /// consistent picture of the data after the freeze.
    fn snapshot(db: &Db, view: &SharedView) -> Result<BTreeMap<String, Vec<ImportArgs>>, String> {
        let view = view.read().unwrap();
        let pending = view.pending().ok_or("ERR not frozen: send MRC.FREEZE first")?;

        db.with_data(CLUSTER_DB, |entries| {
            let mut batches: BTreeMap<String, Vec<ImportArgs>> = BTreeMap::new();
            for (key, value) in entries.iter().filter(|(key, _)| view.is_frozen(key)) {
                // Frozen means the pending ring has an owner for it that isn't us.
                let dest = pending.owner(key).expect("frozen key has an owner").to_string();
                batches.entry(dest).or_default().push(MrcImport::args(pending.epoch(), key, value)?);
            }
            Ok(batches)
        })
    }

    /// Sends every import to `dest`, one at a time, and checks each `+OK`.
    async fn send_all(dest: &str, imports: Vec<ImportArgs>) -> Result<(), String> {
        let mut client = Client::connect(dest).await.map_err(|e| e.to_string())?;

        for args in imports {
            let reply = client.command(args).await.map_err(|e| e.to_string())?;
            match reply {
                Frame::Simple(s) if s == "OK" => {}
                Frame::Error(e) => return Err(e),
                other => return Err(format!("unexpected reply {other:?}")),
            }
        }
        Ok(())
    }
}
