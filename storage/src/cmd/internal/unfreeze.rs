use std::vec::IntoIter;

use common::frame::Frame;
use crate::cluster::SharedView;
use crate::cmd::command::Command;

/// `MRC.UNFREEZE`: abort a migration before its commit point. Drops the
/// pending ring, so frozen keys take writes again and nothing has moved.
///
/// Replies `+OK` even if nothing was frozen, so the coordinator can send it
/// to every source without tracking which ones it already reached.
#[derive(Debug)]
pub struct MrcUnfreeze;

impl MrcUnfreeze {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        if iter.next().is_some() {
            return Err(Command::wrong_args("MRC.UNFREEZE"));
        }
        Ok(MrcUnfreeze)
    }

    pub fn execute(self, view: &SharedView) -> Frame {
        view.write().unwrap().unfreeze();
        Frame::ok()
    }
}
