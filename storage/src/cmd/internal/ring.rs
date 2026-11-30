use std::vec::IntoIter;
 
use common::frame::Frame;
use crate::cluster::SharedView;
use crate::cmd::command::Command;
 
/// `MRC.RING`: replies with the ring this node currently follows, as
/// `epoch vnodes node...` (the same shape `MRC.SETRING` takes, so
/// `Ring::from_frame` can read it back). Mostly for debugging.
#[derive(Debug)]
pub struct MrcRing;
 
impl MrcRing {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        if iter.next().is_some() {
            return Err(Command::wrong_args("MRC.RING"));
        }
        Ok(MrcRing)
    }
 
    pub fn execute(self, view: &SharedView) -> Frame {
        view.read().unwrap().ring().to_frame()
    }
}
 