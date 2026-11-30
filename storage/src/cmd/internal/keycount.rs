use std::vec::IntoIter;
 
use common::frame::Frame;
use crate::cmd::command::Command;
use crate::db::Db;
 
/// `MRC.KEYCOUNT`: how many keys this node holds right now, as an integer.
///
/// Used by `cluster-ctl status` to show how keys are spread over the nodes,
/// and by Experiment 1 (key balance with different vnode counts).
#[derive(Debug)]
pub struct MrcKeyCount;
 
impl MrcKeyCount {
    pub fn parse(iter: &mut IntoIter<Frame>) -> Result<Self, String> {
        if iter.next().is_some() {
            return Err(Command::wrong_args("MRC.KEYCOUNT"));
        }
        Ok(MrcKeyCount)
    }
 
    pub fn execute(self, db: &Db) -> Frame {
        // The cluster only uses DB 0, but count every namespace so the number
        // is never lower than what the node really holds.
        let count: usize = (0..)
            .take_while(|&index| db.is_valid_index(index))
            .map(|index| db.with_data(index, |entries| entries.len()))
            .sum();
        Frame::Integer(count as i64)
    }
}
 