//! The consistent hash ring that decides which storage node owns a key.
//!
//! Router, storage nodes and coordinator must all agree on the owner of every
//! key, so they all build the ring the same way from the same three values:
//! `(epoch, vnodes, nodes)`. Only those three travel over the wire (see
//! [`Ring::to_frame`] and [`Ring::from_frame`]); each side rebuilds the lookup
//! table itself.
//!
//! - A key's position is the 64-bit xxh3 hash of its raw bytes, seed 0.
//! - Node `addr` gets `vnodes` positions: `xxh3("{addr}#{i}")` for `i` in `0..vnodes`.
//! - A key belongs to the first vnode at or after its position, wrapping
//!   around to the lowest vnode.
//! - An empty ring owns nothing (a freshly started node is in this state).
 
use std::collections::BTreeMap;
use std::fmt;
 
use bytes::Bytes;
use xxhash_rust::xxh3::xxh3_64;
 
use crate::frame::Frame;
 
/// The most vnodes per node we accept from the wire, so a bad peer can't make
/// us build a huge table. Experiment 1 only needs 1,000.
pub const MAX_VNODES: u32 = 10_000;
 
/// Position of a key on the ring.
pub fn key_hash(key: &[u8]) -> u64 {
    xxh3_64(key)
}
 
/// Position of the `i`-th virtual node of `addr`.
fn vnode_hash(addr: &str, i: u32) -> u64 {
    xxh3_64(format!("{addr}#{i}").as_bytes())
}
 
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RingError {
    AlreadyMember(String), // with_node_added on a node that is already in the ring
    NotMember(String),     // with_node_removed on a node that isn't
    Malformed(String),     // a ring frame we couldn't decode
}
 
impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyMember(addr) => write!(f, "{addr} is already in the ring"),
            Self::NotMember(addr) => write!(f, "{addr} is not in the ring"),
            Self::Malformed(msg) => write!(f, "malformed ring: {msg}"),
        }
    }
}
 
impl std::error::Error for RingError {}
 
/// One version of the cluster membership plus its lookup table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ring {
    epoch: u64,
    vnodes: u32,
    nodes: Vec<String>,           // sorted and deduplicated
    points: BTreeMap<u64, usize>, // vnode position -> index into `nodes`
}
 
impl Default for Ring {
    /// The empty ring at epoch 0: owns nothing.
    fn default() -> Ring {
        Ring::new(0, 0, Vec::<String>::new())
    }
}
 
impl Ring {
    /// Builds a ring. The order of `nodes` doesn't matter and duplicates are
    /// dropped, so every process that gets the same values builds the same ring.
    /// With `vnodes == 0` the ring owns nothing.
    pub fn new<I, S>(epoch: u64, vnodes: u32, nodes: I) -> Ring
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut nodes: Vec<String> = nodes.into_iter().map(Into::into).collect();
        nodes.sort();
        nodes.dedup();
 
        let mut points = BTreeMap::new();
        for (index, addr) in nodes.iter().enumerate() {
            for i in 0..vnodes {
                // Two vnodes landing on the same position is very unlikely, but if
                // it happens the smaller address keeps it (nodes are sorted), so
                // the result still doesn't depend on input order.
                points.entry(vnode_hash(addr, i)).or_insert(index);
            }
        }
 
        Ring { epoch, vnodes, nodes, points }
    }
 
    pub fn epoch(&self) -> u64 {
        self.epoch
    }
 
    pub fn vnodes(&self) -> u32 {
        self.vnodes
    }
 
    /// Node addresses, sorted.
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }
 
    /// True if the ring owns nothing (no nodes, or no vnodes).
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }
 
    pub fn contains(&self, addr: &str) -> bool {
        self.nodes.binary_search_by(|n| n.as_str().cmp(addr)).is_ok()
    }
 
    /// The node that owns `key`, or `None` if the ring is empty.
    pub fn owner(&self, key: &[u8]) -> Option<&str> {
        self.owner_of_hash(key_hash(key))
    }
 
    /// The node that owns ring position `hash`: the first vnode at or after
    /// it, wrapping around to the lowest vnode.
    pub fn owner_of_hash(&self, hash: u64) -> Option<&str> {
        let (_, &index) = self
            .points
            .range(hash..)
            .next()
            .or_else(|| self.points.iter().next())?;
        Some(&self.nodes[index])
    }
 
    /// True if `addr` owns `key` in this ring.
    pub fn is_owner(&self, key: &[u8], addr: &str) -> bool {
        self.owner(key) == Some(addr)
    }
 
    /// The next ring (epoch + 1) with `addr` added.
    pub fn with_node_added(&self, addr: &str) -> Result<Ring, RingError> {
        if self.contains(addr) {
            return Err(RingError::AlreadyMember(addr.into()));
        }
        let nodes = self.nodes.iter().cloned().chain([addr.to_string()]);
        Ok(Ring::new(self.epoch + 1, self.vnodes, nodes))
    }
 
    /// The next ring (epoch + 1) without `addr`. Removing the last node gives
    /// an empty ring; refusing that is the coordinator's job.
    pub fn with_node_removed(&self, addr: &str) -> Result<Ring, RingError> {
        if !self.contains(addr) {
            return Err(RingError::NotMember(addr.into()));
        }
        let nodes = self.nodes.iter().filter(|n| *n != addr).cloned();
        Ok(Ring::new(self.epoch + 1, self.vnodes, nodes))
    }
 
    /// The parts of the hash space whose owner differs between `self` (old)
    /// and `new`, merged into the fewest ranges. Empty if either ring is empty,
    /// since then there is nobody to move keys from or to.
    pub fn moves(&self, new: &Ring) -> Vec<Move> {
        if self.is_empty() || new.is_empty() {
            return Vec::new();
        }
 
        // Between two consecutive boundaries (from either ring) both owners
        // are constant, and equal to the owners of the upper boundary.
        let mut bounds: Vec<u64> = self.points.keys().chain(new.points.keys()).copied().collect();
        bounds.sort_unstable();
        bounds.dedup();
 
        let mut moves: Vec<Move> = Vec::new();
        let mut prev = *bounds.last().unwrap(); // the first range wraps around
        for &bound in &bounds {
            let from = self.owner_of_hash(bound).unwrap();
            let to = new.owner_of_hash(bound).unwrap();
            if from != to {
                match moves.last_mut() {
                    Some(last) if last.range.end == prev && last.from == from && last.to == to => {
                        last.range.end = bound;
                    }
                    _ => moves.push(Move {
                        range: HashRange { start: prev, end: bound },
                        from: from.to_string(),
                        to: to.to_string(),
                    }),
                }
            }
            prev = bound;
        }
 
        // The last range may continue into the first one across the wrap.
        if moves.len() > 1 {
            let (first, last) = (&moves[0], &moves[moves.len() - 1]);
            if last.range.end == first.range.start && last.from == first.from && last.to == first.to {
                let last = moves.pop().unwrap();
                moves[0].range.start = last.range.start;
            }
        }
        moves
    }
 
    /// Encodes the ring as `[epoch, vnodes, node...]`, all bulk strings. These
    /// are the same arguments an internal command such as
    /// `MRC.SETRING <epoch> <vnodes> <node>...` takes.
    pub fn to_frame(&self) -> Frame {
        Frame::Array(self.to_args().into_iter().map(Frame::Bulk).collect())
    }
 
    /// The same values as [`Ring::to_frame`], ready for [`crate::Client::command`].
    pub fn to_args(&self) -> Vec<Bytes> {
        let mut args = Vec::with_capacity(self.nodes.len() + 2);
        args.push(Bytes::from(self.epoch.to_string()));
        args.push(Bytes::from(self.vnodes.to_string()));
        args.extend(self.nodes.iter().map(|n| Bytes::from(n.clone())));
        args
    }
 
    /// Decodes a frame made by [`Ring::to_frame`].
    pub fn from_frame(frame: &Frame) -> Result<Ring, RingError> {
        match frame {
            Frame::Array(items) => Ring::from_args(items),
            _ => Err(RingError::Malformed("expected an array".into())),
        }
    }
 
    /// Decodes `epoch vnodes node...`, e.g. the arguments of `MRC.SETRING`
    /// after the command name. Numbers may be bulk strings or integers.
    pub fn from_args(args: &[Frame]) -> Result<Ring, RingError> {
        let [epoch, vnodes, nodes @ ..] = args else {
            return Err(RingError::Malformed("expected epoch, vnodes and nodes".into()));
        };
        let epoch: u64 = parse_number(epoch, "epoch")?;
        let vnodes: u32 = parse_number(vnodes, "vnodes")?;
        if vnodes > MAX_VNODES {
            return Err(RingError::Malformed(format!("vnodes above {MAX_VNODES}")));
        }
        let nodes = nodes
            .iter()
            .map(|node| match node {
                Frame::Bulk(b) => String::from_utf8(b.to_vec())
                    .map_err(|_| RingError::Malformed("node address is not UTF-8".into())),
                _ => Err(RingError::Malformed("node address must be a bulk string".into())),
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Ring::new(epoch, vnodes, nodes))
    }
}
 
fn parse_number<T: TryFrom<i64> + std::str::FromStr>(frame: &Frame, what: &str) -> Result<T, RingError> {
    let parsed = match frame {
        Frame::Integer(i) => T::try_from(*i).ok(),
        Frame::Bulk(b) => std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()),
        _ => None,
    };
    parsed.ok_or_else(|| RingError::Malformed(format!("invalid {what}")))
}
 
/// A part of the hash space: positions `p` with `start < p <= end`, wrapping
/// past `u64::MAX` when `start >= end`. `start == end` is the whole ring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashRange {
    pub start: u64, // exclusive
    pub end: u64,   // inclusive
}
 
impl HashRange {
    pub fn contains(&self, hash: u64) -> bool {
        if self.start < self.end {
            self.start < hash && hash <= self.end
        } else {
            hash > self.start || hash <= self.end
        }
    }
 
    /// True if `key` falls in this range.
    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.contains(key_hash(key))
    }
}
 
/// Keys in `range` move from node `from` to node `to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    pub range: HashRange,
    pub from: String,
    pub to: String,
}
 
#[cfg(test)]
mod tests {
    use bytes::Bytes;
 
    use super::{HashRange, Ring, RingError, key_hash};
    use crate::frame::Frame;
 
    const A: &str = "127.0.0.1:7001";
    const B: &str = "127.0.0.1:7002";
    const C: &str = "127.0.0.1:7003";
    const D: &str = "127.0.0.1:7004";
 
    /// Helper: Keys like `key:0`, `key:1`, ... (the same every run).
    fn keys(n: usize) -> impl Iterator<Item = Vec<u8>> {
        (0..n).map(|i| format!("key:{i}").into_bytes())
    }
 
    #[test]
    fn test_key_hash_is_xxh3_seed_0() {
        // Published XXH3_64bits test vector for the empty input.
        assert_eq!(key_hash(b""), 0x2D06800538D394C2);
        assert_eq!(key_hash(b"foo"), xxhash_rust::xxh3::xxh3_64_with_seed(b"foo", 0));
    }
 
    #[test]
    fn test_empty_ring_owns_nothing() {
        let ring = Ring::default();
        assert!(ring.is_empty());
        assert_eq!(ring.epoch(), 0);
        assert_eq!(ring.owner(b"foo"), None);
        assert!(!ring.is_owner(b"foo", A));
 
        // Nodes without vnodes own nothing either.
        assert!(Ring::new(1, 0, [A]).is_empty());
    }
 
    #[test]
    fn test_single_node_owns_everything() {
        let ring = Ring::new(1, 16, [A]);
        for key in keys(1000) {
            assert_eq!(ring.owner(&key), Some(A));
        }
    }
 
    #[test]
    fn test_node_order_and_duplicates_do_not_matter() {
        let one = Ring::new(3, 64, [A, B, C]);
        let two = Ring::new(3, 64, [C, A, B, A]);
        assert_eq!(one, two);
        assert_eq!(two.nodes(), &[A, B, C]);
        for key in keys(10_000) {
            assert_eq!(one.owner(&key), two.owner(&key));
        }
    }
 
    #[test]
    fn test_owner_is_first_vnode_at_or_after_hash() {
        let ring = Ring::new(1, 8, [A, B, C]);
        let (&lowest, &lowest_node) = ring.points.iter().next().unwrap();
        let (&highest, _) = ring.points.iter().next_back().unwrap();
        let lowest_node = ring.nodes[lowest_node].as_str();
 
        // Exactly on a vnode belongs to that vnode.
        for (&pos, &index) in &ring.points {
            assert_eq!(ring.owner_of_hash(pos), Some(ring.nodes[index].as_str()));
        }
        // Wrap-around: anything after the highest vnode goes to the lowest one.
        assert_eq!(ring.owner_of_hash(highest + 1), Some(lowest_node));
        assert_eq!(ring.owner_of_hash(u64::MAX), Some(lowest_node));
        assert_eq!(ring.owner_of_hash(0), Some(lowest_node));
        assert_eq!(ring.owner_of_hash(lowest), Some(lowest_node));
    }
 
    #[test]
    fn test_add_and_remove_bump_epoch() {
        let ring = Ring::new(4, 32, [A, B]);
        let added = ring.with_node_added(C).unwrap();
        assert_eq!((added.epoch(), added.vnodes()), (5, 32));
        assert_eq!(added.nodes(), &[A, B, C]);
 
        let removed = added.with_node_removed(A).unwrap();
        assert_eq!(removed.epoch(), 6);
        assert_eq!(removed.nodes(), &[B, C]);
 
        assert_eq!(ring.with_node_added(A), Err(RingError::AlreadyMember(A.into())));
        assert_eq!(ring.with_node_removed(C), Err(RingError::NotMember(C.into())));
        assert!(Ring::new(1, 8, [A]).with_node_removed(A).unwrap().is_empty());
    }
 
    #[test]
    fn test_adding_a_node_only_moves_keys_to_it() {
        let old = Ring::new(1, 128, [A, B, C]);
        let new = old.with_node_added(D).unwrap();
        let mut moved = 0;
        for key in keys(100_000) {
            let (before, after) = (old.owner(&key).unwrap(), new.owner(&key).unwrap());
            if before != after {
                assert_eq!(after, D, "key {:?} moved from {before} to {after}", key);
                moved += 1;
            }
        }
        // Ideally 1/4 of the keys move to the new node.
        assert!((15_000..35_000).contains(&moved), "moved {moved}");
    }
 
    #[test]
    fn test_removing_a_node_only_moves_keys_from_it() {
        let old = Ring::new(1, 128, [A, B, C, D]);
        let new = old.with_node_removed(B).unwrap();
        for key in keys(100_000) {
            let (before, after) = (old.owner(&key).unwrap(), new.owner(&key).unwrap());
            if before != after {
                assert_eq!(before, B, "key {:?} moved from {before} to {after}", key);
            }
            assert_ne!(after, B);
        }
    }
 
    #[test]
    fn test_rough_balance_with_many_vnodes() {
        let nodes = [A, B, C, D, "127.0.0.1:7005"];
        let ring = Ring::new(1, 256, nodes);
        let mut counts = std::collections::HashMap::new();
        let total = 100_000;
        for key in keys(total) {
            *counts.entry(ring.owner(&key).unwrap()).or_insert(0) += 1;
        }
        assert_eq!(counts.len(), nodes.len());
        let max = *counts.values().max().unwrap() as f64;
        let avg = total as f64 / nodes.len() as f64;
        assert!(max / avg < 1.2, "max/avg = {:.3}, counts {counts:?}", max / avg);
    }
 
    #[test]
    fn test_moves_match_per_key_owner_changes() {
        let old = Ring::new(1, 64, [A, B, C]);
        for new in [old.with_node_added(D).unwrap(), old.with_node_removed(B).unwrap()] {
            let moves = old.moves(&new);
            assert!(!moves.is_empty());
            for key in keys(20_000) {
                let (before, after) = (old.owner(&key).unwrap(), new.owner(&key).unwrap());
                let hits: Vec<_> = moves.iter().filter(|m| m.range.contains_key(&key)).collect();
                if before == after {
                    assert!(hits.is_empty(), "key {:?} didn't move but is in {hits:?}", key);
                } else {
                    assert_eq!(hits.len(), 1, "key {:?}", key);
                    assert_eq!((hits[0].from.as_str(), hits[0].to.as_str()), (before, after));
                }
            }
        }
    }
 
    #[test]
    fn test_moves_edge_cases() {
        let ring = Ring::new(1, 16, [A, B]);
        assert!(ring.moves(&ring).is_empty());
        assert!(Ring::default().moves(&ring).is_empty());
        assert!(ring.moves(&Ring::default()).is_empty());
 
        // From one node to another node: one range covering the whole ring.
        let moves = Ring::new(1, 4, [A]).moves(&Ring::new(2, 4, [B]));
        assert_eq!(moves.len(), 1);
        assert_eq!(moves[0].range.start, moves[0].range.end);
        assert!(moves[0].range.contains(0) && moves[0].range.contains(u64::MAX));
    }
 
    #[test]
    fn test_hash_range_contains() {
        let plain = HashRange { start: 10, end: 20 };
        assert!(!plain.contains(10) && plain.contains(11) && plain.contains(20) && !plain.contains(21));
 
        let wrapping = HashRange { start: u64::MAX - 5, end: 5 };
        assert!(wrapping.contains(u64::MAX) && wrapping.contains(0) && wrapping.contains(5));
        assert!(!wrapping.contains(6) && !wrapping.contains(u64::MAX - 5));
 
        let whole = HashRange { start: 7, end: 7 };
        assert!(whole.contains(7) && whole.contains(0) && whole.contains(u64::MAX));
    }
 
    #[test]
    fn test_frame_roundtrip() {
        let ring = Ring::new(42, 128, [C, A, B]);
        let frame = ring.to_frame();
        assert_eq!(
            frame,
            Frame::Array(vec![
                Frame::bulk("42"),
                Frame::bulk("128"),
                Frame::bulk(A),
                Frame::bulk(B),
                Frame::bulk(C),
            ])
        );
        // Goes through the real wire format too.
        let bytes = frame.serialize();
        let parsed = Frame::parse(&mut std::io::Cursor::new(&bytes[..])).unwrap();
        assert_eq!(Ring::from_frame(&parsed), Ok(ring.clone()));
 
        assert_eq!(ring.to_args()[0], Bytes::from("42"));
        assert_eq!(Ring::from_frame(&Ring::default().to_frame()), Ok(Ring::default()));
    }
 
    #[test]
    fn test_from_args_accepts_integers_and_command_args() {
        // e.g. `MRC.SETRING 7 16 127.0.0.1:7001` after dropping the command name
        let args = [Frame::Integer(7), Frame::bulk("16"), Frame::bulk(A)];
        assert_eq!(Ring::from_args(&args), Ok(Ring::new(7, 16, [A])));
    }
 
    #[test]
    fn test_from_frame_rejects_bad_input() {
        let bad = |items: Vec<Frame>| Ring::from_frame(&Frame::Array(items));
        let is_malformed = |r: Result<Ring, RingError>| matches!(r, Err(RingError::Malformed(_)));
 
        assert!(is_malformed(Ring::from_frame(&Frame::bulk("1"))));
        assert!(is_malformed(bad(vec![])));
        assert!(is_malformed(bad(vec![Frame::bulk("1")])));
        assert!(is_malformed(bad(vec![Frame::bulk("-1"), Frame::bulk("8")])));
        assert!(is_malformed(bad(vec![Frame::bulk("1"), Frame::bulk("x")])));
        assert!(is_malformed(bad(vec![Frame::Integer(1), Frame::Integer(-8)])));
        assert!(is_malformed(bad(vec![Frame::bulk("1"), Frame::bulk("10001"), Frame::bulk(A)])));
        assert!(is_malformed(bad(vec![Frame::bulk("1"), Frame::bulk("8"), Frame::Integer(1)])));
        assert!(is_malformed(bad(vec![Frame::bulk("1"), Frame::bulk("8"), Frame::bulk(&b"\xff"[..])])));
    }
}
 