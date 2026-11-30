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
 