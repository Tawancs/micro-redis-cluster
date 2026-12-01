//! Experiments 1 and 2, offline: how evenly the ring spreads keys, and how
//! many keys change owner when a node is added or removed.
//!
//! ```text
//! cargo run --release -p experiments --bin ring-stats
//! cargo run --release -p experiments --bin ring-stats -- --keys 1000000 --nodes 3 --nodes 10 --out experiments/results
//! ```
//!
//! It uses `common::Ring`, the same code the cluster runs, so no network or
//! running cluster is needed. Keys are `key:0`, `key:1`, ... and nodes are
//! `127.0.0.1:7001`, `127.0.0.1:7002`, ... as in `scripts/cluster.sh`.
//!
//! - **Balance:** for each vnode count and node count, the busiest node's
//!   share of keys divided by the average share (1.00 is perfect).
//! - **Movement:** the fraction of keys whose owner changes when going from
//!   N to N+1 nodes and back, for the ring and for `hash mod N`, next to the
//!   ideal (only the keys the new node takes, or the leaving node had).

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use clap::Parser;
use common::Ring;
use common::ring::key_hash;

#[derive(Parser, Debug)]
#[command(about = "Ring balance and key movement, computed offline with common::Ring")]
struct Args {
    /// How many keys to place.
    #[arg(long, default_value_t = 100_000)]
    keys: usize,

    /// Node counts to measure. Repeat for several.
    #[arg(long = "nodes", default_values_t = [3, 5, 10])]
    nodes: Vec<usize>,

    /// Vnodes per node to measure. Repeat for several.
    #[arg(long = "vnodes", default_values_t = [1, 10, 100, 1000])]
    vnodes: Vec<u32>,

    /// Also write balance.csv and movement.csv into this directory.
    #[arg(long, value_name = "DIR")]
    out: Option<PathBuf>,
}

fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let keys: Vec<Vec<u8>> = (0..args.keys).map(|i| format!("key:{i}").into_bytes()).collect();

    println!("Balance: {} keys; max/avg is the busiest node's keys over the average (1.00 is perfect)", args.keys);
    println!("{:>7} {:>6} {:>8} {:>8} {:>8}", "vnodes", "nodes", "max/avg", "min/avg", "stddev%");
    let mut balance_csv = String::from("vnodes,nodes,keys,max_over_avg,min_over_avg,stddev_pct\n");
    for &v in &args.vnodes {
        for &n in &args.nodes {
            let b = balance(&Ring::new(1, v, node_names(n)), &keys);
            println!("{v:>7} {n:>6} {:>8.2} {:>8.2} {:>8.1}", b.max_over_avg, b.min_over_avg, b.stddev_pct);
            balance_csv += &format!("{v},{n},{},{:.4},{:.4},{:.2}\n", args.keys, b.max_over_avg, b.min_over_avg, b.stddev_pct);
        }
    }

    println!();
    println!("Movement: fraction of the {} keys whose owner changes", args.keys);
    println!("{:>10} {:>7} {:>8} {:>8} {:>8}", "scheme", "vnodes", "change", "moved", "ideal");
    let mut movement_csv = String::from("scheme,vnodes,nodes_before,nodes_after,moved_fraction,ideal_fraction\n");
    for &n in &args.nodes {
        // Add one node (N -> N+1), then remove it again (N+1 -> N).
        for (before, after) in [(n, n + 1), (n + 1, n)] {
            let ideal = 1.0 / before.max(after) as f64;
            let change = format!("{before}->{after}");
            for &v in &args.vnodes {
                let old = Ring::new(1, v, node_names(before));
                let new = Ring::new(2, v, node_names(after));
                let moved = moved_by_ring(&old, &new, &keys);
                println!("{:>10} {v:>7} {change:>8} {moved:>8.3} {ideal:>8.3}", "ring");
                movement_csv += &format!("ring,{v},{before},{after},{moved:.5},{ideal:.5}\n");
            }
            let moved = moved_by_mod(before, after, &keys);
            println!("{:>10} {:>7} {change:>8} {moved:>8.3} {ideal:>8.3}", "hash mod N", "-");
            movement_csv += &format!("mod,0,{before},{after},{moved:.5},{ideal:.5}\n");
        }
    }

    if let Some(dir) = args.out {
        fs::create_dir_all(&dir)?;
        fs::write(dir.join("balance.csv"), balance_csv)?;
        fs::write(dir.join("movement.csv"), movement_csv)?;
        println!("\nWrote {0}/balance.csv and {0}/movement.csv", dir.display());
    }
    Ok(())
}

/// `127.0.0.1:7001` to `127.0.0.1:700n`, the way cluster.sh names nodes.
/// Adding a node appends the next one, so N and N+1 share the first N.
fn node_names(n: usize) -> Vec<String> {
    (1..=n).map(|i| format!("127.0.0.1:{}", 7000 + i)).collect()
}

struct Balance {
    max_over_avg: f64,
    min_over_avg: f64,
    /// Standard deviation of the per-node counts, as a % of the average.
    stddev_pct: f64,
}

fn balance(ring: &Ring, keys: &[Vec<u8>]) -> Balance {
    let mut counts: HashMap<&str, usize> = ring.nodes().iter().map(|n| (n.as_str(), 0)).collect();
    for key in keys {
        *counts.get_mut(ring.owner(key).expect("ring has nodes")).expect("owner is a node") += 1;
    }
    let avg = keys.len() as f64 / counts.len() as f64;
    let max = *counts.values().max().expect("ring has nodes") as f64;
    let min = *counts.values().min().expect("ring has nodes") as f64;
    let variance = counts.values().map(|&c| (c as f64 - avg).powi(2)).sum::<f64>() / counts.len() as f64;
    Balance { max_over_avg: max / avg, min_over_avg: min / avg, stddev_pct: 100.0 * variance.sqrt() / avg }
}

fn moved_by_ring(old: &Ring, new: &Ring, keys: &[Vec<u8>]) -> f64 {
    let moved = keys.iter().filter(|k| old.owner(k) != new.owner(k)).count();
    moved as f64 / keys.len() as f64
}

/// The naive scheme: node index = hash mod N.
fn moved_by_mod(before: usize, after: usize, keys: &[Vec<u8>]) -> f64 {
    let moved = keys
        .iter()
        .filter(|k| {
            let h = key_hash(k);
            h % before as u64 != h % after as u64
        })
        .count();
    moved as f64 / keys.len() as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(n: usize) -> Vec<Vec<u8>> {
        (0..n).map(|i| format!("key:{i}").into_bytes()).collect()
    }

    #[test]
    fn test_more_vnodes_balance_better() {
        let keys = keys(20_000);
        let one = balance(&Ring::new(1, 1, node_names(5)), &keys);
        let many = balance(&Ring::new(1, 200, node_names(5)), &keys);
        assert!(many.max_over_avg < one.max_over_avg);
        assert!(many.max_over_avg < 1.25, "200 vnodes should be within 25%: {}", many.max_over_avg);
    }

    #[test]
    fn test_ring_moves_about_one_nth_and_mod_moves_most() {
        let keys = keys(20_000);
        let ring = moved_by_ring(&Ring::new(1, 200, node_names(4)), &Ring::new(2, 200, node_names(5)), &keys);
        assert!((ring - 0.2).abs() < 0.05, "ring moved {ring}, ideal 0.2");
        let modulo = moved_by_mod(4, 5, &keys);
        assert!(modulo > 0.7, "mod N moved only {modulo}");
    }

    #[test]
    fn test_adding_then_removing_moves_the_same_keys_back() {
        let keys = keys(5_000);
        let (a, b) = (Ring::new(1, 64, node_names(3)), Ring::new(2, 64, node_names(4)));
        assert_eq!(moved_by_ring(&a, &b, &keys), moved_by_ring(&b, &a, &keys));
    }
}
