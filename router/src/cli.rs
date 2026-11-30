use std::path::PathBuf;

use clap::Parser;
use common::Ring;
use common::ring::MAX_VNODES;

/// Epoch of the ring built from `--node` flags. `scripts/cluster.sh` sends the
/// nodes `MRC.SETRING 1 <vnodes> <node>...`, so router and nodes agree on it.
pub const STATIC_EPOCH: u64 = 1;

/// Micro-Redis router: forwards each command to the storage node that owns its key.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Port to listen on (default: 6379). Use 0 to let the OS pick a free one.
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,

    /// A storage node, as host:port. Repeat once per node. Every node must be
    /// given the same ring (same nodes, same --vnodes) with MRC.SETRING.
    #[arg(long = "node", value_name = "HOST:PORT", required = true)]
    pub nodes: Vec<String>,

    /// Virtual nodes per storage node. Must match what the nodes were given.
    #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..=MAX_VNODES as i64))]
    pub vnodes: u32,

    /// Write this process's PID here at startup (for `mrc-check --router-pid`).
    #[arg(long)]
    pub pid_file: Option<PathBuf>,
}

impl Args {
    /// The static ring this router uses until Step 4 fetches it from the coordinator.
    pub fn ring(&self) -> Ring {
        Ring::new(STATIC_EPOCH, self.vnodes, self.nodes.iter().cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("router").chain(args.iter().copied()))
    }

    #[test]
    fn test_builds_ring_from_repeated_node_flags() {
        let args = parse(&["--node", "127.0.0.1:7002", "--node", "127.0.0.1:7001", "--vnodes", "64"]).unwrap();
        let ring = args.ring();
        assert_eq!(ring.epoch(), STATIC_EPOCH);
        assert_eq!(ring.vnodes(), 64);
        assert_eq!(ring.nodes(), ["127.0.0.1:7001", "127.0.0.1:7002"]);
    }

    #[test]
    fn test_defaults() {
        let args = parse(&["--node", "127.0.0.1:7001"]).unwrap();
        assert_eq!(args.host, "127.0.0.1");
        assert_eq!(args.port, 6379);
        assert_eq!(args.vnodes, 128);
        assert!(args.pid_file.is_none());
    }

    #[test]
    fn test_same_flags_give_same_ring_as_nodes() {
        // The nodes get the ring as MRC.SETRING arguments. Decoding those must
        // give exactly the ring the router built, or they'd disagree on owners.
        let args = parse(&["--node", "127.0.0.1:7001", "--node", "127.0.0.1:7002"]).unwrap();
        let ring = args.ring();
        assert_eq!(Ring::from_frame(&ring.to_frame()).unwrap(), ring);
    }

    #[test]
    fn test_needs_at_least_one_node() {
        assert!(parse(&[]).is_err());
    }

    #[test]
    fn test_rejects_zero_vnodes() {
        // A ring with 0 vnodes owns nothing, so every command would fail.
        assert!(parse(&["--node", "127.0.0.1:7001", "--vnodes", "0"]).is_err());
    }
}
