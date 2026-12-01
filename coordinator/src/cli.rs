use clap::Parser;
use common::Ring;
use common::ring::MAX_VNODES;

/// Epoch of the ring the coordinator starts with.
pub const INITIAL_EPOCH: u64 = 1;

/// Micro-Redis coordinator: holds the cluster's ring and hands it out.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Address to listen on.
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Port to listen on (default: 7000). Use 0 to let the OS pick a free one.
    #[arg(short, long, default_value_t = 7000)]
    pub port: u16,

    /// An initial storage node, as host:port. Repeat once per node.
    #[arg(long = "node", value_name = "HOST:PORT", required = true)]
    pub nodes: Vec<String>,

    /// Virtual nodes per storage node.
    #[arg(long, default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..=MAX_VNODES as i64))]
    pub vnodes: u32,
}

impl Args {
    /// The ring the cluster starts with: epoch 1 over the `--node` flags.
    pub fn initial_ring(&self) -> Ring {
        Ring::new(INITIAL_EPOCH, self.vnodes, self.nodes.iter().cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("coordinator").chain(args.iter().copied()))
    }

    #[test]
    fn test_builds_epoch_1_from_node_flags() {
        let args = parse(&["--node", "127.0.0.1:7002", "--node", "127.0.0.1:7001", "--vnodes", "64"]).unwrap();
        let ring = args.initial_ring();
        assert_eq!(ring.epoch(), 1);
        assert_eq!(ring.vnodes(), 64);
        assert_eq!(ring.nodes(), ["127.0.0.1:7001", "127.0.0.1:7002"]);
    }

    #[test]
    fn test_defaults() {
        let args = parse(&["--node", "127.0.0.1:7001"]).unwrap();
        assert_eq!(args.host, "127.0.0.1");
        assert_eq!(args.port, 7000);
        assert_eq!(args.vnodes, 128);
    }

    #[test]
    fn test_needs_at_least_one_node() {
        assert!(parse(&[]).is_err());
    }

    #[test]
    fn test_rejects_zero_vnodes() {
        assert!(parse(&["--node", "127.0.0.1:7001", "--vnodes", "0"]).is_err());
    }
}
