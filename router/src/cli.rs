use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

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

    /// The coordinator to get the ring from, as host:port.
    #[arg(long, value_name = "HOST:PORT", default_value = "127.0.0.1:7000")]
    pub coordinator: String,

    /// Write this process's PID here at startup (for `mrc-check --router-pid`).
    #[arg(long)]
    pub pid_file: Option<PathBuf>,

    /// How long one command may keep being retried (MOVED, TRYAGAIN, a node
    /// that can't be reached) before its error goes to the client. Keep it
    /// below the client's own timeout (mrc-check: 30 s).
    #[arg(long, value_name = "MS", default_value_t = 20_000)]
    pub retry_budget_ms: u64,
}

impl Args {
    pub fn retry_budget(&self) -> Duration {
        Duration::from_millis(self.retry_budget_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(std::iter::once("router").chain(args.iter().copied()))
    }

    #[test]
    fn test_defaults() {
        let args = parse(&[]).unwrap();
        assert_eq!(args.host, "127.0.0.1");
        assert_eq!(args.port, 6379);
        assert_eq!(args.coordinator, "127.0.0.1:7000");
        assert!(args.pid_file.is_none());
        assert_eq!(args.retry_budget(), Duration::from_secs(20));
    }

    #[test]
    fn test_coordinator_flag() {
        let args = parse(&["--coordinator", "10.0.0.5:7000", "--port", "6380"]).unwrap();
        assert_eq!(args.coordinator, "10.0.0.5:7000");
        assert_eq!(args.port, 6380);
    }

    #[test]
    fn test_node_flags_are_gone() {
        // The ring now comes from the coordinator only.
        assert!(parse(&["--node", "127.0.0.1:7001"]).is_err());
    }
}
