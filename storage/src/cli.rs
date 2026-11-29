use clap::Parser;

/// Micro-Redis: A linearizable, RESP2-compatible key-value store.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Port to listen on (default: 6379)
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,
}