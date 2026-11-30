use clap::Parser;

/// Micro-Redis: A linearizable, RESP2-compatible key-value store.
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Args {
    /// Address to listen on. Other nodes and routers must be able to reach
    /// this node at this address, so don't use 0.0.0.0.
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    
    /// Port to listen on (default: 6379). Use 0 to let the OS pick a free one.
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,
}