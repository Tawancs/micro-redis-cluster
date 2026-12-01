use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;

use router::{cli::Args, ring_cache::RingCache, server};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();

    // Get the ring before listening: a router that accepts clients must know
    // where to send their commands.
    let ring = match RingCache::connect(&args.coordinator).await {
        Ok(ring) => ring,
        Err(e) => {
            eprintln!("router: {e}");
            std::process::exit(1);
        }
    };

    let listener = TcpListener::bind((args.host.as_str(), args.port)).await?;
    let addr = listener.local_addr()?;

    // Written only after the bind succeeded, so whoever reads it (mrc-check)
    // knows the router is up and accepting connections.
    if let Some(path) = &args.pid_file {
        std::fs::write(path, format!("{}\n", std::process::id()))?;
    }

    let current = ring.current();
    println!(
        "Micro-Redis router listening on {addr}, ring epoch {} with {} vnodes over {:?} from coordinator {}",
        current.epoch(),
        current.vnodes(),
        current.nodes(),
        ring.coordinator()
    );

    server::run(listener, Arc::new(ring), args.retry_budget()).await;
    Ok(())
}
