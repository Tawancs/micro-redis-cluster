use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;

use router::{cli::Args, server};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let ring = args.ring();

    let listener = TcpListener::bind((args.host.as_str(), args.port)).await?;
    let addr = listener.local_addr()?;

    // Written only after the bind succeeded, so whoever reads it (mrc-check)
    // knows the router is up and accepting connections.
    if let Some(path) = &args.pid_file {
        std::fs::write(path, format!("{}\n", std::process::id()))?;
    }

    println!(
        "Micro-Redis router listening on {addr}, ring epoch {} with {} vnodes over {:?}",
        ring.epoch(),
        ring.vnodes(),
        ring.nodes()
    );

    server::run(listener, Arc::new(ring)).await;
    Ok(())
}
