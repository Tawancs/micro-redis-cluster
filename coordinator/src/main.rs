use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;

use coordinator::{cli::Args, server, state::Coordinator};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let ring = args.initial_ring();

    let listener = TcpListener::bind((args.host.as_str(), args.port)).await?;
    let addr = listener.local_addr()?;
    println!(
        "Micro-Redis coordinator listening on {addr}, ring epoch {} with {} vnodes over {:?}",
        ring.epoch(),
        ring.vnodes(),
        ring.nodes()
    );

    server::run(listener, Arc::new(Coordinator::new(ring))).await;
    Ok(())
}
