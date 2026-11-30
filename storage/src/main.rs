use clap::Parser;
use tokio::net::TcpListener;

use storage::{cli::Args, cluster::NodeView, db, server};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse CLI arguments
    let args = Args::parse();
    // Our name in the ring is the address we actually got, so `--port 0`
    // reports the real port the OS picked.
    let listener = TcpListener::bind((args.host.as_str(), args.port)).await?;
    let self_addr = listener.local_addr()?.to_string();

    // Bind the TCP listener to the specified port
    // let listener = TcpListener::bind(&addr).await?;
    let db = db::Db::new();
    // A fresh node has an empty ring and refuses every key until the
    // coordinator sends it one with MRC.SETRING.
    let view = NodeView::shared(self_addr.clone());
    println!("Micro-Redis listening on {}", self_addr);
    
    server::run(listener, db, view).await;

    Ok(())
}