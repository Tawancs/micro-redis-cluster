use clap::Parser;
use tokio::net::TcpListener;

use micro_redis::{cli::Args, db, server};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Parse CLI arguments
    let args = Args::parse();
    let addr = format!("127.0.0.1:{}", args.port);

    // Bind the TCP listener to the specified port
    let listener = TcpListener::bind(&addr).await?;
    let db = db::Db::new();
    println!("Micro-Redis listening on {}", addr);

    server::run(listener, db).await;

    Ok(())
}