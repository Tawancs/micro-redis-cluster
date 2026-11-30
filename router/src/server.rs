use std::sync::Arc;

use common::Ring;
use tokio::net::TcpListener;

/// Accepts client connections forever, one task per connection.
///
/// The ring is shared read-only for now. In Step 4 it becomes replaceable
/// when the router learns a newer one from the coordinator.
pub async fn run(listener: TcpListener, ring: Arc<Ring>) {
    loop {
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                // e.g. too many open files: keep serving the clients we have.
                eprintln!("accept failed: {e}");
                continue;
            }
        };
        let _ring = Arc::clone(&ring);

        tokio::spawn(async move {
            // Placeholder until 3.2 adds the client connection.
            println!("client {peer} connected, closing (not implemented yet)");
            drop(socket);
        });
    }
}
