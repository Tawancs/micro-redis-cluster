use std::io;
use std::sync::Arc;
use std::time::Duration;

use common::{ClientConnection, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::ring_cache::RingCache;
use crate::session::Session;

/// Accepts client connections forever, one task per connection. Every
/// connection routes with the same shared `ring`, and may retry one command
/// for up to `retry_budget`.
pub async fn run(listener: TcpListener, ring: Arc<RingCache>, retry_budget: Duration) {
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                // e.g. too many open files: keep serving the clients we have.
                eprintln!("accept failed: {e}");
                continue;
            }
        };
        let ring = Arc::clone(&ring);
        tokio::spawn(handle_client(socket, ring, retry_budget));
    }
}

/// Serves one client until it disconnects.
async fn handle_client(socket: TcpStream, ring: Arc<RingCache>, retry_budget: Duration) {
    let _ = socket.set_nodelay(true);
    let mut connection = ClientConnection::new(socket);
    let mut session = Session::new(ring, retry_budget);

    loop {
        let request = match connection.read_request().await {
            // An empty inline line is ignored, as in Redis.
            Ok(Some(Frame::Array(args))) if args.is_empty() => continue,
            Ok(Some(request)) => request,
            Ok(None) => return, // client hung up
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                // Bad RESP: we can't tell where the next request starts, so say
                // why and hang up (Redis does the same).
                let _ = connection.write_frame(&Frame::Error(format!("ERR Protocol error: {e}"))).await;
                let _ = connection.flush().await;
                return;
            }
            Err(_) => return, // connection broke
        };

        let reply = session.execute(request).await;
        if connection.write_frame(&reply).await.is_err() {
            return;
        }
    }
}
