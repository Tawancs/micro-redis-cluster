use std::io;
use std::sync::Arc;

use common::{ClientConnection, Frame};
use tokio::net::{TcpListener, TcpStream};

use crate::commands;
use crate::state::Coordinator;

/// Accepts connections forever, one task per connection. Clients are routers
/// (asking for the ring) and `cluster-ctl`.
pub async fn run(listener: TcpListener, coordinator: Arc<Coordinator>) {
    loop {
        let (socket, _) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                eprintln!("accept failed: {e}");
                continue;
            }
        };
        tokio::spawn(handle_client(socket, Arc::clone(&coordinator)));
    }
}

/// Serves one client until it disconnects.
async fn handle_client(socket: TcpStream, coordinator: Arc<Coordinator>) {
    let _ = socket.set_nodelay(true);
    let mut connection = ClientConnection::new(socket);

    loop {
        let request = match connection.read_request().await {
            Ok(Some(Frame::Array(args))) if args.is_empty() => continue,
            Ok(Some(request)) => request,
            Ok(None) => return,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                let _ = connection.write_frame(&Frame::Error(format!("ERR Protocol error: {e}"))).await;
                let _ = connection.flush().await;
                return;
            }
            Err(_) => return,
        };

        let reply = commands::execute(&coordinator, request).await;
        if connection.write_frame(&reply).await.is_err() {
            return;
        }
    }
}
