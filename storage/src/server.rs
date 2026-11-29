use crate::connection::Connection;
use crate::db::Db;

use std::sync::Arc;
use tokio::net::TcpListener;

pub async fn run(listener: TcpListener, db: Arc<Db>) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let db = Arc::clone(&db);
        
        tokio::spawn(async move {
            // Hand off the raw socket to the connection module
            let mut connection = Connection::new(socket);
            connection.handle(db).await;
        });
    }
}