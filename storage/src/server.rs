use crate::connection::Connection;
use crate::db::Db;
use crate::cluster::SharedView;

use std::sync::Arc;
use tokio::net::TcpListener;

pub async fn run(listener: TcpListener, db: Arc<Db>, view: SharedView) {
    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let db = Arc::clone(&db);
        let view = Arc::clone(&view);
        
        tokio::spawn(async move {
            // Hand off the raw socket to the connection module
            let mut connection = Connection::new(socket);
            connection.handle(db, view).await;
        });
    }
}