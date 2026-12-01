//! The router's connections to storage nodes.

use std::collections::HashMap;
use std::io;
use std::time::Duration;

use bytes::Bytes;
use common::{Client, Frame};
use tokio::time::timeout;

/// How long to wait for a node to accept a connection. A node that is down
/// usually refuses at once; this covers one that doesn't answer at all.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// One connection per node, opened the first time this client needs that node.
///
/// Each client connection has its own `NodeClients`, so commands from one
/// client reach a node in the order the client sent them, and clients never
/// wait for each other's replies.
#[derive(Default)]
pub struct NodeClients {
    clients: HashMap<String, Client>,
}

impl NodeClients {
    pub fn new() -> Self {
        NodeClients::default()
    }

    /// Sends `args` to the node at `addr` and returns its reply. An error reply
    /// from the node is `Ok(Frame::Error(..))`.
    ///
    /// On `Err` the connection is dropped, so the next command to that node
    /// opens a fresh one. We don't retry here: if the node failed after
    /// receiving the command, we can't tell whether it ran (an LPUSH sent twice
    /// would push twice).
    pub async fn send(&mut self, addr: &str, args: &[Bytes]) -> io::Result<Frame> {
        if !self.clients.contains_key(addr) {
            let client = match timeout(CONNECT_TIMEOUT, Client::connect(addr)).await {
                Ok(connected) => connected?,
                Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out")),
            };
            self.clients.insert(addr.to_string(), client);
        }
        let client = self.clients.get_mut(addr).expect("inserted above");

        let reply = client.command(args.iter().cloned()).await;
        if reply.is_err() {
            self.clients.remove(addr);
        }
        reply
    }
}
