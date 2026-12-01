//! What the router does with each request from one client.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use common::{Frame, Ring};

use crate::nodes::NodeClients;
use crate::ring_cache::RingCache;

/// Per-client state. One per client connection.
pub struct Session {
    ring: Arc<RingCache>,
    nodes: NodeClients,
}

impl Session {
    pub fn new(ring: Arc<RingCache>) -> Self {
        Session { ring, nodes: NodeClients::new() }
    }

    /// Runs one request and returns the reply to send back.
    pub async fn execute(&mut self, request: Frame) -> Frame {
        let args = match into_args(request) {
            Ok(args) => args,
            Err(e) => return Frame::Error(e),
        };
        let Some((name, rest)) = args.split_first() else {
            return Frame::error("ERR Protocol error: expected command name");
        };
        let name = String::from_utf8_lossy(name).to_uppercase();

        match name.as_str() {
            "PING" => ping(rest),
            "SELECT" => select(rest),
            // Single-key commands: the key is always the first argument.
            "GET" | "SET" | "LPUSH" | "RPUSH" | "LRANGE" | "LLEN" => match rest.first() {
                Some(key) => self.forward(key, &args).await,
                None => wrong_args(&name.to_lowercase()),
            },
            "EXISTS" if rest.is_empty() => wrong_args("exists"),
            "EXISTS" => self.exists(rest).await,
            // Nodes don't check ownership for these, and a client blocked on one
            // node can't be woken by a push that went to another. Refuse them.
            "BLPOP" | "BRPOP" => Frame::Error(format!("ERR {name} is not supported by the cluster")),
            _ => Frame::Error(format!("ERR unknown command '{name}'")),
        }
    }

    /// Sends the whole command, unchanged, to the node that owns `key`, and
    /// returns that node's reply unchanged. The node does the full argument
    /// checking, so the router's errors and Redis's errors can't drift apart.
    async fn forward(&mut self, key: &[u8], args: &[Bytes]) -> Frame {
        let ring = self.ring.current();
        let Some(owner) = ring.owner(key) else {
            return no_nodes();
        };
        ask(&mut self.nodes, &ring, owner, args).await
    }

    /// `EXISTS k1 k2 ...`: the keys can live on different nodes, and each node
    /// refuses the whole command if any key isn't its own. So we split the keys
    /// by owner, send each owner one EXISTS with only its keys, and add up the
    /// counts. A key given twice is sent twice and counted twice, as in Redis.
    ///
    /// If any node answers with an error (MOVED, or it's down), the whole
    /// command fails: a count missing one node's keys would be wrong.
    async fn exists(&mut self, keys: &[Bytes]) -> Frame {
        let ring = self.ring.current();
        // BTreeMap so nodes are always asked in the same order.
        let mut by_owner: BTreeMap<&str, Vec<Bytes>> = BTreeMap::new();
        for key in keys {
            let Some(owner) = ring.owner(key) else {
                return no_nodes();
            };
            by_owner.entry(owner).or_insert_with(|| vec![Bytes::from_static(b"EXISTS")]).push(key.clone());
        }

        let mut total = 0;
        for (owner, args) in by_owner {
            match ask(&mut self.nodes, &ring, owner, &args).await {
                Frame::Integer(n) => total += n,
                Frame::Error(e) => return Frame::Error(e),
                other => return Frame::Error(format!("ERR unexpected EXISTS reply from {owner}: {other:?}")),
            }
        }
        Frame::Integer(total)
    }
}

/// Sends `args` to `owner` and returns its reply, or an error if the node
/// can't be reached.
async fn ask(nodes: &mut NodeClients, ring: &Ring, owner: &str, args: &[Bytes]) -> Frame {
    match nodes.send(owner, args).await {
        Ok(reply) => {
            match &reply {
                // Our ring says `owner` has this key but the node disagrees,
                // so the nodes were given a different ring than this router.
                Frame::Error(e) if e.starts_with("MOVED ") => eprintln!(
                    "{owner} replied -{e} to {}; this router has ring epoch {}",
                    describe(args),
                    ring.epoch()
                ),
                _ => {}
            }
            reply
        }
        Err(e) => Frame::Error(format!("ERR storage node {owner} is unavailable: {e}")),
    }
}

/// `GET "k"` style summary of a command for the log: name and first key.
fn describe(args: &[Bytes]) -> String {
    match args {
        [name, key, ..] => format!("{} {:?}", String::from_utf8_lossy(name), String::from_utf8_lossy(key)),
        _ => format!("{args:?}"),
    }
}

fn no_nodes() -> Frame {
    Frame::error("ERR the cluster has no storage nodes")
}

/// A request must be an array of bulk strings (inline commands parse into one).
fn into_args(request: Frame) -> Result<Vec<Bytes>, String> {
    let Frame::Array(items) = request else {
        return Err("ERR Protocol error: expected array frame".into());
    };
    items
        .into_iter()
        .map(|item| match item {
            Frame::Bulk(b) => Ok(b),
            _ => Err("ERR Protocol error: expected bulk string".into()),
        })
        .collect()
}

fn wrong_args(cmd: &str) -> Frame {
    Frame::Error(format!("ERR wrong number of arguments for '{cmd}' command"))
}

/// `PING [message]`: answered by the router itself, no node involved. Clients
/// use it to check that the router is up.
fn ping(args: &[Bytes]) -> Frame {
    match args {
        [] => Frame::Simple("PONG".into()),
        [message] => Frame::Bulk(message.clone()),
        _ => wrong_args("ping"),
    }
}

/// `SELECT 0` is accepted (clients and mrc-check send it); the cluster only
/// has namespace 0, so any other index is an error. Never forwarded: the
/// router's node connections are shared by everything this client sends.
fn select(args: &[Bytes]) -> Frame {
    let [index] = args else {
        return wrong_args("select");
    };
    match std::str::from_utf8(index).ok().and_then(|s| s.parse::<u64>().ok()) {
        Some(0) => Frame::ok(),
        Some(_) => Frame::error("ERR DB index is out of range"),
        None => Frame::error("ERR invalid DB index"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session() -> Session {
        Session::new(Arc::new(RingCache::new("127.0.0.1:7000", Ring::new(1, 16, ["127.0.0.1:7001"]))))
    }

    async fn run(args: &[&str]) -> Frame {
        let request = Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect());
        session().execute(request).await
    }

    #[tokio::test]
    async fn test_ping_is_answered_locally() {
        assert_eq!(run(&["PING"]).await, Frame::Simple("PONG".into()));
        assert_eq!(run(&["ping", "hi"]).await, Frame::bulk("hi"));
        assert!(matches!(run(&["PING", "a", "b"]).await, Frame::Error(_)));
    }

    #[tokio::test]
    async fn test_select_only_allows_zero() {
        assert_eq!(run(&["SELECT", "0"]).await, Frame::ok());
        assert_eq!(run(&["select", "1"]).await, Frame::error("ERR DB index is out of range"));
        assert_eq!(run(&["SELECT", "x"]).await, Frame::error("ERR invalid DB index"));
        assert!(matches!(run(&["SELECT"]).await, Frame::Error(_)));
    }

    #[tokio::test]
    async fn test_blocking_pops_are_refused() {
        assert_eq!(run(&["BLPOP", "l", "0"]).await, Frame::error("ERR BLPOP is not supported by the cluster"));
        assert_eq!(run(&["brpop", "l", "0"]).await, Frame::error("ERR BRPOP is not supported by the cluster"));
    }

    #[tokio::test]
    async fn test_unknown_command() {
        assert_eq!(run(&["FLUSHALL"]).await, Frame::error("ERR unknown command 'FLUSHALL'"));
    }

    #[tokio::test]
    async fn test_keyed_command_without_key() {
        assert_eq!(run(&["GET"]).await, Frame::error("ERR wrong number of arguments for 'get' command"));
        assert_eq!(run(&["lrange"]).await, Frame::error("ERR wrong number of arguments for 'lrange' command"));
    }

    #[tokio::test]
    async fn test_exists_without_keys() {
        assert_eq!(run(&["EXISTS"]).await, Frame::error("ERR wrong number of arguments for 'exists' command"));
    }

    #[tokio::test]
    async fn test_non_bulk_argument_is_a_protocol_error() {
        let request = Frame::Array(vec![Frame::bulk("PING"), Frame::Integer(1)]);
        assert!(matches!(session().execute(request).await, Frame::Error(_)));
    }
}
