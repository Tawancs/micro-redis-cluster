//! What the router does with each request from one client.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::{Frame, Ring};
use tokio::time::{Instant, sleep};

use crate::nodes::NodeClients;
use crate::ring_cache::RingCache;

/// How long one command may keep being retried (after `-MOVED`, `-TRYAGAIN`
/// or a node that can't be reached) before the router gives up and passes the last error to the
/// client, unless `--retry-budget-ms` says otherwise. Long on purpose: a slow
/// migration can keep a key frozen for seconds, and any error a client sees
/// fails an mrc-check run. Waiting is better than failing early, as long as
/// it stays well under mrc-check's 30 s `--op-timeout`.
pub const DEFAULT_RETRY_BUDGET: Duration = Duration::from_secs(20);

/// Wait before retrying when there is nothing new to try yet (a frozen key,
/// or a node or the coordinator still catching up). Doubles each time, up to
/// [`MAX_BACKOFF`], so a long freeze costs a retry every 100 ms, not a busy loop.
const FIRST_BACKOFF: Duration = Duration::from_millis(5);
const MAX_BACKOFF: Duration = Duration::from_millis(100);

/// Why a command has to be sent again.
#[derive(Debug, PartialEq, Eq)]
enum Retry {
    /// `-MOVED <epoch>`: the node doesn't own the key in its ring.
    Moved(u64),
    /// `-TRYAGAIN`: the key is frozen while it migrates.
    TryAgain,
    /// The node couldn't be reached, or the connection broke.
    Unreachable,
}

/// A node on our ring that couldn't be reached (refused, reset, EOF).
struct NodeDown {
    node: String,
    error: std::io::Error,
}

impl NodeDown {
    /// What the client gets if retrying never helps.
    fn into_reply(self) -> Frame {
        Frame::Error(format!("ERR storage node {} is unavailable: {}", self.node, self.error))
    }
}

/// A command that goes to storage nodes, and so can meet a node whose ring
/// differs from ours.
#[derive(Clone, Copy)]
enum Routed<'a> {
    /// The whole command goes to the owner of `key`.
    Single { key: &'a [u8], args: &'a [Bytes] },
    /// `EXISTS`, split over the owners of its keys.
    Exists { keys: &'a [Bytes] },
}

impl Routed<'_> {
    /// `GET "k"` style summary for the log: name and first key.
    fn describe(&self) -> String {
        match self {
            Routed::Single { key, args } => format!(
                "{} {:?}",
                String::from_utf8_lossy(&args[0]),
                String::from_utf8_lossy(key)
            ),
            Routed::Exists { keys } => format!("EXISTS with {} keys", keys.len()),
        }
    }
}

/// Per-client state. One per client connection.
pub struct Session {
    ring: Arc<RingCache>,
    nodes: NodeClients,
    /// How long one command may be retried, see [`DEFAULT_RETRY_BUDGET`].
    retry_budget: Duration,
}

impl Session {
    pub fn new(ring: Arc<RingCache>, retry_budget: Duration) -> Self {
        Session { ring, nodes: NodeClients::new(), retry_budget }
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
                Some(key) => self.route(Routed::Single { key, args: &args }).await,
                None => wrong_args(&name.to_lowercase()),
            },
            "EXISTS" if rest.is_empty() => wrong_args("exists"),
            "EXISTS" => self.route(Routed::Exists { keys: rest }).await,
            // Nodes don't check ownership for these, and a client blocked on one
            // node can't be woken by a push that went to another. Refuse them.
            "BLPOP" | "BRPOP" => Frame::Error(format!("ERR {name} is not supported by the cluster")),
            _ => Frame::Error(format!("ERR unknown command '{name}'")),
        }
    }

    /// Runs `cmd` with our current ring, and runs it again for as long as a
    /// node says it did nothing yet, within the retry budget:
    ///
    /// - `-MOVED <epoch>`: our ring is out of date (or the node's is). Get a
    ///   newer ring from the coordinator and retry, at once if it is newer.
    /// - `-TRYAGAIN`: the key is migrating. Wait and retry at the same node;
    ///   the ring hasn't changed yet, so there is nothing to fetch. Once the
    ///   migration is done, that node answers `-MOVED` instead.
    /// - The node can't be reached: usually it was removed and shut down while
    ///   this router was paused, so our ring is stale but no node will ever
    ///   say `-MOVED` to us. Fetch the ring even without a newer epoch to ask
    ///   for, and retry at the owner in it.
    ///
    /// Retrying is safe even for writes: a node checks ownership and the
    /// freeze before it runs anything, so both replies mean "did nothing".
    /// A broken connection is safe too, by the migration protocol: a node is
    /// only shut down after its remove-node finished, from then on it answers
    /// `-MOVED` to everything, and nodes never close a router's connection
    /// themselves. So a node that vanished never ran the command first. (A
    /// node that crashes takes its keys with it; nothing can make that safe.)
    async fn route(&mut self, cmd: Routed<'_>) -> Frame {
        let deadline = Instant::now() + self.retry_budget;
        let mut backoff = FIRST_BACKOFF;
        loop {
            let ring = self.ring.current();
            let result = match cmd {
                Routed::Single { key, args } => self.forward(&ring, key, args).await,
                Routed::Exists { keys } => self.exists(&ring, keys).await,
            };
            let (retry, reply) = match result {
                Ok(reply) => match retry_reason(&reply) {
                    Some(retry) => (retry, reply),
                    None => return reply,
                },
                Err(down) => (Retry::Unreachable, down.into_reply()),
            };
            if Instant::now() >= deadline {
                eprintln!(
                    "giving up on {} after {:?}: still {reply:?} with ring epoch {}",
                    cmd.describe(),
                    self.retry_budget,
                    ring.epoch()
                );
                return reply;
            }

            let newer = match retry {
                Retry::Moved(node_epoch) => Some(self.ring.refresh(node_epoch).await),
                Retry::Unreachable => Some(self.ring.refetch(ring.epoch()).await),
                Retry::TryAgain => None,
            };
            if newer.is_some_and(|newer| newer.epoch() != ring.epoch()) {
                continue; // something new to try right away
            }
            // Nothing new to try yet: give the cluster a moment.
            sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    /// Sends the whole command, unchanged, to the node that owns `key`, and
    /// returns that node's reply unchanged. The node does the full argument
    /// checking, so the router's errors and Redis's errors can't drift apart.
    async fn forward(&mut self, ring: &Ring, key: &[u8], args: &[Bytes]) -> Result<Frame, NodeDown> {
        let Some(owner) = ring.owner(key) else {
            return Ok(no_nodes());
        };
        ask(&mut self.nodes, owner, args).await
    }

    /// `EXISTS k1 k2 ...`: the keys can live on different nodes, and each node
    /// refuses the whole command if any key isn't its own. So we split the keys
    /// by owner, send each owner one EXISTS with only its keys, and add up the
    /// counts. A key given twice is sent twice and counted twice, as in Redis.
    ///
    /// If any node answers with an error (MOVED, or it's down), the whole
    /// command fails: a count missing one node's keys would be wrong.
    /// [`Session::route`] then runs it again from the start, which is fine
    /// because EXISTS changes nothing.
    async fn exists(&mut self, ring: &Ring, keys: &[Bytes]) -> Result<Frame, NodeDown> {
        // BTreeMap so nodes are always asked in the same order.
        let mut by_owner: BTreeMap<&str, Vec<Bytes>> = BTreeMap::new();
        for key in keys {
            let Some(owner) = ring.owner(key) else {
                return Ok(no_nodes());
            };
            by_owner.entry(owner).or_insert_with(|| vec![Bytes::from_static(b"EXISTS")]).push(key.clone());
        }

        let mut total = 0;
        for (owner, args) in by_owner {
            match ask(&mut self.nodes, owner, &args).await? {
                Frame::Integer(n) => total += n,
                Frame::Error(e) => return Ok(Frame::Error(e)),
                other => return Ok(Frame::Error(format!("ERR unexpected EXISTS reply from {owner}: {other:?}"))),
            }
        }
        Ok(Frame::Integer(total))
    }
}

/// Sends `args` to `owner` and returns its reply (error replies included),
/// or [`NodeDown`] if the node can't be reached.
async fn ask(nodes: &mut NodeClients, owner: &str, args: &[Bytes]) -> Result<Frame, NodeDown> {
    nodes.send(owner, args).await.map_err(|error| NodeDown { node: owner.to_string(), error })
}

/// Whether a node's reply means the command did nothing and should be sent
/// again: `-MOVED <epoch>` or `-TRYAGAIN`. `None` for any other reply.
fn retry_reason(reply: &Frame) -> Option<Retry> {
    let Frame::Error(e) = reply else {
        return None;
    };
    if e == "TRYAGAIN" {
        return Some(Retry::TryAgain);
    }
    e.strip_prefix("MOVED ")?.trim().parse().ok().map(Retry::Moved)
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
        let ring = RingCache::new("127.0.0.1:7000", Ring::new(1, 16, ["127.0.0.1:7001"]));
        Session::new(Arc::new(ring), DEFAULT_RETRY_BUDGET)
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

    #[test]
    fn test_retry_reason() {
        assert_eq!(retry_reason(&Frame::error("MOVED 7")), Some(Retry::Moved(7)));
        assert_eq!(retry_reason(&Frame::error("TRYAGAIN")), Some(Retry::TryAgain));
        assert_eq!(retry_reason(&Frame::error("MOVED x")), None);
        assert_eq!(retry_reason(&Frame::error("ERR MOVED 7")), None);
        assert_eq!(retry_reason(&Frame::error("ERR TRYAGAIN")), None);
        assert_eq!(retry_reason(&Frame::Simple("MOVED 7".into())), None);
        assert_eq!(retry_reason(&Frame::Simple("TRYAGAIN".into())), None);
    }

    #[tokio::test]
    async fn test_non_bulk_argument_is_a_protocol_error() {
        let request = Frame::Array(vec![Frame::bulk("PING"), Frame::Integer(1)]);
        assert!(matches!(session().execute(request).await, Frame::Error(_)));
    }
}
