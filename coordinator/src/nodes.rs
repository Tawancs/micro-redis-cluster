//! Talking to storage nodes: giving them the ring (`MRC.SETRING`), asking
//! how many keys they hold (`MRC.KEYCOUNT`), and the migration commands that
//! ADDNODE / REMOVENODE run (`MRC.FREEZE`, `MRC.MIGRATE`, `MRC.UNFREEZE`).

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use common::{Client, Frame, Ring};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

/// How long one node gets to accept the connection, and to answer the quick
/// commands (SETRING, KEYCOUNT, PING). The migration commands only use it for
/// the connection: their reply can take as long as it takes.
const NODE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long startup keeps retrying nodes that aren't listening yet.
const STARTUP_WAIT: Duration = Duration::from_secs(10);

/// Wait between [`push_until_done`] attempts: doubles from the first value up
/// to the second.
const RETRY_BACKOFF: (Duration, Duration) = (Duration::from_millis(50), Duration::from_secs(1));

/// Why a node didn't do what we asked (follow a ring, freeze, migrate...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushError {
    /// Couldn't connect, or no answer in time. Worth retrying.
    Unreachable(String),
    /// The node answered with an error, e.g. it already follows a newer ring,
    /// or a MIGRATE whose destination refused a key. Retrying won't help.
    Refused(String),
}

impl std::fmt::Display for PushError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PushError::Unreachable(e) => write!(f, "unreachable ({e})"),
            PushError::Refused(e) => write!(f, "refused (-{e})"),
        }
    }
}

/// Sends `MRC.SETRING <epoch> <vnodes> <node>...` to one node. `Ok` means the
/// node now follows `ring` (it installed it, or already had it: a retry is
/// harmless).
pub async fn push_ring(node: &str, ring: &Ring) -> Result<(), PushError> {
    let mut args = vec![Bytes::from_static(b"MRC.SETRING")];
    args.extend(ring.to_args());

    let attempt = async {
        let mut client = Client::connect(node).await?;
        client.command(args).await
    };
    match timeout(NODE_TIMEOUT, attempt).await {
        Ok(Ok(Frame::Simple(s))) if s == "OK" => Ok(()),
        Ok(Ok(Frame::Error(e))) => Err(PushError::Refused(e)),
        Ok(Ok(other)) => Err(PushError::Refused(format!("unexpected reply {other:?}"))),
        Ok(Err(e)) => Err(PushError::Unreachable(e.to_string())),
        Err(_) => Err(PushError::Unreachable("timed out".into())),
    }
}

/// Pushes `ring` to every node in `nodes` at the same time, so one slow node
/// doesn't hold up the rest. Returns the nodes that failed, sorted.
pub async fn push_to_all(nodes: impl IntoIterator<Item = String>, ring: &Ring) -> Vec<(String, PushError)> {
    let mut pushes = JoinSet::new();
    for node in nodes {
        let ring = ring.clone();
        pushes.spawn(async move {
            let result = push_ring(&node, &ring).await;
            (node, result)
        });
    }

    let mut failures = Vec::new();
    while let Some(joined) = pushes.join_next().await {
        let (node, result) = joined.expect("push task panicked");
        if let Err(e) = result {
            failures.push((node, e));
        }
    }
    failures.sort_by(|a, b| a.0.cmp(&b.0));
    failures
}

/// Startup: gives every node in `ring` the ring, waiting for nodes that
/// aren't listening yet (`cluster.sh` may have only just started them).
///
/// A node that refuses (it already follows a newer epoch, so the cluster ran
/// before this coordinator started) is an error at once: the coordinator keeps
/// no state across restarts, so it can't tell what that newer ring was.
pub async fn push_initial(ring: &Ring) -> Result<(), String> {
    let deadline = Instant::now() + STARTUP_WAIT;
    let mut pending: Vec<String> = ring.nodes().to_vec();
    loop {
        let failures = push_to_all(pending, ring).await;
        if let Some((node, e)) = failures.iter().find(|(_, e)| matches!(e, PushError::Refused(_))) {
            return Err(format!(
                "{node} {e}. It already follows another ring; restart the whole cluster (./scripts/stop.sh)"
            ));
        }
        if failures.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            let list: Vec<String> = failures.iter().map(|(n, e)| format!("{n} {e}")).collect();
            return Err(format!("could not give ring epoch {} to: {}", ring.epoch(), list.join(", ")));
        }
        pending = failures.into_iter().map(|(node, _)| node).collect();
        sleep(Duration::from_millis(100)).await;
    }
}

/// Sends `args` to `node` and waits for the reply, however long it takes.
/// Only connecting has a time limit. Used for the migration commands: a
/// MIGRATE that copies many keys over a slow network is slow, not failed,
/// and giving up on it would abort a change that was going to succeed.
async fn call_no_timeout(node: &str, args: Vec<Bytes>) -> Result<Frame, PushError> {
    let mut client = match timeout(NODE_TIMEOUT, Client::connect(node)).await {
        Ok(Ok(client)) => client,
        Ok(Err(e)) => return Err(PushError::Unreachable(e.to_string())),
        Err(_) => return Err(PushError::Unreachable("connect timed out".into())),
    };
    match client.command(args).await {
        Ok(Frame::Error(e)) => Err(PushError::Refused(e)),
        Ok(reply) => Ok(reply),
        Err(e) => Err(PushError::Unreachable(e.to_string())),
    }
}

/// Checks that `node` is up and speaks RESP (`PING`), before ADDNODE starts
/// freezing keys for it.
pub async fn ping(node: &str) -> Result<(), PushError> {
    match timeout(NODE_TIMEOUT, call_no_timeout(node, vec![Bytes::from_static(b"PING")])).await {
        Ok(Ok(Frame::Simple(s))) if s == "PONG" => Ok(()),
        Ok(Ok(other)) => Err(PushError::Refused(format!("unexpected reply {other:?}"))),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(PushError::Unreachable("timed out".into())),
    }
}

/// `MRC.FREEZE <ring>`: step 1 of a change. Returns how many keys the node
/// froze (the keys it will send in step 2).
pub async fn freeze(node: &str, ring: &Ring) -> Result<u64, PushError> {
    let mut args = vec![Bytes::from_static(b"MRC.FREEZE")];
    args.extend(ring.to_args());
    match call_no_timeout(node, args).await? {
        Frame::Integer(n) if n >= 0 => Ok(n as u64),
        other => Err(PushError::Refused(format!("unexpected reply {other:?}"))),
    }
}

/// `MRC.MIGRATE`: step 2 of a change. `Ok` once the node has sent every
/// frozen key to its new owner and each one acknowledged it.
pub async fn migrate(node: &str) -> Result<(), PushError> {
    match call_no_timeout(node, vec![Bytes::from_static(b"MRC.MIGRATE")]).await? {
        Frame::Simple(s) if s == "OK" => Ok(()),
        other => Err(PushError::Refused(format!("unexpected reply {other:?}"))),
    }
}

/// `MRC.UNFREEZE`: undoes step 1 when a change is aborted before its commit
/// point. Harmless on a node that isn't frozen.
pub async fn unfreeze(node: &str) -> Result<(), PushError> {
    match call_no_timeout(node, vec![Bytes::from_static(b"MRC.UNFREEZE")]).await? {
        Frame::Simple(s) if s == "OK" => Ok(()),
        other => Err(PushError::Refused(format!("unexpected reply {other:?}"))),
    }
}

/// Runs `f` on every node at the same time and returns each node's result,
/// sorted by node, so one slow node doesn't hold up the others.
pub async fn on_all<T, F, Fut>(nodes: impl IntoIterator<Item = String>, f: F) -> Vec<(String, Result<T, PushError>)>
where
    T: Send + 'static,
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<T, PushError>> + Send + 'static,
{
    let mut tasks = JoinSet::new();
    for node in nodes {
        let call = f(node.clone());
        tasks.spawn(async move { (node, call.await) });
    }
    let mut results = Vec::new();
    while let Some(joined) = tasks.join_next().await {
        results.push(joined.expect("node task panicked"));
    }
    results.sort_by(|a, b| a.0.cmp(&b.0));
    results
}

/// [`push_ring`], retried until the node follows `ring`. Used after a change's
/// commit point, where going back is not an option: SETRING is safe to repeat,
/// so an unreachable or slow node just gets it again, with a growing pause.
///
/// Only a refusal is returned: the node follows a newer ring than `ring`,
/// which can't happen while this coordinator is the only one changing it.
pub async fn push_until_done(node: &str, ring: &Ring) -> Result<(), PushError> {
    let (mut backoff, max_backoff) = RETRY_BACKOFF;
    loop {
        match push_ring(node, ring).await {
            Ok(()) => return Ok(()),
            Err(e @ PushError::Refused(_)) => return Err(e),
            Err(e) => {
                eprintln!("ring epoch {} not on {node} yet, {e}; retrying in {backoff:?}", ring.epoch());
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
            }
        }
    }
}

/// Asks one node how many keys it holds (`MRC.KEYCOUNT`).
pub async fn key_count(node: &str) -> Result<i64, String> {
    let attempt = async {
        let mut client = Client::connect(node).await?;
        client.command(["MRC.KEYCOUNT"]).await
    };
    match timeout(NODE_TIMEOUT, attempt).await {
        Ok(Ok(Frame::Integer(n))) => Ok(n),
        Ok(Ok(Frame::Error(e))) => Err(format!("-{e}")),
        Ok(Ok(other)) => Err(format!("unexpected reply {other:?}")),
        Ok(Err(e)) => Err(format!("unreachable ({e})")),
        Err(_) => Err("unreachable (timed out)".into()),
    }
}

/// [`key_count`] for every node at the same time, in the order given.
pub async fn key_counts(nodes: &[String]) -> Vec<Result<i64, String>> {
    let mut asks = JoinSet::new();
    for (i, node) in nodes.iter().enumerate() {
        let node = node.clone();
        asks.spawn(async move { (i, key_count(&node).await) });
    }
    let mut counts = vec![Err(String::new()); nodes.len()];
    while let Some(joined) = asks.join_next().await {
        let (i, count) = joined.expect("key count task panicked");
        counts[i] = count;
    }
    counts
}
