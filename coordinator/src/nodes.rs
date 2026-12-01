//! Talking to storage nodes: giving them the ring (`MRC.SETRING`) and asking
//! how many keys they hold (`MRC.KEYCOUNT`).

use std::time::Duration;

use bytes::Bytes;
use common::{Client, Frame, Ring};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

/// How long one node gets to accept the connection and to answer.
const NODE_TIMEOUT: Duration = Duration::from_secs(2);

/// How long startup keeps retrying nodes that aren't listening yet.
const STARTUP_WAIT: Duration = Duration::from_secs(10);

/// Why a node does not follow the ring we sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushError {
    /// Couldn't connect, or no answer in time. Worth retrying.
    Unreachable(String),
    /// The node answered with an error, e.g. it already follows a newer ring.
    /// Retrying won't change its mind.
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
