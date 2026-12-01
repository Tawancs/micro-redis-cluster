//! The commands the coordinator answers.
//!
//! - `PING [message]`
//! - `RING`: the current ring as `[epoch, vnodes, node...]`, the same shape
//!   `MRC.SETRING` takes, so [`common::Ring::from_frame`] reads it back.
//! - `STATUS`: a human-readable report (epoch, each node's key count, the
//!   running change), printed as-is by `cluster-ctl status`.
//! - `ADDNODE <addr>`, `REMOVENODE <addr>`: not done yet (Step 7).
//! - `SETRING <epoch> <vnodes> <node>...`: replace the ring by hand and push
//!   it to the nodes, without moving keys. For tests only.

use bytes::Bytes;
use common::{Frame, Ring};

use crate::nodes;
use crate::state::Coordinator;

/// Runs one request and returns the reply.
pub async fn execute(coordinator: &Coordinator, request: Frame) -> Frame {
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
        "RING" if rest.is_empty() => coordinator.ring().to_frame(),
        "RING" => wrong_args("ring"),
        "SETRING" => set_ring(coordinator, rest).await,
        "STATUS" if rest.is_empty() => status(coordinator).await,
        "STATUS" => wrong_args("status"),
        // Membership changes need key migration, which comes in Step 7.
        "ADDNODE" | "REMOVENODE" if rest.len() == 1 => {
            Frame::Error(format!("ERR {name} is not implemented yet"))
        }
        "ADDNODE" | "REMOVENODE" => wrong_args(&name.to_lowercase()),
        _ => Frame::Error(format!("ERR unknown command '{name}'")),
    }
}

/// `STATUS`, as text like Redis's `INFO`:
///
/// ```text
/// epoch: 1
/// vnodes: 128
/// nodes: 2
///   127.0.0.1:7001 keys=10
///   127.0.0.1:7002 unreachable (Connection refused (os error 111))
/// change: none
/// ```
async fn status(coordinator: &Coordinator) -> Frame {
    // Snapshot first: the counts are asked over the network, and the ring
    // must not be locked meanwhile.
    let ring = coordinator.ring();
    let counts = nodes::key_counts(ring.nodes()).await;

    let mut out = format!("epoch: {}\nvnodes: {}\nnodes: {}\n", ring.epoch(), ring.vnodes(), ring.nodes().len());
    for (node, count) in ring.nodes().iter().zip(counts) {
        match count {
            Ok(n) => out.push_str(&format!("  {node} keys={n}\n")),
            Err(e) => out.push_str(&format!("  {node} {e}\n")),
        }
    }
    match coordinator.progress() {
        Some(progress) => out.push_str(&format!("change: {progress}\n")),
        None => out.push_str("change: none\n"),
    }
    Frame::Bulk(out.into())
}

async fn set_ring(coordinator: &Coordinator, args: &[Bytes]) -> Frame {
    if args.len() < 2 {
        return wrong_args("setring");
    }
    let frames: Vec<Frame> = args.iter().cloned().map(Frame::Bulk).collect();
    let ring = match Ring::from_args(&frames) {
        Ok(ring) => ring,
        Err(e) => return Frame::Error(format!("ERR {e}")),
    };
    match coordinator.set_ring(ring).await {
        Ok(()) => Frame::ok(),
        Err(e) => Frame::Error(e),
    }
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

fn ping(args: &[Bytes]) -> Frame {
    match args {
        [] => Frame::Simple("PONG".into()),
        [message] => Frame::Bulk(message.clone()),
        _ => wrong_args("ping"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn run(coordinator: &Coordinator, args: &[&str]) -> Frame {
        let request = Frame::Array(args.iter().map(|a| Frame::bulk(a.to_string())).collect());
        execute(coordinator, request).await
    }

    #[tokio::test]
    async fn test_ping() {
        let c = Coordinator::new(Ring::default());
        assert_eq!(run(&c, &["PING"]).await, Frame::Simple("PONG".into()));
        assert_eq!(run(&c, &["ping", "hi"]).await, Frame::bulk("hi"));
    }

    #[tokio::test]
    async fn test_ring_round_trips() {
        let ring = Ring::new(1, 16, ["127.0.0.1:7001", "127.0.0.1:7002"]);
        let c = Coordinator::new(ring.clone());
        let reply = run(&c, &["RING"]).await;
        assert_eq!(Ring::from_frame(&reply).unwrap(), ring);
        assert_eq!(run(&c, &["RING", "x"]).await, Frame::error("ERR wrong number of arguments for 'ring' command"));
    }

    #[tokio::test]
    async fn test_membership_changes_are_not_done_yet() {
        let c = Coordinator::new(Ring::default());
        assert_eq!(run(&c, &["ADDNODE", "127.0.0.1:7004"]).await, Frame::error("ERR ADDNODE is not implemented yet"));
        assert_eq!(run(&c, &["removenode", "x"]).await, Frame::error("ERR REMOVENODE is not implemented yet"));
        assert_eq!(run(&c, &["ADDNODE"]).await, Frame::error("ERR wrong number of arguments for 'addnode' command"));
    }

    #[tokio::test]
    async fn test_unknown_command() {
        let c = Coordinator::new(Ring::default());
        assert_eq!(run(&c, &["GET", "k"]).await, Frame::error("ERR unknown command 'GET'"));
    }
}
