//! The commands the coordinator answers.
//!
//! - `PING [message]`
//! - `RING`: the current ring as `[epoch, vnodes, node...]`, the same shape
//!   `MRC.SETRING` takes, so [`common::Ring::from_frame`] reads it back.
//! - `SETRING <epoch> <vnodes> <node>...`: replace the ring by hand and push
//!   it to the nodes, without moving keys. For tests only.

use bytes::Bytes;
use common::{Frame, Ring};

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
        _ => Frame::Error(format!("ERR unknown command '{name}'")),
    }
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
    async fn test_unknown_command() {
        let c = Coordinator::new(Ring::default());
        assert_eq!(run(&c, &["GET", "k"]).await, Frame::error("ERR unknown command 'GET'"));
    }
}
