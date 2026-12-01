//! `cluster-ctl`: the operator's tool. Sends one command to the coordinator.
//!
//! ```text
//! cluster-ctl --coordinator 127.0.0.1:7000 status
//! cluster-ctl --coordinator 127.0.0.1:7000 add-node 127.0.0.1:7101
//! cluster-ctl --coordinator 127.0.0.1:7000 remove-node 127.0.0.1:7101
//! ```
//!
//! Exits 0 only when the coordinator says the change fully finished, so
//! scripts (and `mrc-check --ctl`) can trust the exit code.

use std::process::ExitCode;
use std::time::Duration;

use clap::{Parser, Subcommand};
use common::{Client, Frame};
use tokio::time::timeout;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Parser, Debug)]
#[command(author, version, about = "Control a Micro-Redis cluster through its coordinator")]
struct Args {
    /// The coordinator's address.
    #[arg(long, value_name = "HOST:PORT", default_value = "127.0.0.1:7000")]
    coordinator: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Show the ring epoch, each node's key count and any running change.
    Status,
    /// Add a running, empty storage node to the cluster and move its keys to it.
    AddNode { addr: String },
    /// Move a node's keys to the others and take it out of the cluster.
    RemoveNode { addr: String },
}

impl Command {
    /// The coordinator command to send.
    fn request(&self) -> Vec<String> {
        match self {
            Command::Status => vec!["STATUS".into()],
            Command::AddNode { addr } => vec!["ADDNODE".into(), addr.clone()],
            Command::RemoveNode { addr } => vec!["REMOVENODE".into(), addr.clone()],
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Args::parse();

    let mut client = match timeout(CONNECT_TIMEOUT, Client::connect(&args.coordinator)).await {
        Ok(Ok(client)) => client,
        Ok(Err(e)) => return fail(&format!("cannot reach the coordinator at {}: {e}", args.coordinator)),
        Err(_) => return fail(&format!("cannot reach the coordinator at {}: timed out", args.coordinator)),
    };

    // No timeout on the reply: an add-node waits for every key to move, which
    // can take a while. mrc-check has its own --ctl-timeout.
    let reply = match client.command(args.command.request()).await {
        Ok(reply) => reply,
        Err(e) => return fail(&format!("lost the connection to the coordinator: {e}")),
    };

    match (&args.command, reply) {
        (Command::Status, Frame::Bulk(text)) => {
            print!("{}", String::from_utf8_lossy(&text));
            ExitCode::SUCCESS
        }
        (Command::AddNode { addr }, Frame::Simple(ok)) if ok == "OK" => {
            println!("added {addr}");
            ExitCode::SUCCESS
        }
        (Command::RemoveNode { addr }, Frame::Simple(ok)) if ok == "OK" => {
            println!("removed {addr}");
            ExitCode::SUCCESS
        }
        (_, Frame::Error(e)) => fail(&e),
        (_, other) => fail(&format!("unexpected reply from the coordinator: {other:?}")),
    }
}

fn fail(message: &str) -> ExitCode {
    eprintln!("cluster-ctl: {message}");
    ExitCode::FAILURE
}
