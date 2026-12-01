//! The coordinator: the one process that knows the authoritative ring.
//!
//! Storage nodes get the ring pushed to them (`MRC.SETRING`); routers and
//! `cluster-ctl` ask for it. Everyone talks RESP, so the same
//! [`common::Client`] works for all of them.

pub mod cli;
pub mod commands;
pub mod nodes;
pub mod server;
pub mod state;
