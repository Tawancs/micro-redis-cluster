//! The router: the only address clients talk to. It owns no data. For every
//! command it works out which storage node owns the key (using the same
//! [`common::Ring`] as the nodes) and passes the command on.

pub mod cli;
pub mod connection;
pub mod nodes;
pub mod server;
pub mod session;
