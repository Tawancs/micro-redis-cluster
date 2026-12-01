//! The router: the only address clients talk to. It owns no data. For every
//! command it works out which storage node owns the key (using the ring it
//! got from the coordinator, the same one the nodes follow) and passes the
//! command on.

pub mod cli;
pub mod nodes;
pub mod ring_cache;
pub mod server;
pub mod session;
