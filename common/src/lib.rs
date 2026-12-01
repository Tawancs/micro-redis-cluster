//! Code shared by the storage nodes, the router and the coordinator.
//!
//! - [`frame`]: the RESP2 wire protocol (parsing and serializing).
//! - [`client`]: a minimal RESP client, for talking to other nodes.
//! - [`connection`]: the server side of a RESP connection (router, coordinator).
//! - [`ring`]: a simple ring structure for managing a group of nodes.

pub mod client;
pub mod connection;
pub mod frame;
pub mod ring;

pub use client::Client;
pub use connection::ClientConnection;
pub use frame::{Frame, ParseError};
pub use ring::{Ring, RingError};
