//! Code shared by the storage nodes, the router and the coordinator.
//!
//! - [`frame`]: the RESP2 wire protocol (parsing and serializing).

pub mod frame;

pub use frame::{Frame, ParseError};
