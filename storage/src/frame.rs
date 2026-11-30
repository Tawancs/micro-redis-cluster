//! The RESP parser lives in the `common` crate so the router and the storage
//! nodes share one implementation. Re-exported here so `crate::frame::Frame`
//! keeps working throughout storage.

pub use common::frame::{Frame, ParseError};
