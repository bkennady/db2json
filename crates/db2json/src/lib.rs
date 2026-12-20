//! db2json: change data capture for IBM Db2 LUW.
//!
//! Log bytes flow one way through the crate:
//!
//! ```text
//! client -> parser -> tx_buffer -> decode -> pipeline -> sink -> checkpoint
//! ```
//!
//! Everything except `client` is free of `unsafe` and works on plain byte
//! slices, so it is tested offline against log bytes captured from a real Db2.

pub mod checkpoint;
#[cfg(feature = "db2")]
pub mod client;
pub mod config;
pub mod debezium;
pub mod decode;
pub mod event;
pub mod gaps;
pub mod history;
pub mod lri;
pub mod parser;
pub mod pipeline;
pub mod replay;
pub mod schema;
pub mod sink;
mod spill;
pub mod topology;
pub mod tx_buffer;
