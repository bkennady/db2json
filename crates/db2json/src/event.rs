//! The JSON contract. One [`ChangeEvent`] is one line of output.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::lri::Lri;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Operation {
    Insert,
    Update,
    Delete,
    Truncate,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Metadata {
    pub source: String,
    pub database: String,
    pub schema: String,
    pub table: String,
    pub operation: Operation,
    pub tx_id: String,
    /// Position of this event within its transaction, from 0. It does not change
    /// when a transaction is delivered again.
    pub tx_seq: u64,
    pub lri: Lri,
    /// Commit time, UTC. The log records whole seconds.
    pub commit_ts: String,
    /// Columns shown as null because the log does not carry their value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unavailable_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChangeEvent {
    pub metadata: Metadata,
    pub before: Option<Map<String, Value>>,
    pub after: Option<Map<String, Value>>,
}

/// Serializes events as newline-delimited JSON, each line terminated.
pub fn to_ndjson(events: &[ChangeEvent]) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::new();
    for event in events {
        serde_json::to_writer(&mut out, event)?;
        out.push(b'\n');
    }
    Ok(out)
}
