//! The JSON contract. One [`ChangeEvent`] is one line of output.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::lri::Lri;
use crate::schema::TableInfo;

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
    /// The pureScale member's log stream the transaction ran in. `tx_id` is only
    /// unique within one stream. Absent on a single-member database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub log_stream: Option<u16>,
    /// Position of this event within its transaction, from 0. It does not change
    /// when a transaction is delivered again.
    pub tx_seq: u64,
    pub lri: Lri,
    /// Commit time, UTC. The log records whole seconds.
    pub commit_ts: String,
    /// Position of the transaction's commit record: the same on every event of
    /// the transaction. Events arrive in its order. `lri` is the change's own
    /// position, which is earlier. For a `TRUNCATE` whose transaction rolled back,
    /// which Db2 does not undo, it is the rollback's position, and `commit_ts` is
    /// when the table was truncated. db2json always sets it; `None` only for an
    /// event read back that an older db2json wrote, without the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_lri: Option<Lri>,
    /// Version of db2json that wrote the event. Not part of its identity: an
    /// event sent again after an upgrade may carry a different one. Always set,
    /// like `commit_lri`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_version: Option<String>,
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

/// An event on its way to a sink, with what its JSON does not say of the table.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    pub event: ChangeEvent,
    pub table: Arc<TableInfo>,
}

/// Serializes events as newline-delimited JSON, each line terminated.
pub fn to_ndjson<'a>(
    events: impl IntoIterator<Item = &'a ChangeEvent>,
) -> serde_json::Result<Vec<u8>> {
    let mut out = Vec::new();
    for event in events {
        serde_json::to_writer(&mut out, event)?;
        out.push(b'\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    /// Field names, order and types are a public contract: see `CLAUDE.md`.
    /// Change this test only for a deliberate, documented change to the format.
    #[test]
    fn the_json_shape_does_not_change() {
        let row = |status: &str| {
            json!({"ID": 1, "STATUS": status, "AMOUNT": "149.50"})
                .as_object()
                .cloned()
        };
        let event = ChangeEvent {
            metadata: Metadata {
                source: "db2json".into(),
                database: "TESTDB".into(),
                schema: "DB2INST1".into(),
                table: "ORDERS".into(),
                operation: Operation::Update,
                tx_id: "0000000000001A2B".into(),
                log_stream: None,
                tx_seq: 3,
                lri: Lri::new(5730, 371142),
                commit_ts: "2026-12-15T13:14:15Z".into(),
                commit_lri: Some(Lri::new(5730, 371150)),
                source_version: Some("1.0.0".into()),
                unavailable_columns: vec!["NOTE".into()],
            },
            before: row("PENDING"),
            after: row("SHIPPED"),
        };
        let expected = concat!(
            r#"{"metadata":{"source":"db2json","database":"TESTDB","schema":"DB2INST1","#,
            r#""table":"ORDERS","operation":"UPDATE","tx_id":"0000000000001A2B","tx_seq":3,"#,
            r#""lri":{"type":1,"part1":5730,"part2":371142},"commit_ts":"2026-12-15T13:14:15Z","#,
            r#""commit_lri":{"type":1,"part1":5730,"part2":371150},"source_version":"1.0.0","#,
            r#""unavailable_columns":["NOTE"]},"#,
            r#""before":{"ID":1,"STATUS":"PENDING","AMOUNT":"149.50"},"#,
            r#""after":{"ID":1,"STATUS":"SHIPPED","AMOUNT":"149.50"}}"#,
            "\n",
        );
        let out = to_ndjson(std::slice::from_ref(&event)).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), expected);

        // Inserts have no before image and deletes no after image: both are
        // null, not missing. An empty unavailable list is left out.
        let insert = ChangeEvent {
            metadata: Metadata {
                operation: Operation::Insert,
                unavailable_columns: vec![],
                ..event.metadata
            },
            before: None,
            ..event
        };
        let value: Value = serde_json::to_value(&insert).unwrap();
        assert_eq!(value["before"], Value::Null);
        assert!(value.as_object().unwrap().contains_key("before"));
        assert!(
            !value["metadata"]
                .as_object()
                .unwrap()
                .contains_key("unavailable_columns")
        );
    }

    #[test]
    fn purescale_events_name_their_log_stream() {
        let metadata = Metadata {
            source: "db2json".into(),
            database: "TESTDB".into(),
            schema: "DB2INST1".into(),
            table: "ORDERS".into(),
            operation: Operation::Insert,
            tx_id: "0000000000001A2B".into(),
            log_stream: Some(2),
            tx_seq: 0,
            lri: Lri::new(5730, 371142),
            commit_ts: "2026-12-15T13:14:15Z".into(),
            commit_lri: Some(Lri::new(5730, 371150)),
            source_version: Some("1.0.0".into()),
            unavailable_columns: vec![],
        };
        let json = serde_json::to_string(&metadata).unwrap();
        assert!(
            json.contains(r#""tx_id":"0000000000001A2B","log_stream":2,"tx_seq":0"#),
            "{json}"
        );
        let back: Metadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back, metadata);
    }

    #[test]
    fn events_written_before_the_commit_position_and_version_still_read() {
        let old = concat!(
            r#"{"metadata":{"source":"db2json","database":"TESTDB","schema":"DB2INST1","#,
            r#""table":"ORDERS","operation":"INSERT","tx_id":"0000000000001A2B","tx_seq":0,"#,
            r#""lri":{"type":1,"part1":5730,"part2":371142},"commit_ts":"2026-12-15T13:14:15Z"},"#,
            r#""before":null,"after":{"ID":1}}"#,
        );
        let event: ChangeEvent = serde_json::from_str(old).unwrap();
        assert_eq!(event.metadata.commit_lri, None);
        assert_eq!(event.metadata.source_version, None);
        // Written out again, it is what it was: no fields added as null.
        let mut again = to_ndjson(&[event]).unwrap();
        assert_eq!(again.pop(), Some(b'\n'));
        assert_eq!(String::from_utf8(again).unwrap(), old);
    }
}
