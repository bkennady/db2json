//! Every type in every row format: inserted, updated and deleted, at its extremes and null.
//!
//! The log bytes come from a real Db2 12.1 that ran `fixtures/db2-12.1-types/workload.sql`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use db2json::decode::{OnDecodeError, TableFilter};
use db2json::gaps::IgnoredGaps;
use db2json::replay::replay;
use db2json::tx_buffer::SpillConfig;
use serde_json::{Value, json};

const TABLES: [&str; 4] = ["Y_PLAIN", "Y_VALUECOMP", "Y_ROWCOMP", "Y_BOTHCOMP"];

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-types")
}

/// `[operation, before, after]` for each event of `table`, none of which may have
/// columns marked unavailable.
fn changes(table: &str) -> Vec<Value> {
    let mut changes = Vec::new();
    replay(
        &fixture(),
        TableFilter::parse(&[format!("DB2INST1.{table}")]).unwrap(),
        OnDecodeError::Halt,
        IgnoredGaps::default(),
        SpillConfig::default(),
        &mut |e| {
            assert!(e.metadata.unavailable_columns.is_empty(), "{table}");
            changes.push(json!([e.metadata.operation, e.before, e.after]));
            Ok(())
        },
    )
    .unwrap();
    changes
}

fn lowest(id: i32) -> Value {
    json!({
        "ID": id, "SI": -32768, "I": -2147483648, "BI": i64::MIN, "RE": -1.5, "DO": -2.25,
        "DC": "-12345678901.2345", "DF": "-1.5", "DF34": "-9.87E-40",
        // Padded to 6 bytes, and the GRAPHIC to 3 characters.
        "CH": "ab    ", "VC": "héllo", "CB": "00ff41", "VBD": "00",
        "DT": "0001-01-01", "TM": "00:00:00", "TS": "0001-01-01T00:00:00.000000",
        "TS0": "0001-01-01T00:00:00", "TS12": "0001-01-01T00:00:00.000000000001",
        "BO": false, "BN": "00010203", "VB": "", "GR": "gä ", "VG": "😀",
        "CL": "lob é", "BL": "00ff", "DL": "dbl ö",
    })
}

fn highest(id: i32) -> Value {
    json!({
        "ID": id, "SI": 32767, "I": 2147483647, "BI": i64::MAX, "RE": 0.1, "DO": f64::MAX,
        "DC": "99999999999.9999", "DF": "9999999999999999", "DF34": "NaN",
        "CH": "日本", "VC": "x".repeat(20), "CB": "ffffff", "VBD": "010203040506",
        "DT": "9999-12-31", "TM": "24:00:00", "TS": "9999-12-31T23:59:59.999999",
        "TS0": "9999-12-31T23:59:59", "TS12": "9999-12-31T23:59:59.999999999999",
        "BO": true, "BN": "ffffffff", "VB": "ff".repeat(10), "GR": "abc", "VG": "",
        "CL": "", "BL": "", "DL": "",
    })
}

fn nulls(id: i32) -> Value {
    let mut row = lowest(id);
    for (name, value) in row.as_object_mut().unwrap() {
        if name != "ID" {
            *value = Value::Null;
        }
    }
    row
}

/// Like the rows the compression dictionaries were made from.
fn repeated(id: i32) -> Value {
    let mut row = nulls(id);
    row["I"] = json!(7);
    row["CH"] = json!("same  ");
    row["VC"] = json!("repeated text");
    row["VG"] = json!("graphic");
    row["CL"] = json!("repeated text");
    row
}

#[test]
fn every_type_survives_every_operation_in_every_row_format() {
    let expected = [
        json!(["INSERT", null, lowest(1)]),
        json!(["INSERT", null, highest(2)]),
        json!(["INSERT", null, nulls(3)]),
        json!(["INSERT", null, repeated(4)]),
        json!(["UPDATE", lowest(1), highest(1)]),
        json!(["UPDATE", highest(2), nulls(2)]),
        json!(["UPDATE", nulls(3), lowest(3)]),
        json!(["DELETE", highest(1), null]),
        json!(["DELETE", nulls(2), null]),
        json!(["DELETE", lowest(3), null]),
        json!(["DELETE", repeated(4), null]),
    ];
    for table in TABLES {
        let seen = changes(table);
        assert_eq!(seen.len(), expected.len(), "{table}");
        for (seen, expected) in seen.iter().zip(&expected) {
            assert_eq!(seen, expected, "{table}");
        }
    }
}

#[test]
fn the_capture_has_every_row_format() {
    // Guards the test above: rows that Db2 stored alike would prove less.
    let log = std::fs::read(fixture().join("log.bin")).unwrap();
    let word = |at: usize| u32::from_le_bytes(log[at..at + 4].try_into().unwrap()) as usize;
    // For each change: whether the log holds it compressed, and its row's format byte.
    let mut formats = BTreeSet::new();
    let mut at = 0;
    while at < log.len() {
        // A 56-byte prefix with the logged size at 48; the 40-byte log manager header
        // with the record's type at 4; a 20-byte DMS header; and the row.
        let (record, body) = (at + 56, at + 96);
        if log[record + 4] == 0x4E && log[body] == 1 && matches!(log[body + 1], 161..=163) {
            formats.insert((word(at + 48) < word(record), log[body + 24]));
        }
        at = record + word(record);
    }
    assert_eq!(
        formats,
        BTreeSet::from([(false, 1), (false, 2), (true, 1), (true, 2)])
    );
}
