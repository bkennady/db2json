//! Cases taken from wal2json, the PostgreSQL logical decoding plugin: what its
//! regression tests cover and its bug fixes hardened it against, and nothing here
//! covered before. `docs/WAL2JSON_TESTS.md` lists every case and where it is tested.
//!
//! The log bytes come from a real Db2 12.1 that ran
//! `fixtures/db2-12.1-wal2json/workload.sql`. Its renamed columns are not checked here:
//! a capture does not show a rename, so only a live run can (`scripts/matrix.py`, against
//! `live.jsonl`).

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use db2json::decode::{OnDecodeError, TableFilter};
use db2json::event::{ChangeEvent, to_ndjson};
use db2json::gaps::IgnoredGaps;
use db2json::parser::{self, Body};
use db2json::replay::{SavedCatalog, replay};
use db2json::tx_buffer::SpillConfig;
use serde_json::{Value, json};

const QUOTED_SCHEMA: &str = r#"w2j "schema"#;
const QUOTED_TABLE: &str = r#"t " with 'quotes'"#;

fn fixture() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-wal2json")
}

/// Events of the tables `patterns` match, in delivery order.
fn events_matching(patterns: &[&str]) -> Vec<ChangeEvent> {
    let mut events = Vec::new();
    replay(
        &fixture(),
        TableFilter::parse(patterns).unwrap(),
        OnDecodeError::Halt,
        IgnoredGaps::default(),
        SpillConfig::default(),
        &mut |event| {
            events.push(event);
            Ok(())
        },
    )
    .unwrap();
    events
}

fn events(table: &str) -> Vec<ChangeEvent> {
    events_matching(&[&format!("DB2INST1.{table}")])
}

/// `[operation, before, after]` for each event.
fn changes(table: &str) -> Vec<Value> {
    events(table)
        .iter()
        .map(|e| json!([e.metadata.operation, e.before, e.after]))
        .collect()
}

/// `[operation, before, after, unavailable columns]` for each event.
fn changes_and_unavailable(table: &str) -> Vec<Value> {
    events(table)
        .iter()
        .map(|e| {
            json!([
                e.metadata.operation,
                e.before,
                e.after,
                e.metadata.unavailable_columns
            ])
        })
        .collect()
}

/// Runs `db2json replay` on the capture with only `env` set.
fn run(env: &[(&str, &str)], args: &[&str]) -> Output {
    // Coverage tools tell the binary where to write through this variable.
    let profile = std::env::var_os("LLVM_PROFILE_FILE").map(|v| ("LLVM_PROFILE_FILE", v));
    Command::new(env!("CARGO_BIN_EXE_db2json"))
        .env_clear()
        .envs(profile)
        .envs(env.iter().copied())
        .arg("replay")
        .arg(fixture())
        .args(args)
        .output()
        .unwrap()
}

/// The tables on standard output, each once, after checking that the run succeeded.
fn tables_printed(output: &Output) -> Vec<String> {
    let log = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{log}");
    let mut tables: Vec<_> = String::from_utf8(output.stdout.clone())
        .unwrap()
        .lines()
        .map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            event["metadata"]["table"].as_str().unwrap().to_string()
        })
        .collect();
    tables.dedup();
    tables
}

// Names and values that need escaping.

#[test]
fn names_with_quotes_spaces_and_backslashes_survive() {
    let events = events_matching(&[&format!("{QUOTED_SCHEMA}.{QUOTED_TABLE}")]);
    assert_eq!(events.len(), 1);
    // Through the text a receiver gets, not only the values in memory.
    let line = to_ndjson(&events).unwrap();
    let event: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(event["metadata"]["schema"], QUOTED_SCHEMA);
    assert_eq!(event["metadata"]["table"], QUOTED_TABLE);
    assert_eq!(
        event["after"],
        json!({
            "id": 1, "col spaces": 2, "col\"quotes": 3, "back\\slash": 4, "dot.ted": 5,
            // Differs from the first only in case, so both must be there.
            "ID": 6,
            "naïve😀": 7,
        })
    );
}

#[test]
fn control_characters_and_backslashes_in_text_survive() {
    let text: Vec<_> = events("W_TEXT")
        .iter()
        .map(|e| e.after.as_ref().unwrap()["V"].clone())
        .collect();
    assert_eq!(
        text,
        [
            json!("valid: ' \" \\ / \u{8} \u{c} \n \r \t \u{207f} \u{967f} invalid: \\g \\k end"),
            json!("nul:\0:\u{1}\u{1f}\u{7f}\u{85}\u{2028}\u{2029}\u{feff}"),
            // The word, not the absence of a value, and the reverse.
            json!("null"),
            Value::Null,
            json!(""),
            json!("  blanks  "),
            // Text that is JSON, or looks like an escape, stays text.
            json!(r#"{"a": [1, "x"]}"#),
            json!(r"\x41 \u0041"),
        ]
    );
}

#[test]
fn every_event_is_one_line_whatever_its_text_holds() {
    let events = events_matching(&[]);
    let out = to_ndjson(&events).unwrap();
    let lines: Vec<_> = out.split_inclusive(|b| *b == b'\n').collect();
    assert_eq!(lines.len(), events.len());
    for (line, event) in lines.iter().zip(&events) {
        let (last, rest) = line.split_last().unwrap();
        assert_eq!(*last, b'\n');
        assert!(!rest.iter().any(|b| *b < 0x20), "raw control character");
        assert_eq!(&serde_json::from_slice::<ChangeEvent>(line).unwrap(), event);
    }
}

#[test]
fn an_explicit_null_is_not_replaced_by_the_default() {
    let default = "a \"quoted\" default\\\t'tab'";
    assert_eq!(
        changes("W_DEFAULT"),
        [
            json!(["INSERT", null, {"ID": 1, "V": default, "N": 6}]),
            json!(["INSERT", null, {"ID": 2, "V": null, "N": null}]),
            json!([
                "UPDATE",
                {"ID": 2, "V": null, "N": null},
                {"ID": 2, "V": default, "N": 6}
            ]),
        ]
    );
}

// Numbers.

#[test]
fn floats_keep_every_digit_their_type_holds() {
    // Compared as printed: a receiver sees the text, and equal numbers can differ there.
    let rows: Vec<_> = events("W_FLOAT")
        .iter()
        .map(|e| {
            let row = e.after.as_ref().unwrap();
            (row["R"].to_string(), row["D"].to_string())
        })
        .collect();
    let parsed: Vec<_> = rows
        .iter()
        .map(|(r, d)| (r.parse::<f32>().unwrap(), d.parse::<f64>().unwrap()))
        .collect();
    assert_eq!(
        parsed,
        [
            (876.5635, 1.23),
            (f32::MAX, f64::MAX),
            (f32::MIN_POSITIVE, f64::MIN_POSITIVE),
            (16_777_216.0, 9_007_199_254_740_992.0),
            (0.1, 0.1),
        ]
    );
    // A REAL widened to a double would print 0.10000000149011612.
    assert_eq!(rows[4], ("0.1".into(), "0.1".into()));
}

// Which row an update or delete is about.

#[test]
fn changes_to_a_composite_key_show_the_whole_row_before_and_after() {
    assert_eq!(
        changes("W_KEYS"),
        [
            json!(["INSERT", null, {"A": 1, "B": 1, "V": "x"}]),
            json!(["INSERT", null, {"A": 1, "B": 2, "V": "y"}]),
            json!(["UPDATE", {"A": 1, "B": 2, "V": "y"}, {"A": 1, "B": 3, "V": "y"}]),
            json!(["UPDATE", {"A": 1, "B": 1, "V": "x"}, {"A": -1, "B": 1, "V": "both"}]),
            // Then `SET V = V`: Db2 logs nothing for a row that does not change.
            json!(["DELETE", {"A": -1, "B": 1, "V": "both"}, null]),
        ]
    );
}

#[test]
fn identical_rows_without_a_key_each_get_their_own_event() {
    let row = |n: Value| json!({"V": "same", "N": n});
    let insert = json!(["INSERT", null, row(Value::Null)]);
    let update = json!(["UPDATE", row(Value::Null), row(json!(1))]);
    let delete = json!(["DELETE", row(json!(1)), null]);
    assert_eq!(
        changes("W_NOKEY"),
        [&insert, &insert, &update, &update, &delete, &delete].map(Clone::clone)
    );
}

// Values stored outside the row.

#[test]
fn a_lob_outside_the_row_is_flagged_by_updates_that_do_not_touch_it() {
    let row = |id: i32, c: Value, n: i32| json!({"ID": id, "C": c, "N": n});
    let null = Value::Null;
    assert_eq!(
        changes_and_unavailable("W_LOB"),
        [
            json!(["INSERT", null, row(1, null.clone(), 1), ["C"]]),
            json!(["INSERT", null, row(2, json!("inline"), 1), []]),
            // SET N = 2. Without the flag, C would seem to have become null.
            json!([
                "UPDATE",
                row(1, null.clone(), 1),
                row(1, null.clone(), 2),
                ["C"]
            ]),
            json!([
                "UPDATE",
                row(2, json!("inline"), 1),
                row(2, json!("inline"), 2),
                []
            ]),
            // Moving into the row, and out of it: one side is missing either way.
            json!([
                "UPDATE",
                row(1, null.clone(), 2),
                row(1, json!("now inline"), 2),
                ["C"]
            ]),
            json!([
                "UPDATE",
                row(2, json!("inline"), 2),
                row(2, null.clone(), 2),
                ["C"]
            ]),
            json!(["DELETE", row(1, json!("now inline"), 2), null, []]),
            json!(["DELETE", row(2, null.clone(), 2), null, ["C"]]),
        ]
    );
}

#[test]
fn long_fields_stay_flagged_when_their_logging_is_turned_on() {
    let row = |n: i32| json!({"ID": 1, "LV": null, "N": n});
    assert_eq!(
        changes_and_unavailable("W_LONGVAR"),
        [
            json!(["INSERT", null, row(1), ["LV"]]),
            json!(["UPDATE", row(1), row(2), ["LV"]]),
            json!(["DELETE", row(2), null, ["LV"]]),
        ]
    );
}

#[test]
fn a_long_binary_value_is_whole_in_every_image() {
    let long = "00225cff".repeat(4500);
    let row = |n: i32| json!({"ID": 1, "B": long, "N": n});
    assert_eq!(
        changes("W_BYTES"),
        [
            json!(["INSERT", null, row(1)]),
            // Empty is not null.
            json!(["INSERT", null, {"ID": 2, "B": "", "N": 1}]),
            json!(["INSERT", null, {"ID": 3, "B": null, "N": 1}]),
            json!(["UPDATE", row(1), row(2)]),
            json!(["DELETE", row(2), null]),
        ]
    );
}

#[test]
fn types_of_the_same_name_in_two_schemas_are_not_confused() {
    assert_eq!(
        changes("W_TYPES"),
        [json!(["INSERT", null, {"ID": 1, "A": "text", "B": 42}])]
    );
}

// TRUNCATE.

#[test]
fn a_truncate_keeps_its_place_in_its_transaction() {
    let events = events_matching(&["DB2INST1.W_TRUNC", "DB2INST1.W_OTHER"]);
    let seen: Vec<_> = events
        .iter()
        .map(|e| json!([e.metadata.table, e.metadata.operation, e.metadata.tx_seq]))
        .collect();
    assert_eq!(
        seen,
        [
            // Of a table with no rows.
            json!(["W_TRUNC", "TRUNCATE", 0]),
            json!(["W_TRUNC", "TRUNCATE", 0]),
            json!(["W_TRUNC", "INSERT", 1]),
            json!(["W_OTHER", "INSERT", 2]),
        ]
    );
    assert_eq!(events[1].metadata.tx_id, events[3].metadata.tx_id);
    assert!(events[1].before.is_none() && events[1].after.is_none());
}

#[test]
fn a_truncate_outlives_the_rollback_of_its_transaction() {
    // PostgreSQL undoes a TRUNCATE. Db2 does not, so leaving it out with the rest
    // would keep rows 1 and 2 in every receiver. Row 3 was undone.
    assert_eq!(
        changes("W_TRUNC_RB"),
        [
            json!(["INSERT", null, {"ID": 1}]),
            json!(["INSERT", null, {"ID": 2}]),
            json!(["TRUNCATE", null, null]),
            json!(["INSERT", null, {"ID": 4}]),
        ]
    );
    let events = events("W_TRUNC_RB");
    let at: Vec<_> = events
        .iter()
        .map(|e| (e.metadata.commit_lri.unwrap(), &e.metadata.commit_ts))
        .collect();
    assert!(at.is_sorted(), "{at:?}");
    assert!(at[2].0 > events[2].metadata.lri);
}

#[test]
fn truncating_a_partitioned_table_names_the_table_for_each_partition() {
    let seen = changes("W_TRUNC_PART");
    assert_eq!(seen.len(), 5);
    // 0 to 4, 5 to 9, and 10 alone: what EVERY 5 makes of 0 to 10.
    assert_eq!(seen[2..], vec![json!(["TRUNCATE", null, null]); 3]);
}

#[test]
fn a_truncate_of_a_table_left_out_is_left_out() {
    let events = events_matching(&["DB2INST1.W_OTHER"]);
    assert_eq!(events.len(), 1);
    // Numbered among the events sent, so receivers see no hole.
    assert_eq!(events[0].metadata.tx_seq, 0);
}

// Savepoints.

#[test]
fn nested_savepoints_undo_only_what_was_rolled_back() {
    let seen: Vec<_> = events("W_SP")
        .into_iter()
        .map(|e| {
            let id_and_length = |row: Option<serde_json::Map<String, Value>>| {
                row.map(|row| {
                    let text = row["V"].as_str().unwrap();
                    // The long values are one letter repeated.
                    let short = if text.len() > 20 { &text[..1] } else { text };
                    json!([row["ID"], short, text.len()])
                })
            };
            json!([
                e.metadata.operation,
                id_and_length(e.before),
                id_and_length(e.after)
            ])
        })
        .collect();
    assert_eq!(
        seen,
        [
            // Rolling back to SP2 also drops SP3's row; releasing SP1 keeps row 2.
            json!(["INSERT", null, [1, "marie", 5]]),
            json!(["INSERT", null, [2, "ernesto", 7]]),
            json!(["INSERT", null, [5, "francisco", 9]]),
            json!(["INSERT", null, [10, "x", 1500]]),
            json!(["INSERT", null, [11, "y", 1500]]),
            // Row 1 grew, shrank, and row 2 was deleted, all undone. The update that
            // followed starts from the row as it was before the savepoint.
            json!(["UPDATE", [5, "francisco", 9], [5, "kept", 4]]),
            json!(["UPDATE", [1, "marie", 5], [1, "after", 5]]),
            // The transaction whose only insert was undone is not here. One that ends
            // where it began is: each step was committed.
            json!(["INSERT", null, [30, "a", 1]]),
            json!(["UPDATE", [30, "a", 1], [30, "b", 1]]),
            json!(["UPDATE", [30, "b", 1], [31, "c", 1]]),
            json!(["DELETE", [31, "c", 1], null]),
            // A statement that failed on its third row, in a transaction that went on.
            json!(["INSERT", null, [40, "before", 6]]),
            json!(["INSERT", null, [43, "after", 5]]),
        ]
    );
}

#[test]
fn the_savepoint_capture_moves_rows_between_pages_before_undoing_them() {
    // Guards the test above: without these records it would prove less.
    let log = std::fs::read(fixture().join("log.bin")).unwrap();
    let catalog: SavedCatalog =
        serde_json::from_slice(&std::fs::read(fixture().join("catalog.json")).unwrap()).unwrap();
    let table = catalog
        .tables
        .iter()
        .find(|t| t.definition.name.name == "W_SP")
        .unwrap()
        .id;
    let undone: usize = parser::records(&log)
        .map(|r| match r.unwrap().body {
            Body::Undo {
                table: t, undone, ..
            } if t == table => undone.len(),
            _ => 0,
        })
        .sum();
    // Rows 3 and 4, SP4's three statements, row 20, and rows 41 and 42.
    assert!(undone >= 8, "{undone} changes undone");
}

// Choosing tables.

#[test]
fn spaces_around_the_names_in_a_table_list_are_ignored() {
    let output = run(
        &[("TABLES", " DB2INST1.W_OTHER , DB2INST1.W_TYPES ,, ")],
        &[],
    );
    assert_eq!(tables_printed(&output), ["W_TYPES", "W_OTHER"]);
}

#[test]
fn names_that_need_quotes_in_sql_are_given_to_the_filter_as_they_are() {
    let name = format!("{QUOTED_SCHEMA}.{QUOTED_TABLE}");
    assert_eq!(
        tables_printed(&run(&[("TABLES", &name)], &[])),
        [QUOTED_TABLE]
    );
    let schema = format!("{QUOTED_SCHEMA}.*");
    assert_eq!(
        tables_printed(&run(&[("TABLES", &schema)], &[])),
        [QUOTED_TABLE]
    );
    let all = tables_printed(&run(&[], &[]));
    let rest = tables_printed(&run(&[("EXCLUDE_TABLES", &name)], &[]));
    assert_eq!(all[0], QUOTED_TABLE);
    assert_eq!(rest, all[1..]);
}

#[test]
fn a_table_that_does_not_exist_hides_nothing_else() {
    let output = run(&[("TABLES", "DB2INST1.NO_SUCH,DB2INST1.W_OTHER")], &[]);
    assert_eq!(tables_printed(&output), ["W_OTHER"]);
}

#[test]
fn a_pattern_that_could_never_match_is_refused() {
    // An exclusion that silently matches nothing emits what it was to hold back.
    for pattern in ["*.W_OTHER", "*.*", "W_OTHER", ".W_OTHER", "DB2INST1."] {
        for setting in ["TABLES", "EXCLUDE_TABLES"] {
            let output = run(&[(setting, pattern)], &[]);
            let log = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(1), "{setting}={pattern}: {log}");
            assert!(output.stdout.is_empty(), "{setting}={pattern}");
            assert!(log.contains(setting), "{log}");
            assert!(log.contains(pattern), "{log}");
        }
    }
}

#[test]
fn an_unknown_option_is_an_error() {
    for args in [&["--pretty-print"][..], &["--on-decode-error", "maybe"]] {
        let output = run(&[], args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
}
