//! `ROLLBACK TO SAVEPOINT` on every kind of table whose changes Db2 logs or stores in a
//! way of its own, and what happens when an undo does not match a change.
//!
//! The log bytes come from a real Db2 12.1 that ran
//! `fixtures/db2-12.1-savepoint/workload.sql`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};

use db2json::decode::{OnDecodeError, TableFilter};
use db2json::event::ChangeEvent;
use db2json::gaps::{DataGap, GapKind, IgnoredGaps};
use db2json::lri::Lri;
use db2json::parser::{self, Body, LogRecord, RowChange, TableId, Tid, Undo};
use db2json::replay::{CATALOG_FILE, LOG_FILE, SavedCatalog, replay};
use db2json::tx_buffer::{Op, SpillConfig, TxBuffer};
use serde_json::{Value, json};

const FIXTURE: &str = "db2-12.1-savepoint";

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures")
}

fn log(fixture: &str) -> Vec<u8> {
    std::fs::read(fixtures().join(fixture).join(LOG_FILE)).unwrap()
}

/// The names of every fixture.
fn every_fixture() -> Vec<String> {
    let names: Vec<_> = std::fs::read_dir(fixtures())
        .unwrap()
        .map(|dir| dir.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(names.len() >= 14);
    names
}

fn spill_at(threshold: usize) -> SpillConfig {
    SpillConfig {
        threshold,
        ..SpillConfig::default()
    }
}

/// Replays the capture in `dir`. Returns the events, and how it ended.
fn replay_dir(
    dir: &Path,
    tables: &[&str],
    ignore: &[&str],
    spill: SpillConfig,
) -> (Vec<ChangeEvent>, anyhow::Result<()>) {
    let names: Vec<_> = tables.iter().map(|t| format!("DB2INST1.{t}")).collect();
    let mut events = Vec::new();
    let result = replay(
        dir,
        TableFilter::parse(&names).unwrap(),
        OnDecodeError::Halt,
        IgnoredGaps::parse(ignore).unwrap(),
        spill,
        &mut |event| {
            events.push(event);
            Ok(())
        },
    );
    (events, result)
}

/// `[operation, before, after]` for each event of `table`, each row as the list of its
/// values, with long text of one repeated letter as that letter and a count.
fn changes(table: &str) -> Vec<Value> {
    let (events, result) = replay_dir(
        &fixtures().join(FIXTURE),
        &[table],
        &[],
        SpillConfig::default(),
    );
    result.unwrap();
    let short = |value: &Value| match value.as_str() {
        Some(text) if text.len() >= 50 => {
            let first = text.chars().next().unwrap();
            assert!(text.chars().all(|c| c == first), "{table}: {text}");
            json!(format!("{first}*{}", text.len()))
        }
        Some(text) => json!(text.trim_end()),
        None => value.clone(),
    };
    let row = |row: &Option<serde_json::Map<String, Value>>| {
        row.as_ref()
            .map(|row| row.values().map(short).collect::<Vec<_>>())
    };
    events
        .iter()
        .map(|e| json!([e.metadata.operation, row(&e.before), row(&e.after)]))
        .collect()
}

#[test]
fn mdc_changes_are_undone() {
    assert_eq!(
        changes("S_MDC"),
        [
            json!(["INSERT", null, [1, 1, "one"]]),
            json!(["INSERT", null, [2, 1, "two"]]),
            json!(["INSERT", null, [3, 2, "three"]]),
            json!(["INSERT", null, [4, 3, "kept"]]),
            json!(["UPDATE", [1, 1, "one"], [1, 1, "after"]]),
            // Was moved to another cell and back, so still in its own.
            json!(["UPDATE", [2, 1, "two"], [2, 1, "after"]]),
            // Was deleted as the last row of its cell.
            json!(["UPDATE", [3, 2, "three"], [3, 2, "after"]]),
            json!(["DELETE", [3, 2, "after"], null]),
            json!(["INSERT", null, [10, 1, "kept"]]),
        ]
    );
}

#[test]
fn changes_to_range_partitions_are_undone() {
    assert_eq!(
        changes("S_PART"),
        [
            json!(["INSERT", null, [1, 1, "one"]]),
            json!(["INSERT", null, [2, 11, "two"]]),
            json!(["INSERT", null, [3, 21, "three"]]),
            json!(["INSERT", null, [4, 12, "kept"]]),
            // Was moved to another partition and back.
            json!(["UPDATE", [1, 1, "one"], [1, 2, "after"]]),
            json!(["UPDATE", [2, 11, "two"], [2, 12, "after"]]),
            json!(["UPDATE", [3, 21, "three"], [3, 22, "after"]]),
            json!(["INSERT", null, [10, 15, "kept"]]),
        ]
    );
}

#[test]
fn changes_to_a_partitioned_mdc_table_are_undone() {
    assert_eq!(
        changes("S_PARTMDC"),
        [
            json!(["INSERT", null, [1, 1, 1]]),
            json!(["INSERT", null, [2, 11, 1]]),
            // SET M = 2 moves both rows to another cell.
            json!(["DELETE", [1, 1, 1], null]),
            json!(["DELETE", [2, 11, 1], null]),
            json!(["INSERT", null, [1, 1, 2]]),
            json!(["INSERT", null, [2, 11, 2]]),
        ]
    );
}

#[test]
fn changes_to_value_compressed_rows_are_undone() {
    assert_eq!(
        changes("S_VALUECOMP"),
        [
            json!(["INSERT", null, [1, "one", "1.50", "wxyz"]]),
            json!(["INSERT", null, [2, null, null, null]]),
            json!(["INSERT", null, [3, "x*1700", "0.00", ""]]),
            json!(["INSERT", null, [4, "y*1700", "0.00", ""]]),
            json!(["INSERT", null, [5, "kept", "5.00", "kept"]]),
            // Grew, moved to another page and was deleted from there.
            json!([
                "UPDATE",
                [1, "one", "1.50", "wxyz"],
                [1, "one", "9.99", "wxyz"]
            ]),
            json!(["UPDATE", [2, null, null, null], [2, null, "9.99", null]]),
            json!(["DELETE", [2, null, "9.99", null], null]),
        ]
    );
}

#[test]
fn changes_to_row_compressed_rows_are_undone() {
    let row = |id: i32, d: Value| {
        // Rows from setup.sql and the workload's own count alike.
        let text = format!("repeated text value for compression {}", id % 200_000);
        json!([id, text, "another padded constant", d])
    };
    let null = Value::Null;
    assert_eq!(
        changes("S_ROWCOMP"),
        [
            json!(["INSERT", null, row(200_001, json!("12.34"))]),
            json!(["INSERT", null, row(200_002, json!("12.34"))]),
            json!(["INSERT", null, row(200_003, null.clone())]),
            // Both outgrew their space while the savepoint lasted.
            json!(["UPDATE", row(1, json!("12.34")), row(1, json!("1.00"))]),
            json!([
                "UPDATE",
                row(200_001, json!("12.34")),
                row(200_001, json!("1.00"))
            ]),
            json!(["DELETE", row(200_002, json!("12.34")), null]),
            json!(["DELETE", row(2, json!("12.34")), null]),
        ]
    );
}

#[test]
fn changes_to_rows_larger_than_their_page_are_undone() {
    assert_eq!(
        changes("S_EXTENDED"),
        [
            // B and C are stored outside the row, so not in the log.
            json!(["INSERT", null, [1, "a*3000", null, null]]),
            json!(["INSERT", null, [2, "small", "row", "here"]]),
            json!(["INSERT", null, [3, "kept", "kept", "k*3000"]]),
            // Had grown past its page, and was deleted.
            json!([
                "UPDATE",
                [2, "small", "row", "here"],
                [2, "after", "row", "here"]
            ]),
            json!(["DELETE", [1, "a*3000", null, null], null]),
        ]
    );
}

#[test]
fn changes_to_lobs_stored_outside_the_row_are_undone() {
    assert_eq!(
        changes("S_LOB"),
        [
            json!(["INSERT", null, [1, null, 1]]),
            json!(["INSERT", null, [2, "inline", 1]]),
            json!(["INSERT", null, [3, null, 1]]),
            json!(["UPDATE", [1, null, 1], [1, null, 2]]),
            json!(["UPDATE", [2, "inline", 1], [2, "inline", 2]]),
            json!(["UPDATE", [3, null, 1], [3, null, 2]]),
        ]
    );
}

#[test]
fn a_large_transaction_keeps_only_what_was_not_undone() {
    let mut expected: Vec<_> = (1..=60)
        .map(|id| json!(["INSERT", null, [id, "k*50"]]))
        .collect();
    expected.extend([1, 25, 60].map(|id| json!(["UPDATE", [id, "k*50"], [id, "after"]])));
    expected.push(json!(["DELETE", [30, "k*50"], null]));
    expected.push(json!(["INSERT", null, [61, "after"]]));
    assert_eq!(changes("S_SPILL"), expected);
    assert_eq!(
        changes("S_PLAIN"),
        [
            json!(["INSERT", null, [1, "before"]]),
            json!(["INSERT", null, [2, "after"]]),
        ]
    );
}

#[test]
fn a_transaction_on_disk_gives_the_same_events_as_one_in_memory() {
    // Every capture, so that each kind of row goes through the spill file: each change
    // written on its own, and then a few at a time.
    for fixture in every_fixture() {
        let dir = fixtures().join(&fixture);
        let run = |spill| {
            let (events, result) = replay_dir(&dir, &[], &[], spill);
            (events, result.map_err(|e| format!("{e:#}")))
        };
        let in_memory = run(SpillConfig::default());
        for threshold in [0, 2000] {
            assert!(
                run(spill_at(threshold)) == in_memory,
                "{fixture} differs with a threshold of {threshold}"
            );
        }
    }
}

/// How an undo is logged: the function of the record it undoes, and whether that held a row
/// that had moved, or the stub it left behind.
fn describe(change: &RowChange<'_>) -> (&'static str, bool) {
    use db2json::parser::Image::{Overflow, Pointer};
    match change {
        RowChange::Insert { new, .. } => ("insert", matches!(new, Overflow(_))),
        RowChange::Delete { old, .. } => ("delete", matches!(old, Overflow(_) | Pointer(_))),
        RowChange::Update { new, .. } => ("update", matches!(new, Overflow(_) | Pointer(_))),
    }
}

#[test]
fn the_capture_undoes_every_kind_of_change_in_every_kind_of_table() {
    // Guards the tests above: without these records they would prove less.
    let catalog: SavedCatalog = serde_json::from_slice(
        &std::fs::read(fixtures().join(FIXTURE).join(CATALOG_FILE)).unwrap(),
    )
    .unwrap();
    let names: HashMap<TableId, &str> = catalog
        .tables
        .iter()
        .map(|t| (t.id, t.definition.name.name.as_str()))
        .collect();
    let log = log(FIXTURE);
    let (mut changes, mut functions) = (HashMap::new(), BTreeSet::new());
    const COMPENSATION: [u8; 2] = [0x43, 0];
    let mut undone: BTreeMap<&str, BTreeSet<_>> = BTreeMap::new();
    for (bytes, record) in with_bytes(&log) {
        // After the 56-byte prefix: the type at 4, and the body after 64 bytes of header,
        // which starts with component and function.
        if bytes[60..62] == COMPENSATION {
            functions.insert(bytes[56 + 64 + 1]);
        }
        match record.body {
            Body::Rows { changes: rows, .. } => {
                changes.insert(record.lso, describe(&rows[0]));
            }
            Body::Undo { table, of, .. } => {
                undone
                    .entry(names[&table])
                    .or_default()
                    .insert(changes[&of.unwrap()]);
            }
            _ => {}
        }
    }
    // 131 and 166 undo the insert to an empty page and the delete that leaves one, and
    // 212 the start of data outside the row, which holds nothing to undo here.
    assert_eq!(functions, BTreeSet::from([110, 111, 112, 131, 166, 212]));
    for table in [
        "S_MDC",
        "S_PART",
        "S_VALUECOMP",
        "S_ROWCOMP",
        "S_EXTENDED",
        "S_SPILL",
    ] {
        for operation in ["insert", "update", "delete"] {
            let seen = &undone[table];
            assert!(
                seen.iter().any(|(o, _)| *o == operation),
                "{table}: no {operation} undone"
            );
        }
    }
    for table in ["S_VALUECOMP", "S_ROWCOMP", "S_EXTENDED"] {
        assert!(
            undone[table].contains(&("insert", true)) && undone[table].contains(&("delete", true)),
            "{table}: no moved row undone"
        );
    }
}

/// Each record with the bytes it was parsed from.
fn with_bytes(log: &[u8]) -> Vec<(&[u8], LogRecord<'_>)> {
    let mut at = 0;
    parser::records(log)
        .map(|record| {
            // The log manager header, after the prefix, starts with the record's length.
            let len = u32::from_le_bytes(log[at + 56..at + 60].try_into().unwrap());
            let bytes = &log[at..at + 56 + len as usize];
            at += bytes.len();
            (bytes, record.unwrap())
        })
        .collect()
}

#[test]
fn every_captured_undo_names_the_record_it_undoes() {
    let mut undos = 0;
    for fixture in every_fixture() {
        let log = log(&fixture);
        let mut seen: HashMap<u64, (Tid, TableId, Vec<Undo>)> = HashMap::new();
        for record in parser::records(&log) {
            let LogRecord {
                lri,
                lso,
                tid,
                body,
                ..
            } = record.unwrap();
            match body {
                Body::Rows { table, changes } => {
                    let undoing = changes.iter().rev().map(|change| match change {
                        RowChange::Insert { rid, .. } => Undo::Insert(*rid),
                        RowChange::Delete { rid, .. } => Undo::Delete(*rid),
                        RowChange::Update { rid, .. } => Undo::Update(*rid),
                    });
                    seen.insert(lso, (tid, table, undoing.collect()));
                }
                Body::Undo { table, of, undone } => {
                    let named = of.and_then(|lso| seen.remove(&lso));
                    assert_eq!(named, Some((tid, table, undone)), "{fixture} {lri}");
                    undos += 1;
                }
                _ => {}
            }
        }
    }
    assert!(undos > 190, "{undos}");
}

/// Where each transaction in `log` that ends has an `unmatched_undo` gap: the table and the
/// position of the undo.
fn unmatched<'a>(log: impl IntoIterator<Item = &'a [u8]>, spill: usize) -> Vec<(TableId, Lri)> {
    let mut buffer = TxBuffer::new(spill_at(spill));
    let mut found = Vec::new();
    for bytes in log {
        let record = parser::records(bytes).next().unwrap().unwrap();
        if let Some(tx) = buffer.apply(record).unwrap() {
            for entry in tx.into_ops() {
                let entry = entry.unwrap();
                if entry.op == Op::Gap(GapKind::UnmatchedUndo) {
                    found.push((entry.table, entry.lri));
                }
            }
        }
    }
    found
}

#[test]
fn starting_anywhere_in_the_log_never_mistakes_an_undo_for_an_unmatched_one() {
    for fixture in [FIXTURE, "db2-12.1-wal2json", "db2-12.1", "db2-11.5"] {
        let log = log(fixture);
        let records = with_bytes(&log);
        for start in 0..records.len() {
            let from_here = records[start..].iter().map(|(bytes, _)| *bytes);
            assert_eq!(
                unmatched(from_here, usize::MAX),
                [],
                "{fixture} from {}",
                records[start].1.lri
            );
        }
    }
}

#[test]
fn any_undone_change_missing_from_the_log_is_noticed() {
    let log = log(FIXTURE);
    let records = with_bytes(&log);
    let ends: HashMap<Tid, Vec<(Lri, bool)>> =
        records.iter().fold(HashMap::new(), |mut ends, (_, r)| {
            if matches!(r.body, Body::Commit { .. } | Body::Abort) {
                let committed = r.body != Body::Abort;
                ends.entry(r.tid).or_default().push((r.lri, committed));
            }
            ends
        });
    let (mut noticed, mut rolled_back) = (0, 0);
    for (_, undo) in &records {
        let Body::Undo {
            table,
            of: Some(of),
            ..
        } = undo.body
        else {
            continue;
        };
        let without = || {
            records
                .iter()
                .filter(move |(_, r)| r.lso != of)
                .map(|(bytes, _)| *bytes)
        };
        let (_, committed) = ends[&undo.tid]
            .iter()
            .find(|(end, _)| *end > undo.lri)
            .unwrap();
        // Nothing of a transaction that rolls back comes out, so nothing is wrong.
        let expected = if *committed {
            noticed += 1;
            vec![(table, undo.lri)]
        } else {
            rolled_back += 1;
            vec![]
        };
        for threshold in [usize::MAX, 4096] {
            assert_eq!(unmatched(without(), threshold), expected, "{}", undo.lri);
        }
    }
    assert!(noticed > 150 && rolled_back > 0, "{noticed}, {rolled_back}");
}

#[test]
fn an_unmatched_undo_stops_only_for_a_table_that_is_emitted() {
    // The capture without the first change to S_MDC that is undone.
    let log = log(FIXTURE);
    let records = with_bytes(&log);
    let (missing, undo) = records
        .iter()
        .filter_map(|(_, r)| match r.body {
            Body::Undo { of, .. } => Some((of.unwrap(), r.lri)),
            _ => None,
        })
        .min()
        .unwrap();
    let damaged: Vec<_> = records
        .iter()
        .filter(|(_, r)| r.lso != missing)
        .flat_map(|(bytes, _)| bytes.iter().copied())
        .collect();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(LOG_FILE), damaged).unwrap();
    std::fs::copy(
        fixtures().join(FIXTURE).join(CATALOG_FILE),
        dir.path().join(CATALOG_FILE),
    )
    .unwrap();
    let run = |tables: &[&str], ignore: &[&str]| {
        replay_dir(dir.path(), tables, ignore, SpillConfig::default())
    };

    let (events, result) = run(&["S_MDC"], &[]);
    let error = result.unwrap_err();
    let gap = error.downcast_ref::<DataGap>().unwrap();
    assert_eq!(
        (gap.kind, gap.table.as_str(), gap.lri),
        (GapKind::UnmatchedUndo, "S_MDC", undo)
    );
    assert!(events.len() < changes("S_MDC").len());

    run(&["S_PART", "S_SPILL"], &[]).1.unwrap();

    let rule = format!("unmatched_undo:DB2INST1.S_MDC@{undo}");
    let (events, result) = run(&["S_MDC"], &[&rule]);
    result.unwrap();
    // Nothing else was lost: the missing change was undone.
    assert_eq!(events.len(), changes("S_MDC").len());
}
