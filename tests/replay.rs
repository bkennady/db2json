//! Decodes log bytes captured from a real Db2 12.1 and checks them against the
//! SQL that produced them (`fixtures/db2-12.1/workload.sql`).

use std::path::Path;

use db2json::decode::{OnDecodeError, TableFilter};
use db2json::event::{ChangeEvent, Operation};
use db2json::gaps::{DataGap, GapKind, IgnoredGaps};
use db2json::lri::Lri;
use db2json::replay::replay;
use db2json::tx_buffer::SpillConfig;
use serde_json::{Value, json};

fn events(table: &str) -> Vec<ChangeEvent> {
    events_in(&[table])
}

/// Events from several tables, in the order they were delivered.
fn events_in(tables: &[&str]) -> Vec<ChangeEvent> {
    events_from("db2-12.1", tables)
}

/// Events from one capture under `tests/fixtures`.
fn events_from(fixture: &str, tables: &[&str]) -> Vec<ChangeEvent> {
    let (events, result) = replay_allowing(fixture, tables, &[]);
    result.unwrap();
    events
}

/// Replays a capture with `IGNORE_GAPS` set to `ignore`. Returns the events
/// delivered, and how the replay ended.
fn replay_allowing(
    fixture: &str,
    tables: &[&str],
    ignore: &[&str],
) -> (Vec<ChangeEvent>, anyhow::Result<()>) {
    replay_with(fixture, tables, ignore, OnDecodeError::Halt)
}

fn replay_with(
    fixture: &str,
    tables: &[&str],
    ignore: &[&str],
    on_error: OnDecodeError,
) -> (Vec<ChangeEvent>, anyhow::Result<()>) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(fixture);
    let names: Vec<_> = tables.iter().map(|t| format!("DB2INST1.{t}")).collect();
    let filter = TableFilter::parse(&names).unwrap();
    let gaps = IgnoredGaps::parse(ignore).unwrap();
    let mut out = Vec::new();
    let result = replay(
        &dir,
        filter,
        on_error,
        gaps,
        SpillConfig::default(),
        &mut |event| {
            out.push(event);
            Ok(())
        },
    );
    (out, result)
}

/// The IDs of the rows inserted, and the gap the replay stopped at, if any.
fn ids_and_gap(
    fixture: &str,
    tables: &[&str],
    ignore: &[&str],
) -> (Vec<i64>, Option<(GapKind, String, Lri)>) {
    let (events, result) = replay_allowing(fixture, tables, ignore);
    let ids = events
        .iter()
        .map(|e| e.after.as_ref().unwrap()["ID"].as_i64().unwrap())
        .collect();
    let gap = result.err().map(|e| {
        let gap = e
            .downcast_ref::<DataGap>()
            .unwrap_or_else(|| panic!("not a gap: {e:#}"));
        (gap.kind, gap.table.clone(), gap.lri)
    });
    (ids, gap)
}

/// Reduces events to `[operation, before, after]`.
fn changes(table: &str) -> Value {
    events(table)
        .iter()
        .map(|e| json!([e.metadata.operation, e.before, e.after]))
        .collect()
}

#[test]
fn every_type_decodes() {
    let events = events("F_TYPES");
    let all = json!({
        "ID": 1, "SI": -2, "BI": 3_000_000_000_i64, "RE": 1.1, "DO": -2.25,
        "DC": "-12345.6789", "DF": "1.23", "DF34": "-9.87E-40",
        "CH": "ab   ", "VC": "héllo",
        "DT": "2026-12-15", "TM": "13:14:15",
        "TS": "2026-12-15T13:14:15.123456",
        "TS12": "2026-12-15T13:14:15.123456789012",
        "TS0": "2026-12-15T13:14:15",
        "BO": true, "BN": "01020304", "VB": "aabb",
        "GR": "abc", "VG": "wörld", "CB": "414243",
    });
    assert_eq!(Value::from(events[0].after.clone().unwrap()), all);

    let nulls = events[1].after.as_ref().unwrap();
    assert_eq!(nulls["ID"], 2);
    assert!(nulls.iter().skip(1).all(|(_, v)| v.is_null()));
}

#[test]
fn columns_keep_table_order() {
    let names: Vec<_> = events("F_VALUECOMP")[0]
        .after
        .clone()
        .unwrap()
        .into_iter()
        .collect();
    let names: Vec<_> = names.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(names, ["ID", "A", "B", "C", "D"]);
}

#[test]
fn value_compression() {
    let one = |a| json!({"ID": 1, "A": a, "B": "12.50", "C": "wxyz", "D": 7});
    let expected = json!([
        ["INSERT", null, one("one")],
        ["INSERT", null, {"ID": 2, "A": null, "B": null, "C": null, "D": null}],
        ["INSERT", null, {"ID": 3, "A": "", "B": "0.00", "C": "    ", "D": 0}],
        ["UPDATE", one("one"), one("uno")],
    ]);
    assert_eq!(changes("F_VALUECOMP"), expected);
}

#[test]
fn row_compression() {
    let row = |n| {
        json!({
            "ID": 200001,
            "A": format!("repeated text value for compression {n}"),
            "B": format!("{:<40}", "another padded constant"),
        })
    };
    let expected = json!([["INSERT", null, row(1)], ["UPDATE", row(1), row(3)]]);
    assert_eq!(changes("T_CMP"), expected);
}

#[test]
fn rows_that_move_between_pages() {
    let row = |a: String| json!({"ID": 1, "A": a});
    let (z, v) = ("z".repeat(2000), "v".repeat(3400));
    let moved = changes("F_MOVED");
    // Skip the three inserts.
    let expected = json!([
        ["UPDATE", row("s1".into()), row(z.clone())],
        ["UPDATE", row(z), row(v.clone())],
        ["UPDATE", row(v), row("back".into())],
        ["DELETE", row("back".into()), null],
    ]);
    assert_eq!(
        moved.as_array().unwrap()[3..],
        expected.as_array().unwrap()[..]
    );
}

#[test]
fn mdc_update_of_the_dimension_is_a_delete_and_an_insert() {
    let expected = json!([
        ["INSERT", null, {"ID": 1, "R": 1}],
        ["DELETE", {"ID": 1, "R": 1}, null],
        ["INSERT", null, {"ID": 1, "R": 5}],
    ]);
    assert_eq!(changes("F_MDC"), expected);
}

#[test]
fn partitions_report_the_table_they_belong_to() {
    let expected = json!([
        ["INSERT", null, {"ID": 1, "R": 1}],
        ["INSERT", null, {"ID": 2, "R": 7}],
    ]);
    assert_eq!(changes("F_PART"), expected);
}

#[test]
fn lobs_stored_outside_the_row_are_flagged() {
    let events = events("F_LOB");
    let expected = json!([
        ["INSERT", null, {"ID": 1, "C": "small", "B": "0102"}],
        ["INSERT", null, {"ID": 2, "C": null, "B": null}],
        ["INSERT", null, {"ID": 3, "C": "", "B": null}],
    ]);
    assert_eq!(changes("F_LOB"), expected);
    let flagged: Vec<_> = events
        .iter()
        .map(|e| &e.metadata.unavailable_columns[..])
        .collect();
    assert_eq!(flagged, [&[][..], &["C".to_string()], &[]]);
}

/// Names listed in `unavailable_columns`, per event.
fn unavailable(table: &str) -> Vec<Vec<String>> {
    events(table)
        .into_iter()
        .map(|e| e.metadata.unavailable_columns)
        .collect()
}

#[test]
fn columns_missing_from_an_old_row_are_flagged_not_guessed() {
    // Row 1 predates N and M. M was added with default 5, which the catalog no
    // longer knows: it says 99. Db2 itself fills in the new image of the update.
    let expected = json!([
        ["INSERT", null, {"ID": 1, "A": "old", "N": null, "M": null}],
        ["INSERT", null, {"ID": 2, "A": "new", "N": 9, "M": 10}],
        [
            "UPDATE",
            {"ID": 1, "A": "old", "N": null, "M": null},
            {"ID": 1, "A": "upd", "N": null, "M": 5},
        ],
        ["TRUNCATE", null, null],
    ]);
    assert_eq!(changes("F_ALTER"), expected);
    assert_eq!(
        unavailable("F_ALTER"),
        [&["N", "M"][..], &[], &["N", "M"], &[]]
    );
}

#[test]
fn distinct_types_decode_as_their_source_type() {
    let row = events("F_MORE")[0].after.clone().unwrap();
    assert_eq!((&row["M"], &row["N"]), (&json!("12.50"), &json!("alice")));
}

#[test]
fn codeunits32_columns_are_padded_to_characters() {
    let row = events("F_MORE")[0].after.clone().unwrap();
    assert_eq!((&row["C32"], &row["G32"]), (&json!("ab  "), &json!("x  ")));
}

#[test]
fn long_fields_are_flagged() {
    let row = events("F_MORE")[0].after.clone().unwrap();
    assert_eq!((&row["LV"], &row["LVG"]), (&Value::Null, &Value::Null));
    assert_eq!(unavailable("F_MORE"), [["LV", "LVG"]]);
}

#[test]
fn signaling_and_negative_nan_are_kept() {
    let row = events("F_MORE")[0].after.clone().unwrap();
    assert_eq!(
        (&row["NAN1"], &row["NAN2"]),
        (&json!("sNaN"), &json!("-NaN"))
    );
}

#[test]
fn rows_larger_than_a_page_flag_the_columns_stored_elsewhere() {
    let full = |c: char| c.to_string().repeat(3000);
    let big = |c: Value| json!({"ID": 1, "A": full('a'), "B": null, "C": c});
    let small = json!({"ID": 2, "A": "small", "B": "row", "C": "here"});
    let grown = json!({"ID": 2, "A": full('A'), "B": null, "C": "here"});
    let expected = json!([
        ["INSERT", null, big(Value::Null)],
        ["INSERT", null, small],
        ["UPDATE", big(Value::Null), big("tiny".into())],
        ["UPDATE", small, grown],
        ["DELETE", big("tiny".into()), null],
        ["DELETE", grown, null],
    ]);
    assert_eq!(changes("F_EXTENDED"), expected);
    let flagged = [&["B", "C"][..], &[], &["B", "C"], &["B"], &["B"], &["B"]];
    assert_eq!(unavailable("F_EXTENDED"), flagged);
}

#[test]
fn turning_data_capture_off_stops_until_allowed() {
    let (ids, gap) = ids_and_gap("db2-12.1", &["F_CAPTURE"], &[]);
    let (kind, table, _) = gap.unwrap();
    assert_eq!(
        (ids, kind, table.as_str()),
        (vec![1], GapKind::CaptureDisabled, "F_CAPTURE")
    );
    // Row 2 was inserted while capture was off.
    let allow = ["capture_disabled:DB2INST1.F_CAPTURE"];
    assert_eq!(
        ids_and_gap("db2-12.1", &["F_CAPTURE"], &allow),
        (vec![1, 3], None)
    );
}

#[test]
fn savepoint_and_transaction_rollbacks_leave_no_trace() {
    let expected = json!([
        ["INSERT", null, {"ID": 10, "S": "keep"}],
        ["INSERT", null, {"ID": 14, "S": "after"}],
    ]);
    assert_eq!(changes("F_SAVEPOINT"), expected);
}

#[test]
fn metadata_identifies_the_change() {
    let events = events("F_SAVEPOINT");
    let m = &events[1].metadata;
    assert_eq!(
        (m.source.as_str(), m.database.as_str()),
        ("db2json", "TESTDB")
    );
    assert_eq!(
        (m.schema.as_str(), m.table.as_str()),
        ("DB2INST1", "F_SAVEPOINT")
    );
    assert_eq!((m.operation, m.tx_seq), (Operation::Insert, 1));
    assert_eq!(m.tx_id, events[0].metadata.tx_id);
    assert!(m.lri > events[0].metadata.lri);
    assert_eq!(m.source_version.as_deref(), Some(env!("CARGO_PKG_VERSION")));
    // The date is whenever the capture ran, so check only the shape.
    let ts = m.commit_ts.as_bytes();
    assert!(ts.len() == 20 && ts[4] == b'-' && ts[10] == b'T' && ts.ends_with(b"Z"));
}

#[test]
fn alias_and_wide_types_decode() {
    // FLOAT(20) is REAL and FLOAT(53) is DOUBLE. In a Unicode database NCHAR,
    // NVARCHAR and NCLOB are GRAPHIC, VARGRAPHIC and DBCLOB.
    let expected = json!([
        ["INSERT", null, {
            "ID": 1, "NU": "-12345678901234567890123456.78901",
            "D31": "9999999999999999999999999999999", "FL": 1.5, "FD": -2.5,
            "VBD": "00ff10", "NC": "ab ", "NV": "nvärc",
            "DBC": "dbclob ä", "NCL": "nclob ö",
        }],
        ["INSERT", null, {
            "ID": 2, "NU": null, "D31": null, "FL": null, "FD": null, "VBD": null,
            "NC": null, "NV": null, "DBC": null, "NCL": null,
        }],
    ]);
    assert_eq!(changes("F_TYPES2"), expected);
    assert!(unavailable("F_TYPES2").iter().all(Vec::is_empty));
}

#[test]
fn xml_is_flagged_not_decoded() {
    assert_eq!(
        changes("F_XML"),
        json!([["INSERT", null, {"ID": 1, "X": null}]])
    );
    assert_eq!(unavailable("F_XML"), [["X"]]);
}

#[test]
fn values_at_the_limits_of_their_types() {
    let expected = json!([
        ["INSERT", null, {
            "ID": 1, "SI": -32768, "I": -2147483648, "BI": i64::MIN,
            "DC": "-999999999999999999999.9999999999",
            "DT": "0001-01-01", "TM": "00:00:00",
            "TS": "0001-01-01T00:00:00.000000000000",
            "VC": "😀a", "VG": "😀b",
        }],
        ["INSERT", null, {
            "ID": 2, "SI": 32767, "I": 2147483647, "BI": i64::MAX,
            "DC": "999999999999999999999.9999999999",
            "DT": "9999-12-31", "TM": "24:00:00",
            "TS": "9999-12-31T23:59:59.999999999999",
            "VC": "", "VG": "",
        }],
        // Inserted as -0.0000000000.
        ["INSERT", null, {
            "ID": 3, "SI": 0, "I": 0, "BI": 0, "DC": "0.0000000000",
            "DT": "2000-02-29", "TM": "12:00:00",
            "TS": "2000-02-29T12:00:00.000000000000", "VC": null, "VG": null,
        }],
    ]);
    assert_eq!(changes("F_EDGES"), expected);
}

#[test]
fn value_compression_with_more_types() {
    let expected = json!([
        ["INSERT", null, {
            "ID": 1, "DT": "2026-12-15", "TS": "2026-12-15T01:02:03.000004",
            "DF": "-1.5", "VB": "0a0b", "BO": false, "VG": "gä",
        }],
        ["INSERT", null, {
            "ID": 2, "DT": null, "TS": null, "DF": null, "VB": null, "BO": null, "VG": null,
        }],
        ["INSERT", null, {
            "ID": 3, "DT": "2026-01-01", "TS": "2026-01-01T00:00:00.000000",
            "DF": "0", "VB": "", "BO": true, "VG": "",
        }],
    ]);
    assert_eq!(changes("F_VCTYPES"), expected);
}

#[test]
fn one_transaction_across_two_tables() {
    let events = events_in(&["F_MULTI_A", "F_MULTI_B"]);
    let seen: Vec<_> = events
        .iter()
        .map(|e| {
            json!([
                e.metadata.table,
                e.metadata.operation,
                e.metadata.tx_seq,
                e.before,
                e.after
            ])
        })
        .collect();
    // Row 1 of F_MULTI_A predates column X. The transaction that rolled back
    // (rows 2) leaves nothing in either table.
    let a1 = json!({"ID": 1, "V": "a1", "X": null});
    let b1 = json!({"ID": 1, "D": "2026-12-15"});
    assert_eq!(
        Value::from(seen),
        json!([
            ["F_MULTI_A", "INSERT", 0, null, a1],
            ["F_MULTI_B", "INSERT", 1, null, b1],
            ["F_MULTI_A", "UPDATE", 2, a1, {"ID": 1, "V": "a1u", "X": null}],
            ["F_MULTI_B", "DELETE", 3, b1, null],
            ["F_MULTI_B", "INSERT", 0, null, {"ID": 3, "D": "2026-12-17"}],
            ["F_MULTI_A", "INSERT", 1, null, {"ID": 3, "V": "a3", "X": 7}],
        ])
    );
    let tx: Vec<_> = events.iter().map(|e| e.metadata.tx_id.as_str()).collect();
    assert!(tx[..4].iter().all(|t| *t == tx[0]));
    assert!(tx[4..].iter().all(|t| *t == tx[4]) && tx[4] != tx[0]);
    assert!(events.is_sorted_by(|a, b| a.metadata.lri < b.metadata.lri));
}

#[test]
fn a_table_left_out_of_the_filter_emits_nothing() {
    let only_a = events("F_MULTI_A");
    assert_eq!(only_a.len(), 3);
    assert!(only_a.iter().all(|e| e.metadata.table == "F_MULTI_A"));
}

#[test]
fn row_compression_with_more_types() {
    let row = json!({
        "ID": 200001, "DT": "2026-12-15", "TS": "2026-12-15T01:02:03.000004",
        "DF": "-1.5", "DC": "123.45", "VB": "0a0b", "BO": true, "VG": "gräph",
        "C": "fixed     ",
    });
    let mut updated = row.clone();
    updated["DC"] = json!("0.01");
    updated["VG"] = json!("upd");
    let nulls = json!({
        "ID": 200002, "DT": null, "TS": null, "DF": null, "DC": null, "VB": null,
        "BO": null, "VG": null, "C": null,
    });
    assert_eq!(
        changes("T_CMP2"),
        json!([
            ["INSERT", null, row],
            ["INSERT", null, nulls],
            ["UPDATE", row, updated],
        ])
    );
}

#[test]
fn columns_at_their_maximum_length() {
    let v = &events("F_WIDE")[0].after.clone().unwrap()["V"];
    assert_eq!(v.as_str(), Some("w".repeat(32672).as_str()));
    let g = &events("F_WIDEG")[0].after.clone().unwrap()["G"];
    assert_eq!(g.as_str(), Some("g".repeat(16336).as_str()));
}

#[test]
fn a_transaction_from_a_second_connection_that_commits_first_comes_first() {
    // Connection A inserts 1, connection B inserts and commits 2, then A inserts
    // 3 and commits.
    let events = events("F_IL");
    let ids: Vec<_> = events
        .iter()
        .map(|e| e.after.as_ref().unwrap()["ID"].clone())
        .collect();
    assert_eq!(ids, [2, 1, 3]);
    let tx: Vec<_> = events.iter().map(|e| e.metadata.tx_id.as_str()).collect();
    assert!(tx[0] != tx[1] && tx[1] == tx[2]);
    // B's change sits later in the log than A's first one.
    assert!(events[0].metadata.lri > events[1].metadata.lri);
}

#[test]
fn text_from_a_latin1_database_is_converted_to_utf8() {
    // CHAR(5) holding two ISO-8859-1 bytes pads with three spaces, not one.
    let row = json!({"ID": 1, "CH": "äé   ", "VC": "ÿ£©½", "CL": "clob ñ", "FB": "e4ff"});
    let mut updated = row.clone();
    updated["VC"] = json!("Ü");
    let nulls = json!({"ID": 2, "CH": null, "VC": null, "CL": null, "FB": null});
    let seen: Vec<_> = events_from("db2-12.1-latin1", &["L_TEXT"])
        .iter()
        .map(|e| json!([e.metadata.operation, e.before, e.after]))
        .collect();
    assert_eq!(
        Value::from(seen),
        json!([
            ["INSERT", null, row],
            ["INSERT", null, nulls],
            ["UPDATE", row, updated],
        ])
    );
}

/// Everything a capture emits, without what differs between runs: transaction
/// IDs, log positions and commit times.
fn content(fixture: &str) -> Vec<Value> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(fixture);
    let filter = TableFilter::parse(&["DB2INST1.*".to_string()]).unwrap();
    let gaps = IgnoredGaps::parse(&["capture_disabled:DB2INST1.F_CAPTURE"]).unwrap();
    let mut out = Vec::new();
    replay(
        &dir,
        filter,
        OnDecodeError::Halt,
        gaps,
        SpillConfig::default(),
        &mut |e| {
            let m = &e.metadata;
            out.push(json!([
                m.table,
                m.operation,
                m.tx_seq,
                m.unavailable_columns,
                e.before,
                e.after
            ]));
            Ok(())
        },
    )
    .unwrap();
    out
}

#[test]
fn db2_11_5_writes_what_12_1_writes() {
    let (old, new) = (content("db2-11.5"), content("db2-12.1"));
    assert!(!old.is_empty());
    for (i, (o, n)) in old.iter().zip(&new).enumerate() {
        assert_eq!(o, n, "event {i} differs");
    }
    assert_eq!(old.len(), new.len());
}

#[test]
fn db2_11_5_shows_the_row_layout_version_that_12_1_hides() {
    // K_RETYPE's type change ends with a record of function 171 in 11.5's filtered
    // log. Not knowing it, we stopped there as at a record that might change rows.
    let (mut old, new) = (content("db2-11.5-keys"), content("db2-12.1-keys"));
    // Written by scripts/matrix.py, which made this capture.
    old.retain(|event| event[0] != "MATRIX_MARK");
    assert!(!old.is_empty());
    assert_eq!(old, new);
}

#[test]
fn a_row_layout_version_never_stands_alone() {
    // Function 171 is ignored because the 113 or 169 before it, for the same table in
    // the same transaction, marks the table altered. One on its own would be a change
    // we miss.
    const TID: std::ops::Range<usize> = 32..38;
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let mut seen = 0;
    for dir in std::fs::read_dir(&root).unwrap() {
        for (file, prefix) in [("log.bin", 56), ("unfiltered.bin", 48)] {
            let path = dir.as_ref().unwrap().path().join(file);
            let Ok(log) = std::fs::read(&path) else {
                continue;
            };
            let (mut at, mut altered) = (0, std::collections::HashSet::new());
            while at < log.len() {
                let start = at + prefix;
                let len = u32::from_le_bytes(log[start..start + 4].try_into().unwrap());
                let record = &log[start..start + len as usize];
                at = start + record.len();
                // Normal records of the data manager: the table follows the function.
                let (0x4E, Some([1, function, table @ ..])) = (record[4], record.get(40..46))
                else {
                    continue;
                };
                let key = (record[TID].to_vec(), table.to_vec());
                match function {
                    113 | 169 => drop(altered.insert(key)),
                    171 => {
                        seen += 1;
                        assert!(altered.contains(&key), "{}", path.display());
                    }
                    _ => {}
                }
            }
        }
    }
    assert!(seen > 1, "{seen}");
}

// The captures in `fixtures/db2-12.1-gaps` come from changes Db2 does not log.

const GAPS: &str = "db2-12.1-gaps";

#[test]
fn load_stops_at_the_start_of_the_load() {
    // Rows 101 and 102 were written by LOAD.
    let (ids, gap) = ids_and_gap(GAPS, &["G_LOAD"], &[]);
    let at = Lri::new(8608, 5084389);
    assert_eq!(
        (ids, gap),
        (vec![1], Some((GapKind::Load, "G_LOAD".into(), at)))
    );
    let allow = ["load:DB2INST1.G_LOAD@8608:5084389"];
    assert_eq!(ids_and_gap(GAPS, &["G_LOAD"], &allow), (vec![1, 3], None));
}

#[test]
fn not_logged_initially_stops_at_creation_and_at_activation() {
    // G_NLI was created NOT LOGGED INITIALLY, then row 2 was inserted after
    // ACTIVATE NOT LOGGED INITIALLY. Each is a gap, allowed one at a time.
    let created = Lri::new(8589, 5084209);
    let activated = Lri::new(8595, 5084280);
    let table = || "G_NLI".to_string();
    let (ids, gap) = ids_and_gap(GAPS, &["G_NLI"], &[]);
    assert_eq!(
        (ids, gap),
        (vec![], Some((GapKind::NotLogged, table(), created)))
    );
    let first = ["not_logged:DB2INST1.G_NLI@8589:5084209"];
    let (ids, gap) = ids_and_gap(GAPS, &["G_NLI"], &first);
    assert_eq!(
        (ids, gap),
        (vec![1], Some((GapKind::NotLogged, table(), activated)))
    );
    let both = [first[0], "not_logged:DB2INST1.G_NLI@8595:5084280"];
    assert_eq!(ids_and_gap(GAPS, &["G_NLI"], &both), (vec![1, 3], None));
}

#[test]
fn rows_inserted_where_a_not_logged_table_was_created_are_a_gap() {
    // Row 1 went in with the CREATE, in one transaction, and is not in the log.
    let (ids, gap) = ids_and_gap(GAPS, &["G_NEW"], &[]);
    assert_eq!(ids, Vec::<i64>::new());
    assert_eq!(
        gap.map(|(kind, table, _)| (kind, table)),
        Some((GapKind::NotLogged, "G_NEW".into()))
    );
    assert_eq!(
        ids_and_gap(GAPS, &["G_NEW"], &["not_logged"]),
        (vec![2], None)
    );
}

#[test]
fn gaps_in_tables_we_do_not_emit_do_not_stop_us() {
    assert_eq!(ids_and_gap(GAPS, &["G_OTHER"], &[]), (vec![1], None));
}

#[test]
fn allowing_every_kind_lets_everything_logged_through() {
    let all = ["G_NLI", "G_LOAD", "G_OTHER", "G_NEW"];
    let (events, result) = replay_allowing(GAPS, &all, &["load", "not_logged"]);
    result.unwrap();
    let seen: Vec<_> = events
        .iter()
        .map(|e| json!([e.metadata.table, e.after.as_ref().unwrap()["ID"]]))
        .collect();
    assert_eq!(
        Value::from(seen),
        json!([
            ["G_NLI", 1],
            ["G_NLI", 3],
            ["G_LOAD", 1],
            ["G_LOAD", 3],
            ["G_OTHER", 1],
            ["G_NEW", 2]
        ])
    );
}

#[test]
fn skipping_decode_errors_does_not_skip_gaps() {
    let (events, result) = replay_with(GAPS, &["G_LOAD"], &[], OnDecodeError::Skip);
    assert_eq!(events.len(), 1);
    let error = result.unwrap_err();
    assert_eq!(
        error.downcast_ref::<DataGap>().map(|g| g.kind),
        Some(GapKind::Load)
    );
}

#[test]
fn db2_11_5_reports_the_same_gaps() {
    // Positions differ between the two captures, so compare everything else.
    let without_lri = |fixture, tables: &[&str], ignore: &[&str]| {
        let (ids, gap) = ids_and_gap(fixture, tables, ignore);
        (ids, gap.map(|(kind, table, _)| (kind, table)))
    };
    let cases: [(&[&str], &[&str]); 7] = [
        (&["G_LOAD"], &[]),
        (&["G_LOAD"], &["load"]),
        (&["G_NLI"], &[]),
        (&["G_NLI"], &["not_logged"]),
        (&["G_NEW"], &[]),
        (&["G_OTHER"], &[]),
        (
            &["G_NLI", "G_LOAD", "G_OTHER", "G_NEW"],
            &["load", "not_logged"],
        ),
    ];
    for (tables, ignore) in cases {
        let old = without_lri("db2-11.5-gaps", tables, ignore);
        assert_eq!(
            old,
            without_lri(GAPS, tables, ignore),
            "{tables:?} {ignore:?}"
        );
    }
    // And it stopped where it should, not merely in the same wrong way.
    assert_eq!(
        without_lri("db2-11.5-gaps", &["G_LOAD"], &[]),
        (vec![1], Some((GapKind::Load, "G_LOAD".to_string())))
    );
}

// `fixtures/db2-12.1-dictionary`: a compressed table whose dictionary was rebuilt
// twice before the log was read.
const DICTIONARY: &str = "db2-12.1-dictionary";

#[test]
fn rows_compressed_with_the_previous_dictionary_still_decode() {
    let allow = ["dictionary:DB2INST1.R_CMP"];
    let (events, result) = replay_allowing(DICTIONARY, &["R_CMP"], &allow);
    result.unwrap();
    let rows: Vec<_> = events
        .iter()
        .map(|e| {
            let image = |i: &Option<_>| i.clone().map(Value::from).unwrap_or(Value::Null);
            json!([e.metadata.operation, image(&e.before), image(&e.after)])
        })
        .collect();
    let row =
        |id, a: &str| json!({"ID": id, "A": a, "B": "constant padding for the dictionary     "});
    assert_eq!(
        rows,
        [
            json!([
                Operation::Insert,
                null,
                row(100002, "dictionary rebuild text two")
            ]),
            json!([
                Operation::Update,
                row(100001, "dictionary rebuild text one"),
                row(100001, "dictionary rebuild text one updated")
            ]),
            json!([
                Operation::Insert,
                null,
                row(100003, "dictionary rebuild text three")
            ]),
        ]
    );
}

#[test]
fn a_row_whose_dictionary_is_gone_stops_until_allowed() {
    let (ids, gap) = ids_and_gap(DICTIONARY, &["R_CMP"], &[]);
    assert_eq!(
        (ids, gap),
        (
            vec![],
            Some((
                GapKind::Dictionary,
                "R_CMP".to_string(),
                Lri::new(8772, 5088798)
            ))
        )
    );
    // Not a decoding error: skipping those must not skip this.
    let (events, result) = replay_with(DICTIONARY, &["R_CMP"], &[], OnDecodeError::Skip);
    assert!(events.is_empty());
    assert!(result.unwrap_err().downcast_ref::<DataGap>().is_some());
}

#[test]
fn a_lost_dictionary_in_a_table_we_do_not_emit_does_not_stop_us() {
    let (_, result) = replay_allowing(DICTIONARY, &["ORDERS"], &[]);
    result.unwrap();
}

// `fixtures/db2-12.1-dropped`: a row-compressed table (D_COMP) and a plain one
// (D_PLAIN) dropped before their changes were read. Db2 returns D_COMP's row
// changes with sqlcode -204 and D_PLAIN's normally.

const DROPPED: &str = "db2-12.1-dropped";

#[test]
fn a_dropped_compressed_table_is_skipped_like_any_dropped_table() {
    let all = ["D_PLAIN", "D_COMP", "D_KEPT"];
    assert_eq!(ids_and_gap(DROPPED, &all, &[]), (vec![1, 2], None));
    let (events, _) = replay_allowing(DROPPED, &all, &[]);
    assert!(events.iter().all(|e| e.metadata.table == "D_KEPT"));
}

#[test]
fn an_unreadable_row_in_a_table_that_still_exists_is_a_gap() {
    // As if D_COMP had not been dropped: put it back in a copy of the catalog.
    let dir = tempfile::tempdir().unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(DROPPED);
    std::fs::copy(fixture.join("log.bin"), dir.path().join("log.bin")).unwrap();
    let mut catalog: Value =
        serde_json::from_slice(&std::fs::read(fixture.join("catalog.json")).unwrap()).unwrap();
    catalog["tables"].as_array_mut().unwrap().push(json!({
        "id": {"tablespace": 4, "object": 27},
        "schema": "DB2INST1",
        "name": "D_COMP",
        "columns": [
            {"name": "ID", "type": "integer", "nullable": false},
            {"name": "A", "type": {"var_char": {"encoding": "utf8"}}, "nullable": true}
        ]
    }));
    std::fs::write(dir.path().join("catalog.json"), catalog.to_string()).unwrap();

    let filter = TableFilter::parse(&["DB2INST1.D_COMP"]).unwrap();
    let error = replay(
        dir.path(),
        filter,
        OnDecodeError::Halt,
        IgnoredGaps::default(),
        SpillConfig::default(),
        &mut |_| Ok(()),
    )
    .unwrap_err();
    let gap = error
        .downcast_ref::<DataGap>()
        .unwrap_or_else(|| panic!("{error:#}"));
    assert_eq!(
        (gap.kind, gap.table.as_str(), gap.lri),
        (GapKind::Dictionary, "D_COMP", Lri::new(9344, 5098334))
    );
}

/// Every real capture comes from one log stream, with positions that only
/// increase. Reading a pureScale log relies on the same, so these are checked on
/// every record (`topology::LogOrder`); this shows they hold on what Db2 wrote.
#[test]
fn captures_have_one_log_stream_and_increasing_positions() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let mut fixtures = 0;
    for dir in std::fs::read_dir(&root).unwrap() {
        let dir = dir.unwrap().path();
        let log = std::fs::read(dir.join("log.bin")).unwrap();
        let mut last = None;
        for record in db2json::parser::records(&log) {
            let record = record.unwrap();
            assert_eq!(record.stream.0, 0, "{}", dir.display());
            assert!(last < Some(record.lri), "{}: {}", dir.display(), record.lri);
            last = Some(record.lri);
        }
        fixtures += 1;
    }
    assert!(fixtures >= 8);
}

#[test]
fn the_prefix_length_is_the_logged_size_and_the_header_length_the_expanded_one() {
    // Prefix offset 48 is the record's length in the log, compressed if the row
    // is. The header's length at prefix + 0 covers the expanded record handed to
    // us, and is the one to step by.
    let word = |log: &[u8], at: usize| u32::from_le_bytes(log[at..at + 4].try_into().unwrap());
    let log = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1/log.bin"),
    )
    .unwrap();
    let (mut at, mut shorter) = (0, 0);
    while at < log.len() {
        let (logged, expanded) = (word(&log, at + 48), word(&log, at + 56));
        assert!(logged <= expanded, "record at byte {at}");
        shorter += usize::from(logged < expanded);
        at += 56 + expanded as usize;
    }
    assert_eq!(at, log.len());
    assert_eq!(shorter, 3, "compressed row changes in the capture");
}

#[test]
fn every_captured_data_manager_record_is_one_we_know() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    for dir in std::fs::read_dir(&root).unwrap() {
        let dir = dir.unwrap().path();
        let log = std::fs::read(dir.join("log.bin")).unwrap();
        for record in db2json::parser::records(&log) {
            let body = record.unwrap().body;
            assert!(
                !matches!(
                    body,
                    db2json::parser::Body::Gap {
                        kind: GapKind::UnknownRecord,
                        ..
                    }
                ),
                "{}",
                dir.display()
            );
        }
    }
}

#[test]
fn single_member_events_have_no_log_stream() {
    let events = events("F_TYPES");
    assert!(!events.is_empty());
    assert!(events.iter().all(|e| e.metadata.log_stream.is_none()));
    let json = serde_json::to_string(&events[0]).unwrap();
    assert!(!json.contains("log_stream"), "{json}");
}

/// `[operation, before, after]` for each event of `tables` in the
/// `db2-12.1-keys` capture, in delivery order.
fn key_changes(tables: &[&str]) -> Vec<Value> {
    events_from("db2-12.1-keys", tables)
        .iter()
        .map(|e| json!([e.metadata.table, e.metadata.operation, e.before, e.after]))
        .collect()
}

#[test]
fn a_primary_key_update_shows_the_old_key_and_the_new() {
    assert_eq!(
        key_changes(&["K_PK"])[2],
        json!(["K_PK", "UPDATE", {"ID": 1, "A": "one"}, {"ID": 100, "A": "one"}])
    );
}

#[test]
fn generated_identity_values_are_captured() {
    let expected = json!([
        ["K_IDENT", "INSERT", null, {"ID": 10, "A": "a"}],
        ["K_IDENT", "INSERT", null, {"ID": 11, "A": "b"}],
    ]);
    assert_eq!(Value::from(key_changes(&["K_IDENT"])), expected);
}

#[test]
fn changes_made_by_a_cascading_delete_arrive_with_the_delete() {
    let events = events_from("db2-12.1-keys", &["K_PARENT", "K_CHILD", "K_ORPHAN"]);
    let delete = &events[6..];
    let changes: Vec<_> = delete
        .iter()
        .map(|e| json!([e.metadata.table, e.metadata.operation, e.before, e.after]))
        .collect();
    let expected = json!([
        ["K_PARENT", "DELETE", {"ID": 1}, null],
        ["K_CHILD", "DELETE", {"ID": 10, "PARENT": 1}, null],
        ["K_CHILD", "DELETE", {"ID": 11, "PARENT": 1}, null],
        ["K_ORPHAN", "UPDATE", {"ID": 30, "PARENT": 1}, {"ID": 30, "PARENT": null}],
    ]);
    assert_eq!(Value::from(changes), expected);
    assert!(
        delete
            .iter()
            .all(|e| e.metadata.tx_id == delete[0].metadata.tx_id)
    );
    let seqs: Vec<_> = delete.iter().map(|e| e.metadata.tx_seq).collect();
    assert_eq!(seqs, [0, 1, 2, 3]);
}

#[test]
fn quoted_names_keep_their_case() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-keys");
    let run = |pattern: &str| {
        let mut out = Vec::new();
        replay(
            &dir,
            TableFilter::parse(&[pattern]).unwrap(),
            OnDecodeError::Halt,
            IgnoredGaps::default(),
            SpillConfig::default(),
            &mut |event| {
                out.push(event);
                Ok(())
            },
        )
        .unwrap();
        out
    };
    let events = run("testSchema.tablea");
    assert_eq!(events.len(), 1);
    let m = &events[0].metadata;
    assert_eq!(
        (m.schema.as_str(), m.table.as_str()),
        ("testSchema", "tablea")
    );
    assert_eq!(
        Value::from(events[0].after.clone().unwrap()),
        json!({"id": 1, "Name": "x"})
    );
    // Names are compared exactly, as Db2 stores them.
    assert!(run("TESTSCHEMA.TABLEA").is_empty());
}

#[test]
fn every_timestamp_precision_keeps_its_digits_at_both_ends_of_the_calendar() {
    let row = |date: &str, digit: char| {
        let ts = |p: usize| match p {
            0 => date.to_string(),
            p => format!("{date}.{}", digit.to_string().repeat(p)),
        };
        json!({
            "T0": ts(0), "T1": ts(1), "T3": ts(3), "T6": ts(6),
            "T7": ts(7), "T9": ts(9), "T11": ts(11), "T12": ts(12),
        })
    };
    let events = events_from("db2-12.1-keys", &["K_TS"]);
    let mut after: Vec<_> = events
        .iter()
        .map(|e| {
            let mut row = e.after.clone().unwrap();
            row.remove("ID");
            Value::from(row)
        })
        .collect();
    assert_eq!(after.remove(0), row("0001-01-01T00:00:00", '0'));
    assert_eq!(after.remove(0), row("9999-12-31T23:59:59", '9'));
    let digits = "123456789012";
    let expected: serde_json::Map<_, _> = [0, 1, 3, 6, 7, 9, 11, 12]
        .into_iter()
        .map(|p| {
            let ts = match p {
                0 => "2026-12-15T13:14:15".to_string(),
                p => format!("2026-12-15T13:14:15.{}", &digits[..p]),
            };
            (format!("T{p}"), Value::from(ts))
        })
        .collect();
    assert_eq!(after.remove(0), Value::from(expected));
}

#[test]
fn columns_filled_by_their_default_show_the_default() {
    let expected = json!([[
        "K_DEFAULT", "INSERT", null,
        {"ID": 1, "A": 0, "B": "dflt", "C": "   ", "D": "2026-01-01", "E": "1.50"}
    ]]);
    assert_eq!(Value::from(key_changes(&["K_DEFAULT"])), expected);
}

#[test]
fn characters_outside_the_basic_plane_survive_every_text_type() {
    let expected = json!([[
        "K_UNICODE", "INSERT", null,
        {
            "ID": 1, "VC": "a\u{1F600}b", "VG": "c\u{1F600}d",
            // A surrogate pair is two of GRAPHIC(4)'s four code units.
            "GR": "e\u{1F600} ", "NV": "\u{20BB7}f", "DBC": "g\u{1F600}h",
        }
    ]]);
    assert_eq!(Value::from(key_changes(&["K_UNICODE"])), expected);
}

#[test]
fn moving_a_row_to_another_range_partition_is_a_delete_and_an_insert() {
    let events = events_from("db2-12.1-keys", &["K_RANGE"]);
    let changes: Vec<_> = events
        .iter()
        .map(|e| json!([e.metadata.operation, e.before, e.after]))
        .collect();
    let expected = json!([
        ["INSERT", null, {"ID": 1, "R": 1}],
        ["DELETE", {"ID": 1, "R": 1}, null],
        ["INSERT", null, {"ID": 1, "R": 7}],
    ]);
    assert_eq!(Value::from(changes), expected);
    assert_eq!(events[1].metadata.tx_id, events[2].metadata.tx_id);
}

#[test]
fn rows_written_after_a_column_type_change_decode_with_the_new_type() {
    let expected = json!([[
        "K_RETYPE", "INSERT", null,
        {"ID": 1, "A": 5_000_000_000_i64, "B": "longer than five"}
    ]]);
    assert_eq!(Value::from(key_changes(&["K_RETYPE"])), expected);
}

#[test]
fn every_event_carries_its_transactions_commit_position() {
    let tables = [
        "F_TYPES",
        "F_VALUECOMP",
        "F_MOVED",
        "F_SAVEPOINT",
        "F_ALTER",
    ];
    let events = events_in(&tables);
    assert!(events.len() > 10);
    let mut transactions = 0;
    for tx in events.chunk_by(|a, b| a.metadata.tx_id == b.metadata.tx_id) {
        transactions += 1;
        let commit = tx[0].metadata.commit_lri.unwrap();
        for e in tx {
            assert_eq!(e.metadata.commit_lri, Some(commit));
            // The change comes before the commit that made it permanent.
            assert!(e.metadata.lri < commit, "{} >= {commit}", e.metadata.lri);
        }
    }
    assert!(transactions > 5);
    // Delivered in commit order, and no two transactions share a commit.
    let commits: Vec<_> = events
        .iter()
        .map(|e| e.metadata.commit_lri.unwrap())
        .collect();
    assert!(commits.is_sorted());
    let mut distinct = commits.clone();
    distinct.dedup();
    assert_eq!(distinct.len(), transactions);
}

#[test]
fn the_commit_position_orders_transactions_that_started_in_the_other_order() {
    // In F_IL, connection B starts after A but commits first.
    let events = events("F_IL");
    assert!(events[0].metadata.lri > events[1].metadata.lri);
    assert!(events[0].metadata.commit_lri.unwrap() < events[1].metadata.commit_lri.unwrap());
}

/// `[table, operation, before, after]` for each event of `tables` in the
/// `db2-12.1-derived` capture, without the generated period columns, whose
/// values change with every capture.
fn derived_changes(tables: &[&str]) -> Vec<Value> {
    let strip = |row: &Option<serde_json::Map<String, Value>>| {
        row.as_ref().map(|row| {
            let mut row = row.clone();
            row.retain(|name, _| !["SYS_START", "SYS_END", "TX_START"].contains(&name.as_str()));
            row
        })
    };
    events_from("db2-12.1-derived", tables)
        .iter()
        .map(|e| {
            json!([
                e.metadata.table,
                e.metadata.operation,
                strip(&e.before),
                strip(&e.after)
            ])
        })
        .collect()
}

/// Commit positions of `tables`' events in the `db2-12.1-derived` capture.
fn derived_commits(tables: &[&str]) -> Vec<Lri> {
    events_from("db2-12.1-derived", tables)
        .iter()
        .map(|e| e.metadata.commit_lri.unwrap())
        .collect()
}

#[test]
fn rows_a_trigger_writes_are_ordinary_changes_in_the_statements_transaction() {
    assert_eq!(
        derived_changes(&["D_SRC", "D_AUDIT"]),
        [
            json!(["D_SRC", "INSERT", null, {"ID": 1, "V": "a"}]),
            json!(["D_AUDIT", "INSERT", null, {"SRC_ID": 1, "ACTION": "I"}]),
            json!(["D_SRC", "INSERT", null, {"ID": 2, "V": "b"}]),
            json!(["D_AUDIT", "INSERT", null, {"SRC_ID": 2, "ACTION": "I"}]),
        ]
    );
    let commits = derived_commits(&["D_SRC", "D_AUDIT"]);
    assert!(commits.iter().all(|c| *c == commits[0]), "{commits:?}");
}

#[test]
fn system_period_history_rows_are_ordinary_inserts() {
    assert_eq!(
        derived_changes(&["D_POLICY", "D_POLICY_HIST"]),
        [
            json!(["D_POLICY", "INSERT", null, {"ID": 1, "V": 10}]),
            json!(["D_POLICY", "UPDATE", {"ID": 1, "V": 10}, {"ID": 1, "V": 20}]),
            json!(["D_POLICY_HIST", "INSERT", null, {"ID": 1, "V": 10}]),
            json!(["D_POLICY", "DELETE", {"ID": 1, "V": 20}, null]),
            json!(["D_POLICY_HIST", "INSERT", null, {"ID": 1, "V": 20}]),
        ]
    );
    // Each history row commits with the change that wrote it.
    let commits = derived_commits(&["D_POLICY", "D_POLICY_HIST"]);
    assert_eq!(commits[1], commits[2]);
    assert_eq!(commits[3], commits[4]);
}

#[test]
fn an_mqt_refresh_is_ordinary_deletes_and_inserts() {
    assert_eq!(
        derived_changes(&["D_MQT"]),
        [
            json!(["D_MQT", "INSERT", null, {"G": 1, "N": 2}]),
            json!(["D_MQT", "INSERT", null, {"G": 2, "N": 1}]),
            // The second refresh replaces every row, changed or not.
            json!(["D_MQT", "DELETE", {"G": 1, "N": 2}, null]),
            json!(["D_MQT", "DELETE", {"G": 2, "N": 1}, null]),
            json!(["D_MQT", "INSERT", null, {"G": 1, "N": 2}]),
            json!(["D_MQT", "INSERT", null, {"G": 2, "N": 2}]),
        ]
    );
}

#[test]
fn a_rename_is_logged_and_marks_the_table_altered() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-derived");
    let log = std::fs::read(dir.join("log.bin")).unwrap();
    // D_NEW, as the catalog was saved after the rename.
    let table = db2json::parser::TableId {
        tablespace: 2,
        object: 12,
    };
    let bodies: Vec<_> = db2json::parser::records(&log)
        .map(|r| r.unwrap().body)
        .filter_map(|body| match body {
            db2json::parser::Body::Rows { table: t, .. } if t == table => Some("rows"),
            db2json::parser::Body::TableAltered(t, _) if t == table => Some("altered"),
            _ => None,
        })
        .collect();
    // The create, a row, the rename, a row.
    assert_eq!(bodies, ["altered", "rows", "altered", "rows"]);
}

#[test]
fn no_capture_has_a_change_to_a_catalog_table() {
    // Table space 0 is SYSCATSPACE. Catalog tables never have DATA CAPTURE
    // CHANGES, so with the filter on Db2 returns none of their changes, even
    // for the DDL in these workloads.
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    for dir in std::fs::read_dir(&root).unwrap() {
        let dir = dir.unwrap().path();
        let log = std::fs::read(dir.join("log.bin")).unwrap();
        for record in db2json::parser::records(&log) {
            let table = match record.unwrap().body {
                db2json::parser::Body::Rows { table, .. }
                | db2json::parser::Body::Undo { table, .. }
                | db2json::parser::Body::Truncate { table, .. }
                | db2json::parser::Body::TableAltered(table, _)
                | db2json::parser::Body::Gap { table, .. } => table,
                db2json::parser::Body::Commit { .. }
                | db2json::parser::Body::Abort
                | db2json::parser::Body::Ignored => continue,
            };
            assert_ne!(table.tablespace, 0, "{}", dir.display());
        }
    }
}

/// `[table, operation, before, after, unavailable columns]` for each event of
/// `tables` in the `db2-12.1-alter` capture, in delivery order.
fn alter_changes(tables: &[&str]) -> Vec<Value> {
    events_from("db2-12.1-alter", tables)
        .iter()
        .map(|e| {
            json!([
                e.metadata.table,
                e.metadata.operation,
                e.before,
                e.after,
                e.metadata.unavailable_columns
            ])
        })
        .collect()
}

/// Checks that a replay of `db2-12.1-alter` that lets `table` through stops at its
/// first row, because only a later definition is in the saved catalog.
fn assert_definition_lost(table: &str) {
    let (events, result) = replay_allowing("db2-12.1-alter", &[table], &[]);
    let error = format!("{:#}", result.unwrap_err());
    assert!(events.is_empty(), "{events:?}");
    let expected = format!("table DB2INST1.{table}: its definition was changed again at LRI");
    assert!(error.contains(&expected), "{error}");
}

#[test]
fn not_logged_lobs_stored_in_the_row_decode_and_others_are_flagged() {
    // NOT LOGGED leaves out the LOB storage object, not the row. A value short
    // enough to live in the row is logged with it; a longer one is not.
    let expected = json!([
        ["A_NLLOB", "INSERT", null, {"ID": 1, "C": "not logged", "B": "0102"}, []],
        ["A_NLLOB", "INSERT", null, {"ID": 2, "C": null, "B": null}, []],
        [
            "A_NLLOB", "UPDATE",
            {"ID": 1, "C": "not logged", "B": "0102"},
            {"ID": 1, "C": "changed", "B": "0102"},
            []
        ],
        ["A_NLINL", "INSERT", null, {"ID": 1, "C": "short"}, []],
        ["A_NLINL", "INSERT", null, {"ID": 2, "C": null}, ["C"]],
    ]);
    assert_eq!(
        Value::from(alter_changes(&["A_NLLOB", "A_NLINL"])),
        expected
    );
}

#[test]
fn rows_decode_across_value_compression_switched_on_and_off() {
    // The saved catalog is from after DEACTIVATE, so the rows written while
    // value compression was on are read with a definition that no longer has
    // it. Each row's format byte decides, not the catalog.
    let expected = json!([
        ["A_VC", "INSERT", null, {"ID": 1, "V": "before", "D": 0}, []],
        ["A_VC", "INSERT", null, {"ID": 2, "V": "before", "D": 5}, []],
        ["A_VC", "INSERT", null, {"ID": 3, "V": "after", "D": 0}, []],
        ["A_VC", "INSERT", null, {"ID": 4, "V": null, "D": 7}, []],
        ["A_VC", "UPDATE", {"ID": 1, "V": "before", "D": 0}, {"ID": 1, "V": "upd", "D": 0}, []],
        ["A_VC", "DELETE", {"ID": 2, "V": "before", "D": 5}, null, []],
        ["A_VC", "INSERT", null, {"ID": 5, "V": "off", "D": 0}, []],
        ["A_VC", "UPDATE", {"ID": 3, "V": "after", "D": 0}, {"ID": 3, "V": "upd2", "D": 0}, []],
        ["A_VC", "DELETE", {"ID": 4, "V": null, "D": 7}, null, []],
    ]);
    assert_eq!(Value::from(alter_changes(&["A_VC"])), expected);
}

#[test]
fn a_row_from_before_a_dropped_column_stops_when_read_behind_the_log() {
    assert_definition_lost("A_DROPCOL");
}

#[test]
fn a_row_from_a_dropped_table_stops_instead_of_meeting_its_successor() {
    // Each table was dropped and created again under the same table ID. The old
    // row would otherwise meet the new definition: A_RECREATE's old INT would read
    // as an empty VARCHAR.
    assert_definition_lost("A_SAMESHAPE");
    assert_definition_lost("A_RECREATE");
}

#[test]
fn a_recreated_table_reuses_the_table_id_and_both_ddl_records_mark_it_altered() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-alter");
    let log = std::fs::read(dir.join("log.bin")).unwrap();
    let table = db2json::parser::TableId {
        tablespace: 2,
        object: 18,
    };
    let bodies: Vec<_> = db2json::parser::records(&log)
        .map(|r| r.unwrap().body)
        .filter_map(|body| match body {
            db2json::parser::Body::Rows { table: t, .. } if t == table => Some("rows"),
            db2json::parser::Body::TableAltered(t, _) if t == table => Some("altered"),
            _ => None,
        })
        .collect();
    // Create, a row, drop, create, a row: a reader that keeps up reloads the
    // definition between the two rows.
    assert_eq!(bodies, ["altered", "rows", "altered", "altered", "rows"]);
}

#[test]
fn attaching_and_detaching_a_partition_marks_its_object_altered() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/db2-12.1-alter");
    let log = std::fs::read(dir.join("log.bin")).unwrap();
    let bodies = |object| {
        let table = db2json::parser::TableId {
            tablespace: 2,
            object,
        };
        db2json::parser::records(&log)
            .map(|r| r.unwrap().body)
            .filter_map(|body| match body {
                db2json::parser::Body::Rows { table: t, changes } if t == table => {
                    Some(format!("rows {}", changes.len()))
                }
                db2json::parser::Body::TableAltered(t, _) if t == table => Some("altered".into()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    // A_PART_NEW, attached as partition P3: its create and its row. The attach
    // logs a 122 (as for a rename) and an update (163) of a Db2 bookkeeping row,
    // then a second transaction with another such update. Then the insert and
    // the update made through A_PART. The bookkeeping rows give no events.
    assert_eq!(
        bodies(21),
        [
            "altered", "rows 1", "altered", "rows 1", "rows 1", "rows 1", "rows 1"
        ]
    );
    // Partition P1, detached into A_PART_OLD: its create and its row. The
    // DETACH statement's own transaction logs nothing we read; the asynchronous
    // transaction that completes it logs the 122 and a bookkeeping update.
    assert_eq!(bodies(19), ["altered", "rows 1", "altered", "rows 1"]);
}

#[test]
fn insert_from_a_select_logs_one_insert_per_row() {
    // Neither table makes Db2 12.1 write an "insert multiple records" (167).
    let ids = |table| {
        alter_changes(&[table])
            .iter()
            .map(|c| c[3]["ID"].as_i64().unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids("A_BULK"), [101, 102, 201, 202]);
    assert_eq!(ids("A_APPEND"), [101, 102, 201, 202, 1000, 1001, 1002]);
}

mod restart {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use db2json::checkpoint::{CheckpointStore, Position};
    use db2json::decode::{Decoder, OnDecodeError, TableFilter};
    use db2json::event::{Change, ChangeEvent};
    use db2json::gaps::IgnoredGaps;
    use db2json::history::History;
    use db2json::lri::Lri;
    use db2json::parser::TableId;
    use db2json::pipeline::{self, LogSource, Options, Read};
    use db2json::replay::SavedCatalog;
    use db2json::schema::{AlteredTable, Catalog, Definition};
    use db2json::sink::{EventSink, SinkError};
    use db2json::topology::Topology;
    use db2json::tx_buffer::SpillConfig;

    use super::*;

    const WAL2JSON: &str = "db2-12.1-wal2json";

    /// A saved capture served as a live log: the first read returns every record
    /// from its start position on; the next finds the end of the log and asks the
    /// run to stop.
    struct CaptureLog {
        log: Vec<u8>,
        catalog: SavedCatalog,
        stop: Arc<AtomicBool>,
        read_once: bool,
    }

    impl CaptureLog {
        fn new(fixture: &str, stop: Arc<AtomicBool>) -> Self {
            let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../tests/fixtures")
                .join(fixture);
            Self {
                log: std::fs::read(dir.join("log.bin")).unwrap(),
                catalog: serde_json::from_slice(&std::fs::read(dir.join("catalog.json")).unwrap())
                    .unwrap(),
                stop,
                read_once: false,
            }
        }
    }

    impl Catalog for CaptureLog {
        fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
            let table = self.catalog.tables.iter().find(|t| t.id == id);
            Ok(table.map_or(Definition::Gone, |t| {
                Definition::Table(t.definition.clone())
            }))
        }

        fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
            Ok(vec![])
        }
    }

    impl LogSource for CaptureLog {
        fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            if std::mem::replace(&mut self.read_once, true) {
                self.stop.store(true, Ordering::Relaxed);
                return Ok(Read {
                    next: from,
                    at_end: true,
                });
            }
            // Each record is its 56-byte prefix, whose type 1 LRI parts are at 8
            // and 16, then the record, whose length is its first 4 bytes.
            let mut at = 0;
            let mut last = from;
            while at < self.log.len() {
                let u64_at = |i: usize| u64::from_le_bytes(self.log[i..i + 8].try_into().unwrap());
                let len = u32::from_le_bytes(self.log[at + 56..at + 60].try_into().unwrap());
                let end = at + 56 + len as usize;
                let lri = Lri::new(u64_at(at + 8), u64_at(at + 16));
                if lri >= from {
                    buf.extend_from_slice(&self.log[at..end]);
                    last = Lri::new(lri.part1, lri.part2 + 1);
                }
                at = end;
            }
            Ok(Read {
                next: last,
                at_end: buf.is_empty(),
            })
        }

        fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            Ok(Read {
                next: from,
                at_end: true,
            })
        }
    }

    /// Accepts `limit` events, then fails as a receiver that went away would.
    struct FailingSink {
        accepted: Arc<Mutex<Vec<ChangeEvent>>>,
        limit: usize,
    }

    #[async_trait]
    impl EventSink for FailingSink {
        async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
            let mut accepted = self.accepted.lock().unwrap();
            if accepted.len() + changes.len() > self.limit {
                return Err(SinkError::Failed(anyhow::anyhow!("receiver went away")));
            }
            accepted.extend(changes.iter().map(|c| c.event.clone()));
            Ok(())
        }
    }

    /// Runs the pipeline over a capture from its checkpoint, or from the
    /// start, with a sink that takes `limit` events. Returns what it accepted.
    fn run_capture(
        fixture: &str,
        table: &str,
        checkpoint: &Path,
        limit: usize,
    ) -> (Vec<ChangeEvent>, anyhow::Result<()>) {
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = CaptureLog::new(fixture, stop.clone());
        let checkpoints = CheckpointStore::new(checkpoint, source.catalog.database.clone());
        let start = checkpoints.load().unwrap().unwrap_or(Position {
            restart: Lri::new(0, 1),
            committed: None,
        });
        let decoder = Decoder {
            database: source.catalog.database.clone(),
            filter: TableFilter::parse(&[format!("DB2INST1.{table}")]).unwrap(),
            on_error: OnDecodeError::Halt,
            ignore_gaps: IgnoredGaps::default(),
            history: History::new(start.restart),
            skipped: Default::default(),
            topology: Topology::SingleMember,
        };
        let accepted = Arc::new(Mutex::new(Vec::new()));
        let sink = FailingSink {
            accepted: accepted.clone(),
            limit,
        };
        let options = Options {
            poll_interval: std::time::Duration::ZERO,
            batch_size: 1,
            spill: SpillConfig::default(),
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let result = pipeline::run(
            &runtime,
            &mut source,
            decoder,
            Box::new(sink),
            checkpoints,
            start,
            &options,
            &stop,
        );
        let accepted = accepted.lock().unwrap().clone();
        (accepted, result)
    }

    fn keys(events: &[ChangeEvent]) -> Vec<Value> {
        events
            .iter()
            .map(|e| {
                json!([
                    e.metadata.operation,
                    e.before.as_ref().map(|r| &r["ID"]),
                    e.after.as_ref().map(|r| &r["ID"])
                ])
            })
            .collect()
    }

    #[test]
    fn a_restart_in_the_middle_of_a_primary_key_update_sends_all_of_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("checkpoint.json");
        // Three inserts, then one statement that changes all three keys. The
        // receiver goes away after the first of the three updates.
        let (first, result) = run_capture("db2-12.1-derived", "D_PK", &checkpoint, 4);
        assert!(result.is_err());
        assert_eq!(
            keys(&first),
            [
                json!(["INSERT", null, 1]),
                json!(["INSERT", null, 2]),
                json!(["INSERT", null, 3]),
                json!(["UPDATE", 1, 101]),
            ]
        );

        // After the restart the update transaction comes again from its first
        // row, the inserts do not, and the row sent twice is the same both times.
        let (second, result) = run_capture("db2-12.1-derived", "D_PK", &checkpoint, usize::MAX);
        result.unwrap();
        assert_eq!(
            keys(&second),
            [
                json!(["UPDATE", 1, 101]),
                json!(["UPDATE", 2, 102]),
                json!(["UPDATE", 3, 103]),
            ]
        );
        assert_eq!(
            serde_json::to_value(&first[3]).unwrap(),
            serde_json::to_value(&second[0]).unwrap()
        );
    }

    #[test]
    fn the_checkpoint_passes_transactions_that_emit_nothing() {
        // Among them DDL only, tables left out, a savepoint that undid everything,
        // and rollbacks. Held back, log would pile up and be read again every start.
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("checkpoint.json");
        let (events, result) = run_capture(WAL2JSON, "NOTHING", &checkpoint, 0);
        result.unwrap();
        assert!(events.is_empty());

        let log = std::fs::read(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../tests/fixtures")
                .join(WAL2JSON)
                .join("log.bin"),
        )
        .unwrap();
        let last_change = db2json::parser::records(&log)
            .map(|r| r.unwrap())
            .filter(|r| matches!(r.body, db2json::parser::Body::Rows { .. }))
            .map(|r| r.lri)
            .last()
            .unwrap();
        let store = CheckpointStore::new(
            &checkpoint,
            CaptureLog::new(WAL2JSON, Default::default())
                .catalog
                .database,
        );
        let saved = store.load().unwrap().unwrap();
        assert!(saved.restart > last_change, "{saved:?}");
        assert!(saved.committed.unwrap() > last_change, "{saved:?}");
    }

    #[test]
    fn a_restart_after_a_rolled_back_truncate_sends_it_again() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = dir.path().join("checkpoint.json");
        let operations = |events: &[ChangeEvent]| {
            events
                .iter()
                .map(|e| json!(e.metadata.operation))
                .collect::<Vec<_>>()
        };
        // Takes the truncate and refuses the insert after it, before the truncate's
        // transaction is in the checkpoint.
        let (events, result) = run_capture(WAL2JSON, "W_TRUNC_RB", &checkpoint, 3);
        assert!(result.is_err());
        assert_eq!(operations(&events), ["INSERT", "INSERT", "TRUNCATE"]);
        let (events, result) = run_capture(WAL2JSON, "W_TRUNC_RB", &checkpoint, usize::MAX);
        result.unwrap();
        assert_eq!(operations(&events), ["TRUNCATE", "INSERT"]);
        let (events, result) = run_capture(WAL2JSON, "W_TRUNC_RB", &checkpoint, usize::MAX);
        result.unwrap();
        assert!(events.is_empty());
    }
}
