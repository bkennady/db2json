//! Decodes log bytes captured from a real Db2 12.1 and checks them against the
//! SQL that produced them (`fixtures/db2-12.1/workload.sql`).

use std::path::Path;

use db2json::decode::{OnDecodeError, TableFilter};
use db2json::event::{ChangeEvent, Operation};
use db2json::replay::replay;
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
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(fixture);
    let names: Vec<_> = tables.iter().map(|t| format!("DB2INST1.{t}")).collect();
    let filter = TableFilter::parse(&names).unwrap();
    let mut out = Vec::new();
    replay(&dir, filter, OnDecodeError::Halt, &mut |event| {
        out.push(event);
        Ok(())
    })
    .unwrap();
    out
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
fn rows_written_while_data_capture_was_off_are_absent() {
    let expected = json!([["INSERT", null, {"ID": 1}], ["INSERT", null, {"ID": 3}]]);
    assert_eq!(changes("F_CAPTURE"), expected);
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
    let mut out = Vec::new();
    replay(&dir, filter, OnDecodeError::Halt, &mut |e| {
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
    })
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
