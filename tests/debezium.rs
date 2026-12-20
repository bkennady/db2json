//! Converts every event of every capture for Debezium, and checks each message as
//! Kafka Connect would: the payload has the fields its schema declares, and no others.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use db2json::debezium::Converter;
use db2json::decode::{Decoder, OnDecodeError, TableFilter};
use db2json::gaps::IgnoredGaps;
use db2json::history::History;
use db2json::parser;
use db2json::replay::SavedCatalog;
use db2json::topology::Topology;
use db2json::tx_buffer::{SpillConfig, TxBuffer};
use serde_json::Value;

/// Panics unless `value` is what `schema` says. Counts the leaves of each type.
fn check(schema: &Value, value: &Value, seen: &mut BTreeMap<String, usize>) {
    if value.is_null() {
        assert_eq!(schema["optional"], true, "null for {schema}");
        return;
    }
    let ty = schema["type"].as_str().unwrap();
    let fits = match ty {
        "struct" => {
            let fields = schema["fields"].as_array().unwrap();
            let payload = value.as_object().unwrap();
            assert_eq!(fields.len(), payload.len(), "{schema} {value}");
            for field in fields {
                check(field, &payload[field["field"].as_str().unwrap()], seen);
            }
            return;
        }
        "array" => {
            for item in value.as_array().unwrap() {
                check(&schema["items"], item, seen);
            }
            return;
        }
        "int16" => value.as_i64().is_some_and(|v| i16::try_from(v).is_ok()),
        "int32" => value.as_i64().is_some_and(|v| i32::try_from(v).is_ok()),
        "int64" => value.as_i64().is_some(),
        "float" | "double" => value.is_number(),
        "boolean" => value.is_boolean(),
        "string" | "bytes" => value.is_string(),
        other => panic!("type {other}"),
    };
    assert!(fits, "{value} for {schema}");
    let name = schema["name"].as_str().unwrap_or(ty);
    *seen.entry(name.to_string()).or_default() += 1;
}

#[test]
fn every_captured_event_converts_to_a_message_that_fits_its_schema() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
    let (mut seen, mut events) = (BTreeMap::new(), 0);
    for entry in std::fs::read_dir(fixtures).unwrap() {
        let dir = entry.unwrap().path();
        let (Ok(log), Ok(catalog)) = (
            std::fs::read(dir.join("log.bin")),
            std::fs::read(dir.join("catalog.json")),
        ) else {
            continue;
        };
        let catalog: SavedCatalog = serde_json::from_slice(&catalog).unwrap();
        let tables = catalog.tables.into_iter().map(|t| (t.id, t.definition));
        let mut decoder = Decoder {
            database: catalog.database,
            filter: TableFilter::default(),
            // Rows the captures are known not to have a definition for.
            on_error: OnDecodeError::Skip,
            ignore_gaps: IgnoredGaps::parse(&[
                "load",
                "not_logged",
                "capture_disabled",
                "dictionary",
                "unknown_record",
                "unmatched_undo",
            ])
            .unwrap(),
            history: History::from_capture(&log, tables).unwrap(),
            skipped: HashSet::new(),
            topology: Topology::SingleMember,
        };
        let mut transactions = TxBuffer::new(SpillConfig::default());
        let mut converter = Converter::new("p").unwrap();
        for record in parser::records(&log) {
            let Some(tx) = transactions.apply(record.unwrap()).unwrap() else {
                continue;
            };
            decoder
                .decode(tx, &mut |mut change| {
                    // Captures do not have keys.
                    Arc::make_mut(&mut change.table).key = Some(vec![]);
                    for message in converter.convert(&change, 0)? {
                        let value = message.value.unwrap();
                        check(&value["schema"], &value["payload"], &mut seen);
                        events += 1;
                    }
                    Ok(())
                })
                .unwrap_or_else(|e| panic!("{}: {e:#}", dir.display()));
        }
    }
    println!("{events} events, {seen:#?}");
    assert!(events > 300, "{events}");
    for ty in [
        "int16",
        "int32",
        "int64",
        "float",
        "double",
        "boolean",
        "string",
        "bytes",
        "org.apache.kafka.connect.data.Decimal",
        "io.debezium.time.Date",
        "io.debezium.time.Time",
        "io.debezium.time.Timestamp",
        "io.debezium.time.MicroTimestamp",
    ] {
        assert!(seen.contains_key(ty), "no {ty} in any capture");
    }
}
