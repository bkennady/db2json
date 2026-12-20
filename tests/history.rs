//! Reads the `db2-12.1-history` capture as a live database, at each of the points
//! where its catalog was saved, to check that rows get the definition that was in
//! force when they were written.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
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
use db2json::schema::{AlteredTable, Catalog, Definition, TableSchema};
use db2json::sink::{EventSink, SinkError};
use db2json::topology::Topology;
use db2json::tx_buffer::SpillConfig;
use serde_json::{Value, json};

/// Where the capture starts, and where the log ended when each catalog was saved.
const START: Lri = Lri::new(8926, 378481);
const ENDS: [Lri; 3] = [
    Lri::new(9002, 379310),
    Lri::new(9063, 380355),
    Lri::new(9104, 381104),
];

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/db2-12.1-history")
        .join(name)
}

/// Splits a saved log into records. Each is a prefix, with its LRI at 8 and 16,
/// then the record, which starts with its length.
fn records(name: &str, prefix: usize) -> Vec<(Lri, Vec<u8>)> {
    let log = std::fs::read(fixture(name)).unwrap();
    let u64_at = |i: usize| u64::from_le_bytes(log[i..i + 8].try_into().unwrap());
    let (mut at, mut out) = (0, vec![]);
    while at < log.len() {
        let len = u32::from_le_bytes(log[at + prefix..at + prefix + 4].try_into().unwrap());
        let end = at + prefix + len as usize;
        let lri = Lri::new(u64_at(at + 8), u64_at(at + 16));
        out.push((lri, log[at..end].to_vec()));
        at = end;
    }
    out
}

/// The database as it was at the end of `stage`, moving on to the next each time a
/// reader has caught up, until `last`.
struct Db {
    stage: usize,
    last: usize,
    log: Vec<(Lri, Vec<u8>)>,
    unfiltered: Vec<(Lri, Vec<u8>)>,
    catalogs: Vec<BTreeMap<TableId, TableSchema>>,
    stop: Arc<AtomicBool>,
    unfiltered_reads: usize,
}

impl Db {
    fn new(stage: usize, last: usize, stop: Arc<AtomicBool>) -> Self {
        let catalogs = ["catalog-1.json", "catalog-2.json", "catalog.json"].map(|name| {
            let catalog: SavedCatalog =
                serde_json::from_slice(&std::fs::read(fixture(name)).unwrap()).unwrap();
            catalog
                .tables
                .into_iter()
                .map(|t| (t.id, t.definition))
                .collect()
        });
        Self {
            stage,
            last,
            log: records("log.bin", 56),
            unfiltered: records("unfiltered.bin", 48),
            catalogs: catalogs.into(),
            stop,
            unfiltered_reads: 0,
        }
    }

    fn serve(&self, unfiltered: bool, from: Lri, buf: &mut Vec<u8>) -> Read {
        // Small enough that transactions are split between reads.
        const BUFFER: usize = 2000;
        buf.clear();
        let end = ENDS[self.stage];
        let log = if unfiltered {
            &self.unfiltered
        } else {
            &self.log
        };
        let mut rest = log
            .iter()
            .skip_while(|(lri, _)| *lri < from)
            .take_while(|(lri, _)| *lri < end);
        for (lri, bytes) in rest.by_ref() {
            if !buf.is_empty() && buf.len() + bytes.len() > BUFFER {
                return Read {
                    next: *lri,
                    at_end: false,
                };
            }
            buf.extend(bytes);
        }
        Read {
            next: end,
            at_end: true,
        }
    }
}

impl Catalog for Db {
    fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
        let table = self.catalogs[self.stage].get(&id).cloned();
        Ok(table.map_or(Definition::Gone, Definition::Table))
    }

    fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
        // The stage in which the table last changed will do for its ALTER_TIME.
        let altered = |id, table: &TableSchema| {
            (1..=self.stage)
                .rev()
                .find(|&i| self.catalogs[i - 1].get(id) != Some(table))
                .unwrap_or(0)
        };
        Ok(self.catalogs[self.stage]
            .iter()
            .map(|(id, table)| AlteredTable {
                id: *id,
                name: table.name.clone(),
                alter_time: altered(id, table).to_string(),
                key_columns: 0,
            })
            .collect())
    }
}

impl LogSource for Db {
    fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        if from == ENDS[self.stage] {
            if self.stage == self.last {
                self.stop.store(true, Ordering::Relaxed);
            } else {
                self.stage += 1;
            }
        }
        Ok(self.serve(false, from, buf))
    }

    fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        self.unfiltered_reads += 1;
        Ok(self.serve(true, from, buf))
    }
}

struct Collect(Arc<Mutex<Vec<ChangeEvent>>>);

#[async_trait]
impl EventSink for Collect {
    async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
        let events = changes.iter().map(|c| c.event.clone());
        self.0.lock().unwrap().extend(events);
        Ok(())
    }
}

/// db2json's saved state, kept between runs.
struct State(tempfile::TempDir);

impl State {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn history(&self) -> PathBuf {
        self.0.path().join("checkpoint.schemas.json")
    }

    /// The same state in another directory, for a run that must not change it.
    fn copy(&self) -> Self {
        let copy = Self::new();
        for file in std::fs::read_dir(self.0.path()).unwrap() {
            let file = file.unwrap();
            std::fs::copy(file.path(), copy.0.path().join(file.file_name())).unwrap();
        }
        copy
    }

    /// Runs db2json on `table` from where the database is at `stage` (counted from
    /// 1) until it has caught up with `last`. Returns the rows it emitted.
    fn run(&self, table: &str, stage: usize, last: usize) -> (Vec<Value>, anyhow::Result<usize>) {
        let checkpoints = CheckpointStore::new(self.0.path().join("checkpoint.json"), "LATIN1");
        let (start, history) = match checkpoints.load().unwrap() {
            Some(position) => (
                position,
                History::resume(&self.history(), "LATIN1", position.restart),
            ),
            None => (
                Position {
                    restart: START,
                    committed: None,
                },
                Ok(History::create(&self.history(), "LATIN1", START)),
            ),
        };
        let history = match history {
            Ok(history) => history,
            Err(e) => return (vec![], Err(e)),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let mut db = Db::new(stage - 1, last - 1, stop.clone());
        let events = Arc::new(Mutex::new(vec![]));
        let decoder = Decoder {
            database: "LATIN1".into(),
            filter: TableFilter::parse(&[format!("DB2INST1.{table}")]).unwrap(),
            on_error: OnDecodeError::Halt,
            ignore_gaps: IgnoredGaps::default(),
            history,
            skipped: Default::default(),
            topology: Topology::SingleMember,
        };
        let options = Options {
            poll_interval: std::time::Duration::ZERO,
            batch_size: 10,
            spill: SpillConfig::default(),
        };
        let result = pipeline::run(
            &tokio::runtime::Runtime::new().unwrap(),
            &mut db,
            decoder,
            Box::new(Collect(events.clone())),
            checkpoints,
            start,
            &options,
            &stop,
        );
        let events = events.lock().unwrap();
        (
            events.iter().map(|e| json!(e.after)).collect(),
            result.map(|()| db.unfiltered_reads),
        )
    }

    /// As `run`, for a run that must reach the end.
    fn rows(&self, table: &str, stage: usize, last: usize) -> Value {
        let (rows, result) = self.run(table, stage, last);
        result.unwrap_or_else(|e| panic!("{table}: {e:#}"));
        rows.into()
    }
}

/// The rows of each table, one or more per stage, as they were written.
fn written() -> [(&'static str, [Value; 3]); 7] {
    [
        (
            "H_RENCOL",
            [
                json!([{"ID": 1, "B": 10, "C": 100}]),
                json!([{"ID": 2, "B2": 20, "C": 200}]),
                json!([{"ID": 3, "B3": 30, "C": 300}]),
            ],
        ),
        (
            "H_TYPE",
            [
                json!([{"ID": 1, "V": 1}]),
                json!([{"ID": 2, "V": 2.0}]),
                json!([{"ID": 3, "V": 3.0}]),
            ],
        ),
        (
            "H_DROP",
            [
                json!([{"ID": 1, "GONE": 11, "KEPT": 12}]),
                json!([{"ID": 2, "KEPT": 22}]),
                json!([{"ID": 3, "KEPT2": 32}]),
            ],
        ),
        (
            "H_SAME",
            [
                json!([{"ID": 1, "V": 1}]),
                json!([{"ID": 2, "W": 2}]),
                json!([{"ID": 3, "X": 3}]),
            ],
        ),
        (
            "H_ADJUST",
            [
                json!([{"ID": 1, "V": 1, "S": "one"}]),
                json!([{"ID": 2, "V": 2, "S": "two"}]),
                json!([{"ID": 3, "V": 3, "S": "three", "N": 33}]),
            ],
        ),
        (
            "H_PART",
            [
                json!([{"ID": 1, "V": 1}, {"ID": 101, "V": 101}]),
                json!([{"ID": 2, "V2": 2}, {"ID": 102, "V2": 102}]),
                json!([]),
            ],
        ),
        (
            "H_GONE",
            [json!([{"ID": 1}]), json!([{"ID": 2}]), json!([])],
        ),
    ]
}

fn join(stages: &[Value]) -> Value {
    stages
        .iter()
        .flat_map(|s| s.as_array().unwrap().clone())
        .collect()
}

#[test]
fn a_reader_that_keeps_up_decodes_every_row_as_it_was_written() {
    for (table, rows) in written() {
        assert_eq!(State::new().rows(table, 1, 3), join(&rows), "{table}");
    }
    let renamed = json!([{"ID": 3, "V2": 3}, {"ID": 103, "V2": 103}]);
    assert_eq!(State::new().rows("H_PART2", 1, 3), renamed);
}

#[test]
fn rows_from_before_a_change_made_while_stopped_keep_their_definition() {
    // Stopped after stage 1, or after 2, and started when the next is complete.
    for (table, rows) in written() {
        let state = State::new();
        assert_eq!(state.rows(table, 1, 1), rows[0], "{table}");
        assert_eq!(state.rows(table, 2, 2), rows[1], "{table}");
        assert_eq!(state.rows(table, 3, 3), rows[2], "{table}");
    }
}

#[test]
fn rows_not_read_before_the_change_are_decoded_from_the_saved_history() {
    // The history is saved in stage 1, but the checkpoint is back at the start, as
    // if the receiver had been down: every row of stage 1 is read again after the
    // catalog has moved on.
    for (table, rows) in written() {
        let state = State::new();
        state.rows(table, 1, 1);
        CheckpointStore::new(state.0.path().join("checkpoint.json"), "LATIN1")
            .save(Position {
                restart: START,
                committed: None,
            })
            .unwrap();
        assert_eq!(state.rows(table, 2, 2), join(&rows[..2]), "{table}");
    }
}

#[test]
fn a_table_included_later_has_its_definitions_from_before() {
    // Changed while the filter left it out, then included from an old checkpoint.
    let state = State::new();
    assert_eq!(state.rows("OTHER", 1, 2), json!([]));
    CheckpointStore::new(state.0.path().join("checkpoint.json"), "LATIN1")
        .save(Position {
            restart: START,
            committed: None,
        })
        .unwrap();
    for (table, rows) in written() {
        let expected = join(&rows[..2]);
        assert_eq!(
            state.copy().rows(table, 3, 3),
            join(&[expected, rows[2].clone()])
        );
    }
}

#[test]
fn a_definition_replaced_before_it_was_seen_stops_at_its_first_row() {
    // Stopped after stage 1, started after stage 3: stage 2's definitions are lost.
    for (table, rows) in written() {
        let state = State::new();
        assert_eq!(state.rows(table, 1, 1), rows[0], "{table}");
        let (after, result) = state.run(table, 3, 3);
        match table {
            // SET NOT NULL was before the stop was over, so only a wider VARCHAR
            // and a new column came after stage 2. Both can be undone.
            "H_ADJUST" => {
                result.unwrap();
                let two = json!({"ID": 2, "V": 2, "S": "two", "N": null});
                assert_eq!(after, [two, rows[2][0].clone()]);
            }
            // Dropped in stage 2, so the definition from stage 1 was still right.
            "H_GONE" => {
                result.unwrap();
                assert_eq!(Value::from(after), rows[1]);
            }
            _ => {
                let error = format!("{:#}", result.unwrap_err());
                assert!(after.is_empty(), "{table}: {after:?}");
                assert!(
                    error.contains(&format!(
                        "table DB2INST1.{table}: its definition was changed"
                    )),
                    "{error}"
                );
            }
        }
    }
}

#[test]
fn a_first_start_in_the_past_never_uses_a_later_definition() {
    // Started at the beginning of the log, when the catalog is already at stage 3.
    for (table, rows) in written() {
        let (found, result) = State::new().run(table, 3, 3);
        match table {
            // Worked out backwards through all three changes.
            "H_ADJUST" => {
                result.unwrap();
                let old = |id: i32, s: &str| json!({"ID": id, "V": id, "S": s, "N": null});
                assert_eq!(found, [old(1, "one"), old(2, "two"), rows[2][0].clone()]);
            }
            // It no longer exists, and db2json never saw it.
            "H_GONE" => {
                result.unwrap();
                assert!(found.is_empty(), "{found:?}");
            }
            _ => {
                let error = format!("{:#}", result.unwrap_err());
                assert!(found.is_empty(), "{table}: {found:?}");
                assert!(error.contains(&format!("DB2INST1.{table}")), "{error}");
            }
        }
    }
}

#[test]
fn a_lost_definition_does_not_stop_us_for_a_table_we_do_not_emit() {
    // The catalog no longer has the dropped H_SAME's name, but the log does.
    let (rows, result) = State::new().run("OTHER", 3, 3);
    result.unwrap();
    assert!(rows.is_empty());
}

#[test]
fn a_checkpoint_older_than_the_history_is_refused() {
    let state = State::new();
    state.rows("H_TYPE", 1, 2);
    state.rows("H_TYPE", 3, 3);
    let checkpoints = CheckpointStore::new(state.0.path().join("checkpoint.json"), "LATIN1");
    checkpoints
        .save(Position {
            restart: START,
            committed: None,
        })
        .unwrap();
    let (_, result) = state.run("H_TYPE", 3, 3);
    let error = format!("{:#}", result.unwrap_err());
    assert!(error.contains("the schema history in"), "{error}");
    assert!(error.contains("begins at"), "{error}");
}

#[test]
fn reading_on_without_definition_changes_does_not_read_ahead() {
    let state = State::new();
    state.rows("H_TYPE", 1, 3);
    let (_, result) = state.run("H_TYPE", 3, 3);
    assert_eq!(result.unwrap(), 0);
}
