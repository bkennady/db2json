//! Connects the log reader to the sink.
//!
//! Db2's API blocks, and only works on the thread that connected. So reading and
//! decoding stay on the calling thread, and a bounded channel leads to an async
//! task that delivers and checkpoints. When the sink is slow the channel fills
//! and the reader stops reading.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::runtime::Runtime;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

use crate::checkpoint::{CheckpointStore, Position};
use crate::decode::Decoder;
use crate::event::Change;
use crate::lri::Lri;
use crate::parser;
use crate::schema::Catalog;
use crate::sink::{EventSink, SinkError};
use crate::topology::LogOrder;
use crate::tx_buffer::{SpillConfig, TxBuffer};

/// Messages in flight between the two sides.
const CHANNEL_CAPACITY: usize = 16;
/// How often to record progress that involves no events. It keeps the restart
/// point from falling behind into log files that get pruned.
const IDLE_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);
/// How long a pause between reads may go without checking for shutdown.
const STOP_CHECK_INTERVAL: Duration = Duration::from_millis(50);

/// Result of one read: where to read next, and whether the log is exhausted.
pub struct Read {
    pub next: Lri,
    pub at_end: bool,
}

/// A transaction log, with the catalog needed to decode it.
pub trait LogSource: Catalog {
    /// Replaces the contents of `buf` with the records at and after `from`.
    fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read>;

    /// As `read`, but every record, with the prefix used when the log filter is
    /// off. See [`parser::unfiltered`].
    fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read>;
}

enum Message {
    /// Part of a committed transaction.
    Events(Vec<Change>),
    /// The transaction's events have all been sent.
    Committed(Position),
    /// Nothing left to read.
    Idle(Position),
}

pub struct Options {
    pub poll_interval: Duration,
    /// Most events to pass to the sink at once.
    pub batch_size: usize,
    pub spill: SpillConfig,
}

/// Runs until `stop` is set or something fails. Blocks the calling thread, which
/// must not be a runtime worker.
#[allow(
    clippy::too_many_arguments,
    reason = "called once, with everything it wires up"
)]
pub fn run<S: LogSource>(
    runtime: &Runtime,
    source: &mut S,
    decoder: Decoder,
    mut sink: Box<dyn EventSink>,
    checkpoints: CheckpointStore,
    start: Position,
    options: &Options,
    stop: &AtomicBool,
) -> anyhow::Result<()> {
    let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
    let batch_size = options.batch_size;
    let delivery = runtime
        .spawn(async move { deliver(rx, sink.as_mut(), &checkpoints, start, batch_size).await });
    // Dropping `tx` at the end of this call lets `deliver` finish. If `deliver`
    // fails first, sending fails and this returns.
    let read = read_log(source, decoder, start, options, stop, tx);
    match runtime
        .block_on(delivery)
        .context("the delivery task panicked")?
    {
        Err(SinkError::Failed(e)) => Err(e),
        Err(SinkError::Interrupted) => {
            tracing::warn!("stopped with undelivered events; they will be sent after a restart");
            read
        }
        Ok(()) => read,
    }
}

fn read_log<S: LogSource>(
    source: &mut S,
    mut decoder: Decoder,
    start: Position,
    options: &Options,
    stop: &AtomicBool,
    out: mpsc::Sender<Message>,
) -> anyhow::Result<()> {
    let mut transactions = TxBuffer::new(options.spill.clone());
    let mut order = LogOrder::new(decoder.topology);
    let mut buf = Vec::new();
    let mut next = start.restart;
    let mut committed = start.committed;

    while !stop.load(Ordering::Relaxed) {
        let read = source.read(next, &mut buf)?;
        // Read again from the same place, this would loop forever without a sign.
        anyhow::ensure!(
            !buf.is_empty() || read.at_end || read.next != next,
            "db2ReadLog returned nothing from LRI {next} without reaching the end of the log; \
             if LOG_BUFFER_BYTES is set, raise it"
        );
        let floor = transactions.oldest_open().unwrap_or(next);
        if !decoder
            .history
            .update(source, &buf, read.next, floor, stop)?
        {
            return Ok(());
        }
        // A definition change still waiting for its commit, or not looked for yet,
        // holds the restart point back as a row would.
        let history_needs = decoder.history.oldest_needed();
        for record in parser::records(&buf) {
            let record = record.with_context(|| format!("parsing the log after LRI {next}"))?;
            order.check(&record)?;
            let Some(tx) = transactions.apply(record)? else {
                continue;
            };
            let commit_lri = tx.commit_lri;
            if committed.is_some_and(|done| commit_lri <= done) {
                continue;
            }
            // Giving up part-way is safe: the checkpoint moves only on `Committed`.
            let mut abandoned = false;
            let mut chunk = Vec::new();
            let decoded = decoder.decode(tx, &mut |event| {
                chunk.push(event);
                abandoned = stop.load(Ordering::Relaxed)
                    || (chunk.len() >= options.batch_size
                        && out
                            .blocking_send(Message::Events(std::mem::take(&mut chunk)))
                            .is_err());
                anyhow::ensure!(!abandoned, "stopping");
                Ok(())
            });
            if abandoned {
                return Ok(());
            }
            decoded?;
            committed = Some(commit_lri);
            let restart = oldest(transactions.oldest_open(), history_needs, commit_lri);
            let done = Message::Committed(Position { restart, committed });
            if (!chunk.is_empty() && out.blocking_send(Message::Events(chunk)).is_err())
                || out.blocking_send(done).is_err()
            {
                return Ok(());
            }
        }
        next = read.next;
        if read.at_end {
            let restart = oldest(transactions.oldest_open(), history_needs, next);
            if out
                .blocking_send(Message::Idle(Position { restart, committed }))
                .is_err()
            {
                return Ok(());
            }
            pause(options.poll_interval, || {
                stop.load(Ordering::Relaxed) || out.is_closed()
            });
        }
    }
    Ok(())
}

/// Where reading must resume: the oldest open change, or `reached` if it is earlier.
fn oldest(transaction: Option<Lri>, definition: Option<Lri>, reached: Lri) -> Lri {
    [transaction, definition]
        .into_iter()
        .flatten()
        .fold(reached, Lri::min)
}

/// Sleeps for `interval`, or until `interrupted` says to stop.
fn pause(interval: Duration, interrupted: impl Fn() -> bool) {
    let start = Instant::now();
    while !interrupted() {
        let left = interval.saturating_sub(start.elapsed());
        if left.is_zero() {
            return;
        }
        std::thread::sleep(left.min(STOP_CHECK_INTERVAL));
    }
}

async fn deliver(
    mut rx: mpsc::Receiver<Message>,
    sink: &mut dyn EventSink,
    checkpoints: &CheckpointStore,
    start: Position,
    batch_size: usize,
) -> Result<(), SinkError> {
    let mut pending: Vec<Change> = Vec::new();
    let mut saved = start;
    let mut reached = start;
    let mut last_save = Instant::now();

    while let Some(message) = rx.recv().await {
        let mut message = Some(message);
        // Gather small transactions into one batch, without waiting for more.
        loop {
            match message.take() {
                Some(Message::Events(events)) => pending.extend(events),
                Some(Message::Committed(position) | Message::Idle(position)) => reached = position,
                None => {}
            }
            if pending.len() >= batch_size {
                break;
            }
            match rx.try_recv() {
                Ok(next) => message = Some(next),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        }
        let had_events = !pending.is_empty();
        for batch in pending.chunks(batch_size) {
            sink.send_batch(batch).await?;
        }
        pending.clear();
        // `reached` never covers a transaction whose events are still arriving.
        let due = had_events || last_save.elapsed() >= IDLE_CHECKPOINT_INTERVAL;
        if reached != saved && due {
            checkpoints.save(reached)?;
            saved = reached;
            last_save = Instant::now();
        }
    }
    if reached != saved {
        checkpoints.save(reached)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;

    use super::*;
    use crate::decode::{OnDecodeError, TableFilter};
    use crate::event::ChangeEvent;
    use crate::gaps::{DataGap, GapKind, IgnoredGaps};
    use crate::history::History;
    use crate::parser::TableId;
    use crate::parser::testing::{dms, record, record_on, row};
    use crate::schema::{AlteredTable, Column, ColumnType, Definition, TableName, TableSchema};
    use crate::topology::Topology;

    /// Serves one record per read, then reports the end of the log.
    struct FakeLog {
        records: Vec<(Lri, Vec<u8>)>,
        stop: Arc<AtomicBool>,
        /// How many times a table definition was asked for.
        loads: usize,
        /// The table was dropped before its changes were read.
        dropped: bool,
    }

    impl Catalog for FakeLog {
        fn load(&mut self, _: TableId) -> anyhow::Result<Definition> {
            self.loads += 1;
            if self.dropped {
                return Ok(Definition::Gone);
            }
            let ty = ColumnType::Integer;
            let columns = vec![Column {
                name: "ID".into(),
                ty,
                nullable: false,
            }];
            Ok(Definition::Table(TableSchema {
                name: TableName {
                    schema: "S".into(),
                    name: "T".into(),
                },
                columns,
            }))
        }

        fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
            Ok(vec![])
        }
    }

    impl LogSource for FakeLog {
        fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            let mut rest = self.records.iter().filter(|(lri, _)| *lri >= from);
            match rest.next() {
                Some((lri, bytes)) => {
                    buf.extend(bytes);
                    Ok(Read {
                        next: Lri::new(lri.part1, lri.part2 + 1),
                        at_end: false,
                    })
                }
                None => {
                    self.stop.store(true, Ordering::Relaxed);
                    Ok(Read {
                        next: from,
                        at_end: true,
                    })
                }
            }
        }

        fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            Ok(Read {
                next: from,
                at_end: true,
            })
        }
    }

    #[derive(Clone, Default)]
    struct Collect {
        events: Arc<Mutex<Vec<ChangeEvent>>>,
        fail_after: Option<usize>,
    }

    #[async_trait]
    impl EventSink for Collect {
        async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
            let mut sent = self.events.lock().unwrap();
            if self.fail_after.is_some_and(|n| sent.len() >= n) {
                return Err(SinkError::Interrupted);
            }
            sent.extend(changes.iter().map(|c| c.event.clone()));
            Ok(())
        }
    }

    fn insert(tid: u8, lsn: u64, id: i32) -> (Lri, Vec<u8>) {
        insert_on(0, tid, lsn, id)
    }

    fn commit(tid: u8, lsn: u64) -> (Lri, Vec<u8>) {
        commit_on(0, tid, lsn)
    }

    /// An insert by the pureScale member writing log stream `stream`.
    fn insert_on(stream: u16, tid: u8, lsn: u64, id: i32) -> (Lri, Vec<u8>) {
        let mut rest = vec![0, 0];
        rest.extend(row(id));
        (
            Lri::new(1, lsn),
            record_on(stream, 0x4E, tid, lsn, &dms(162, id as u8, &rest)),
        )
    }

    fn commit_on(stream: u16, tid: u8, lsn: u64) -> (Lri, Vec<u8>) {
        (Lri::new(1, lsn), record_on(stream, 0x84, tid, lsn, &[0; 8]))
    }

    fn decoder() -> Decoder {
        Decoder {
            database: "DB".into(),
            filter: TableFilter::default(),
            on_error: OnDecodeError::Halt,
            ignore_gaps: IgnoredGaps::default(),
            history: History::new(Lri::new(1, 0)),
            skipped: Default::default(),
            topology: Topology::SingleMember,
        }
    }

    fn options(batch_size: usize) -> Options {
        Options {
            poll_interval: Duration::ZERO,
            batch_size,
            spill: SpillConfig::default(),
        }
    }

    fn ids(events: &[ChangeEvent]) -> Vec<i64> {
        events
            .iter()
            .map(|e| e.after.as_ref().unwrap()["ID"].as_i64().unwrap())
            .collect()
    }

    fn run_log(
        records: &[(Lri, Vec<u8>)],
        store: &std::path::Path,
        fail_after: Option<usize>,
        batch_size: usize,
    ) -> Vec<i64> {
        ids(&run_log_events(records, store, fail_after, batch_size).0)
    }

    fn run_purescale(records: &[(Lri, Vec<u8>)], store: &std::path::Path) -> Vec<ChangeEvent> {
        run_on(Topology::PureScale, records, store, None, 10).0
    }

    /// Runs the pipeline over `records` until the end of the log. Returns what
    /// the sink accepted and how many table definitions were loaded.
    fn run_log_events(
        records: &[(Lri, Vec<u8>)],
        store: &std::path::Path,
        fail_after: Option<usize>,
        batch_size: usize,
    ) -> (Vec<ChangeEvent>, usize) {
        run_on(
            Topology::SingleMember,
            records,
            store,
            fail_after,
            batch_size,
        )
    }

    fn run_on(
        topology: Topology,
        records: &[(Lri, Vec<u8>)],
        store: &std::path::Path,
        fail_after: Option<usize>,
        batch_size: usize,
    ) -> (Vec<ChangeEvent>, usize) {
        let checkpoints = CheckpointStore::new(store, "DB");
        let start = checkpoints.load().unwrap().unwrap_or(Position {
            restart: Lri::new(1, 0),
            committed: None,
        });
        let sink = Collect {
            fail_after,
            ..Default::default()
        };
        let events = sink.events.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: records.to_vec(),
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let runtime = Runtime::new().unwrap();
        let decoder = Decoder {
            topology,
            ..decoder()
        };
        run(
            &runtime,
            &mut source,
            decoder,
            Box::new(sink),
            checkpoints,
            start,
            &options(batch_size),
            &stop,
        )
        .unwrap();
        let events = events.lock().unwrap();
        (events.clone(), source.loads)
    }

    #[test]
    fn restart_keeps_a_transaction_that_was_open_at_the_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        // Transaction 1 starts first but is still open when 2 commits.
        let mut log = vec![insert(1, 10, 1), insert(2, 11, 2), commit(2, 12)];
        assert_eq!(run_log(&log, &path, None, 10), [2]);
        log.extend([insert(1, 13, 3), commit(1, 14)]);
        assert_eq!(run_log(&log, &path, None, 10), [1, 3]);
        assert_eq!(run_log(&log, &path, None, 10), [0i64; 0]);
    }

    #[test]
    fn purescale_restart_redelivers_nothing_and_loses_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        // Two members each run a transaction with TID 1. Stream 0's is still
        // open when stream 1's commits.
        let mut log = vec![
            insert_on(0, 1, 10, 1),
            insert_on(1, 1, 11, 2),
            commit_on(1, 1, 12),
        ];
        let first = run_purescale(&log, &path);
        assert_eq!(ids(&first), [2]);
        assert_eq!(first[0].metadata.log_stream, Some(1));
        log.extend([insert_on(1, 2, 13, 4), insert_on(0, 1, 14, 3)]);
        log.extend([commit_on(0, 1, 15), commit_on(1, 2, 16)]);
        let second = run_purescale(&log, &path);
        assert_eq!(ids(&second), [1, 3, 4]);
        let streams: Vec<_> = second.iter().map(|e| e.metadata.log_stream).collect();
        assert_eq!(streams, [Some(0), Some(0), Some(1)]);
        // The same tx_id on two streams, told apart by log_stream.
        assert_eq!(second[0].metadata.tx_id, first[0].metadata.tx_id);
        assert!(run_purescale(&log, &path).is_empty());
    }

    #[test]
    fn a_second_log_stream_stops_a_single_member_reader() {
        let log = vec![insert_on(0, 1, 10, 1), insert_on(1, 1, 11, 2)];
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let (tx, _rx) = mpsc::channel(10);
        let error = read_log(&mut source, decoder(), start, &options(10), &stop, tx).unwrap_err();
        assert!(error.to_string().contains("ALLOW_PURESCALE"), "{error:#}");
    }

    #[test]
    fn a_failed_sink_stops_decoding() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let mut log: Vec<_> = (0..1000).map(|i| insert(1, 10 + i, i as i32)).collect();
        // Decoding past this would load the table definition a second time.
        log.push((Lri::new(1, 1998), record(0x4E, 1, 1998, &dms(102, 0, &[]))));
        log.push(insert(1, 1999, 5));
        log.push(commit(1, 2000));
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        read_log(&mut source, decoder(), start, &options(10), &stop, tx).unwrap();
        // Reaching the end of the log would have set this.
        assert!(!stop.load(Ordering::Relaxed));
        assert_eq!(source.loads, 1);
    }

    #[test]
    fn shutdown_does_not_wait_for_the_poll_interval() {
        let stop = Arc::new(AtomicBool::new(false));
        // Stops at the end of the log, just before the pause.
        let mut source = FakeLog {
            records: vec![],
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let options = Options {
            poll_interval: Duration::from_secs(10),
            ..options(10)
        };
        let (tx, _rx) = mpsc::channel(10);
        let began = Instant::now();
        read_log(&mut source, decoder(), start, &options, &stop, tx).unwrap();
        assert!(began.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn a_broken_row_matters_only_in_a_table_we_emit() {
        // Deletes the stub of a moved row whose bytes are not in the log.
        let mut stub = vec![0, 0];
        stub.extend([0x42, 0, 12, 0, 2, 0, 0, 0, 0, 0, 0, 0]);
        let delete = record(0x4E, 1, 10, &dms(161, 1, &stub));
        let log = vec![(Lri::new(1, 10), delete), commit(1, 11)];
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        for (pattern, ok) in [("S.T", false), ("S.OTHER", true)] {
            let stop = Arc::new(AtomicBool::new(false));
            let mut source = FakeLog {
                records: log.clone(),
                stop: stop.clone(),
                loads: 0,
                dropped: false,
            };
            let mut decoder = decoder();
            decoder.filter = TableFilter::parse(&[pattern]).unwrap();
            let (tx, _rx) = mpsc::channel(10);
            let result = read_log(&mut source, decoder, start, &options(10), &stop, tx);
            assert_eq!(result.is_ok(), ok, "{pattern}: {result:?}");
        }
    }

    #[test]
    fn undelivered_events_are_sent_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        let log = [
            insert(1, 10, 1),
            insert(1, 11, 2),
            insert(1, 12, 3),
            commit(1, 13),
        ];
        // The sink stops accepting halfway through the transaction.
        assert_eq!(run_log(&log, &path, Some(2), 1), [1, 2]);
        assert_eq!(run_log(&log, &path, None, 1), [1, 2, 3]);
    }

    #[test]
    fn table_definitions_are_loaded_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut log: Vec<_> = (0..100).map(|i| insert(1, 10 + i, i as i32)).collect();
        log.push(commit(1, 200));
        log.extend((0..100).map(|i| insert(2, 300 + i, i as i32)));
        log.push(commit(2, 500));
        let (events, loads) = run_log_events(&log, &dir.path().join("cp.json"), None, 10);
        assert_eq!(events.len(), 200);
        assert_eq!(loads, 1);
    }

    #[test]
    fn events_sent_again_after_a_lost_checkpoint_are_identical() {
        // As if the process died after the sink accepted, before the save.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        let log = [insert(1, 10, 1), insert(1, 11, 2), commit(1, 12)];
        let (first, _) = run_log_events(&log, &path, None, 10);
        // Events name the commit the checkpoint records once they are delivered.
        let saved = CheckpointStore::new(&path, "DB").load().unwrap().unwrap();
        assert_eq!(saved.committed, Some(Lri::new(1, 12)));
        assert!(
            first
                .iter()
                .all(|e| e.metadata.commit_lri == Some(Lri::new(1, 12)))
        );
        std::fs::remove_file(&path).unwrap();
        let (again, _) = run_log_events(&log, &path, None, 10);
        assert_eq!(first.len(), 2);
        assert_eq!(first, again);
        let keys: Vec<_> = first
            .iter()
            .map(|e| (&e.metadata.tx_id, e.metadata.tx_seq, e.metadata.lri))
            .collect();
        assert_ne!(keys[0], keys[1]);
    }

    #[test]
    fn changes_to_a_table_that_no_longer_exists_are_skipped() {
        let log = vec![insert(1, 10, 1), commit(1, 11)];
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: true,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let (tx, mut rx) = mpsc::channel(10);
        read_log(&mut source, decoder(), start, &options(10), &stop, tx).unwrap();
        let mut events = 0;
        let mut committed = None;
        while let Ok(message) = rx.try_recv() {
            match message {
                Message::Events(batch) => events += batch.len(),
                Message::Committed(position) => committed = position.committed,
                Message::Idle(_) => {}
            }
        }
        assert_eq!(events, 0);
        // The transaction still counts as handled, so the checkpoint can move.
        assert_eq!(committed, Some(Lri::new(1, 11)));
    }

    #[test]
    fn a_gap_in_a_table_that_no_longer_exists_does_not_stop_us() {
        // The table cannot be emitted any more, so its missing rows cannot matter.
        let gap = record(0x4E, 1, 10, &[4, 12, 2, 0, 4, 0, 2, 0, 4, 0, 0, 0]);
        let log = vec![(Lri::new(1, 10), gap), commit(1, 11)];
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: true,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let (tx, mut rx) = mpsc::channel(10);
        read_log(&mut source, decoder(), start, &options(10), &stop, tx).unwrap();
        let mut committed = None;
        while let Ok(message) = rx.try_recv() {
            if let Message::Committed(position) = message {
                committed = position.committed;
            }
        }
        assert_eq!(committed, Some(Lri::new(1, 11)));
    }

    #[test]
    fn a_gap_stops_before_its_transaction_is_checkpointed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        // DOM function 12, NOT LOGGED INITIALLY, as captured, on table 2/4.
        let gap = record(0x4E, 2, 12, &[4, 12, 2, 0, 4, 0, 2, 0, 4, 0, 0, 0]);
        let log = vec![
            insert(1, 10, 1),
            commit(1, 11),
            (Lri::new(1, 12), gap),
            insert(2, 13, 2),
            commit(2, 14),
        ];
        let checkpoints = CheckpointStore::new(&path, "DB");
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let sink = Collect::default();
        let events = sink.events.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let runtime = Runtime::new().unwrap();
        let result = run(
            &runtime,
            &mut source,
            decoder(),
            Box::new(sink),
            checkpoints,
            start,
            &options(10),
            &stop,
        );
        let error = result.unwrap_err();
        let gap = error.downcast_ref::<DataGap>().unwrap();
        assert_eq!((gap.kind, gap.lri), (GapKind::NotLogged, Lri::new(1, 12)));
        assert_eq!(ids(&events.lock().unwrap()), [1]);
        let saved = CheckpointStore::new(&path, "DB").load().unwrap().unwrap();
        assert_eq!(saved.committed, Some(Lri::new(1, 11)));
        assert!(saved.restart <= Lri::new(1, 12));
    }

    /// What the checkpoint said when a batch reached the sink, and the batch.
    type Delivery = (Option<Lri>, Vec<Lri>);

    /// Records, at each delivery, what the checkpoint said before the sink took it.
    struct CheckBeforeAccepting {
        store: std::path::PathBuf,
        seen: Arc<Mutex<Vec<Delivery>>>,
    }

    #[async_trait]
    impl EventSink for CheckBeforeAccepting {
        async fn send_batch(&mut self, changes: &[Change]) -> Result<(), SinkError> {
            let saved = CheckpointStore::new(&self.store, "DB")
                .load()
                .unwrap()
                .and_then(|p| p.committed);
            let lris = changes.iter().map(|c| c.event.metadata.lri).collect();
            self.seen.lock().unwrap().push((saved, lris));
            Ok(())
        }
    }

    #[test]
    fn the_checkpoint_moves_only_after_the_sink_accepts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cp.json");
        let log = vec![
            insert(1, 10, 1),
            commit(1, 11),
            insert(2, 12, 2),
            insert(2, 13, 3),
            commit(2, 14),
            insert(3, 15, 4),
            commit(3, 16),
        ];
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = CheckBeforeAccepting {
            store: path.clone(),
            seen: seen.clone(),
        };
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: log,
            stop: stop.clone(),
            loads: 0,
            dropped: false,
        };
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let runtime = Runtime::new().unwrap();
        run(
            &runtime,
            &mut source,
            decoder(),
            Box::new(sink),
            CheckpointStore::new(&path, "DB"),
            start,
            &options(1),
            &stop,
        )
        .unwrap();
        let seen = seen.lock().unwrap();
        assert_eq!(seen.iter().map(|(_, l)| l.len()).sum::<usize>(), 4);
        for (saved, lris) in seen.iter() {
            // A commit comes after its changes, so a checkpoint covering this
            // batch's transaction would be past every change in it.
            for lri in lris {
                assert!(saved.is_none_or(|c| c < *lri), "{saved:?} covers {lri}");
            }
        }
        let saved = CheckpointStore::new(&path, "DB").load().unwrap().unwrap();
        assert_eq!(saved.committed, Some(Lri::new(1, 16)));
    }

    /// One read: the records it returns, and what it says about the log.
    type ScriptedRead = (Vec<(Lri, Vec<u8>)>, Read);

    /// Gives the reads it was set up with, in order, then reports the end of the
    /// log and asks to stop. Remembers where each read started.
    struct ScriptedLog {
        reads: std::collections::VecDeque<ScriptedRead>,
        starts: Vec<Lri>,
        stop: Arc<AtomicBool>,
    }

    impl Catalog for ScriptedLog {
        fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
            let mut log = FakeLog {
                records: vec![],
                stop: self.stop.clone(),
                loads: 0,
                dropped: false,
            };
            log.load(id)
        }

        fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
            Ok(vec![])
        }
    }

    impl LogSource for ScriptedLog {
        fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            self.starts.push(from);
            buf.clear();
            let Some((records, read)) = self.reads.pop_front() else {
                self.stop.store(true, Ordering::Relaxed);
                return Ok(Read {
                    next: from,
                    at_end: true,
                });
            };
            for (_, bytes) in records {
                buf.extend(bytes);
            }
            Ok(read)
        }

        fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            Ok(Read {
                next: from,
                at_end: true,
            })
        }
    }

    /// What the reader sent, simplified to compare.
    #[derive(Debug, PartialEq)]
    enum Sent {
        Events(Vec<i64>),
        Committed(Position),
        Idle(Position),
    }

    /// Runs the reader over `reads` from LRI 1:0, and returns what it sent and
    /// where each read started.
    fn run_script(reads: Vec<ScriptedRead>) -> (anyhow::Result<()>, Vec<Sent>, Vec<Lri>) {
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = ScriptedLog {
            reads: reads.into(),
            starts: vec![],
            stop: stop.clone(),
        };
        let (tx, mut rx) = mpsc::channel(1000);
        let start = Position {
            restart: Lri::new(1, 0),
            committed: None,
        };
        let result = read_log(&mut source, decoder(), start, &options(10), &stop, tx);
        let mut sent = vec![];
        while let Ok(message) = rx.try_recv() {
            sent.push(match message {
                Message::Events(events) => Sent::Events(
                    events
                        .iter()
                        .map(|c| c.event.after.as_ref().unwrap()["ID"].as_i64().unwrap())
                        .collect(),
                ),
                Message::Committed(position) => Sent::Committed(position),
                Message::Idle(position) => Sent::Idle(position),
            });
        }
        (result, sent, source.starts)
    }

    fn read(next: u64, at_end: bool) -> Read {
        Read {
            next: Lri::new(1, next),
            at_end,
        }
    }

    #[test]
    fn reading_resumes_where_db2_says_not_after_the_last_record() {
        // Db2 filtered out records after the commit, so its next position is
        // well past the last record it returned.
        let (result, sent, starts) = run_script(vec![
            (vec![insert(1, 10, 1), commit(1, 11)], read(50, false)),
            (vec![insert(2, 60, 2), commit(2, 61)], read(70, true)),
        ]);
        result.unwrap();
        assert_eq!(starts, [Lri::new(1, 0), Lri::new(1, 50), Lri::new(1, 70)]);
        assert_eq!(sent.len(), 6, "{sent:?}");
        assert_eq!(
            sent.last(),
            Some(&Sent::Idle(Position {
                restart: Lri::new(1, 70),
                committed: Some(Lri::new(1, 61)),
            }))
        );
    }

    #[test]
    fn reaching_the_end_of_the_log_leaves_open_transactions_open() {
        let (result, sent, starts) = run_script(vec![
            (vec![insert(1, 10, 1)], read(11, true)),
            (vec![], read(11, true)),
            (vec![insert(1, 12, 2), commit(1, 13)], read(14, false)),
        ]);
        result.unwrap();
        assert_eq!(
            starts[..3],
            [Lri::new(1, 0), Lri::new(1, 11), Lri::new(1, 11)]
        );
        // While caught up, the restart point stays on the open transaction's
        // first change, and nothing is emitted for it.
        let waiting = || {
            Sent::Idle(Position {
                restart: Lri::new(1, 10),
                committed: None,
            })
        };
        assert_eq!(
            sent,
            [
                waiting(),
                waiting(),
                Sent::Events(vec![1, 2]),
                Sent::Committed(Position {
                    restart: Lri::new(1, 13),
                    committed: Some(Lri::new(1, 13)),
                }),
                Sent::Idle(Position {
                    restart: Lri::new(1, 14),
                    committed: Some(Lri::new(1, 13)),
                }),
            ]
        );
    }

    #[test]
    fn a_read_that_returns_nothing_and_does_not_move_is_an_error() {
        let (result, sent, _) = run_script(vec![
            (vec![insert(1, 10, 1), commit(1, 11)], read(12, false)),
            (vec![], read(12, false)),
        ]);
        let error = format!("{:#}", result.unwrap_err());
        assert!(error.contains("returned nothing from LRI 1:12"), "{error}");
        assert_eq!(sent.len(), 2, "the first transaction is still sent");
    }

    #[test]
    fn a_stalled_sink_stops_reading_instead_of_filling_memory() {
        let mut log = Vec::new();
        for i in 0..1000 {
            log.push(insert(1, 10 + 2 * i, (i % 100) as i32));
            log.push(commit(1, 11 + 2 * i));
        }
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        struct Counting {
            log: FakeLog,
            reads: Arc<std::sync::atomic::AtomicUsize>,
        }
        impl Catalog for Counting {
            fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
                self.log.load(id)
            }

            fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
                Ok(vec![])
            }
        }
        impl LogSource for Counting {
            fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                self.log.read(from, buf)
            }

            fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
                self.log.read_unfiltered(from, buf)
            }
        }
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = Counting {
            log: FakeLog {
                records: log,
                stop: stop.clone(),
                loads: 0,
                dropped: false,
            },
            reads: reads.clone(),
        };
        // Nobody takes messages off the channel, as when the receiver is down.
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let reader = std::thread::spawn({
            let stop = stop.clone();
            move || {
                let start = Position {
                    restart: Lri::new(1, 0),
                    committed: None,
                };
                read_log(&mut source, decoder(), start, &options(1), &stop, tx)
            }
        });
        let began = Instant::now();
        while rx.len() < CHANNEL_CAPACITY {
            assert!(
                began.elapsed() < Duration::from_secs(10),
                "channel never filled"
            );
            std::thread::yield_now();
        }
        drop(rx);
        reader.join().unwrap().unwrap();
        // Each transaction is two reads and two messages. Reading stops once the
        // channel is full, not at the end of the 2000-record log.
        let reads = reads.load(Ordering::Relaxed);
        assert!(reads <= CHANNEL_CAPACITY + 2, "read {reads} times");
        assert!(!stop.load(Ordering::Relaxed), "read to the end of the log");
    }
}
