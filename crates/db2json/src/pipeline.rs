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
use crate::event::ChangeEvent;
use crate::lri::Lri;
use crate::parser;
use crate::schema::Catalog;
use crate::sink::{EventSink, SinkError};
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
}

enum Message {
    /// Part of a committed transaction.
    Events(Vec<ChangeEvent>),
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
    let mut buf = Vec::new();
    let mut next = start.restart;
    let mut committed = start.committed;

    while !stop.load(Ordering::Relaxed) {
        let read = source.read(next, &mut buf)?;
        for record in parser::records(&buf) {
            let record = record.with_context(|| format!("parsing the log after LRI {next}"))?;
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
            let decoded = decoder.decode(tx, source, &mut |event| {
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
            let restart = transactions.oldest_open().unwrap_or(commit_lri);
            let done = Message::Committed(Position { restart, committed });
            if (!chunk.is_empty() && out.blocking_send(Message::Events(chunk)).is_err())
                || out.blocking_send(done).is_err()
            {
                return Ok(());
            }
        }
        next = read.next;
        if read.at_end {
            let restart = transactions.oldest_open().unwrap_or(next);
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
    let mut pending: Vec<ChangeEvent> = Vec::new();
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
    use crate::parser::TableId;
    use crate::parser::testing::{dms, record, row};
    use crate::schema::{Column, ColumnType, SchemaCache, TableSchema};

    /// Serves one record per read, then reports the end of the log.
    struct FakeLog {
        records: Vec<(Lri, Vec<u8>)>,
        stop: Arc<AtomicBool>,
        /// How many times a table definition was asked for.
        loads: usize,
    }

    impl Catalog for FakeLog {
        fn load(&mut self, _: TableId) -> anyhow::Result<Option<TableSchema>> {
            self.loads += 1;
            let ty = ColumnType::Integer;
            let columns = vec![Column {
                name: "ID".into(),
                ty,
                nullable: false,
            }];
            Ok(Some(TableSchema {
                schema: "S".into(),
                name: "T".into(),
                columns,
            }))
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
    }

    #[derive(Clone, Default)]
    struct Collect {
        ids: Arc<Mutex<Vec<i64>>>,
        fail_after: Option<usize>,
    }

    #[async_trait]
    impl EventSink for Collect {
        async fn send_batch(&mut self, events: &[ChangeEvent]) -> Result<(), SinkError> {
            let mut ids = self.ids.lock().unwrap();
            if self.fail_after.is_some_and(|n| ids.len() >= n) {
                return Err(SinkError::Interrupted);
            }
            ids.extend(
                events
                    .iter()
                    .map(|e| e.after.as_ref().unwrap()["ID"].as_i64().unwrap()),
            );
            Ok(())
        }
    }

    fn insert(tid: u8, lsn: u64, id: i32) -> (Lri, Vec<u8>) {
        let mut rest = vec![0, 0];
        rest.extend(row(id));
        (
            Lri::new(1, lsn),
            record(0x4E, tid, lsn, &dms(162, id as u8, &rest)),
        )
    }

    fn commit(tid: u8, lsn: u64) -> (Lri, Vec<u8>) {
        (Lri::new(1, lsn), record(0x84, tid, lsn, &[0; 8]))
    }

    fn decoder() -> Decoder {
        Decoder {
            database: "DB".into(),
            filter: TableFilter::default(),
            on_error: OnDecodeError::Halt,
            schemas: SchemaCache::default(),
        }
    }

    fn options(batch_size: usize) -> Options {
        Options {
            poll_interval: Duration::ZERO,
            batch_size,
            spill: SpillConfig::default(),
        }
    }

    fn run_log(
        records: &[(Lri, Vec<u8>)],
        store: &std::path::Path,
        fail_after: Option<usize>,
        batch_size: usize,
    ) -> Vec<i64> {
        let checkpoints = CheckpointStore::new(store, "DB");
        let start = checkpoints.load().unwrap().unwrap_or(Position {
            restart: Lri::new(1, 0),
            committed: None,
        });
        let sink = Collect {
            fail_after,
            ..Default::default()
        };
        let ids = sink.ids.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let mut source = FakeLog {
            records: records.to_vec(),
            stop: stop.clone(),
            loads: 0,
        };
        let runtime = Runtime::new().unwrap();
        run(
            &runtime,
            &mut source,
            decoder(),
            Box::new(sink),
            checkpoints,
            start,
            &options(batch_size),
            &stop,
        )
        .unwrap();
        let ids = ids.lock().unwrap();
        ids.clone()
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
}
