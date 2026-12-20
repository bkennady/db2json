//! Holds each transaction's changes until it commits.
//!
//! Row images stay as raw bytes here. Decoding waits for the commit, because
//! only then is the catalog guaranteed to show DDL from the same transaction.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::gaps::GapKind;
use crate::lri::Lri;
use crate::parser::{Body, Image, LogRecord, LogStream, Rid, RowChange, TableId, Tid, Undo};
use crate::spill::Spill;

#[derive(Debug, Clone)]
pub struct SpillConfig {
    /// Bytes a single transaction may hold in memory.
    pub threshold: usize,
    pub dir: PathBuf,
}

impl Default for SpillConfig {
    fn default() -> Self {
        Self {
            threshold: 64 << 20,
            dir: std::env::temp_dir(),
        }
    }
}

/// A copy of [`Image`] that outlives the read buffer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnedImage {
    User(Vec<u8>),
    Overflow(Vec<u8>),
    Pointer(Rid),
    Internal,
    Unknown { kind: u8, format: u8 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Insert {
        rid: Rid,
        new: OwnedImage,
    },
    Delete {
        rid: Rid,
        old: OwnedImage,
    },
    Update {
        rid: Rid,
        old: OwnedImage,
        new: OwnedImage,
    },
    Truncate,
    TableAltered,
    /// Changes to the table are missing from the log. Kept with the transaction,
    /// so that one that rolls back reports nothing.
    Gap(GapKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub lri: Lri,
    /// What a compensation record names the record by.
    pub lso: u64,
    pub table: TableId,
    pub op: Op,
}

/// Identifies a transaction. A transaction runs on one member, so all its
/// records, compensations included, are assumed to be in that member's stream.
/// Not yet confirmed on a pureScale cluster: see `docs/log-format.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct TxKey {
    stream: LogStream,
    tid: Tid,
}

#[derive(Debug)]
struct OpenTransaction {
    first_lri: Lri,
    /// The newest entries. Older ones may be in `spill`.
    entries: Vec<Entry>,
    /// Size of `entries`.
    memory: usize,
    spill: Option<Spill>,
    /// When it truncated a table, if it did.
    truncated: Option<u32>,
}

/// A transaction that has ended, ready to decode. It committed, or it rolled back
/// and truncated a table, which a rollback does not undo.
#[derive(Debug)]
pub struct Transaction {
    pub stream: LogStream,
    pub tid: Tid,
    /// Position of the record that ended it.
    pub commit_lri: Lri,
    /// Seconds since 1970-01-01 UTC.
    pub commit_time: u32,
    /// Only the truncates count.
    rolled_back: bool,
    entries: Vec<Entry>,
    spill: Option<Spill>,
}

pub struct TxBuffer {
    open: HashMap<TxKey, OpenTransaction>,
    /// The LSO of the first record read from each stream.
    first: HashMap<LogStream, u64>,
    spill: SpillConfig,
}

impl TxBuffer {
    pub fn new(spill: SpillConfig) -> Self {
        Self {
            open: HashMap::new(),
            first: HashMap::new(),
            spill,
        }
    }

    /// Feeds in one log record. Returns a transaction if the record ends one that
    /// has changes which last.
    pub fn apply(&mut self, record: LogRecord<'_>) -> anyhow::Result<Option<Transaction>> {
        let LogRecord {
            lri,
            lso,
            stream,
            tid,
            body,
        } = record;
        let key = TxKey { stream, tid };
        self.first.entry(stream).or_insert(lso);
        match body {
            Body::Commit { time } => {
                return Ok(self.open.remove(&key).map(|tx| Transaction {
                    stream,
                    tid,
                    commit_lri: lri,
                    commit_time: time,
                    rolled_back: false,
                    entries: tx.entries,
                    spill: tx.spill,
                }));
            }
            Body::Abort => {
                if let Some(tx) = self.open.remove(&key) {
                    tracing::debug!(%stream, %tid, first = %tx.first_lri, "rolled back");
                    // `TRUNCATE ... IMMEDIATE` stands whatever becomes of its
                    // transaction, so receivers must hear of it.
                    return Ok(tx.truncated.map(|time| Transaction {
                        stream,
                        tid,
                        commit_lri: lri,
                        commit_time: time,
                        rolled_back: true,
                        entries: tx.entries,
                        spill: tx.spill,
                    }));
                }
            }
            Body::Rows { table, changes } => {
                for change in changes {
                    self.push(
                        key,
                        Entry {
                            lri,
                            lso,
                            table,
                            op: change.into(),
                        },
                    )?;
                }
            }
            Body::Undo { table, of, undone } => {
                for undo in undone {
                    if !self.undo(key, table, of, undo)? {
                        tracing::warn!(%stream, %tid, %lri, "undo for a change that was not read");
                        let op = Op::Gap(GapKind::UnmatchedUndo);
                        self.push(
                            key,
                            Entry {
                                lri,
                                lso,
                                table,
                                op,
                            },
                        )?;
                    }
                }
            }
            Body::Truncate { table, time } => {
                self.push(
                    key,
                    Entry {
                        lri,
                        lso,
                        table,
                        op: Op::Truncate,
                    },
                )?;
                if let Some(tx) = self.open.get_mut(&key) {
                    tx.truncated = Some(time);
                }
            }
            Body::TableAltered(table, _) => {
                self.push(
                    key,
                    Entry {
                        lri,
                        lso,
                        table,
                        op: Op::TableAltered,
                    },
                )?;
            }
            Body::Gap { table, kind } => self.push(
                key,
                Entry {
                    lri,
                    lso,
                    table,
                    op: Op::Gap(kind),
                },
            )?,
            Body::Ignored => {}
        }
        Ok(None)
    }

    /// Where reading must resume so that no open transaction loses a change.
    pub fn oldest_open(&self) -> Option<Lri> {
        self.open.values().map(|tx| tx.first_lri).min()
    }

    fn push(&mut self, key: TxKey, entry: Entry) -> anyhow::Result<()> {
        let tx = self.open.entry(key).or_insert_with(|| OpenTransaction {
            first_lri: entry.lri,
            entries: Vec::new(),
            memory: 0,
            spill: None,
            truncated: None,
        });
        tx.memory += entry.size();
        tx.entries.push(entry);
        if tx.memory > self.spill.threshold {
            tx.spill_entries(&self.spill.dir)?;
        }
        Ok(())
    }

    /// Cancels the change a compensation record undoes: the one for that row in the
    /// record at `of`. Returns `false` if it should be here and is not.
    fn undo(
        &mut self,
        key: TxKey,
        table: TableId,
        of: Option<u64>,
        undo: Undo,
    ) -> anyhow::Result<bool> {
        // Made before the first record we read, so never here, and nothing to cancel.
        // Only a transaction that was open when db2json first started has one: a
        // restart goes back to the first change of every open transaction.
        if let (Some(of), Some(&first)) = (of, self.first.get(&key.stream))
            && of < first
        {
            tracing::debug!(stream = %key.stream, tid = %key.tid, "undo for a change before our start");
            return Ok(true);
        }
        let Some(tx) = self.open.get_mut(&key) else {
            return Ok(false);
        };
        // Db2 undoes changes newest first, so the search is short.
        let matches = |e: &Entry| {
            e.table == table
                && of.is_none_or(|lso| lso == e.lso)
                && match (&e.op, undo) {
                    (Op::Insert { rid, .. }, Undo::Insert(r))
                    | (Op::Delete { rid, .. }, Undo::Delete(r))
                    | (Op::Update { rid, .. }, Undo::Update(r)) => *rid == r,
                    // A change Db2 could not expand. Which row it was is not known, so
                    // the gap stays, and says all there is to say.
                    (Op::Gap(GapKind::Dictionary), _) => of.is_some(),
                    (
                        Op::Insert { .. }
                        | Op::Delete { .. }
                        | Op::Update { .. }
                        | Op::Truncate
                        | Op::TableAltered
                        | Op::Gap(_),
                        Undo::Insert(_) | Undo::Delete(_) | Undo::Update(_),
                    ) => false,
                }
        };
        loop {
            if let Some(i) = tx.entries.iter().rposition(matches) {
                if !matches!(tx.entries[i].op, Op::Gap(_)) {
                    tx.memory -= tx.entries.remove(i).size();
                }
                return Ok(true);
            }
            // Entries are in log order, so there is no need to read all of a large
            // transaction back to know that the change is missing.
            let passed = tx.entries.first().is_some_and(|e| Some(e.lso) < of);
            if passed || !tx.unspill()? {
                return Ok(false);
            }
        }
    }
}

impl OpenTransaction {
    /// Moves every entry to disk.
    fn spill_entries(&mut self, dir: &Path) -> anyhow::Result<()> {
        let spill = match &mut self.spill {
            Some(spill) => spill,
            none => {
                tracing::info!(dir = %dir.display(), "large transaction: spilling to disk");
                none.insert(Spill::new(dir)?)
            }
        };
        spill
            .append(&self.entries)
            .context("writing to the spill file")?;
        self.entries = Vec::new();
        self.memory = 0;
        Ok(())
    }

    /// Brings the newest spilled entries back, if there are any.
    fn unspill(&mut self) -> anyhow::Result<bool> {
        let Some(spill) = &mut self.spill else {
            return Ok(false);
        };
        let Some(mut entries) = spill.pop().context("reading the spill file")? else {
            return Ok(false);
        };
        self.memory += entries.iter().map(Entry::size).sum::<usize>();
        entries.append(&mut self.entries);
        self.entries = entries;
        Ok(true)
    }
}

impl Transaction {
    /// The surviving changes, in log order.
    pub fn into_ops(self) -> impl Iterator<Item = anyhow::Result<Entry>> {
        let spilled = self.spill.map(|spill| {
            spill
                .into_entries()
                .map(|entry| entry.context("reading the spill file"))
        });
        let rolled_back = self.rolled_back;
        spilled
            .into_iter()
            .flatten()
            .chain(self.entries.into_iter().map(Ok))
            .filter(move |entry| {
                !rolled_back || entry.as_ref().map_or(true, |e| e.op == Op::Truncate)
            })
    }
}

impl Op {
    /// Whether this is only Db2's own bookkeeping.
    pub fn is_internal(&self) -> bool {
        match self {
            Self::Insert { new: image, .. }
            | Self::Delete { old: image, .. }
            | Self::Update { new: image, .. } => *image == OwnedImage::Internal,
            Self::Truncate | Self::TableAltered | Self::Gap(_) => false,
        }
    }
}

impl Entry {
    /// Approximate memory use.
    fn size(&self) -> usize {
        let bytes = |image: &OwnedImage| match image {
            OwnedImage::User(b) | OwnedImage::Overflow(b) => b.len(),
            OwnedImage::Pointer(_) | OwnedImage::Internal | OwnedImage::Unknown { .. } => 0,
        };
        size_of::<Self>()
            + match &self.op {
                Op::Insert { new, .. } => bytes(new),
                Op::Delete { old, .. } => bytes(old),
                Op::Update { old, new, .. } => bytes(old) + bytes(new),
                Op::Truncate | Op::TableAltered | Op::Gap(_) => 0,
            }
    }
}

impl From<RowChange<'_>> for Op {
    fn from(change: RowChange<'_>) -> Self {
        match change {
            RowChange::Insert { rid, new } => Self::Insert {
                rid,
                new: new.into(),
            },
            RowChange::Delete { rid, old } => Self::Delete {
                rid,
                old: old.into(),
            },
            RowChange::Update { rid, old, new } => Self::Update {
                rid,
                old: old.into(),
                new: new.into(),
            },
        }
    }
}

impl From<Image<'_>> for OwnedImage {
    fn from(image: Image<'_>) -> Self {
        match image {
            Image::User(bytes) => Self::User(bytes.to_vec()),
            Image::Overflow(bytes) => Self::Overflow(bytes.to_vec()),
            Image::Pointer(rid) => Self::Pointer(rid),
            Image::Internal => Self::Internal,
            Image::Unknown { kind, format } => Self::Unknown { kind, format },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::records;
    use crate::parser::testing::{compensation, dms, record, record_on, row};

    const COMMIT: &[u8] = &[1, 0, 0, 0, 0, 0, 0, 0];

    fn insert(tid: u8, lsn: u64, slot: u8, id: i32) -> Vec<u8> {
        let mut rest = vec![0, 0];
        rest.extend(row(id));
        record(0x4E, tid, lsn, &dms(162, slot, &rest))
    }

    /// Undoes the insert at `of`.
    fn undo_insert(tid: u8, lsn: u64, of: u64, slot: u8) -> Vec<u8> {
        compensation(0, tid, lsn, of, &dms(110, slot, &[]))
    }

    fn run(buffer: &mut TxBuffer, log: &[Vec<u8>]) -> Vec<Transaction> {
        let bytes = log.concat();
        records(&bytes)
            .filter_map(|r| buffer.apply(r.unwrap()).unwrap())
            .collect()
    }

    fn ids(tx: Transaction) -> Vec<i32> {
        tx.into_ops()
            .map(|op| match op.unwrap().op {
                Op::Insert {
                    new: OwnedImage::User(b),
                    ..
                } => i32::from_le_bytes(b[8..12].try_into().unwrap()),
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    fn insert_on(stream: u16, tid: u8, lsn: u64, slot: u8, id: i32) -> Vec<u8> {
        let mut rest = vec![0, 0];
        rest.extend(row(id));
        record_on(stream, 0x4E, tid, lsn, &dms(162, slot, &rest))
    }

    #[test]
    fn same_tid_on_two_streams_are_separate_transactions() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert_on(0, 1, 10, 1, 100),
                insert_on(1, 1, 11, 1, 200),
                // Undoes stream 1's insert into slot 1, not stream 0's.
                compensation(1, 1, 12, 11, &dms(110, 1, &[])),
                insert_on(1, 1, 13, 2, 201),
                record_on(0, 0x84, 1, 14, COMMIT),
                record_on(1, 0x84, 1, 15, COMMIT),
            ],
        );
        let streams: Vec<_> = out.iter().map(|tx| tx.stream).collect();
        assert_eq!(streams, [LogStream(0), LogStream(1)]);
        assert_eq!(
            out.into_iter().map(ids).collect::<Vec<_>>(),
            [vec![100], vec![201]]
        );
    }

    #[test]
    fn commit_on_one_stream_leaves_the_other_open() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert_on(0, 1, 10, 1, 100),
                insert_on(1, 1, 11, 1, 200),
                record_on(1, 0x84, 1, 12, COMMIT),
                // An abort on stream 1 must not touch stream 0's transaction.
                insert_on(1, 1, 13, 2, 201),
                record_on(1, 0x41, 1, 14, &[]),
            ],
        );
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![200]]);
        assert_eq!(buffer.oldest_open(), Some(Lri::new(1, 10)));
    }

    #[test]
    fn interleaved_transactions_come_out_in_commit_order() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert(1, 10, 1, 100),
                insert(2, 11, 2, 200),
                insert(1, 12, 3, 101),
                record(0x84, 2, 13, COMMIT),
                record(0x84, 1, 14, COMMIT),
            ],
        );
        assert_eq!(
            out.into_iter().map(ids).collect::<Vec<_>>(),
            [vec![200], vec![100, 101]]
        );
    }

    #[test]
    fn rollback_discards_everything() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [insert(1, 10, 1, 100), record(0x41, 1, 11, &[0, 0])];
        assert!(run(&mut buffer, &log).is_empty());
        assert_eq!(buffer.oldest_open(), None);
    }

    #[test]
    fn rollback_to_savepoint_discards_only_what_followed_it() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert(1, 10, 1, 100),
                insert(1, 11, 2, 101),
                undo_insert(1, 12, 11, 2),
                // The slot is free again, so the next insert reuses it.
                insert(1, 13, 2, 102),
                record(0x84, 1, 14, COMMIT),
            ],
        );
        assert_eq!(
            out.into_iter().map(ids).collect::<Vec<_>>(),
            [vec![100, 102]]
        );
    }

    fn ops(tx: Transaction) -> Vec<Op> {
        tx.into_ops().map(|entry| entry.unwrap().op).collect()
    }

    #[test]
    fn an_undo_that_matches_no_change_is_a_gap() {
        let row_7 = || insert(1, 10, 7, 100);
        for (why, undo) in [
            // Both name a record that was read past, though row 7 has a change.
            ("another record", undo_insert(1, 13, 12, 7)),
            ("another row", undo_insert(1, 13, 10, 8)),
            (
                "another operation",
                compensation(0, 1, 13, 10, &dms(111, 7, &[])),
            ),
            ("another transaction", undo_insert(2, 13, 10, 7)),
        ] {
            // Once in memory, and once with everything written to disk as it arrives.
            for threshold in [1 << 20, 0] {
                let mut buffer = TxBuffer::new(SpillConfig {
                    threshold,
                    ..SpillConfig::default()
                });
                let log = [
                    row_7(),
                    undo.clone(),
                    record(0x84, 1, 14, COMMIT),
                    record(0x84, 2, 15, COMMIT),
                ];
                let seen: Vec<_> = run(&mut buffer, &log).into_iter().flat_map(ops).collect();
                let [Op::Insert { .. }, Op::Gap(GapKind::UnmatchedUndo)] = seen[..] else {
                    panic!("{why}, threshold {threshold}: {seen:?}");
                };
            }
        }
    }

    #[test]
    fn an_unmatched_undo_in_a_transaction_that_rolls_back_is_forgotten() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [
            insert(1, 10, 1, 100),
            undo_insert(1, 12, 11, 2),
            record(0x41, 1, 13, &[]),
        ];
        assert!(run(&mut buffer, &log).is_empty());
        assert_eq!(buffer.oldest_open(), None);
    }

    #[test]
    fn an_undo_of_a_change_from_before_the_start_is_not_a_gap() {
        // The transaction was open when reading began, at 10. One whose changes were
        // all made before that is not in the buffer at all.
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert(1, 10, 1, 100),
                insert(1, 11, 2, 101),
                undo_insert(1, 12, 11, 2),
                undo_insert(1, 13, 9, 1),
                undo_insert(2, 14, 8, 3),
                record(0x84, 2, 15, COMMIT),
                record(0x84, 1, 16, COMMIT),
            ],
        );
        // Not the insert of row 1 that was read: the undo names an earlier record.
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![100]]);
    }

    #[test]
    fn a_transaction_open_at_the_start_still_needs_the_changes_made_since() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [
            insert(2, 10, 1, 100),
            // Transaction 1 began before this, but the record at 11 did not.
            undo_insert(1, 12, 11, 2),
            record(0x84, 1, 13, COMMIT),
        ];
        let seen: Vec<_> = run(&mut buffer, &log).into_iter().flat_map(ops).collect();
        assert_eq!(seen, [Op::Gap(GapKind::UnmatchedUndo)]);
    }

    #[test]
    fn each_stream_has_a_start_of_its_own() {
        // LSOs are counted per stream, so stream 1's 5 is not before stream 0's 10.
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [
            insert_on(0, 1, 10, 1, 100),
            insert_on(1, 1, 4, 1, 200),
            compensation(1, 1, 6, 5, &dms(110, 2, &[])),
            record_on(1, 0x84, 1, 7, COMMIT),
        ];
        let seen: Vec<_> = run(&mut buffer, &log).into_iter().flat_map(ops).collect();
        assert!(matches!(
            seen[..],
            [Op::Insert { .. }, Op::Gap(GapKind::UnmatchedUndo)]
        ));
    }

    #[test]
    fn undoing_a_change_db2_could_not_expand_leaves_its_one_gap() {
        let mut unreadable = insert(1, 10, 1, 100);
        unreadable[52..56].copy_from_slice(&(-204i32).to_le_bytes());
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [
            unreadable,
            undo_insert(1, 11, 10, 1),
            record(0x84, 1, 12, COMMIT),
        ];
        let seen: Vec<_> = run(&mut buffer, &log).into_iter().flat_map(ops).collect();
        assert_eq!(seen, [Op::Gap(GapKind::Dictionary)]);
    }

    #[test]
    fn resume_point_is_the_oldest_open_transaction() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [
            insert(1, 10, 1, 1),
            insert(2, 11, 2, 2),
            record(0x84, 2, 12, COMMIT),
        ];
        assert_eq!(run(&mut buffer, &log).len(), 1);
        assert_eq!(buffer.oldest_open(), Some(Lri::new(1, 10)));
    }

    #[test]
    fn ddl_transactions_commit_too() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[insert(1, 10, 1, 7), record(0x8A, 1, 11, COMMIT)],
        );
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![7]]);
    }

    #[test]
    fn every_kind_of_commit_releases_the_transaction() {
        // Normal, MPP subordinate, MPP coordinator and heuristic commit.
        for kind in 0x84..=0x87 {
            let mut buffer = TxBuffer::new(SpillConfig::default());
            let out = run(
                &mut buffer,
                &[insert(1, 10, 1, 7), record(kind, 1, 11, COMMIT)],
            );
            assert_eq!(
                out.into_iter().map(ids).collect::<Vec<_>>(),
                [vec![7]],
                "{kind:#06x}"
            );
            assert_eq!(buffer.oldest_open(), None);
        }
    }

    #[test]
    fn heuristic_abort_discards_everything() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [insert(1, 10, 1, 100), record(0x49, 1, 11, &[0, 0])];
        assert!(run(&mut buffer, &log).is_empty());
        assert_eq!(buffer.oldest_open(), None);
    }

    #[test]
    fn a_prepared_transaction_waits_for_its_commit() {
        // 0x7C is the XA prepare record. It ends nothing.
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let log = [insert(1, 10, 1, 7), record(0x7C, 1, 11, &[0; 8])];
        assert!(run(&mut buffer, &log).is_empty());
        assert_eq!(buffer.oldest_open(), Some(Lri::new(1, 10)));
        let out = run(&mut buffer, &[record(0x84, 1, 12, COMMIT)]);
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![7]]);
    }

    #[test]
    fn a_pending_list_after_a_commit_does_not_emit_twice() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let out = run(
            &mut buffer,
            &[
                insert(1, 10, 1, 7),
                record(0x84, 1, 11, COMMIT),
                record(0x8A, 1, 12, COMMIT),
            ],
        );
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![7]]);
    }

    #[test]
    fn records_we_do_not_use_change_nothing() {
        // Types the parser does not know, among them transaction manager
        // bookkeeping such as XA prepare (0x7C) and global pending list (0x51).
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let mut log = vec![insert(1, 10, 1, 7)];
        for (i, kind) in [0x0042, 0x0051, 0x007C, 0x0089, 0x00FF, 0x1234]
            .into_iter()
            .enumerate()
        {
            log.push(record(kind, 1, 11 + i as u64, &[0; 16]));
        }
        log.push(record(0x84, 1, 30, COMMIT));
        let out = run(&mut buffer, &log);
        assert_eq!(out.into_iter().map(ids).collect::<Vec<_>>(), [vec![7]]);
    }

    #[test]
    fn a_gap_in_a_transaction_that_rolls_back_is_forgotten() {
        let mut buffer = TxBuffer::new(SpillConfig::default());
        let gap = |tid, lsn| {
            // DOM function 12, NOT LOGGED INITIALLY, as captured.
            let body = [4, 12, 4, 0, 27, 0, 4, 0, 27, 0, 0, 0];
            record(0x4E, tid, lsn, &body)
        };
        let log = [gap(1, 10), record(0x41, 1, 11, &[0, 0]), gap(2, 12)];
        assert!(run(&mut buffer, &log).is_empty());
        let out = run(&mut buffer, &[record(0x84, 2, 13, COMMIT)]);
        let ops: Vec<_> = out
            .into_iter()
            .flat_map(Transaction::into_ops)
            .map(|op| op.unwrap().op)
            .collect();
        assert_eq!(ops, [Op::Gap(GapKind::NotLogged)]);
    }

    fn truncate(tid: u8, lsn: u64) -> Vec<u8> {
        let body = [4, 11, 2, 0, 4, 0, 2, 0, 4, 0, 0, 0, 9, 0, 0, 0];
        record(0x4E, tid, lsn, &body)
    }

    #[test]
    fn only_the_truncates_of_a_rolled_back_transaction_last() {
        // Once in memory, and once with everything written to disk as it arrives.
        for threshold in [1 << 20, 0] {
            let mut buffer = TxBuffer::new(SpillConfig {
                threshold,
                ..SpillConfig::default()
            });
            let out = run(
                &mut buffer,
                &[
                    truncate(1, 10),
                    insert(1, 11, 1, 100),
                    insert(1, 12, 2, 200),
                    undo_insert(1, 13, 12, 2),
                    record(0x41, 1, 14, &[]),
                    insert(1, 15, 1, 300),
                    record(0x41, 1, 16, &[]),
                ],
            );
            let [tx] = <[_; 1]>::try_from(out).unwrap();
            assert_eq!(tx.commit_lri, Lri::new(1, 14));
            assert_eq!(tx.commit_time, 9);
            let ops: Vec<_> = tx.into_ops().map(|op| op.unwrap().op).collect();
            assert_eq!(ops, [Op::Truncate], "threshold {threshold}");
            assert_eq!(buffer.oldest_open(), None);
        }
    }

    #[test]
    fn a_gap_survives_being_spilled_to_disk() {
        let config = SpillConfig {
            threshold: 400,
            dir: std::env::temp_dir(),
        };
        let mut buffer = TxBuffer::new(config);
        let mut log: Vec<_> = (0..20)
            .map(|i| insert(1, 10 + i, i as u8, i as i32))
            .collect();
        // LOAD start, as captured: LD01 and the table.
        log.push(record(0x4A, 1, 40, b"LD01\x02\x00\x04\x00"));
        log.extend((20..40).map(|i| insert(1, 30 + i, i as u8, i as i32)));
        log.push(record(0x84, 1, 100, COMMIT));
        let tx = run(&mut buffer, &log).remove(0);
        assert!(tx.spill.is_some());
        let ops: Vec<_> = tx.into_ops().map(|op| op.unwrap().op).collect();
        assert_eq!(ops.len(), 41);
        assert_eq!(ops[20], Op::Gap(GapKind::Load));
        assert!(ops.iter().filter(|op| matches!(op, Op::Gap(_))).count() == 1);
    }

    #[test]
    fn spilled_rows_survive_the_round_trip() {
        // Room for about three entries, so this spills many times over.
        let config = SpillConfig {
            threshold: 400,
            dir: std::env::temp_dir(),
        };
        let mut buffer = TxBuffer::new(config);
        let mut log: Vec<_> = (0..50)
            .map(|i| insert(1, 10 + i, i as u8, i as i32))
            .collect();
        // Undoing 20 changes reaches back through several spills.
        log.extend(
            (30..50)
                .rev()
                .map(|i| undo_insert(1, 200 - i, 10 + i, i as u8)),
        );
        log.push(insert(1, 300, 30, 1000));
        log.push(record(0x84, 1, 301, COMMIT));
        let tx = run(&mut buffer, &log).remove(0);
        assert!(tx.spill.is_some());
        assert!(tx.entries.len() < 5);
        assert_eq!(ids(tx), (0..30).chain([1000]).collect::<Vec<_>>());
    }
}
