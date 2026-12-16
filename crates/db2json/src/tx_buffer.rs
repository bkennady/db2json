//! Holds each transaction's changes until it commits.
//!
//! Row images stay as raw bytes here. Decoding waits for the commit, because
//! only then is the catalog guaranteed to show DDL from the same transaction.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::Context;

use crate::lri::Lri;
use crate::parser::{Body, Image, LogRecord, Rid, RowChange, TableId, Tid, Undo};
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub lri: Lri,
    pub table: TableId,
    pub op: Op,
}

#[derive(Debug)]
struct OpenTransaction {
    first_lri: Lri,
    /// The newest entries. Older ones may be in `spill`.
    entries: Vec<Entry>,
    /// Size of `entries`.
    memory: usize,
    spill: Option<Spill>,
}

/// A transaction that has committed, ready to decode.
#[derive(Debug)]
pub struct Transaction {
    pub tid: Tid,
    pub commit_lri: Lri,
    /// Seconds since 1970-01-01 UTC.
    pub commit_time: u32,
    entries: Vec<Entry>,
    spill: Option<Spill>,
}

pub struct TxBuffer {
    open: HashMap<Tid, OpenTransaction>,
    spill: SpillConfig,
}

impl TxBuffer {
    pub fn new(spill: SpillConfig) -> Self {
        Self {
            open: HashMap::new(),
            spill,
        }
    }

    /// Feeds in one log record. Returns a transaction if the record commits one
    /// that has changes.
    pub fn apply(&mut self, record: LogRecord<'_>) -> anyhow::Result<Option<Transaction>> {
        let LogRecord { lri, tid, body } = record;
        match body {
            Body::Commit { time } => {
                return Ok(self.open.remove(&tid).map(|tx| Transaction {
                    tid,
                    commit_lri: lri,
                    commit_time: time,
                    entries: tx.entries,
                    spill: tx.spill,
                }));
            }
            Body::Abort => {
                if let Some(tx) = self.open.remove(&tid) {
                    tracing::debug!(%tid, first = %tx.first_lri, "rolled back");
                }
            }
            Body::Rows { table, changes } => {
                for change in changes {
                    self.push(
                        tid,
                        Entry {
                            lri,
                            table,
                            op: change.into(),
                        },
                    )?;
                }
            }
            Body::Undo { table, undone } => {
                for undo in undone {
                    self.undo(tid, table, undo, lri)?;
                }
            }
            Body::Truncate(table) => self.push(
                tid,
                Entry {
                    lri,
                    table,
                    op: Op::Truncate,
                },
            )?,
            Body::TableAltered(table) => {
                self.push(
                    tid,
                    Entry {
                        lri,
                        table,
                        op: Op::TableAltered,
                    },
                )?;
            }
            Body::NotLogged(table) => tracing::warn!(
                %tid,
                tablespace = table.tablespace,
                object = table.object,
                "NOT LOGGED INITIALLY was activated: changes to this table are missing from the \
                 log until the transaction ends, and will not be captured"
            ),
            Body::CaptureDisabled(table) => tracing::warn!(
                %tid,
                tablespace = table.tablespace,
                object = table.object,
                "DATA CAPTURE was turned off: later changes to this table will not be captured"
            ),
            Body::Ignored => {}
        }
        Ok(None)
    }

    /// Where reading must resume so that no open transaction loses a change.
    pub fn oldest_open(&self) -> Option<Lri> {
        self.open.values().map(|tx| tx.first_lri).min()
    }

    fn push(&mut self, tid: Tid, entry: Entry) -> anyhow::Result<()> {
        let tx = self.open.entry(tid).or_insert_with(|| OpenTransaction {
            first_lri: entry.lri,
            entries: Vec::new(),
            memory: 0,
            spill: None,
        });
        tx.memory += entry.size();
        tx.entries.push(entry);
        if tx.memory > self.spill.threshold {
            tx.spill_entries(&self.spill.dir)?;
        }
        Ok(())
    }

    /// Cancels the change a compensation record undoes. Db2 undoes changes
    /// newest first, so the match is the latest one for that row.
    fn undo(&mut self, tid: Tid, table: TableId, undo: Undo, lri: Lri) -> anyhow::Result<()> {
        let Some(tx) = self.open.get_mut(&tid) else {
            tracing::debug!(%tid, %lri, "undo for a transaction that began before our start");
            return Ok(());
        };
        let matches = |e: &Entry| {
            e.table == table
                && match (&e.op, undo) {
                    (Op::Insert { rid, .. }, Undo::Insert(r))
                    | (Op::Delete { rid, .. }, Undo::Delete(r))
                    | (Op::Update { rid, .. }, Undo::Update(r)) => *rid == r,
                    (
                        Op::Insert { .. }
                        | Op::Delete { .. }
                        | Op::Update { .. }
                        | Op::Truncate
                        | Op::TableAltered,
                        Undo::Insert(_) | Undo::Delete(_) | Undo::Update(_),
                    ) => false,
                }
        };
        loop {
            if let Some(i) = tx.entries.iter().rposition(matches) {
                tx.memory -= tx.entries.remove(i).size();
                return Ok(());
            }
            if !tx.unspill()? {
                tracing::debug!(%tid, %lri, "undo for a change we did not see");
                return Ok(());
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
        spilled
            .into_iter()
            .flatten()
            .chain(self.entries.into_iter().map(Ok))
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
                Op::Truncate | Op::TableAltered => 0,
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
    use crate::parser::testing::{dms, record, row};

    const COMMIT: &[u8] = &[1, 0, 0, 0, 0, 0, 0, 0];

    fn insert(tid: u8, lsn: u64, slot: u8, id: i32) -> Vec<u8> {
        let mut rest = vec![0, 0];
        rest.extend(row(id));
        record(0x4E, tid, lsn, &dms(162, slot, &rest))
    }

    fn undo_insert(tid: u8, lsn: u64, slot: u8) -> Vec<u8> {
        record(0x43, tid, lsn, &dms(110, slot, &[]))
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
                undo_insert(1, 12, 2),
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
        log.extend((30..50).rev().map(|i| undo_insert(1, 200 - i, i as u8)));
        log.push(insert(1, 300, 30, 1000));
        log.push(record(0x84, 1, 301, COMMIT));
        let tx = run(&mut buffer, &log).remove(0);
        assert!(tx.spill.is_some());
        assert!(tx.entries.len() < 5);
        assert_eq!(ids(tx), (0..30).chain([1000]).collect::<Vec<_>>());
    }
}
