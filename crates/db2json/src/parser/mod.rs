//! Turns a `db2ReadLog` buffer into typed log records.
//!
//! Layouts are described in `docs/log-format.md`. They come from IBM's "Db2 log
//! records" documentation, corrected against bytes captured from Db2 12.1.

pub mod cursor;
pub mod dms_row;
pub mod header;

pub use header::{Header, RecordType, Tid};

use crate::lri::Lri;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ParseError {
    #[error("truncated: wanted {wanted} bytes at offset {at}, buffer has {available}")]
    Truncated {
        at: usize,
        wanted: usize,
        available: usize,
    },
    #[error("malformed log record: {0}")]
    Malformed(String),
    #[error("Db2 could not decompress a row image (sqlcode {0})")]
    Decompression(i32),
}

/// Size of the `db2ReadLogFilterData` prefix: two 24-byte LRIs, the record
/// length and an sqlcode.
pub const FILTER_DATA_LEN: usize = 56;

/// Physical table object: table space ID and object ID.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub struct TableId {
    pub tablespace: u16,
    pub object: u16,
}

/// Row identifier: page and slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Rid(pub [u8; 6]);

/// What a logged row slot holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Image<'a> {
    /// A row stored at its home slot.
    User(&'a [u8]),
    /// A row that outgrew its page and lives away from its home slot.
    Overflow(&'a [u8]),
    /// The stub left at the home slot, naming where the row went.
    Pointer(Rid),
    /// Db2's own bookkeeping (table descriptors, free space maps).
    Internal,
    /// Not a kind of row we know. An error if the table is one we emit.
    Unknown { kind: u8, format: u8 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChange<'a> {
    Insert {
        rid: Rid,
        new: Image<'a>,
    },
    Delete {
        rid: Rid,
        old: Image<'a>,
    },
    Update {
        rid: Rid,
        old: Image<'a>,
        new: Image<'a>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Undo {
    Insert(Rid),
    Delete(Rid),
    Update(Rid),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body<'a> {
    Commit {
        /// Seconds since 1970-01-01 UTC.
        time: u32,
    },
    Abort,
    /// One change, except for "insert multiple records" which carries several.
    Rows {
        table: TableId,
        changes: Vec<RowChange<'a>>,
    },
    Undo {
        table: TableId,
        /// In the order the changes must be undone.
        undone: Vec<Undo>,
    },
    Truncate(TableId),
    /// The table's definition may have changed.
    TableAltered(TableId),
    /// Changes to this table stop being logged until the transaction ends.
    NotLogged(TableId),
    /// `DATA CAPTURE NONE`: later changes to this table are not logged for us.
    CaptureDisabled(TableId),
    Ignored,
}

#[derive(Debug, Clone)]
pub struct LogRecord<'a> {
    pub lri: Lri,
    pub tid: Tid,
    pub body: Body<'a>,
}

/// Iterates over the records in a buffer filled with the log filter on.
pub fn records(buf: &[u8]) -> Records<'_> {
    Records { rest: buf }
}

pub struct Records<'a> {
    rest: &'a [u8],
}

impl<'a> Iterator for Records<'a> {
    type Item = Result<LogRecord<'a>, ParseError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let parsed = parse_one(self.rest);
        self.rest = match parsed {
            Ok((_, rest)) => rest,
            // Record boundaries are lost after a framing error.
            Err(_) => &[],
        };
        Some(parsed.map(|(record, _)| record))
    }
}

/// Parses the first record, and returns it with the bytes that follow it.
fn parse_one(buf: &[u8]) -> Result<(LogRecord<'_>, &[u8]), ParseError> {
    let lri_type = cursor::u64(buf, 0)?;
    if lri_type != 1 {
        return Err(ParseError::Malformed(format!(
            "expected a type 1 LRI, got type {lri_type}"
        )));
    }
    let lri = Lri::new(cursor::u64(buf, 8)?, cursor::u64(buf, 16)?);
    let sqlcode = cursor::i32(buf, 52)?;
    if sqlcode != 0 {
        return Err(ParseError::Decompression(sqlcode));
    }
    let record = cursor::rest(buf, FILTER_DATA_LEN)?;
    let header = Header::parse(record)?;
    let body = cursor::bytes(record, header.body, header.len - header.body)?;
    let body = match header.kind {
        RecordType::Commit => Body::Commit {
            time: cursor::u32(body, 0)?,
        },
        RecordType::Abort => Body::Abort,
        RecordType::Normal => parse_normal(body)?,
        RecordType::Compensation => parse_compensation(body)?,
        RecordType::Other(_) => Body::Ignored,
    };
    Ok((
        LogRecord {
            lri,
            tid: header.tid,
            body,
        },
        cursor::rest(record, header.len)?,
    ))
}

/// Data Manager component IDs.
const DMS: u8 = 1;
const DOM: u8 = 4;

fn table_id(buf: &[u8], at: usize) -> Result<TableId, ParseError> {
    Ok(TableId {
        tablespace: cursor::u16(buf, at)?,
        object: cursor::u16(buf, at + 2)?,
    })
}

fn rid(buf: &[u8], at: usize) -> Result<Rid, ParseError> {
    let mut out = [0; 6];
    out.copy_from_slice(cursor::bytes(buf, at, 6)?);
    Ok(Rid(out))
}

fn parse_normal(body: &[u8]) -> Result<Body<'_>, ParseError> {
    match (cursor::u8(body, 0)?, cursor::u8(body, 1)?) {
        (DMS, function) => parse_dms(function, body),
        (DOM, function) => {
            // Bytes 2..6 name the object acted on, 6..10 the table owning it.
            let table = table_id(body, 6)?;
            let is_table_data = cursor::u8(body, 10)? == 0;
            Ok(match function {
                11 if is_table_data => Body::Truncate(table),
                12 => Body::NotLogged(table),
                // Drop, reorg and create table.
                4 | 35 | 101 => Body::TableAltered(table),
                _ => Body::Ignored,
            })
        }
        _ => Ok(Body::Ignored),
    }
}

fn parse_dms(function: u8, body: &[u8]) -> Result<Body<'_>, ParseError> {
    let table = table_id(body, 2)?;
    let one = |change| {
        Ok(Body::Rows {
            table,
            changes: vec![change],
        })
    };
    match function {
        162 => one(RowChange::Insert {
            rid: rid(body, 12)?,
            new: image(body, 20)?.0,
        }),
        161 => one(RowChange::Delete {
            rid: rid(body, 12)?,
            old: image(body, 20)?.0,
        }),
        // "To empty page" variants, used by MDC and ITC tables.
        165 => one(RowChange::Insert {
            rid: rid(body, 12)?,
            new: image(body, 26)?.0,
        }),
        164 => one(RowChange::Delete {
            rid: rid(body, 12)?,
            old: image(body, 26)?.0,
        }),
        163 => {
            let (old, old_len) = image(body, 20)?;
            let second = 20 + old_len;
            if cursor::bytes(body, second, 2)? != [DMS, 163] {
                return Err(ParseError::Malformed(
                    "update record has no second half".into(),
                ));
            }
            let (new, _) = image(body, second + 20)?;
            one(RowChange::Update {
                rid: rid(body, 12)?,
                old,
                new,
            })
        }
        167 => {
            let count = cursor::u16(body, 8)?;
            let mut at = 20;
            let mut changes = Vec::with_capacity(count.into());
            for _ in 0..count {
                let (new, len) = image(body, at + 8)?;
                changes.push(RowChange::Insert {
                    rid: rid(body, at)?,
                    new,
                });
                at += 8 + len;
            }
            Ok(Body::Rows { table, changes })
        }
        // Add/drop/alter column and rename, with their undo counterparts.
        102 | 104 | 113 | 115 | 116 | 119 | 122 | 123 | 169 | 170 => Ok(Body::TableAltered(table)),
        124 => {
            const PROPAGATION: u64 = 1;
            let (changed, values) = (cursor::u64(body, 6)?, cursor::u64(body, 14)?);
            let disabled = changed & PROPAGATION != 0 && values & PROPAGATION == 0;
            Ok(if disabled {
                Body::CaptureDisabled(table)
            } else {
                Body::Ignored
            })
        }
        _ => Ok(Body::Ignored),
    }
}

fn parse_compensation(body: &[u8]) -> Result<Body<'_>, ParseError> {
    if cursor::u8(body, 0)? != DMS {
        return Ok(Body::Ignored);
    }
    let table = table_id(body, 2)?;
    let one = |undo| {
        Ok(Body::Undo {
            table,
            undone: vec![undo],
        })
    };
    match cursor::u8(body, 1)? {
        110 | 131 => one(Undo::Insert(rid(body, 12)?)),
        111 | 166 => one(Undo::Delete(rid(body, 12)?)),
        112 => one(Undo::Update(rid(body, 12)?)),
        168 => {
            let count = usize::from(cursor::u16(body, 8)?);
            let undone = (0..count)
                .rev()
                .map(|i| Ok(Undo::Insert(rid(body, 20 + i * 8)?)))
                .collect::<Result<_, ParseError>>()?;
            Ok(Body::Undo { table, undone })
        }
        _ => Ok(Body::Ignored),
    }
}

/// Reads the row record at `at` and returns it with its length.
///
/// The length comes from the row's own header. The length in the enclosing DMS
/// record is the *compressed* size when row compression is on, while the image
/// handed to us is already expanded.
fn image(body: &[u8], at: usize) -> Result<(Image<'_>, usize), ParseError> {
    const MOVED: u8 = 0x02;
    const OVERFLOW: u8 = 0x04;

    let len = usize::from(cursor::u16(body, at + 2)?);
    let row = cursor::bytes(body, at, len)?;
    let kind = cursor::u8(row, 0)?;
    let image = if kind & MOVED != 0 {
        Image::Pointer(rid(row, 4)?)
    } else {
        let format = cursor::u8(row, 4)?;
        match format & !dms_row::EXTENDED {
            dms_row::STANDARD | dms_row::VALUE_COMPRESSED if kind & OVERFLOW != 0 => {
                Image::Overflow(row)
            }
            dms_row::STANDARD | dms_row::VALUE_COMPRESSED if kind & !0x10 == 0 => Image::User(row),
            0 if format == 0 => Image::Internal,
            _ => Image::Unknown { kind, format },
        }
    };
    Ok((image, len))
}

#[cfg(test)]
pub(crate) mod testing {
    //! Builds log records byte by byte, for cases no capture covers.

    pub fn record(kind: u16, tid: u8, lsn: u64, body: &[u8]) -> Vec<u8> {
        let header_len = if kind == 0x43 { 64 } else { 40 };
        let mut out = Vec::new();
        for part in [1, 1, lsn, 2, 0, lsn] {
            out.extend(u64::to_le_bytes(part));
        }
        let len = (header_len + body.len()) as u32;
        out.extend(len.to_le_bytes());
        out.extend(0i32.to_le_bytes());
        out.extend(len.to_le_bytes());
        out.extend(kind.to_le_bytes());
        out.extend(2u16.to_le_bytes());
        out.extend([0; 24]);
        out.extend([0, 0, 0, 0, 0, tid, 0, 0]);
        out.resize(out.len() + header_len - 40, 0);
        out.extend(body);
        out
    }

    /// A one-column (`INTEGER NOT NULL`) row.
    pub fn row(id: i32) -> Vec<u8> {
        let mut out = vec![0, 0, 12, 0, 1, 0, 4, 0];
        out.extend(id.to_le_bytes());
        out
    }

    pub fn dms(function: u8, slot: u8, rest: &[u8]) -> Vec<u8> {
        let mut out = vec![
            1, function, 2, 0, 4, 0, 0, 0, 0, 0, 0, 0, slot, 0, 0, 0, 0, 0,
        ];
        out.extend(rest);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::testing::{dms, record, row};
    use super::*;

    const TABLE: TableId = TableId {
        tablespace: 2,
        object: 4,
    };

    #[test]
    fn multi_insert_yields_every_row() {
        let mut body = vec![
            1, 167, 2, 0, 4, 0, 0, 0, 2, 0, 0, 0, 24, 0, 0, 0, 0, 0, 0, 0,
        ];
        for slot in [7, 8] {
            body.extend([slot, 0, 0, 0, 0, 0, 0, 0]);
            body.extend(row(slot.into()));
        }
        let buf = record(0x4E, 1, 10, &body);
        let parsed = records(&buf).next().unwrap().unwrap();
        let Body::Rows { table, changes } = parsed.body else {
            panic!("not rows")
        };
        assert_eq!(table, TABLE);
        assert_eq!(changes.len(), 2);
        assert!(matches!(
            changes[1],
            RowChange::Insert {
                rid: Rid([8, ..]),
                ..
            }
        ));
    }

    #[test]
    fn multi_insert_is_undone_in_reverse() {
        let mut body = vec![1, 168, 2, 0, 4, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        body.extend([7, 0, 0, 0, 0, 0, 0, 0]);
        body.extend([8, 0, 0, 0, 0, 0, 0, 0]);
        let buf = record(0x43, 1, 10, &body);
        let Body::Undo { undone, .. } = records(&buf).next().unwrap().unwrap().body else {
            panic!("not an undo")
        };
        assert!(matches!(
            undone[..],
            [Undo::Insert(Rid([8, ..])), Undo::Insert(Rid([7, ..]))]
        ));
    }

    #[test]
    fn truncation_at_any_byte_is_an_error_not_a_panic() {
        let mut body = dms(162, 1, &[0, 0]);
        body.extend(row(42));
        let buf = record(0x4E, 1, 10, &body);
        assert!(records(&buf).next().unwrap().is_ok());
        for cut in 1..buf.len() {
            assert!(
                records(&buf[..cut]).next().unwrap().is_err(),
                "cut at {cut}"
            );
        }
    }

    #[test]
    fn turning_data_capture_off_is_noticed() {
        let table = TableId {
            tablespace: 2,
            object: 4,
        };
        for (value, expected) in [(0, Body::CaptureDisabled(table)), (1, Body::Ignored)] {
            // As captured: DATA CAPTURE is bit 0 of what changed, then of its new value.
            let mut body = vec![1, 124, 2, 0, 4, 0, 1, 0, 0, 0, 0, 0, 0, 0];
            body.extend([value, 0, 0, 0, 0, 0, 0, 0, 0]);
            let buf = record(0x4E, 1, 10, &body);
            assert_eq!(records(&buf).next().unwrap().unwrap().body, expected);
        }
    }

    #[test]
    fn an_unknown_row_format_is_not_mistaken_for_bookkeeping() {
        for (format, internal) in [(0x00, true), (0x03, false), (0x40, false)] {
            let mut body = dms(162, 1, &[0, 0]);
            body.extend([0, 0, 8, 0, format, 0, 0, 0]);
            let buf = record(0x4E, 1, 10, &body);
            let Body::Rows { changes, .. } = records(&buf).next().unwrap().unwrap().body else {
                panic!("not rows")
            };
            let RowChange::Insert { new, .. } = changes[0] else {
                panic!("not an insert")
            };
            assert_eq!(new == Image::Internal, internal, "{format:#04x}");
        }
    }

    #[test]
    fn decompression_failure_is_reported() {
        for sqlcode in [-204, 1] {
            let mut buf = record(0x84, 1, 10, &[0; 8]);
            buf[52..56].copy_from_slice(&i32::to_le_bytes(sqlcode));
            assert_eq!(
                records(&buf).next().unwrap().unwrap_err(),
                ParseError::Decompression(sqlcode)
            );
        }
    }
}
