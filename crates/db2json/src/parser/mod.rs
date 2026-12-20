//! Turns a `db2ReadLog` buffer into typed log records.
//!
//! Layouts are described in `docs/log-format.md`. They come from IBM's "Db2 log
//! records" documentation, corrected against bytes captured from Db2 12.1.

pub mod cursor;
pub mod dms_row;
pub mod header;
pub mod unfiltered;

pub use header::{Header, LogStream, RecordType, Tid};

use crate::gaps::GapKind;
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
    #[error(
        "log record {0} is flagged as a singular transaction, with no commit or rollback to \
         follow; db2json has never seen one and cannot tell whether its changes are permanent"
    )]
    SingularTransaction(Lri),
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

/// How a log record says a table changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Alteration {
    Created,
    Dropped,
    /// Renamed, or attached to or detached from a partitioned table.
    Renamed,
    /// Columns were added after the existing ones.
    ColumnsAdded,
    /// One column changed in a way that can be worked out backwards.
    ColumnAdjusted(Adjustment),
    /// Any other change to the columns.
    Redefined,
}

/// A change of a column's nullability, default or maximum length. Its type stays
/// the same.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Adjustment {
    /// Position of the column in the table, from 0.
    pub column: u16,
    pub nullable_before: bool,
    pub nullable_after: bool,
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
        /// The [`LogRecord::lso`] of the record that made the changes. Missing from
        /// a compensation record that is not propagatable, which no capture has.
        of: Option<u64>,
        /// In the order the changes must be undone.
        undone: Vec<Undo>,
    },
    /// The table was emptied. Db2 does not undo this if the transaction rolls back.
    Truncate {
        table: TableId,
        /// When, in seconds since 1970-01-01 UTC. An abort record has no time of
        /// its own to give a truncate that outlives its transaction.
        time: u32,
    },
    /// The table's definition may have changed.
    TableAltered(TableId, Alteration),
    /// Changes to this table were, or will be, made without logging them.
    Gap {
        table: TableId,
        kind: GapKind,
    },
    Ignored,
}

#[derive(Debug, Clone)]
pub struct LogRecord<'a> {
    pub lri: Lri,
    /// Byte offset in its log stream. Only compensation records refer to others by
    /// it, so it identifies a record but is not a position to read from.
    pub lso: u64,
    pub stream: LogStream,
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
    let stream = log_stream(buf)?;
    let lso = cursor::u64(buf, 40)?;
    let sqlcode = cursor::i32(buf, 52)?;
    let record = cursor::rest(buf, FILTER_DATA_LEN)?;
    let header = Header::parse(record)?;
    let body = cursor::bytes(record, header.body, header.len - header.body)?;
    let body = match header.kind {
        _ if sqlcode != 0 => unexpanded(header.kind, body, sqlcode)?,
        RecordType::Commit => Body::Commit {
            time: cursor::u32(body, 0)?,
        },
        RecordType::Abort => Body::Abort,
        RecordType::Normal => parse_normal(body, lri)?,
        RecordType::Compensation => parse_compensation(body, lri, header.compensates)?,
        RecordType::Other(LOAD_START) => parse_load(body)?,
        RecordType::Other(TABLE_DESCRIPTOR) => parse_table_descriptor(body)?,
        RecordType::Other(_) => Body::Ignored,
    };
    // Changes outside the commit/abort protocol would sit in `TxBuffer` forever,
    // never emitted and holding the restart position back, so they stop us.
    if header.singular && body != Body::Ignored {
        return Err(ParseError::SingularTransaction(lri));
    }
    Ok((
        LogRecord {
            lri,
            lso,
            stream,
            tid: header.tid,
            body,
        },
        cursor::rest(record, header.len)?,
    ))
}

/// The log stream, from the type 2 LRI (log stream, LSO) at offset 24 of the
/// prefix. **Observed** to be 0 on every record from a single-member Db2.
fn log_stream(prefix: &[u8]) -> Result<LogStream, ParseError> {
    let lri_type = cursor::u64(prefix, 24)?;
    if lri_type != 2 {
        return Err(ParseError::Malformed(format!(
            "expected a type 2 LRI after the type 1, got type {lri_type}"
        )));
    }
    let stream = cursor::u64(prefix, 32)?;
    u16::try_from(stream)
        .map(LogStream)
        .map_err(|_| ParseError::Malformed(format!("log stream {stream} is out of range")))
}

/// A record Db2 could not expand. **Observed** on Db2 12.1: after two `REORG ...
/// RESETDICTIONARY`, a row change compressed with the first dictionary comes back
/// with sqlcode -204 and the bytes still compressed. The log manager and DMS
/// headers are intact, so the table and the record's length are known, but the row
/// images are not, nor their lengths. Any other record with an sqlcode is an error.
fn unexpanded(kind: RecordType, body: &[u8], sqlcode: i32) -> Result<Body<'_>, ParseError> {
    let row_change = |body: &[u8]| -> Result<bool, ParseError> {
        Ok(cursor::u8(body, 0)? == DMS && matches!(cursor::u8(body, 1)?, 161..=165 | 167))
    };
    if kind == RecordType::Normal && row_change(body)? {
        Ok(Body::Gap {
            table: table_id(body, 2)?,
            kind: GapKind::Dictionary,
        })
    } else {
        Err(ParseError::Decompression(sqlcode))
    }
}

/// Utility manager record written when `LOAD` starts. **Observed** on Db2 12.1.
const LOAD_START: u16 = 0x004A;
/// Carries a new table's descriptor, among other things. **Observed** on Db2 12.1.
const TABLE_DESCRIPTOR: u16 = 0x0052;

/// `LOAD` writes its rows without logging them. The body starts with an ASCII tag,
/// then the table. One load writes `LD01`, then `LD02` in a later transaction;
/// only the first is reported, so that one load is one gap. A tag not yet seen
/// in a capture, such as one LOAD RESTART might write, is an error.
fn parse_load(body: &[u8]) -> Result<Body<'_>, ParseError> {
    match cursor::bytes(body, 0, 4)? {
        b"LD01" => Ok(Body::Gap {
            table: table_id(body, 4)?,
            kind: GapKind::Load,
        }),
        b"LD02" => Ok(Body::Ignored),
        tag => Err(ParseError::Malformed(format!(
            "load record with unknown tag {tag:02x?}"
        ))),
    }
}

/// A table created `NOT LOGGED INITIALLY`: rows inserted in the transaction that
/// created it are not logged, and nothing else in the log says so.
fn parse_table_descriptor(body: &[u8]) -> Result<Body<'_>, ParseError> {
    const CREATE: u8 = 128;
    const NOT_LOGGED_INITIALLY: u8 = 0x20;
    if (cursor::u8(body, 0)?, cursor::u8(body, 1)?) != (DMS, CREATE) {
        return Ok(Body::Ignored);
    }
    Ok(if cursor::u8(body, 22)? & NOT_LOGGED_INITIALLY != 0 {
        Body::Gap {
            table: table_id(body, 2)?,
            kind: GapKind::NotLogged,
        }
    } else {
        Body::Ignored
    })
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

/// A DMS record we have no rule for. It may change rows we cannot see, so it is
/// a gap in its table: one we emit stops, unless `IGNORE_GAPS` allows it.
fn unknown_dms(function: u8, table: TableId, lri: Lri) -> Body<'static> {
    tracing::warn!(
        function,
        tablespace = table.tablespace,
        object = table.object,
        %lri,
        "unknown data manager log record"
    );
    Body::Gap {
        table,
        kind: GapKind::UnknownRecord,
    }
}

fn parse_normal(body: &[u8], lri: Lri) -> Result<Body<'_>, ParseError> {
    match (cursor::u8(body, 0)?, cursor::u8(body, 1)?) {
        (DMS, function) => parse_dms(function, body, lri),
        (DOM, function) => {
            // Bytes 2..6 name the object acted on, 6..10 the table owning it.
            let table = table_id(body, 6)?;
            let is_table_data = cursor::u8(body, 10)? == 0;
            Ok(match function {
                11 if is_table_data => Body::Truncate {
                    table,
                    time: cursor::u32(body, 12)?,
                },
                12 => Body::Gap {
                    table,
                    kind: GapKind::NotLogged,
                },
                4 => Body::TableAltered(table, Alteration::Dropped),
                101 => Body::TableAltered(table, Alteration::Created),
                // Among others 35, REORG. The definition changes with the ALTER
                // that needs the REORG, not with the REORG.
                _ => Body::Ignored,
            })
        }
        _ => Ok(Body::Ignored),
    }
}

fn parse_dms(function: u8, body: &[u8], lri: Lri) -> Result<Body<'_>, ParseError> {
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
        102 | 104 | 113 | 115 | 116 | 119 | 122 | 123 | 169 | 170 => {
            Ok(Body::TableAltered(table, alteration(function, body)?))
        }
        124 => {
            const PROPAGATION: u64 = 1;
            let (changed, values) = (cursor::u64(body, 6)?, cursor::u64(body, 14)?);
            let disabled = changed & PROPAGATION != 0 && values & PROPAGATION == 0;
            Ok(if disabled {
                Body::Gap {
                    table,
                    kind: GapKind::CaptureDisabled,
                }
            } else {
                Body::Ignored
            })
        }
        // A new version number for the row layout. It ends an `ALTER` whose own
        // record, 113 or 169, has already said what changed.
        171 => Ok(Body::Ignored),
        _ => Ok(unknown_dms(function, table, lri)),
    }
}

/// What a DMS record about a definition says: add, alter or drop column, rename,
/// or the undoing of one.
fn alteration(function: u8, body: &[u8]) -> Result<Alteration, ParseError> {
    Ok(match function {
        102 => Alteration::ColumnsAdded,
        113 => altered_column(body)?,
        122 | 123 => Alteration::Renamed,
        _ => Alteration::Redefined,
    })
}

/// Function 113. **Observed** on Db2 12.1: the column's position, then its old
/// and its new descriptor, each made of type, length, flags and offset.
fn altered_column(body: &[u8]) -> Result<Alteration, ParseError> {
    const VARCHAR: u16 = 0x0101;
    let field = |at| cursor::u16(body, at);
    let nullable = |flags: u16| match flags & 3 {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    };
    let (old_type, old_len, old_flags) = (field(8)?, field(10)?, field(12)?);
    let (new_type, new_len, new_flags) = (field(16)?, field(18)?, field(20)?);
    // A row holds the length of its VARCHARs, so their maximum does not matter.
    let same_storage = old_type == new_type && (old_len == new_len || old_type == VARCHAR);
    Ok(match (nullable(old_flags), nullable(new_flags)) {
        (Some(nullable_before), Some(nullable_after)) if same_storage => {
            Alteration::ColumnAdjusted(Adjustment {
                column: field(6)?,
                nullable_before,
                nullable_after,
            })
        }
        _ => Alteration::Redefined,
    })
}

fn parse_compensation(body: &[u8], lri: Lri, of: Option<u64>) -> Result<Body<'_>, ParseError> {
    if cursor::u8(body, 0)? != DMS {
        return Ok(Body::Ignored);
    }
    let table = table_id(body, 2)?;
    let one = |undo| {
        Ok(Body::Undo {
            table,
            of,
            undone: vec![undo],
        })
    };
    match cursor::u8(body, 1)? {
        110 | 131 => one(Undo::Insert(rid(body, 12)?)),
        // Undo add/alter/drop column and rename: the definition changes back.
        function @ (104 | 115 | 119 | 123 | 170) => {
            Ok(Body::TableAltered(table, alteration(function, body)?))
        }
        111 | 166 => one(Undo::Delete(rid(body, 12)?)),
        112 => one(Undo::Update(rid(body, 12)?)),
        168 => {
            let count = usize::from(cursor::u16(body, 8)?);
            let undone = (0..count)
                .rev()
                .map(|i| Ok(Undo::Insert(rid(body, 20 + i * 8)?)))
                .collect::<Result<_, ParseError>>()?;
            Ok(Body::Undo { table, of, undone })
        }
        // Undo 211, the start of data stored outside the row. Neither holds a row, and
        // 211 comes in a record type we ignore.
        212 => Ok(Body::Ignored),
        function => Ok(unknown_dms(function, table, lri)),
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
        record_on(0, kind, tid, lsn, body)
    }

    /// A record in log stream `stream`, as a pureScale member would write it.
    pub fn record_on(stream: u16, kind: u16, tid: u8, lsn: u64, body: &[u8]) -> Vec<u8> {
        let header_len = if kind == 0x43 { 64 } else { 40 };
        let mut out = Vec::new();
        for part in [1, 1, lsn, 2, stream.into(), lsn] {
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

    /// A compensation record for the record at `of`.
    pub fn compensation(stream: u16, tid: u8, lsn: u64, of: u64, body: &[u8]) -> Vec<u8> {
        let mut out = record_on(stream, 0x43, tid, lsn, body);
        out[112..120].copy_from_slice(&of.to_le_bytes());
        out
    }

    /// A record as it is returned with the log filter off.
    pub fn unfiltered(kind: u16, tid: u8, lsn: u64, body: &[u8]) -> Vec<u8> {
        let mut out = record(kind, tid, lsn, body);
        out.drain(48..56);
        out
    }

    /// The index record of a column name removed from the catalog, as captured on
    /// Db2 12.1.6 when a column was renamed.
    pub fn removed_name(schema: &[u8], table: &[u8], column: &[u8]) -> Vec<u8> {
        let mut out = vec![
            0x02, 0x8d, 0, 0, 6, 0, 0, 0, 6, 0, 1, 0, 2, 0, 0, 0, 3, 0, 0, 0, 7, 0, 0xda, 1, 0, 0,
            0, 0, 3, 0, 0, 0, 0x38, 0, 0x15, 0, 4, 0, 0x15, 0, 0xff, 0xff, 0, 0,
        ];
        let key = [schema, table, column];
        let len = 2 + key.iter().map(|s| 2 + s.len()).sum::<usize>();
        out.extend((len as u16).to_le_bytes());
        for text in key {
            out.extend((text.len() as u16).to_le_bytes());
            out.extend(text);
        }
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
    use super::testing::{dms, record, record_on, row};
    use super::*;

    #[test]
    fn the_log_stream_comes_from_the_type_2_lri() {
        let buf = record_on(3, 0x84, 1, 10, &[0; 8]);
        let parsed = records(&buf).next().unwrap().unwrap();
        assert_eq!(parsed.stream, LogStream(3));
        assert_eq!(parsed.lri, Lri::new(1, 10));
    }

    #[test]
    fn a_prefix_without_a_type_2_lri_is_malformed() {
        let mut buf = record(0x84, 1, 10, &[0; 8]);
        buf[24] = 1;
        let error = records(&buf).next().unwrap().unwrap_err();
        assert!(
            matches!(&error, ParseError::Malformed(m) if m.contains("type 2 LRI")),
            "{error:?}"
        );
        let mut buf = record(0x84, 1, 10, &[0; 8]);
        buf[32..40].copy_from_slice(&70_000u64.to_le_bytes());
        let error = records(&buf).next().unwrap().unwrap_err();
        assert!(
            matches!(&error, ParseError::Malformed(m) if m.contains("out of range")),
            "{error:?}"
        );
    }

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
        let disabled = Body::Gap {
            table,
            kind: GapKind::CaptureDisabled,
        };
        for (value, expected) in [(0, disabled), (1, Body::Ignored)] {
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
    fn a_commit_without_its_time_is_an_error() {
        // The commit time is never made up: a body too short to hold it fails.
        assert!(
            records(&record(0x84, 1, 10, &[1, 0, 0, 0]))
                .next()
                .unwrap()
                .is_ok()
        );
        assert!(matches!(
            records(&record(0x84, 1, 10, &[1, 0, 0])).next().unwrap(),
            Err(ParseError::Truncated { wanted: 4, .. })
        ));
    }

    #[test]
    fn a_load_record_with_an_unknown_tag_is_malformed() {
        // Captured LOAD records start with LD01 or LD02. Anything else is a
        // record we have not seen, and guessing could hide a gap.
        let parse = |tag: &[u8]| {
            let mut body = tag.to_vec();
            body.extend([4, 0, 28, 0]);
            let buf = record(0x4A, 1, 10, &body);
            match records(&buf).next().unwrap()?.body {
                Body::Gap { table, kind } => Ok(Some((table, kind))),
                Body::Ignored => Ok(None),
                other => panic!("unexpected {other:?}"),
            }
        };
        let table = TableId {
            tablespace: 4,
            object: 28,
        };
        assert_eq!(parse(b"LD01"), Ok(Some((table, GapKind::Load))));
        assert_eq!(parse(b"LD02"), Ok(None));
        assert!(matches!(parse(b"LD03"), Err(ParseError::Malformed(_))));
    }

    #[test]
    fn a_row_db2_could_not_expand_is_a_gap_and_reading_goes_on() {
        // A DMS insert into table 4.33 whose image is still compressed.
        let mut body = vec![1, 162, 4, 0, 33, 0];
        body.resize(20, 0);
        body.extend([0x81, 0, 0x32, 0, 0x0a, 0x1e]);
        let mut buf = record(0x4E, 1, 10, &body);
        buf[52..56].copy_from_slice(&i32::to_le_bytes(-204));
        buf.extend(record(0x84, 1, 11, &[0; 8]));
        let bodies: Vec<_> = records(&buf).map(|r| r.unwrap().body).collect();
        let table = TableId {
            tablespace: 4,
            object: 33,
        };
        assert_eq!(
            bodies,
            [
                Body::Gap {
                    table,
                    kind: GapKind::Dictionary
                },
                Body::Commit { time: 0 }
            ]
        );
    }

    #[test]
    fn a_record_cut_off_by_the_end_of_the_buffer_is_an_error_after_the_whole_ones() {
        // A record longer than the buffer must never be read as a shorter one.
        let mut body = dms(162, 1, &[0, 0]);
        body.extend(row(42));
        let whole = record(0x4E, 1, 10, &body);
        let mut buf = whole.clone();
        buf.extend(&whole[..whole.len() - 1]);
        let parsed: Vec<_> = records(&buf).collect();
        assert_eq!(parsed.len(), 2);
        assert!(parsed[0].is_ok());
        assert!(
            matches!(parsed[1], Err(ParseError::Truncated { .. })),
            "{:?}",
            parsed[1]
        );
    }

    /// Sets the log manager header's flags of the record that starts `buf`.
    fn set_flags(buf: &mut [u8], flags: u16) {
        buf[FILTER_DATA_LEN + 6..FILTER_DATA_LEN + 8].copy_from_slice(&flags.to_le_bytes());
    }

    #[test]
    fn a_singular_transaction_change_stops_with_its_position() {
        let mut insert = dms(162, 1, &[0, 0]);
        insert.extend(row(42));
        for (kind, body) in [(0x4E, insert), (0x84, vec![0; 8]), (0x41, vec![])] {
            let mut buf = record(kind, 1, 10, &body);
            set_flags(&mut buf, 0x0012);
            assert_eq!(
                records(&buf).next().unwrap().unwrap_err(),
                ParseError::SingularTransaction(Lri::new(1, 10)),
                "type {kind:#06x}"
            );
        }
    }

    #[test]
    fn a_singular_flag_on_a_record_we_ignore_changes_nothing() {
        let mut buf = record(0x72, 1, 10, &[0; 8]);
        set_flags(&mut buf, 0x0012);
        assert_eq!(records(&buf).next().unwrap().unwrap().body, Body::Ignored);
    }

    #[test]
    fn an_unknown_dms_function_is_a_gap_in_its_table() {
        // 137 (partition state) and 211 (out-of-row data) are documented by IBM but
        // never captured in a normal record; 200 is not documented at all.
        let unknown = Body::Gap {
            table: TABLE,
            kind: GapKind::UnknownRecord,
        };
        for function in [137, 211, 200] {
            let buf = record(0x4E, 1, 10, &dms(function, 1, &[0; 8]));
            let body = records(&buf).next().unwrap().unwrap().body;
            assert_eq!(body, unknown, "normal {function}");
        }
        for function in [108, 172, 200] {
            let buf = record(0x43, 1, 10, &dms(function, 1, &[0; 8]));
            let body = records(&buf).next().unwrap().unwrap().body;
            assert_eq!(body, unknown, "compensation {function}");
        }
    }

    #[test]
    fn undoing_a_column_change_marks_the_table_altered() {
        for function in [104, 115, 119, 123, 170] {
            let buf = record(0x43, 1, 10, &dms(function, 1, &[]));
            let body = records(&buf).next().unwrap().unwrap().body;
            assert!(
                matches!(body, Body::TableAltered(TABLE, _)),
                "{function}: {body:?}"
            );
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
