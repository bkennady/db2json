//! Finds definition changes in a buffer read with the log filter off.
//!
//! The filtered log leaves out `ALTER TABLE ... RENAME COLUMN`. Unfiltered, the
//! rename shows as the removal of the column's key from the index that
//! `SYSIBM.SYSCOLUMNS` has on table owner, table name and column name. See
//! "Definition changes" in `docs/log-format.md`.

use super::{
    Alteration, DMS, DOM, Header, LogStream, ParseError, RecordType, TableId, Tid, alteration,
    cursor, log_stream, table_id,
};
use crate::lri::Lri;
use crate::schema::TableName;

/// Size of the `db2ReadLogFilterDataOff` prefix: two 24-byte LRIs.
pub const PREFIX_LEN: usize = 48;

/// Index manager component ID.
const INDEX: u8 = 2;
/// `SYSIBM.SYSCOLUMNS`. **Observed** to be the same on Db2 11.5.9 and 12.1.6.
const SYSCOLUMNS: TableId = TableId {
    tablespace: 0,
    object: 6,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Commit,
    Abort,
    Altered(TableId, Alteration),
    /// The catalog dropped or renamed a column of this table, or the table.
    ColumnNameRemoved(TableName),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub lri: Lri,
    pub stream: LogStream,
    pub tid: Tid,
    /// `None` for a record that has nothing to do with definitions.
    pub change: Option<Change>,
}

/// Iterates over the records in a buffer filled with the log filter off.
pub fn records(buf: &[u8]) -> impl Iterator<Item = Result<Record, ParseError>> {
    let mut rest = buf;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let parsed = parse_one(rest);
        rest = match parsed {
            Ok((_, after)) => after,
            // Record boundaries are lost after a framing error.
            Err(_) => &[],
        };
        Some(parsed.map(|(record, _)| record))
    })
}

fn parse_one(buf: &[u8]) -> Result<(Record, &[u8]), ParseError> {
    let lri_type = cursor::u64(buf, 0)?;
    if lri_type != 1 {
        return Err(ParseError::Malformed(format!(
            "expected a type 1 LRI, got type {lri_type}"
        )));
    }
    let lri = Lri::new(cursor::u64(buf, 8)?, cursor::u64(buf, 16)?);
    let stream = log_stream(buf)?;
    let record = cursor::rest(buf, PREFIX_LEN)?;
    let header = Header::parse(record)?;
    let body = cursor::bytes(record, header.body, header.len - header.body)?;
    let change = match header.kind {
        RecordType::Commit => Some(Change::Commit),
        RecordType::Abort => Some(Change::Abort),
        RecordType::Normal | RecordType::Compensation => change(body)?,
        RecordType::Other(_) => None,
    };
    let record_end = cursor::rest(record, header.len)?;
    Ok((
        Record {
            lri,
            stream,
            tid: header.tid,
            change,
        },
        record_end,
    ))
}

fn change(body: &[u8]) -> Result<Option<Change>, ParseError> {
    let (Ok(component), Ok(function)) = (cursor::u8(body, 0), cursor::u8(body, 1)) else {
        return Ok(None);
    };
    Ok(match (component, function) {
        (DMS, 102 | 104 | 113 | 115 | 116 | 119 | 122 | 123 | 169 | 170) => Some(Change::Altered(
            table_id(body, 2)?,
            alteration(function, body)?,
        )),
        // Indexes are created and dropped with the same records; byte 10 is 0
        // for the table itself.
        (DOM, 4 | 101) if cursor::u8(body, 10)? == 0 => {
            let alteration = if function == 4 {
                Alteration::Dropped
            } else {
                Alteration::Created
            };
            Some(Change::Altered(table_id(body, 6)?, alteration))
        }
        (INDEX, 141) if table_id(body, 2)? == SYSCOLUMNS => removed_key(body)?,
        _ => None,
    })
}

/// The table a removed `SYSCOLUMNS` key names. Its other indexes have keys of
/// another shape, so a key that is not exactly three strings is not a name.
fn removed_key(body: &[u8]) -> Result<Option<Change>, ParseError> {
    // The length at 44 counts itself.
    let len = usize::from(cursor::u16(body, 44)?);
    let Some(len) = len.checked_sub(2) else {
        return Ok(None);
    };
    let mut key = cursor::bytes(body, 46, len)?;
    let mut strings = Vec::new();
    while !key.is_empty() {
        let Ok(text) = cursor::u16(key, 0).and_then(|len| cursor::bytes(key, 2, usize::from(len)))
        else {
            return Ok(None);
        };
        strings.push(text);
        key = cursor::rest(key, 2 + text.len())?;
    }
    let [schema, table, _column] = strings[..] else {
        return Ok(None);
    };
    Ok(Some(Change::ColumnNameRemoved(TableName {
        schema: name(schema),
        name: name(table),
    })))
}

/// Decodes an identifier, which is in the database's code page. A wrong guess
/// cannot go unnoticed: the name then matches no table, and a definition that
/// changed at no known position is not used for the rows in question.
fn name(bytes: &[u8]) -> String {
    let text = match std::str::from_utf8(bytes) {
        Ok(text) => text.into(),
        Err(_) => encoding_rs::WINDOWS_1252.decode(bytes).0,
    };
    text.trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use super::super::testing::{dms, removed_name, unfiltered};
    use super::super::{Adjustment, Alteration};
    use super::*;

    fn one(body: &[u8]) -> Option<Change> {
        let buf = unfiltered(0x4E, 1, 10, body);
        records(&buf).next().unwrap().unwrap().change
    }

    fn removed(schema: &str, name: &str) -> Option<Change> {
        Some(Change::ColumnNameRemoved(TableName {
            schema: schema.into(),
            name: name.into(),
        }))
    }

    #[test]
    fn a_removed_column_name_names_its_table() {
        assert_eq!(
            one(&removed_name(b"DB2INST1", b"X_K1", b"B")),
            removed("DB2INST1", "X_K1")
        );
        // As captured from a Latin-1 database, and the same name in UTF-8.
        for name in [&b"x k-\xe9"[..], "x k-é".as_bytes()] {
            assert_eq!(
                one(&removed_name(b"S", name, b"b.1")),
                removed("S", "x k-é")
            );
        }
    }

    #[test]
    fn a_key_of_another_index_is_not_a_name() {
        // The keys of the index on type name and type schema, as captured, and of
        // the one on the security label.
        let mut body = removed_name(b"", b"", b"");
        body.truncate(44);
        let mut types = body.clone();
        types.extend([0x15, 0, 7, 0]);
        types.extend(b"INTEGER\x08\0SYSIBM  ");
        assert_eq!(one(&types), None);
        body.extend([6, 0, 0, 0, 0, 0]);
        assert_eq!(one(&body), None);
        // Keys added, and keys of another catalog table.
        let mut added = removed_name(b"S", b"T", b"C");
        added[1] = 101;
        assert_eq!(one(&added), None);
        let mut other = removed_name(b"S", b"T", b"C");
        other[4] = 5;
        assert_eq!(one(&other), None);
    }

    #[test]
    fn creating_or_dropping_an_index_is_not_a_change_to_the_table() {
        for (function, alteration) in [(4, Alteration::Dropped), (101, Alteration::Created)] {
            let table = TableId {
                tablespace: 2,
                object: 271,
            };
            let mut body = vec![4, function, 2, 0, 15, 1, 2, 0, 15, 1, 0, 0];
            assert_eq!(one(&body), Some(Change::Altered(table, alteration)));
            body[10] = 1;
            assert_eq!(one(&body), None);
        }
    }

    #[test]
    fn only_a_change_that_keeps_the_storage_can_be_undone() {
        let table = TableId {
            tablespace: 2,
            object: 4,
        };
        // Column 1, with type, length, flags and offset before and after, all
        // captured: SET NOT NULL, a wider VARCHAR, INT to REAL.
        let adjusted = |nullable_before, nullable_after| {
            Alteration::ColumnAdjusted(Adjustment {
                column: 1,
                nullable_before,
                nullable_after,
            })
        };
        for (fields, expected) in [
            ([1, 1, 4, 1, 4, 1, 4, 0x4002, 4], adjusted(true, false)),
            ([1, 0x101, 10, 1, 4, 0x101, 20, 1, 4], adjusted(true, true)),
            ([1, 1, 4, 1, 4, 4, 4, 1, 4], Alteration::Redefined),
        ] {
            let mut body = vec![1, 113, 2, 0, 4, 0];
            for field in fields {
                body.extend(u16::to_le_bytes(field));
            }
            assert_eq!(one(&body), Some(Change::Altered(table, expected)));
        }
    }

    #[test]
    fn truncation_at_any_byte_is_an_error_not_a_panic() {
        for body in [removed_name(b"S", b"T", b"C"), dms(102, 0, &[])] {
            let buf = unfiltered(0x4E, 1, 10, &body);
            for cut in 1..buf.len() {
                let result = records(&buf[..cut]).next().unwrap();
                assert!(
                    matches!(result, Err(ParseError::Truncated { .. })),
                    "cut at {cut}: {result:?}"
                );
            }
        }
        // A key longer than its record.
        let mut body = removed_name(b"S", b"T", b"C");
        body[44] = 200;
        let buf = unfiltered(0x4E, 1, 10, &body);
        assert!(records(&buf).next().unwrap().is_err());
    }
}
