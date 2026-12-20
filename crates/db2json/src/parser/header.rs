//! The log manager header that starts every log record.

use std::fmt;

use super::{ParseError, cursor};

const BASE_LEN: usize = 40;
const COMPENSATION_LEN: usize = 56;
const PROPAGATABLE_COMPENSATION_LEN: usize = 64;
const FLAG_PROPAGATABLE: u16 = 0x0002;
/// "Singular transaction (no commit/rollback)" in IBM's header documentation.
/// Never seen in a capture.
const FLAG_SINGULAR: u16 = 0x0010;

/// Transaction identifier, unique among a log stream's in-flight transactions.
/// On pureScale each member writes its own stream, and IBM does not say whether
/// TIDs are unique across them, so a transaction is known by stream and TID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tid(pub [u8; 6]);

impl fmt::Display for Tid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0000")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02X}"))
    }
}

/// The log stream a record belongs to: on pureScale, the member that wrote it.
/// It is part1 of the type 2 LRI in the record's prefix, not the header field
/// at offset 38, which IBM leaves unset on most records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LogStream(pub u16);

impl fmt::Display for LogStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordType {
    /// Any record type that makes a transaction's changes permanent.
    Commit,
    Abort,
    Normal,
    /// Undoes one earlier record, during ROLLBACK or ROLLBACK TO SAVEPOINT.
    Compensation,
    Other(u16),
}

impl From<u16> for RecordType {
    fn from(code: u16) -> Self {
        match code {
            // Normal, MPP subordinate, MPP coordinator and heuristic commit.
            0x0084..=0x0087 => Self::Commit,
            // "Local pending list": how a transaction containing DDL commits.
            // No separate 0x0084 record follows it.
            0x008A => Self::Commit,
            0x0041 | 0x0049 => Self::Abort,
            0x004E => Self::Normal,
            0x0043 => Self::Compensation,
            other => Self::Other(other),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Header {
    pub len: usize,
    pub kind: RecordType,
    pub tid: Tid,
    /// The LSO of the record a compensation record undoes. IBM calls it an LSN.
    pub compensates: Option<u64>,
    /// No commit or abort record will follow for this record's changes.
    pub singular: bool,
    /// Offset of the record body.
    pub body: usize,
}

impl Header {
    pub fn parse(buf: &[u8]) -> Result<Self, ParseError> {
        let len = cursor::u32(buf, 0)? as usize;
        let kind = RecordType::from(cursor::u16(buf, 4)?);
        let flags = cursor::u16(buf, 6)?;
        let mut tid = [0; 6];
        tid.copy_from_slice(cursor::bytes(buf, 32, 6)?);
        let body = match kind {
            RecordType::Compensation if flags & FLAG_PROPAGATABLE != 0 => {
                PROPAGATABLE_COMPENSATION_LEN
            }
            RecordType::Compensation => COMPENSATION_LEN,
            RecordType::Commit | RecordType::Abort | RecordType::Normal | RecordType::Other(_) => {
                BASE_LEN
            }
        };
        if len < body {
            return Err(ParseError::Malformed(format!(
                "record length {len} is below {body}"
            )));
        }
        let compensates = match body {
            PROPAGATABLE_COMPENSATION_LEN => Some(cursor::u64(buf, 56)?),
            _ => None,
        };
        Ok(Self {
            len,
            kind,
            tid: Tid(tid),
            compensates,
            singular: flags & FLAG_SINGULAR != 0,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header(kind: u16, flags: u16, len: u32) -> Vec<u8> {
        let mut out = len.to_le_bytes().to_vec();
        out.extend(kind.to_le_bytes());
        out.extend(flags.to_le_bytes());
        out.resize(64, 0);
        out
    }

    #[test]
    fn the_body_starts_after_a_header_sized_by_type_and_flags() {
        for (kind, flags, body) in [
            (0x4E, 0, 40),
            (0x4E, FLAG_PROPAGATABLE, 40),
            (0x84, 0, 40),
            (0x43, 0, 56),
            (0x43, FLAG_PROPAGATABLE, 64),
        ] {
            let parsed = Header::parse(&header(kind, flags, 64)).unwrap();
            assert_eq!(parsed.body, body, "type {kind:#06x}, flags {flags:#06x}");
        }
    }

    #[test]
    fn a_record_shorter_than_its_header_is_malformed() {
        let result = Header::parse(&header(0x43, FLAG_PROPAGATABLE, 56));
        assert!(
            matches!(result, Err(ParseError::Malformed(_))),
            "{result:?}"
        );
    }
}
