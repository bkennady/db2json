//! The log manager header that starts every log record.

use std::fmt;

use super::{ParseError, cursor};

const BASE_LEN: usize = 40;
const COMPENSATION_LEN: usize = 56;
const PROPAGATABLE_COMPENSATION_LEN: usize = 64;
const FLAG_PROPAGATABLE: u16 = 0x0002;

/// Transaction identifier, unique among in-flight transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Tid(pub [u8; 6]);

impl fmt::Display for Tid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("0000")?;
        self.0.iter().try_for_each(|b| write!(f, "{b:02X}"))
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
        Ok(Self {
            len,
            kind,
            tid: Tid(tid),
            body,
        })
    }
}
