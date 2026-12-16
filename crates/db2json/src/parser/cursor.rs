//! Bounds-checked little-endian reads. Log bytes are never trusted to be long
//! enough, so nothing in the parser indexes a slice directly.

use super::ParseError;

pub fn bytes(buf: &[u8], at: usize, len: usize) -> Result<&[u8], ParseError> {
    at.checked_add(len)
        .and_then(|end| buf.get(at..end))
        .ok_or(ParseError::Truncated {
            at,
            wanted: len,
            available: buf.len(),
        })
}

/// Everything from `at` on.
pub fn rest(buf: &[u8], at: usize) -> Result<&[u8], ParseError> {
    buf.get(at..).ok_or(ParseError::Truncated {
        at,
        wanted: 0,
        available: buf.len(),
    })
}

fn array<const N: usize>(buf: &[u8], at: usize) -> Result<[u8; N], ParseError> {
    let mut out = [0; N];
    out.copy_from_slice(bytes(buf, at, N)?);
    Ok(out)
}

pub fn u8(buf: &[u8], at: usize) -> Result<u8, ParseError> {
    Ok(array::<1>(buf, at)?[0])
}

pub fn u16(buf: &[u8], at: usize) -> Result<u16, ParseError> {
    Ok(u16::from_le_bytes(array(buf, at)?))
}

pub fn u32(buf: &[u8], at: usize) -> Result<u32, ParseError> {
    Ok(u32::from_le_bytes(array(buf, at)?))
}

pub fn i32(buf: &[u8], at: usize) -> Result<i32, ParseError> {
    Ok(i32::from_le_bytes(array(buf, at)?))
}

pub fn u64(buf: &[u8], at: usize) -> Result<u64, ParseError> {
    Ok(u64::from_le_bytes(array(buf, at)?))
}
