//! Decodes a row image into JSON values, given the table's definition.

use serde_json::{Map, Value};

use super::{ParseError, cursor};
use crate::schema::{Column, ColumnType, TableSchema, TextEncoding};

/// Row formats, as found in byte 4 of a row.
pub const STANDARD: u8 = 1;
pub const VALUE_COMPRESSED: u8 = 2;
/// Set when the row is too big for a page and some columns are stored elsewhere.
pub const EXTENDED: u8 = 0x40;

#[derive(Debug, thiserror::Error)]
pub enum RowError {
    #[error(transparent)]
    Parse(#[from] ParseError),
    /// The row was written under a different definition of the table.
    #[error("row layout does not match the table definition: {0}")]
    SchemaMismatch(String),
    #[error("column {column}: {reason}")]
    Value { column: String, reason: String },
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Row {
    pub values: Map<String, Value>,
    /// Columns whose value the log record does not carry, such as LOBs stored
    /// outside the row. They appear in `values` as null.
    pub unavailable: Vec<String>,
}

/// A decoded column: a value, or "the log does not say".
enum Cell {
    Value(Value),
    Unavailable,
}

const NULL: Cell = Cell::Value(Value::Null);

/// A column that did not exist when the row was written. Db2 shows the default
/// the column was added with. The catalog only has the current default, which may
/// have been changed since, so the value cannot be known.
const ADDED_LATER: Cell = Cell::Unavailable;

/// `image` starts at the row's record type byte.
pub fn decode(image: &[u8], schema: &TableSchema) -> Result<Row, RowError> {
    let cells = match cursor::u8(image, 4)? & !EXTENDED {
        STANDARD => decode_standard(image, schema)?,
        VALUE_COMPRESSED => decode_value_compressed(image, schema)?,
        other => {
            return Err(ParseError::Malformed(format!("row format {other:#04x}")).into());
        }
    };
    let mut row = Row::default();
    for (column, cell) in schema.columns.iter().zip(cells) {
        let value = match cell {
            Cell::Value(v) => v,
            Cell::Unavailable => {
                row.unavailable.push(column.name.clone());
                Value::Null
            }
        };
        row.values.insert(column.name.clone(), value);
    }
    Ok(row)
}

/// The default format: a fixed-length section with one slot per column, then
/// the variable-length data those slots point to.
fn decode_standard(image: &[u8], schema: &TableSchema) -> Result<Vec<Cell>, RowError> {
    let fixed_len = usize::from(cursor::u16(image, 6)?);
    let fixed = cursor::bytes(image, 8, fixed_len)?;
    let data = cursor::rest(image, 8)?;
    let mut at = 0;
    let mut cells = Vec::with_capacity(schema.columns.len());
    for column in &schema.columns {
        if at == fixed_len {
            cells.push(ADDED_LATER);
            continue;
        }
        let storage = Storage::of(column.ty);
        let width = storage.slot_width();
        let end = at + width + usize::from(column.nullable);
        if end > fixed_len {
            return Err(RowError::SchemaMismatch(format!(
                "column {} ends at byte {end} of a {fixed_len}-byte fixed section",
                column.name
            )));
        }
        let slot = cursor::bytes(fixed, at, width)?;
        let is_null = match column
            .nullable
            .then(|| cursor::u8(fixed, at + width))
            .transpose()?
        {
            None | Some(0) => false,
            Some(1) => true,
            Some(other) => {
                return Err(RowError::SchemaMismatch(format!(
                    "column {} has null indicator {other:#04x}",
                    column.name
                )));
            }
        };
        at = end;
        cells.push(match storage {
            _ if is_null => NULL,
            Storage::Fixed(_) => decode_value(column, slot)?,
            Storage::Variable => {
                let offset = cursor::u16(slot, 0)?;
                let len = usize::from(cursor::u16(slot, 2)?);
                if offset & 0x8000 != 0 {
                    Cell::Unavailable
                } else if usize::from(offset) < fixed_len {
                    // Variable data follows the fixed section, so the slot holds
                    // bytes of some other type: the row predates this definition.
                    return Err(RowError::SchemaMismatch(format!(
                        "column {} points at byte {offset}, inside the {fixed_len}-byte \
                         fixed section",
                        column.name
                    )));
                } else {
                    decode_value(column, cursor::bytes(data, offset.into(), len)?)?
                }
            }
        });
    }
    if at != fixed_len {
        return Err(RowError::SchemaMismatch(format!(
            "the table's columns cover {at} of {fixed_len} fixed-section bytes"
        )));
    }
    Ok(cells)
}

/// `VALUE COMPRESSION` format: an offset array, then each column's bytes.
fn decode_value_compressed(image: &[u8], schema: &TableSchema) -> Result<Vec<Cell>, RowError> {
    const ATTRIBUTE: u16 = 0x8000;
    const OFFSET: u16 = 0x7FFF;

    let stored = usize::from(cursor::u16(image, 6)?);
    if stored > schema.columns.len() {
        return Err(RowError::SchemaMismatch(format!(
            "row stores {stored} columns, table has {}",
            schema.columns.len()
        )));
    }
    let offsets = cursor::bytes(image, 8, (stored + 1) * 2)?;
    let data = cursor::rest(image, 8)?;
    let mut cells = Vec::with_capacity(schema.columns.len());
    for (i, column) in schema.columns.iter().enumerate() {
        if i >= stored {
            cells.push(ADDED_LATER);
            continue;
        }
        let entry = cursor::u16(offsets, i * 2)?;
        let start = usize::from(entry & OFFSET);
        let end = usize::from(cursor::u16(offsets, (i + 1) * 2)? & OFFSET);
        let len = end.checked_sub(start).ok_or_else(|| {
            ParseError::Malformed(format!("column {} has a negative length", column.name))
        })?;
        let bytes = cursor::bytes(data, start, len)?;
        cells.push(match (entry & ATTRIBUTE != 0, bytes.first()) {
            (false, _) => {
                if let Storage::Fixed(width) = Storage::of(column.ty)
                    && len != width
                {
                    return Err(RowError::SchemaMismatch(format!(
                        "column {} is stored in {len} bytes",
                        column.name
                    )));
                }
                decode_value(column, bytes)?
            }
            (true, Some(0x01)) => NULL,
            (true, Some(0x80)) => system_default(column)?,
            (true, other) => {
                return Err(value_error(
                    column,
                    format!("unknown attribute byte {other:02x?}"),
                ));
            }
        });
    }
    Ok(cells)
}

fn value_error(column: &Column, reason: impl Into<String>) -> RowError {
    RowError::Value {
        column: column.name.clone(),
        reason: reason.into(),
    }
}

/// How a type's values are stored.
enum Storage {
    /// In place, in this many bytes.
    Fixed(usize),
    /// In the variable-length data, found through the column's slot.
    Variable,
}

impl Storage {
    fn of(ty: ColumnType) -> Self {
        use ColumnType::*;
        Self::Fixed(match ty {
            Boolean => 1,
            SmallInt => 2,
            Time => 3,
            Integer | Real | Date => 4,
            BigInt | Double | DecFloat16 => 8,
            DecFloat34 => 16,
            Decimal { precision, .. } => usize::from(precision) / 2 + 1,
            Timestamp { scale } => 7 + usize::from(scale).div_ceil(2),
            Char { len, .. } | Binary { len } => len.into(),
            Graphic { len, .. } => usize::from(len) * 2,
            VarChar { .. }
            | VarGraphic
            | VarBinary
            | Clob { .. }
            | DbClob
            | Blob
            | Xml
            | LongField => return Self::Variable,
        })
    }

    /// Bytes taken in the fixed section, without the null indicator.
    fn slot_width(&self) -> usize {
        match self {
            Self::Fixed(width) => *width,
            // The offset and length of the data.
            Self::Variable => 4,
        }
    }
}

fn decode_value(column: &Column, bytes: &[u8]) -> Result<Cell, RowError> {
    use ColumnType::*;
    let bad = |reason: String| value_error(column, reason);
    let value = match column.ty {
        SmallInt => Value::from(cursor::u16(bytes, 0)? as i16),
        Integer => Value::from(cursor::i32(bytes, 0)?),
        BigInt => Value::from(cursor::u64(bytes, 0)? as i64),
        Real => {
            // Go through the shortest decimal form, so 1.1 stays 1.1.
            let v = f32::from_bits(cursor::u32(bytes, 0)?);
            float(
                v.to_string()
                    .parse()
                    .map_err(|_| bad("unreadable REAL".into()))?,
            )
        }
        Double => float(f64::from_bits(cursor::u64(bytes, 0)?)),
        Decimal { scale, .. } => decimal(bytes, scale.into()).map_err(bad)?.into(),
        DecFloat16 => decfloat(cursor::u64(bytes, 0)?.into(), 64).into(),
        DecFloat34 => {
            let low = u128::from(cursor::u64(bytes, 0)?);
            let high = u128::from(cursor::u64(bytes, 8)?);
            decfloat(high << 64 | low, 128).into()
        }
        Char {
            encoding, chars, ..
        } => first_chars(text(bytes, encoding).map_err(bad)?, chars).into(),
        VarChar { encoding } => text(bytes, encoding).map_err(bad)?.into(),
        Graphic { chars, .. } => first_chars(utf16(bytes).map_err(bad)?, chars).into(),
        VarGraphic => utf16(bytes).map_err(bad)?.into(),
        Date => fill("####-##-##", bytes).map_err(bad)?.into(),
        Time => fill("##:##:##", bytes).map_err(bad)?.into(),
        Timestamp { scale } => {
            let mut pattern = String::from("####-##-##T##:##:##");
            if scale > 0 {
                pattern.push('.');
                pattern.push_str(&"#".repeat(scale.into()));
            }
            fill(&pattern, bytes).map_err(bad)?.into()
        }
        Boolean => match cursor::u8(bytes, 0)? {
            0 => false.into(),
            1 => true.into(),
            _ => return Err(bad("boolean is neither 0 nor 1".into())),
        },
        Binary { .. } | VarBinary => hex(bytes).into(),
        // The row holds only a descriptor of where the value is.
        Xml | LongField => return Ok(Cell::Unavailable),
        Clob { encoding } => match inline_lob(bytes)? {
            Some(content) => text(content, encoding).map_err(bad)?.into(),
            None => return Ok(Cell::Unavailable),
        },
        DbClob => match inline_lob(bytes)? {
            Some(content) => utf16(content).map_err(bad)?.into(),
            None => return Ok(Cell::Unavailable),
        },
        Blob => match inline_lob(bytes)? {
            Some(content) => hex(content).into(),
            None => return Ok(Cell::Unavailable),
        },
    };
    Ok(Cell::Value(value))
}

/// A LOB's content, or `None` if the row only names where it is stored.
fn inline_lob(bytes: &[u8]) -> Result<Option<&[u8]>, ParseError> {
    const INLINE: u8 = 0x69;
    const EMPTY: u8 = 0x80;
    Ok(match bytes.first() {
        Some(&INLINE) => Some(cursor::rest(bytes, 4)?),
        Some(&EMPTY) | None => Some(&[]),
        Some(_) => None,
    })
}

/// `COMPRESS SYSTEM DEFAULT` columns store nothing for their type's zero value.
fn system_default(column: &Column) -> Result<Cell, RowError> {
    use ColumnType::*;
    Ok(Cell::Value(match column.ty {
        SmallInt | Integer | BigInt => 0.into(),
        Real | Double => 0.0.into(),
        Decimal { scale: 0, .. } => "0".into(),
        Decimal { scale, .. } => format!("0.{}", "0".repeat(scale.into())).into(),
        DecFloat16 | DecFloat34 => "0".into(),
        Boolean => false.into(),
        Char {
            len,
            encoding: TextEncoding::Binary,
            ..
        } => "20".repeat(len.into()).into(),
        Char { len, chars, .. } | Graphic { len, chars } => {
            " ".repeat(chars.unwrap_or(len).into()).into()
        }
        Binary { len } => "00".repeat(len.into()).into(),
        VarChar { .. } | VarGraphic | VarBinary | Clob { .. } | DbClob | Blob => "".into(),
        Date | Time | Timestamp { .. } | Xml | LongField => {
            return Err(value_error(column, "unexpected compressed system default"));
        }
    }))
}

/// JSON has no NaN or infinity, so those become strings.
fn float(v: f64) -> Value {
    serde_json::Number::from_f64(v).map_or_else(|| v.to_string().into(), Value::Number)
}

/// Fails on bytes that are not valid in `encoding`: a replacement character
/// would be a value the database does not hold.
fn text(bytes: &[u8], encoding: TextEncoding) -> Result<String, String> {
    Ok(match encoding {
        TextEncoding::Utf8 => std::str::from_utf8(bytes)
            .map_err(|e| e.to_string())?
            .to_string(),
        TextEncoding::Latin1 => bytes.iter().copied().map(char::from).collect(),
        TextEncoding::Windows1252 => encoding_rs::WINDOWS_1252
            .decode_without_bom_handling(bytes)
            .0
            .into_owned(),
        TextEncoding::Binary => hex(bytes),
    })
}

/// `CODEUNITS32` columns reserve four bytes per character and pad the rest.
fn first_chars(text: String, chars: Option<u16>) -> String {
    match chars {
        Some(n) => text.chars().take(n.into()).collect(),
        None => text,
    }
}

/// `GRAPHIC` data is big-endian, unlike every number in the log.
fn utf16(bytes: &[u8]) -> Result<String, String> {
    let (pairs, []) = bytes.as_chunks() else {
        return Err("UTF-16 text has an odd number of bytes".into());
    };
    let units: Vec<u16> = pairs.iter().map(|&pair| u16::from_be_bytes(pair)).collect();
    String::from_utf16(&units).map_err(|e| e.to_string())
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn digits(bytes: &[u8]) -> Result<String, String> {
    bytes
        .iter()
        .flat_map(|b| [b >> 4, b & 0x0F])
        .map(|n| char::from_digit(n.into(), 10).ok_or_else(|| format!("bad packed digit {n:#x}")))
        .collect()
}

/// Puts packed digits into `pattern`, one for each `#`.
fn fill(pattern: &str, bytes: &[u8]) -> Result<String, String> {
    let digits = digits(bytes)?;
    let mut digits = digits.chars();
    pattern
        .chars()
        .map(|c| match c {
            '#' => digits.next().ok_or_else(|| "too few digits".to_string()),
            other => Ok(other),
        })
        .collect()
}

/// Packed decimal: two digits per byte, with the sign in the last nibble.
fn decimal(bytes: &[u8], scale: usize) -> Result<String, String> {
    let (last, head) = bytes.split_last().ok_or("empty decimal")?;
    let mut d = digits(head)?;
    d.push(char::from_digit((last >> 4).into(), 10).ok_or("bad packed digit")?);
    let negative = match last & 0x0F {
        0xB | 0xD => true,
        0xA | 0xC | 0xE | 0xF => false,
        other => return Err(format!("bad packed sign {other:#x}")),
    };
    let (int, fraction) = d
        .len()
        .checked_sub(scale)
        .and_then(|at| d.split_at_checked(at))
        .ok_or("scale exceeds precision")?;
    let int = int.trim_start_matches('0');
    let sign = if negative { "-" } else { "" };
    let int = if int.is_empty() { "0" } else { int };
    let dot = if scale > 0 { "." } else { "" };
    Ok(format!("{sign}{int}{dot}{fraction}"))
}

/// IEEE 754 decimal64 or decimal128 with densely packed digits.
fn decfloat(bits: u128, width: u32) -> String {
    let (declets, exponent_bits, bias) = if width == 64 {
        (5, 8, 398)
    } else {
        (11, 12, 6176)
    };
    let field = |shift: u32, len: u32| (bits >> shift) & ((1 << len) - 1);
    let sign = if field(width - 1, 1) == 1 { "-" } else { "" };
    let combination = field(width - 6, 5);
    let (exponent_high, lead) = match combination {
        // The next bit marks a signaling NaN.
        0b11111 if field(width - 7, 1) == 1 => return format!("{sign}sNaN"),
        0b11111 => return format!("{sign}NaN"),
        0b11110 => return format!("{sign}Infinity"),
        c if c >> 3 == 0b11 => ((c >> 1) & 0b11, 8 + (c & 1)),
        c => (c >> 3, c & 0b111),
    };
    let exponent = (exponent_high << exponent_bits
        | field(width - 6 - exponent_bits, exponent_bits)) as i64
        - bias;

    let mut coefficient = lead.to_string();
    for i in (0..declets).rev() {
        coefficient.push_str(&format!("{:03}", declet(field(i * 10, 10) as u16)));
    }
    let coefficient = coefficient.trim_start_matches('0');
    let coefficient = if coefficient.is_empty() {
        "0"
    } else {
        coefficient
    };
    scientific(sign, coefficient, exponent)
}

/// One densely packed declet: three decimal digits in ten bits.
fn declet(b: u16) -> u16 {
    let bit = |i: u16| (b >> i) & 1;
    let high = (b >> 7) & 7;
    let mid = (b >> 4) & 7;
    let low = b & 7;
    let (d2, d1, d0) = match (bit(3), low >> 1, mid >> 1) {
        (0, _, _) => (high, mid, low),
        (_, 0b00, _) => (high, mid, 8 + bit(0)),
        (_, 0b01, _) => (high, 8 + bit(4), (mid >> 1) << 1 | bit(0)),
        (_, 0b10, _) => (8 + bit(7), mid, (high >> 1) << 1 | bit(0)),
        (_, _, 0b00) => (8 + bit(7), 8 + bit(4), (high >> 1) << 1 | bit(0)),
        (_, _, 0b01) => (8 + bit(7), (high >> 1) << 1 | bit(4), 8 + bit(0)),
        (_, _, 0b10) => (high, 8 + bit(4), 8 + bit(0)),
        _ => (8 + bit(7), 8 + bit(4), 8 + bit(0)),
    };
    d2 * 100 + d1 * 10 + d0
}

/// The "to-scientific-string" conversion of the decimal arithmetic standard.
fn scientific(sign: &str, coefficient: &str, exponent: i64) -> String {
    let len = coefficient.len() as i64;
    let adjusted = exponent + len - 1;
    if exponent > 0 || adjusted < -6 {
        let (first, rest) = coefficient.split_at(1);
        let dot = if rest.is_empty() { "" } else { "." };
        return format!("{sign}{first}{dot}{rest}E{adjusted:+}");
    }
    let point = len + exponent;
    if exponent == 0 {
        format!("{sign}{coefficient}")
    } else if point > 0 {
        let (int, frac) = coefficient.split_at(point as usize);
        format!("{sign}{int}.{frac}")
    } else {
        format!("{sign}0.{}{coefficient}", "0".repeat(-point as usize))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(ty: ColumnType) -> Column {
        Column {
            name: "C".into(),
            ty,
            nullable: false,
        }
    }

    #[test]
    fn decimals_keep_their_scale_and_sign() {
        assert_eq!(
            decimal(&[0x00, 0x00, 0x14, 0x95, 0x0C], 2).unwrap(),
            "149.50"
        );
        assert_eq!(
            decimal(&[0x00, 0x00, 0x00, 0x22, 0x2D], 2).unwrap(),
            "-2.22"
        );
        assert_eq!(decimal(&[0x00, 0x0C], 0).unwrap(), "0");
        assert_eq!(decimal(&[0x12, 0x3C], 3).unwrap(), "0.123");
        assert!(decimal(&[0x1A, 0x3C], 0).is_err());
    }

    #[test]
    fn text_that_is_not_valid_is_an_error_not_a_replacement() {
        let decode = |ty, bytes: &[u8]| decode_value(&column(ty), bytes);
        let utf8 = ColumnType::VarChar {
            encoding: TextEncoding::Utf8,
        };
        assert!(decode(utf8, "h\u{e9}".as_bytes()).is_ok());
        assert!(decode(utf8, b"h\xC3").is_err());
        assert!(decode(ColumnType::VarGraphic, &[0xD8, 0x3D, 0xDE, 0x00]).is_ok());
        assert!(decode(ColumnType::VarGraphic, &[0xD8, 0x3D]).is_err());
        assert!(decode(ColumnType::VarGraphic, &[0x00, 0x61, 0x00]).is_err());
    }

    #[test]
    fn a_boolean_is_zero_or_one() {
        let decode = |byte| decode_value(&column(ColumnType::Boolean), &[byte]);
        assert!(matches!(decode(0), Ok(Cell::Value(Value::Bool(false)))));
        assert!(matches!(decode(1), Ok(Cell::Value(Value::Bool(true)))));
        assert!(decode(2).is_err());
    }

    #[test]
    fn every_declet_decodes_to_a_distinct_number() {
        // 1024 encodings cover 0..=999; the 24 spare ones repeat 8xx/9xx values.
        let mut seen = [0; 1000];
        for b in 0..1024 {
            seen[usize::from(declet(b))] += 1;
        }
        assert!(seen.iter().all(|&n| n > 0));
    }

    #[test]
    fn decfloat_matches_db2() {
        // HEX(DECFLOAT(1.23, 16)) on Db2 12.1 prints A300000000003022.
        assert_eq!(decfloat(0x2230_0000_0000_00A3, 64), "1.23");
        assert_eq!(decfloat(0x7800_0000_0000_0000, 64), "Infinity");
        assert_eq!(decfloat(0x7C00_0000_0000_0000, 64), "NaN");
        assert_eq!(decfloat(0xFC00_0000_0000_0000, 64), "-NaN");
        assert_eq!(decfloat(0x7E00_0000_0000_0000, 64), "sNaN");
    }

    #[test]
    fn decfloat_keeps_the_sign_of_zero_and_infinity() {
        // Zero with exponent 0 is 0x2238..., the same with the sign bit set is -0.
        assert_eq!(decfloat(0x2238_0000_0000_0000, 64), "0");
        assert_eq!(decfloat(0xA238_0000_0000_0000, 64), "-0");
        assert_eq!(decfloat(0xF800_0000_0000_0000, 64), "-Infinity");
        assert_eq!(
            decfloat(0xF800_0000_0000_0000_0000_0000_0000_0000, 128),
            "-Infinity"
        );
    }

    #[test]
    fn scientific_notation_follows_the_standard() {
        assert_eq!(scientific("", "123", 0), "123");
        assert_eq!(scientific("-", "123", -5), "-0.00123");
        assert_eq!(scientific("", "123", 3), "1.23E+5");
        assert_eq!(scientific("", "1", -7), "1E-7");
    }

    #[test]
    fn a_row_wider_than_its_table_is_a_schema_mismatch() {
        let schema = |n: usize| TableSchema {
            name: crate::schema::TableName {
                schema: "S".into(),
                name: "T".into(),
            },
            columns: vec![column(ColumnType::Integer); n],
        };
        let image = [0, 0, 16, 0, 1, 0, 8, 0, 1, 0, 0, 0, 2, 0, 0, 0];
        assert!(decode(&image, &schema(2)).is_ok());
        assert!(matches!(
            decode(&image, &schema(1)),
            Err(RowError::SchemaMismatch(_))
        ));
        let wider = decode(&image, &schema(3)).unwrap();
        assert_eq!(wider.unavailable, ["C"]);
    }
}
