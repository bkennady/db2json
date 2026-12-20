//! Table definitions, as the Db2 catalog has them.

use std::fmt;

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::parser::TableId;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextEncoding {
    Utf8,
    Latin1,
    Windows1252,
    /// `FOR BIT DATA`: not text at all.
    Binary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ColumnType {
    SmallInt,
    Integer,
    BigInt,
    Real,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    DecFloat16,
    DecFloat34,
    Char {
        len: u16,
        encoding: TextEncoding,
        /// Length in characters, for `CODEUNITS32` columns.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chars: Option<u16>,
    },
    VarChar {
        encoding: TextEncoding,
    },
    /// Length in UTF-16 code units.
    Graphic {
        len: u16,
        /// As for `Char`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        chars: Option<u16>,
    },
    VarGraphic,
    Date,
    Time,
    Timestamp {
        scale: u8,
    },
    Boolean,
    Binary {
        len: u16,
    },
    VarBinary,
    Clob {
        encoding: TextEncoding,
    },
    DbClob,
    Blob,
    Xml,
    /// `LONG VARCHAR` or `LONG VARGRAPHIC`, always stored outside the row.
    LongField,
}

impl ColumnType {
    /// Builds a type from `SYSCAT.COLUMNS` values. `name` is the built-in type
    /// name; distinct types must already be resolved to their source type.
    ///
    /// `chars` is the length in characters if the column uses `CODEUNITS32`.
    pub fn from_catalog(
        name: &str,
        length: u32,
        scale: u8,
        codepage: u16,
        chars: Option<u16>,
    ) -> anyhow::Result<Self> {
        let encoding = || match codepage {
            0 => Ok(TextEncoding::Binary),
            1208 => Ok(TextEncoding::Utf8),
            819 => Ok(TextEncoding::Latin1),
            1252 => Ok(TextEncoding::Windows1252),
            other => bail!("unsupported code page {other}"),
        };
        let short = || u16::try_from(length).with_context(|| format!("{name} length {length}"));
        Ok(match name {
            "SMALLINT" => Self::SmallInt,
            "INTEGER" => Self::Integer,
            "BIGINT" => Self::BigInt,
            "REAL" => Self::Real,
            "DOUBLE" => Self::Double,
            "DECIMAL" => Self::Decimal {
                precision: u8::try_from(length)
                    .with_context(|| format!("DECIMAL precision {length}"))?,
                scale,
            },
            "DECFLOAT" if length == 8 => Self::DecFloat16,
            "DECFLOAT" => Self::DecFloat34,
            "CHARACTER" => Self::Char {
                len: short()?,
                encoding: encoding()?,
                chars,
            },
            "VARCHAR" => Self::VarChar {
                encoding: encoding()?,
            },
            "GRAPHIC" => Self::Graphic {
                len: short()?,
                chars,
            },
            "VARGRAPHIC" => Self::VarGraphic,
            "LONG VARCHAR" | "LONG VARGRAPHIC" => Self::LongField,
            "DATE" => Self::Date,
            "TIME" => Self::Time,
            "TIMESTAMP" => Self::Timestamp { scale },
            "BOOLEAN" => Self::Boolean,
            "BINARY" => Self::Binary { len: short()? },
            "VARBINARY" => Self::VarBinary,
            "CLOB" => Self::Clob {
                encoding: encoding()?,
            },
            "DBCLOB" => Self::DbClob,
            "BLOB" => Self::Blob,
            "XML" => Self::Xml,
            other => bail!("unsupported data type {other}"),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColumnType,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    #[serde(flatten)]
    pub name: TableName,
    pub columns: Vec<Column>,
}

/// A table's name, compared exactly.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TableName {
    pub schema: String,
    pub name: String,
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.name)
    }
}

/// What the catalog says of a table ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Definition {
    Table(TableSchema),
    /// A table db2json cannot decode, such as one with an unsupported type.
    Unreadable {
        name: TableName,
        reason: String,
    },
    /// No table has this ID (any more).
    Gone,
}

impl Definition {
    pub fn name(&self) -> Option<&TableName> {
        match self {
            Self::Table(table) => Some(&table.name),
            Self::Unreadable { name, .. } => Some(name),
            Self::Gone => None,
        }
    }
}

/// What the catalog says of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loaded {
    pub id: TableId,
    pub definition: Definition,
    /// The columns of the primary key, in key order. Empty without one.
    pub key: Vec<String>,
}

/// What a sink may need to know of an event's table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInfo {
    /// The definition in force when the row was written.
    pub schema: TableSchema,
    /// The columns of the primary key, in key order. Empty without one, `None` if
    /// it is not known.
    pub key: Option<Vec<String>>,
}

/// When a table was last altered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlteredTable {
    pub id: TableId,
    pub name: TableName,
    /// `SYSCAT.TABLES.ALTER_TIME`, as Db2 writes it.
    pub alter_time: String,
    /// How many columns the primary key has. `alter_time` does not show a key that was
    /// dropped.
    pub key_columns: usize,
}

/// Most tables to pass to [`Catalog::load_all`] at once.
pub const LOAD_BATCH: usize = 500;

/// The live catalog.
pub trait Catalog {
    /// What the table is now. Waits for a transaction that is changing it.
    fn load(&mut self, id: TableId) -> anyhow::Result<Definition>;

    /// What each of `ids` is now, as `load` would say, with its primary key. A
    /// catalog that does not override this has no keys.
    fn load_all(&mut self, ids: &[TableId]) -> anyhow::Result<Vec<Loaded>> {
        ids.iter()
            .map(|&id| {
                Ok(Loaded {
                    id,
                    definition: self.load(id)?,
                    key: Vec::new(),
                })
            })
            .collect()
    }

    /// At least every table created or altered, or whose key was dropped, after `since`, or every table
    /// without it. Includes changes not yet committed, and does not wait.
    fn altered_since(&mut self, since: Option<&str>) -> anyhow::Result<Vec<AlteredTable>>;
}
