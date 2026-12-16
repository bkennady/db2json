//! Table definitions, loaded from the Db2 catalog and cached.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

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
    pub schema: String,
    pub name: String,
    pub columns: Vec<Column>,
}

impl TableSchema {
    pub fn qualified_name(&self) -> String {
        format!("{}.{}", self.schema, self.name)
    }
}

/// Where table definitions come from: a live database, or a saved capture.
pub trait Catalog {
    /// Returns `None` if no table has this ID (any more).
    fn load(&mut self, id: TableId) -> anyhow::Result<Option<TableSchema>>;
}

#[derive(Default)]
pub struct SchemaCache {
    tables: HashMap<TableId, Option<TableSchema>>,
}

impl SchemaCache {
    pub fn get(
        &mut self,
        id: TableId,
        catalog: &mut dyn Catalog,
    ) -> anyhow::Result<Option<&TableSchema>> {
        let slot = match self.tables.entry(id) {
            Entry::Occupied(slot) => return Ok(slot.into_mut().as_ref()),
            Entry::Vacant(slot) => slot,
        };
        let schema = catalog.load(id)?;
        match &schema {
            Some(s) => tracing::debug!(table = s.qualified_name(), "loaded table definition"),
            None => tracing::warn!(
                tablespace = id.tablespace,
                object = id.object,
                "logged changes belong to a table that no longer exists; skipping them"
            ),
        }
        Ok(slot.insert(schema).as_ref())
    }

    /// Forgets a table, along with any other partitions of the same table.
    pub fn invalidate(&mut self, id: TableId) {
        let Some(Some(gone)) = self.tables.remove(&id) else {
            return;
        };
        self.tables.retain(|_, t| {
            t.as_ref()
                .is_none_or(|t| (&t.schema, &t.name) != (&gone.schema, &gone.name))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Counting(u32);
    impl Catalog for Counting {
        fn load(&mut self, id: TableId) -> anyhow::Result<Option<TableSchema>> {
            self.0 += 1;
            let name = if id.object < 10 {
                "PARTITIONED"
            } else {
                "OTHER"
            };
            Ok(Some(TableSchema {
                schema: "S".into(),
                name: name.into(),
                columns: vec![],
            }))
        }
    }

    #[test]
    fn invalidating_one_partition_reloads_its_siblings_only() {
        let ids = [1, 2, 10].map(|object| TableId {
            tablespace: 2,
            object,
        });
        let (mut cache, mut catalog) = (SchemaCache::default(), Counting(0));
        for id in ids.iter().chain(&ids) {
            cache.get(*id, &mut catalog).unwrap();
        }
        assert_eq!(catalog.0, 3);
        cache.invalidate(ids[0]);
        for id in ids {
            cache.get(id, &mut catalog).unwrap();
        }
        assert_eq!(catalog.0, 5);
    }
}
