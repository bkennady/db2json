//! Captures: raw log bytes saved with the table definitions needed to decode
//! them. They reproduce a decoding problem without a database.

use std::path::Path;

use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::decode::{Decoder, OnDecodeError, TableFilter};
use crate::event::ChangeEvent;
use crate::parser::{self, TableId};
use crate::schema::{Catalog, SchemaCache, TableSchema};
use crate::tx_buffer::{SpillConfig, TxBuffer};

pub const LOG_FILE: &str = "log.bin";
pub const CATALOG_FILE: &str = "catalog.json";

#[derive(Debug, Serialize, Deserialize)]
pub struct SavedCatalog {
    pub database: String,
    pub tables: Vec<SavedTable>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SavedTable {
    pub id: TableId,
    #[serde(flatten)]
    pub definition: TableSchema,
}

impl Catalog for SavedCatalog {
    fn load(&mut self, id: TableId) -> anyhow::Result<Option<TableSchema>> {
        Ok(self
            .tables
            .iter()
            .find(|t| t.id == id)
            .map(|t| t.definition.clone()))
    }
}

/// Decodes the capture in `dir`.
pub fn replay(
    dir: &Path,
    filter: TableFilter,
    on_error: OnDecodeError,
    emit: &mut dyn FnMut(ChangeEvent) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let read = |name| {
        let path = dir.join(name);
        std::fs::read(&path).with_context(|| format!("reading {}", path.display()))
    };
    let log = read(LOG_FILE)?;
    let mut catalog: SavedCatalog =
        serde_json::from_slice(&read(CATALOG_FILE)?).context("parsing the saved catalog")?;
    let mut decoder = Decoder {
        database: catalog.database.clone(),
        filter,
        on_error,
        schemas: SchemaCache::default(),
    };
    let mut transactions = TxBuffer::new(SpillConfig::default());
    for record in parser::records(&log) {
        if let Some(tx) = transactions.apply(record.context("parsing the saved log")?)? {
            decoder.decode(tx, &mut catalog, emit)?;
        }
    }
    Ok(())
}
