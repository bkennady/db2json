//! Captures: raw log bytes saved with the table definitions needed to decode
//! them. They reproduce a decoding problem without a database.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use anyhow::Context;
use serde::{Deserialize, Serialize};

use crate::decode::{Decoder, OnDecodeError, TableFilter};
use crate::event::ChangeEvent;
use crate::gaps::IgnoredGaps;
use crate::history::History;
use crate::parser::{self, Body, TableId};
use crate::schema::TableSchema;
use crate::topology::{LogOrder, Topology};
use crate::tx_buffer::{SpillConfig, TxBuffer};

pub const LOG_FILE: &str = "log.bin";
/// The same stretch of the log with the filter off, if it was asked for.
pub const UNFILTERED_FILE: &str = "unfiltered.bin";
pub const CATALOG_FILE: &str = "catalog.json";

#[derive(Debug, Serialize, Deserialize)]
pub struct SavedCatalog {
    pub database: String,
    /// Captured from a pureScale database. Older captures leave it out.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub purescale: bool,
    pub tables: Vec<SavedTable>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SavedTable {
    pub id: TableId,
    #[serde(flatten)]
    pub definition: TableSchema,
}

/// The tables whose definitions a capture of `log` must include: every table with
/// a change, a truncate, an undo or a gap. Without a gap's table, replay could not
/// tell whether it is one we emit, and would skip it. An undo may turn out a gap.
pub fn tables_to_save(log: &[u8]) -> anyhow::Result<BTreeSet<TableId>> {
    let mut ids = BTreeSet::new();
    for record in parser::records(log) {
        match record.context("parsing the captured log")?.body {
            Body::Rows { table, .. }
            | Body::Undo { table, .. }
            | Body::Truncate { table, .. }
            | Body::Gap { table, .. } => {
                ids.insert(table);
            }
            Body::Commit { .. } | Body::Abort | Body::TableAltered(..) | Body::Ignored => {}
        }
    }
    Ok(ids)
}

/// Decodes the capture in `dir`.
pub fn replay(
    dir: &Path,
    filter: TableFilter,
    on_error: OnDecodeError,
    ignore_gaps: IgnoredGaps,
    spill: SpillConfig,
    emit: &mut dyn FnMut(ChangeEvent) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let read = |name| {
        let path = dir.join(name);
        std::fs::read(&path).with_context(|| format!("reading {}", path.display()))
    };
    let log = read(LOG_FILE)?;
    let catalog: SavedCatalog =
        serde_json::from_slice(&read(CATALOG_FILE)?).context("parsing the saved catalog")?;
    let topology = if catalog.purescale {
        Topology::PureScale
    } else {
        Topology::SingleMember
    };
    let mut decoder = Decoder {
        database: catalog.database,
        filter,
        on_error,
        ignore_gaps,
        history: History::from_capture(
            &log,
            catalog.tables.into_iter().map(|t| (t.id, t.definition)),
        )?,
        skipped: HashSet::new(),
        topology,
    };
    let mut order = LogOrder::new(topology);
    let mut transactions = TxBuffer::new(spill);
    for record in parser::records(&log) {
        let record = record.context("parsing the saved log")?;
        order.check(&record)?;
        if let Some(tx) = transactions.apply(record)? {
            decoder.decode(tx, &mut |change| emit(change.event))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::testing::{dms, record, row};

    #[test]
    fn a_capture_keeps_tables_that_only_have_a_gap() {
        let table = |object| TableId {
            tablespace: 2,
            object,
        };
        let mut insert = vec![0, 0];
        insert.extend(row(1));
        // Table 2/4 has a row; 2/5 only NOT LOGGED INITIALLY (DOM 12) and 2/6 only
        // a truncate (DOM 11), with the table at offset 6 as captured.
        let log = [
            record(0x4E, 1, 10, &dms(162, 1, &insert)),
            record(0x4E, 1, 11, &[4, 12, 2, 0, 5, 0, 2, 0, 5, 0, 0, 0]),
            record(
                0x4E,
                1,
                12,
                &[4, 11, 2, 0, 6, 0, 2, 0, 6, 0, 0, 0, 1, 0, 0, 0],
            ),
            record(0x84, 1, 13, &[1, 0, 0, 0, 0, 0, 0, 0]),
        ]
        .concat();
        let ids: Vec<_> = tables_to_save(&log).unwrap().into_iter().collect();
        assert_eq!(ids, [table(4), table(5), table(6)]);
    }
}
