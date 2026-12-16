//! Turns a committed transaction into change events.

use std::collections::HashMap;

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::event::{ChangeEvent, Metadata, Operation};
use crate::lri::Lri;
use crate::parser::dms_row::{self, Row, RowError};
use crate::parser::{Rid, TableId};
use crate::schema::{Catalog, SchemaCache, TableSchema};
use crate::tx_buffer::{Entry, Op, OwnedImage, Transaction};

/// What to do with a row that cannot be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum OnDecodeError {
    /// Stop, leaving the checkpoint before the transaction.
    #[default]
    Halt,
    /// Log an error, drop the event and carry on.
    Skip,
}

/// Which tables to emit. Empty means all of them.
#[derive(Debug, Clone, Default)]
pub struct TableFilter(Vec<(String, String)>);

impl TableFilter {
    /// Parses `SCHEMA.TABLE` or `SCHEMA.*` patterns.
    pub fn parse<S: AsRef<str>>(patterns: &[S]) -> anyhow::Result<Self> {
        patterns
            .iter()
            .map(|p| {
                let (schema, table) = p
                    .as_ref()
                    .trim()
                    .split_once('.')
                    .with_context(|| format!("table {:?} is not SCHEMA.TABLE", p.as_ref()))?;
                Ok((schema.to_string(), table.to_string()))
            })
            .collect::<anyhow::Result<_>>()
            .map(Self)
    }

    fn accepts(&self, table: &TableSchema) -> bool {
        self.0.is_empty()
            || self
                .0
                .iter()
                .any(|(s, t)| *s == table.schema && (t == "*" || *t == table.name))
    }
}

pub struct Decoder {
    pub database: String,
    pub filter: TableFilter,
    pub on_error: OnDecodeError,
    pub schemas: SchemaCache,
}

/// Rows that moved, waiting for the record about their home slot. Db2 logs the
/// row bytes at the new location first, then rewrites the stub at the home slot.
#[derive(Default)]
struct Moved {
    inserted: HashMap<(TableId, Rid), Vec<u8>>,
    deleted: HashMap<(TableId, Rid), Vec<u8>>,
}

type RawChange = (Operation, Option<Vec<u8>>, Option<Vec<u8>>);

impl Moved {
    /// Works out what an op means to a reader of the table, if anything.
    fn resolve(&mut self, table: TableId, op: Op) -> anyhow::Result<Option<RawChange>> {
        use OwnedImage::*;
        Ok(match op {
            Op::Insert { new: User(new), .. } => Some((Operation::Insert, None, Some(new))),
            Op::Insert {
                rid,
                new: Overflow(new),
            } => {
                self.inserted.insert((table, rid), new);
                None
            }
            Op::Delete { old: User(old), .. } => Some((Operation::Delete, Some(old), None)),
            Op::Delete {
                rid,
                old: Overflow(old),
            } => {
                self.deleted.insert((table, rid), old);
                None
            }
            Op::Delete {
                old: Pointer(to), ..
            } => Some((
                Operation::Delete,
                Some(Self::take(&mut self.deleted, table, to)?),
                None,
            )),
            Op::Update { old, new, .. } => {
                let old = match old {
                    User(b) | Overflow(b) => b,
                    Pointer(to) => Self::take(&mut self.deleted, table, to)?,
                    Internal => return Ok(None),
                    Unknown { kind, format } => bail!(unknown_row(kind, format)),
                };
                let new = match new {
                    User(b) | Overflow(b) => b,
                    Pointer(to) => Self::take(&mut self.inserted, table, to)?,
                    Internal => return Ok(None),
                    Unknown { kind, format } => bail!(unknown_row(kind, format)),
                };
                Some((Operation::Update, Some(old), Some(new)))
            }
            Op::Insert {
                new: Pointer(_), ..
            } => bail!("a row stub was inserted on its own"),
            Op::Insert {
                new: Unknown { kind, format },
                ..
            }
            | Op::Delete {
                old: Unknown { kind, format },
                ..
            } => bail!(unknown_row(kind, format)),
            Op::Truncate => Some((Operation::Truncate, None, None)),
            Op::Insert { new: Internal, .. }
            | Op::Delete { old: Internal, .. }
            | Op::TableAltered => None,
        })
    }

    fn take(
        from: &mut HashMap<(TableId, Rid), Vec<u8>>,
        table: TableId,
        rid: Rid,
    ) -> anyhow::Result<Vec<u8>> {
        from.remove(&(table, rid))
            .context("the log does not contain the bytes of a moved row")
    }
}

fn unknown_row(kind: u8, format: u8) -> String {
    format!("unknown kind of row (type {kind:#04x}, format {format:#04x})")
}

impl Decoder {
    /// Decodes a transaction, handing events to `emit` one at a time.
    pub fn decode(
        &mut self,
        tx: Transaction,
        catalog: &mut dyn Catalog,
        emit: &mut dyn FnMut(ChangeEvent) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let tx_id = tx.tid.to_string();
        let commit_ts = chrono::DateTime::from_timestamp(tx.commit_time.into(), 0)
            .expect("every u32 is a valid timestamp")
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut moved = Moved::default();
        let mut tx_seq = 0;

        for op in tx.into_ops() {
            let Entry { lri, table, op } = op?;
            if matches!(op, Op::TableAltered) {
                self.schemas.invalidate(table);
                continue;
            }
            // Checked first, so that a table we do not emit can never stop us.
            match self.schemas.get(table, catalog)? {
                Some(schema) if self.filter.accepts(schema) => {}
                _ => continue,
            }
            let decoded = moved
                .resolve(table, op)
                .and_then(|raw| raw.map_or(Ok(None), |raw| self.rows(table, raw, catalog)));
            let event = match decoded {
                Ok(Some(parts)) => parts,
                Ok(None) => continue,
                Err(e) if self.on_error == OnDecodeError::Skip => {
                    tracing::error!(%lri, tx_id, error = format!("{e:#}"), "dropping a change");
                    continue;
                }
                Err(e) => return Err(e.context(format!("decoding the change at LRI {lri}"))),
            };
            emit(self.event(event, &tx_id, tx_seq, lri, &commit_ts))?;
            tx_seq += 1;
        }
        Ok(())
    }

    fn rows(
        &mut self,
        table: TableId,
        (operation, old, new): RawChange,
        catalog: &mut dyn Catalog,
    ) -> anyhow::Result<Option<DecodedChange>> {
        let mut retried = false;
        loop {
            let Some(schema) = self.schemas.get(table, catalog)? else {
                return Ok(None);
            };
            let decode = |image: &Option<Vec<u8>>| {
                image
                    .as_deref()
                    .map(|bytes| dms_row::decode(bytes, schema))
                    .transpose()
            };
            match decode(&old).and_then(|old| Ok((old, decode(&new)?))) {
                Ok((before, after)) => {
                    return Ok(Some(DecodedChange {
                        schema: schema.schema.clone(),
                        table: schema.name.clone(),
                        operation,
                        before,
                        after,
                    }));
                }
                // The cached definition may simply be out of date.
                Err(RowError::SchemaMismatch(_)) if !retried => {
                    retried = true;
                    self.schemas.invalidate(table);
                }
                Err(e) => {
                    let name = schema.qualified_name();
                    return Err(anyhow::Error::new(e).context(format!("table {name}")));
                }
            }
        }
    }

    fn event(
        &self,
        change: DecodedChange,
        tx_id: &str,
        tx_seq: u64,
        lri: Lri,
        commit_ts: &str,
    ) -> ChangeEvent {
        let mut unavailable_columns = Vec::new();
        for row in [&change.before, &change.after].into_iter().flatten() {
            for name in &row.unavailable {
                if !unavailable_columns.contains(name) {
                    unavailable_columns.push(name.clone());
                }
            }
        }
        ChangeEvent {
            metadata: Metadata {
                source: "db2json".into(),
                database: self.database.clone(),
                schema: change.schema,
                table: change.table,
                operation: change.operation,
                tx_id: tx_id.into(),
                tx_seq,
                lri,
                commit_ts: commit_ts.into(),
                unavailable_columns,
            },
            before: change.before.map(|r| r.values),
            after: change.after.map(|r| r.values),
        }
    }
}

struct DecodedChange {
    schema: String,
    table: String,
    operation: Operation,
    before: Option<Row>,
    after: Option<Row>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const T: TableId = TableId {
        tablespace: 2,
        object: 4,
    };
    const HOME: Rid = Rid([1, 0, 0, 0, 0, 0]);
    const AWAY: Rid = Rid([2, 0, 0, 0, 0, 0]);

    #[test]
    fn a_row_that_outgrows_its_page_is_one_update() {
        let mut moved = Moved::default();
        let insert = Op::Insert {
            rid: AWAY,
            new: OwnedImage::Overflow(vec![2]),
        };
        assert_eq!(moved.resolve(T, insert).unwrap(), None);
        let stub = Op::Update {
            rid: HOME,
            old: OwnedImage::User(vec![1]),
            new: OwnedImage::Pointer(AWAY),
        };
        let expected = (Operation::Update, Some(vec![1]), Some(vec![2]));
        assert_eq!(moved.resolve(T, stub).unwrap(), Some(expected));
    }

    #[test]
    fn a_stub_without_its_row_is_an_error() {
        let delete = Op::Delete {
            rid: HOME,
            old: OwnedImage::Pointer(AWAY),
        };
        assert!(Moved::default().resolve(T, delete).is_err());
    }

    #[test]
    fn filter_matches_whole_schemas_and_single_tables() {
        let table = |s: &str, t: &str| TableSchema {
            schema: s.into(),
            name: t.into(),
            columns: vec![],
        };
        let filter = TableFilter::parse(&["A.*", "B.ORDERS"]).unwrap();
        assert!(filter.accepts(&table("A", "X")));
        assert!(filter.accepts(&table("B", "ORDERS")));
        assert!(!filter.accepts(&table("B", "X")));
        assert!(TableFilter::parse(&["ORDERS"]).is_err());
    }
}
