//! Turns a committed transaction into change events.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use serde::{Deserialize, Serialize};

use crate::event::{Change, ChangeEvent, Metadata, Operation};
use crate::gaps::{DataGap, IgnoredGaps};
use crate::history::{History, InForce};
use crate::lri::Lri;
use crate::parser::dms_row::{self, Row};
use crate::parser::{Rid, TableId};
use crate::schema::{TableInfo, TableName, TableSchema};
use crate::topology::Topology;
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

/// Which tables to emit: those the include patterns match (every table if there
/// are none), less those the exclude patterns match.
#[derive(Debug, Clone, Default)]
pub struct TableFilter {
    include: Vec<Pattern>,
    exclude: Vec<Pattern>,
}

/// `SCHEMA.TABLE`, or `SCHEMA.*` for a whole schema. Names are compared exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Pattern {
    schema: String,
    table: String,
}

impl Pattern {
    fn parse(text: &str) -> anyhow::Result<Self> {
        let (schema, table) = text
            .trim()
            .split_once('.')
            .with_context(|| format!("table {text:?} is not SCHEMA.TABLE"))?;
        // Accepted, these would match nothing, and an exclusion that matches nothing
        // emits the table it was meant to hold back.
        anyhow::ensure!(
            !schema.is_empty() && !table.is_empty(),
            "table {text:?} is not SCHEMA.TABLE"
        );
        anyhow::ensure!(
            schema != "*",
            "table {text:?} has a wildcard for its schema, which is not supported; list \
             SCHEMA.TABLE for each schema"
        );
        Ok(Self {
            schema: schema.to_string(),
            table: table.to_string(),
        })
    }

    /// Empty entries are skipped, so that `TABLES=` with nothing after it means
    /// the same as leaving it unset.
    fn parse_all<S: AsRef<str>>(patterns: &[S]) -> anyhow::Result<Vec<Self>> {
        patterns
            .iter()
            .map(AsRef::as_ref)
            .filter(|p| !p.trim().is_empty())
            .map(Self::parse)
            .collect()
    }

    fn matches(&self, schema: &str, table: &str) -> bool {
        self.schema == schema && (self.table == "*" || self.table == table)
    }
}

impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.schema, self.table)
    }
}

/// Whether a table's changes are logged in full (`SYSCAT.TABLES.DATACAPTURE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataCapture {
    /// Changes are logged only as far as recovery needs: not enough to decode.
    None,
    Changes,
}

/// A table as the catalog lists it at startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogTable {
    pub schema: String,
    pub name: String,
    pub data_capture: DataCapture,
}

/// How a filter compares with the tables that exist.
#[derive(Debug, PartialEq, Eq)]
pub struct FilterReport {
    /// Patterns, include or exclude, that match no table.
    pub unmatched: Vec<String>,
    /// Whether any table would be emitted.
    pub accepts_any: bool,
    /// Tables the filter lets through whose changes cannot be read, as
    /// `SCHEMA.TABLE`.
    pub uncaptured: Vec<String>,
}

impl TableFilter {
    /// Parses include patterns, `SCHEMA.TABLE` or `SCHEMA.*`.
    pub fn parse<S: AsRef<str>>(patterns: &[S]) -> anyhow::Result<Self> {
        Ok(Self {
            include: Pattern::parse_all(patterns)?,
            exclude: Vec::new(),
        })
    }

    /// Leaves out the tables these patterns match, even if an include pattern
    /// matches them too.
    pub fn excluding<S: AsRef<str>>(mut self, patterns: &[S]) -> anyhow::Result<Self> {
        self.exclude = Pattern::parse_all(patterns)?;
        Ok(self)
    }

    fn accepts(&self, table: &TableName) -> bool {
        self.accepts_name(&table.schema, &table.name)
    }

    fn accepts_name(&self, schema: &str, table: &str) -> bool {
        (self.include.is_empty() || self.include.iter().any(|p| p.matches(schema, table)))
            && !self.exclude.iter().any(|p| p.matches(schema, table))
    }

    /// Compares the filter with `tables`, so that a typo in a pattern, or a table
    /// whose changes would be missing, is reported instead of passed over.
    pub fn report(&self, tables: &[CatalogTable]) -> FilterReport {
        let accepted = |t: &&CatalogTable| self.accepts_name(&t.schema, &t.name);
        let unmatched = self
            .include
            .iter()
            .chain(&self.exclude)
            .filter(|p| !tables.iter().any(|t| p.matches(&t.schema, &t.name)))
            .map(Pattern::to_string)
            .collect();
        // Schemas starting with SYS belong to Db2 (CREATE SCHEMA refuses them,
        // SQL0553N), so they count only if an include pattern asks for them.
        let uncaptured = tables
            .iter()
            .filter(accepted)
            .filter(|t| t.data_capture == DataCapture::None)
            .filter(|t| !(self.include.is_empty() && t.schema.starts_with("SYS")))
            .map(|t| format!("{}.{}", t.schema, t.name))
            .collect();
        FilterReport {
            unmatched,
            accepts_any: tables.iter().any(|t| accepted(&t)),
            uncaptured,
        }
    }
}

pub struct Decoder {
    pub database: String,
    pub filter: TableFilter,
    pub on_error: OnDecodeError,
    /// Gaps to log and carry on past, instead of stopping.
    pub ignore_gaps: IgnoredGaps,
    pub history: History,
    /// Tables already warned about because their changes are skipped.
    pub skipped: HashSet<TableId>,
    /// On pureScale, events name their log stream.
    pub topology: Topology,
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
            // `Decoder::decode` deals with these before getting here.
            Op::Insert { new: Internal, .. }
            | Op::Delete { old: Internal, .. }
            | Op::TableAltered
            | Op::Gap(_) => None,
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
        emit: &mut dyn FnMut(Change) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let info = TxInfo {
            tx_id: tx.tid.to_string(),
            log_stream: match self.topology {
                Topology::SingleMember => None,
                Topology::PureScale => Some(tx.stream.0),
            },
            commit_ts: chrono::DateTime::from_timestamp(tx.commit_time.into(), 0)
                .expect("every u32 is a valid timestamp")
                .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            commit_lri: tx.commit_lri,
        };
        let mut moved = Moved::default();
        let mut infos: HashMap<TableId, Arc<TableInfo>> = HashMap::new();
        let mut tx_seq = 0;

        for op in tx.into_ops() {
            let Entry { lri, table, op, .. } = op?;
            // The history already has the change.
            if matches!(op, Op::TableAltered) {
                continue;
            }
            let definition = self.history.in_force(table, lri)?;
            // Checked first, so that a table we do not emit can never stop us.
            let name = match &definition {
                InForce::Table(table) => Some(&table.name),
                InForce::Unreadable { name, .. } => Some(*name),
                InForce::Lost { name, .. } => name.as_ref(),
                InForce::Gone => {
                    if self.skipped.insert(table) {
                        tracing::warn!(
                            tablespace = table.tablespace,
                            object = table.object,
                            "logged changes belong to a table that was dropped before db2json \
                             could read its definition; skipping them"
                        );
                    }
                    continue;
                }
            };
            if name.is_some_and(|name| !self.filter.accepts(name)) {
                continue;
            }
            if let Op::Gap(kind) = op {
                // Not a decoding error, so ON_DECODE_ERROR=skip does not cover it.
                match name {
                    Some(name) => self.ignore_gaps.check(DataGap {
                        kind,
                        schema: name.schema.clone(),
                        table: name.name.clone(),
                        lri,
                    })?,
                    None if self.ignore_gaps.allows_in_any_table(kind, lri) => {}
                    None => {
                        return Err(unreadable(table, &definition)
                            .context(format!("a {kind} gap at LRI {lri}")));
                    }
                }
                continue;
            }
            let decoded = match &definition {
                InForce::Table(schema) => moved
                    .resolve(table, op)
                    .and_then(|raw| raw.map(|raw| rows(schema, raw)).transpose()),
                // Bookkeeping rows are not changes to the table.
                _ if op.is_internal() => Ok(None),
                _ => Err(unreadable(table, &definition)),
            };
            let change = match decoded {
                Ok(Some(parts)) => parts,
                Ok(None) => continue,
                Err(e) if self.on_error == OnDecodeError::Skip => {
                    tracing::error!(%lri, tx_id = info.tx_id, error = format!("{e:#}"), "dropping a change");
                    continue;
                }
                Err(e) => return Err(e.context(format!("decoding the change at LRI {lri}"))),
            };
            let InForce::Table(schema) = &definition else {
                unreachable!("only a table with a definition decodes to a change")
            };
            let key = self.history.key(table, lri);
            // Nearly always the same as for the row before, so not copied each time.
            let table = match infos.get(&table) {
                Some(known) if known.schema == **schema && known.key.as_deref() == key => {
                    Arc::clone(known)
                }
                _ => {
                    let new = Arc::new(TableInfo {
                        schema: schema.clone().into_owned(),
                        key: key.map(<[String]>::to_vec),
                    });
                    infos.insert(table, Arc::clone(&new));
                    new
                }
            };
            emit(Change {
                event: self.event(change, &info, tx_seq, lri),
                table,
            })?;
            tx_seq += 1;
        }
        Ok(())
    }

    fn event(&self, change: DecodedChange, info: &TxInfo, tx_seq: u64, lri: Lri) -> ChangeEvent {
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
                tx_id: info.tx_id.clone(),
                log_stream: info.log_stream,
                tx_seq,
                lri,
                commit_ts: info.commit_ts.clone(),
                commit_lri: Some(info.commit_lri),
                source_version: Some(env!("CARGO_PKG_VERSION").into()),
                unavailable_columns,
            },
            before: change.before.map(|r| r.values),
            after: change.after.map(|r| r.values),
        }
    }
}

fn rows(schema: &TableSchema, (operation, old, new): RawChange) -> anyhow::Result<DecodedChange> {
    let decode = |image: Option<Vec<u8>>| {
        image
            .map(|bytes| dms_row::decode(&bytes, schema))
            .transpose()
            .with_context(|| format!("table {}", schema.name))
    };
    Ok(DecodedChange {
        schema: schema.name.schema.clone(),
        table: schema.name.name.clone(),
        operation,
        before: decode(old)?,
        after: decode(new)?,
    })
}

/// Why a change to a table without a usable definition cannot be decoded.
fn unreadable(id: TableId, definition: &InForce<'_>) -> anyhow::Error {
    let TableId { tablespace, object } = id;
    match definition {
        InForce::Unreadable { name, reason } => anyhow!("table {name}: {reason}"),
        InForce::Lost { name, changed } => {
            let table = match name {
                Some(name) => format!("table {name}"),
                None => format!("a table with ID {tablespace}.{object}, its name unknown"),
            };
            let changed = match changed {
                Some(lri) => format!(" at LRI {lri}"),
                None => String::new(),
            };
            anyhow!(
                "{table}: its definition was changed again{changed} before db2json could read \
                 it, so this change cannot be decoded; bring the receiver's copy of the table up \
                 to date another way, then go on with ON_DECODE_ERROR=skip until db2json has \
                 caught up"
            )
        }
        InForce::Table(_) | InForce::Gone => {
            anyhow!("no definition for the table with ID {tablespace}.{object}")
        }
    }
}

/// What every event of one transaction shares.
struct TxInfo {
    tx_id: String,
    log_stream: Option<u16>,
    commit_ts: String,
    commit_lri: Lri,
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
        let table = |s: &str, t: &str| TableName {
            schema: s.into(),
            name: t.into(),
        };
        let filter = TableFilter::parse(&["A.*", "B.ORDERS"]).unwrap();
        assert!(filter.accepts(&table("A", "X")));
        assert!(filter.accepts(&table("B", "ORDERS")));
        assert!(!filter.accepts(&table("B", "X")));
        assert!(TableFilter::parse(&["ORDERS"]).is_err());
    }

    #[test]
    fn a_pattern_takes_everything_after_the_first_dot_literally() {
        let name = |schema: &str, name: &str| TableName {
            schema: schema.into(),
            name: name.into(),
        };
        let accepts = |pattern: &str, table: TableName| {
            TableFilter::parse(&[pattern]).unwrap().accepts(&table)
        };
        assert!(accepts("S.T", name("S", "T")));
        assert!(accepts("s.a.b", name("s", "a.b")));
        assert!(accepts("s.a,b", name("s", "a,b")));
        assert!(accepts("s. lead", name("s", " lead")));
        assert!(accepts("s.50%_[x]", name("s", "50%_[x]")));
        // Only a lone asterisk is a wildcard.
        assert!(accepts("s.a*", name("s", "a*")));
        assert!(!accepts("s.a*", name("s", "ab")));
        assert!(!accepts("S.T", name("s", "T")));
        assert!(!accepts("S.T", name("S", "TT")));
        assert!(!accepts("S.*", name("SS", "T")));
    }

    #[test]
    fn excluded_tables_are_left_out_even_when_included() {
        let table = |s: &str, t: &str| TableName {
            schema: s.into(),
            name: t.into(),
        };
        let filter = TableFilter::parse(&["A.*"])
            .unwrap()
            .excluding(&["A.AUDIT", ""])
            .unwrap();
        assert!(filter.accepts(&table("A", "ORDERS")));
        assert!(!filter.accepts(&table("A", "AUDIT")));
        assert!(!filter.accepts(&table("B", "ORDERS")));
        // With no include patterns, every table but the excluded ones.
        let filter = TableFilter::default().excluding(&["A.*"]).unwrap();
        assert!(filter.accepts(&table("B", "ORDERS")));
        assert!(!filter.accepts(&table("A", "ORDERS")));
        assert!(TableFilter::default().excluding(&["AUDIT"]).is_err());
    }

    fn catalog(tables: &[(&str, &str, DataCapture)]) -> Vec<CatalogTable> {
        tables
            .iter()
            .map(|&(schema, name, data_capture)| CatalogTable {
                schema: schema.into(),
                name: name.into(),
                data_capture,
            })
            .collect()
    }

    #[test]
    fn patterns_that_match_no_table_are_reported() {
        let on = DataCapture::Changes;
        let tables = catalog(&[
            ("APP", "ORDERS", on),
            ("APP", "AUDIT", on),
            ("Lower", "t", on),
        ]);
        let report = |include: &[&str], exclude: &[&str]| {
            TableFilter::parse(include)
                .unwrap()
                .excluding(exclude)
                .unwrap()
                .report(&tables)
        };
        assert_eq!(
            report(&["APP.*", "Lower.t"], &["APP.AUDIT"]),
            FilterReport {
                unmatched: vec![],
                accepts_any: true,
                uncaptured: vec![],
            }
        );
        // Names are exact, so a pattern in the wrong case matches nothing.
        assert_eq!(
            report(&["APP.ORDRES", "LOWER.T"], &["APP.NOPE"]),
            FilterReport {
                unmatched: vec!["APP.ORDRES".into(), "LOWER.T".into(), "APP.NOPE".into()],
                accepts_any: false,
                uncaptured: vec![],
            }
        );
        // Every pattern matches, but everything included is also excluded.
        assert_eq!(
            report(&["APP.AUDIT"], &["APP.*"]),
            FilterReport {
                unmatched: vec![],
                accepts_any: false,
                uncaptured: vec![],
            }
        );
        assert!(report(&[], &[]).accepts_any);
    }

    #[test]
    fn tables_without_data_capture_that_the_filter_lets_through_are_reported() {
        use DataCapture::{Changes, None};
        let tables = catalog(&[
            ("APP", "ORDERS", Changes),
            ("APP", "NOTES", None),
            ("OTHER", "LOG", None),
            ("SYSTOOLS", "HMON_ATM_INFO", None),
        ]);
        let report = |include: &[&str], exclude: &[&str]| {
            TableFilter::parse(include)
                .unwrap()
                .excluding(exclude)
                .unwrap()
                .report(&tables)
                .uncaptured
        };
        assert_eq!(report(&[], &[]), ["APP.NOTES", "OTHER.LOG"]);
        assert_eq!(report(&["APP.*"], &[]), ["APP.NOTES"]);
        assert_eq!(report(&[], &["APP.NOTES", "OTHER.*"]), Vec::<String>::new());
        // Db2's own tables count only when asked for by name.
        assert_eq!(report(&["SYSTOOLS.*"], &[]), ["SYSTOOLS.HMON_ATM_INFO"]);
    }

    #[test]
    fn an_empty_filter_setting_emits_every_table() {
        // As from TABLES= in a compose file or a shell.
        let any = TableName {
            schema: "A".into(),
            name: "X".into(),
        };
        for empty in [&[""][..], &["", " "], &[]] {
            assert!(
                TableFilter::parse(empty).unwrap().accepts(&any),
                "{empty:?}"
            );
        }
        // An empty entry beside real ones is ignored, not a match for everything.
        let filter = TableFilter::parse(&["B.ORDERS", ""]).unwrap();
        assert!(!filter.accepts(&any));
    }
}
