//! Which definition each table had at each point in the log.
//!
//! The catalog only knows the definitions of now, while the log being read may be
//! older. So the history keeps, for each table, the positions at which its
//! definition changed and what it was in between. A row is decoded with the
//! definition in force at its own position, or not at all.
//!
//! Positions come from the log, read ahead to its end without the filter
//! ([`unfiltered`]). Definitions come from the catalog, which is read between two
//! such scans: if the second finds no change to the table, what was loaded is what
//! the table is after its last change. A definition that had already been replaced
//! when db2json first looked is lost, unless it can be worked out from the next.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use serde::{Deserialize, Serialize};

use crate::checkpoint::replace_file;
use crate::lri::Lri;
use crate::parser::unfiltered::{self, Change};
use crate::parser::{self, Alteration, Body, LogStream, TableId, Tid};
use crate::pipeline::LogSource;
use crate::schema::{AlteredTable, Definition, LOAD_BATCH, Loaded, TableName, TableSchema};

const VERSION: u32 = 1;
/// How long the catalog may go unasked while the log brings nothing to decode. Until
/// it is asked, the restart point stays where it was, in log files that may be pruned.
const IDLE_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// Why a definition ends and the next begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Start {
    /// The history itself begins.
    Beginning,
    Altered(Alteration),
    /// The catalog removed a column's name: a column rename, or part of another
    /// change that has its own record.
    ColumnName,
    /// The catalog changed without any sign of it in the log.
    Unexplained,
}

impl Start {
    /// Whether the table before and after is the same one, under the same name.
    fn keeps_name(self) -> bool {
        match self {
            Self::ColumnName => true,
            Self::Altered(alteration) => match alteration {
                Alteration::ColumnsAdded
                | Alteration::ColumnAdjusted(_)
                | Alteration::Redefined => true,
                Alteration::Created | Alteration::Dropped | Alteration::Renamed => false,
            },
            Self::Beginning | Self::Unexplained => false,
        }
    }

    /// Turns the definition after this change into one that reads the rows before
    /// it. Returns `false` if that is not possible.
    fn undo(self, after: &mut Cow<'_, TableSchema>) -> bool {
        let Self::Altered(alteration) = self else {
            return false;
        };
        match alteration {
            // A row from before has no bytes for the new columns, which the row
            // decoder reports as unavailable.
            Alteration::ColumnsAdded => true,
            Alteration::ColumnAdjusted(change) => {
                let column = usize::from(change.column);
                match after.columns.get(column) {
                    Some(c) if c.nullable == change.nullable_after => {
                        if change.nullable_before != change.nullable_after {
                            after.to_mut().columns[column].nullable = change.nullable_before;
                        }
                        true
                    }
                    _ => false,
                }
            }
            Alteration::Created
            | Alteration::Dropped
            | Alteration::Renamed
            | Alteration::Redefined => false,
        }
    }
}

/// A stretch of the log in which a table's definition did not change.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Epoch {
    /// The record that started it. Rows after this position belong to it.
    from: Lri,
    start: Start,
    /// `None` if it was replaced before db2json could load it.
    definition: Option<Definition>,
    /// The table's name, if that is all that is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<TableName>,
    /// The primary key's columns, as they were named in this stretch. `None` if not
    /// loaded. Not part of the definition: rows read the same with any key, and the
    /// log has no record of a change to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Timeline {
    id: TableId,
    /// `SYSCAT.TABLES.ALTER_TIME` when the table was last loaded.
    alter_time: Option<String>,
    /// Never empty, in log order. The first has position 0:0.
    epochs: Vec<Epoch>,
    /// The catalog showed another number of key columns than the last epoch has. The
    /// change may not be committed, and loading the table would wait for it, so that is
    /// left until a row needs the key.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    key_outdated: bool,
}

impl Timeline {
    fn new(id: TableId) -> Self {
        Self {
            id,
            alter_time: None,
            epochs: vec![Epoch {
                from: Lri::new(0, 0),
                start: Start::Beginning,
                definition: None,
                name: None,
                key: None,
            }],
            key_outdated: false,
        }
    }

    /// Index of the epoch a record at `lri` belongs to.
    fn at(&self, lri: Lri) -> usize {
        self.epochs
            .partition_point(|e| e.from < lri)
            .saturating_sub(1)
    }

    fn knows(&self, lri: Lri) -> bool {
        self.epochs.iter().any(|e| e.from == lri)
    }

    fn last(&mut self) -> &mut Epoch {
        self.epochs.last_mut().expect("a timeline is never empty")
    }

    /// Adds a change, unless it is known. `leaving` is the name the table had
    /// before it, if the log told.
    fn add(&mut self, lri: Lri, start: Start, leaving: Option<TableName>) {
        if self.knows(lri) {
            return;
        }
        let before = self.at(lri);
        if self.epochs[before].definition.is_none() && leaving.is_some() {
            self.epochs[before].name = leaving;
        }
        // Dropping a wide table removes many names. The rows between them, if any,
        // are equally unreadable, so the first and the last are enough.
        if let [.., a, b] = &mut self.epochs[..=before]
            && [&*a, &*b]
                .iter()
                .all(|e| e.start == Start::ColumnName && e.definition.is_none())
            && start == Start::ColumnName
        {
            b.from = lri;
            return;
        }
        let gone = start == Start::Altered(Alteration::Dropped);
        self.epochs.insert(
            before + 1,
            Epoch {
                from: lri,
                start,
                definition: gone.then_some(Definition::Gone),
                name: None,
                key: None,
            },
        );
    }

    /// Whether a row of the table needs its key loaded: it changed, or the history was
    /// written before keys were kept.
    fn lacks_key(&self) -> bool {
        self.epochs.last().is_some_and(|e| {
            (self.key_outdated || e.key.is_none()) && e.definition != Some(Definition::Gone)
        })
    }

    /// The key in the epoch of `lri`, or in the next that has one: a definition
    /// worked out from a later one has the later one's column names.
    fn key(&self, lri: Lri) -> Option<&[String]> {
        self.epochs[self.at(lri)..]
            .iter()
            .find_map(|e| e.key.as_deref())
    }

    fn in_force(&self, lri: Lri) -> InForce<'_> {
        let at = self.at(lri);
        let epoch = &self.epochs[at];
        match &epoch.definition {
            Some(Definition::Table(table)) => return InForce::Table(Cow::Borrowed(table)),
            Some(Definition::Unreadable { name, reason }) => {
                return InForce::Unreadable { name, reason };
            }
            Some(Definition::Gone) => return InForce::Gone,
            None => {}
        }
        if let Some(table) = self.worked_out(at) {
            return InForce::Table(table);
        }
        // The table no longer exists, so nothing can follow from its rows.
        if matches!(
            self.epochs.last().and_then(|e| e.definition.as_ref()),
            Some(Definition::Gone)
        ) {
            return InForce::Gone;
        }
        InForce::Lost {
            name: self.name_at(at),
            changed: self.epochs.get(at + 1).map(|e| e.from),
        }
    }

    /// The definition of epoch `at`, derived from the next one that is known.
    fn worked_out(&self, at: usize) -> Option<Cow<'_, TableSchema>> {
        let known = (at + 1..self.epochs.len()).find(|&i| self.epochs[i].definition.is_some())?;
        let Some(Definition::Table(table)) = &self.epochs[known].definition else {
            return None;
        };
        let mut table = Cow::Borrowed(table);
        self.epochs[at + 1..=known]
            .iter()
            .rev()
            .all(|e| e.start.undo(&mut table))
            .then_some(table)
    }

    /// The table's name in epoch `at`, from the nearest epoch that has it with
    /// only changes that keep the name in between.
    fn name_at(&self, at: usize) -> Option<TableName> {
        let name = |e: &Epoch| {
            e.name
                .clone()
                .or_else(|| e.definition.as_ref()?.name().cloned())
        };
        if let Some(name) = name(&self.epochs[at]) {
            return Some(name);
        }
        let later = self.epochs[at + 1..]
            .iter()
            .take_while(|e| e.start.keeps_name())
            .find_map(name);
        later.or_else(|| {
            (1..=at)
                .rev()
                .take_while(|&i| self.epochs[i].start.keeps_name())
                .find_map(|i| name(&self.epochs[i - 1]))
        })
    }
}

/// What is known of a table at some position.
#[derive(Debug, PartialEq, Eq)]
pub enum InForce<'a> {
    Table(Cow<'a, TableSchema>),
    /// The table has a column db2json does not support.
    Unreadable {
        name: &'a TableName,
        reason: &'a str,
    },
    /// The table has been dropped, and its definition was never seen.
    Gone,
    /// The definition was replaced, at `changed`, before db2json saw it.
    Lost {
        name: Option<TableName>,
        changed: Option<Lri>,
    },
}

#[derive(Debug, Default)]
struct Scan {
    /// Changes by transactions that have not ended.
    open: HashMap<(LogStream, Tid), Vec<(Lri, Change)>>,
}

impl Scan {
    /// Returns a transaction's changes when it commits.
    fn apply(
        &mut self,
        key: (LogStream, Tid),
        lri: Lri,
        change: Change,
    ) -> Option<Vec<(Lri, Change)>> {
        match change {
            Change::Commit => self.open.remove(&key),
            Change::Abort => {
                self.open.remove(&key);
                None
            }
            change @ (Change::Altered(..) | Change::ColumnNameRemoved(_)) => {
                self.open.entry(key).or_default().push((lri, change));
                None
            }
        }
    }

    fn changes(&self, id: TableId, name: Option<&TableName>) -> bool {
        self.open
            .values()
            .flatten()
            .any(|(_, change)| match change {
                Change::Altered(altered, _) => *altered == id,
                Change::ColumnNameRemoved(removed) => Some(removed) == name,
                Change::Commit | Change::Abort => false,
            })
    }
}

#[derive(Debug)]
pub struct History {
    /// The earliest position it covers.
    start: Lri,
    tables: BTreeMap<TableId, Timeline>,
    /// Where to save it, if anywhere.
    file: Option<HistoryFile>,
    /// Every committed change before this is in `tables`.
    scanned: Lri,
    scan: Scan,
    /// The end of the last buffer checked, and when that was.
    checked: Option<(Lri, Instant)>,
    /// Where the log not yet checked begins, if reading has gone past it.
    unchecked: Option<Lri>,
    idle_check_interval: Duration,
}

#[derive(Debug)]
struct HistoryFile {
    path: PathBuf,
    database: String,
}

#[derive(Serialize, Deserialize)]
struct Stored<'a> {
    version: u32,
    database: Cow<'a, str>,
    start_lri: Lri,
    tables: Vec<Cow<'a, Timeline>>,
}

/// Committed changes found by one update.
#[derive(Default)]
struct Found {
    altered: BTreeSet<TableId>,
    names: Vec<(Lri, TableName)>,
}

impl History {
    /// An empty history, for a log read from `start` on.
    pub fn new(start: Lri) -> Self {
        Self {
            start,
            tables: BTreeMap::new(),
            file: None,
            scanned: start,
            scan: Scan::default(),
            checked: None,
            unchecked: None,
            idle_check_interval: IDLE_CHECK_INTERVAL,
        }
    }

    /// An empty history that is saved at `path` as it grows.
    pub fn create(path: &Path, database: &str, start: Lri) -> Self {
        Self {
            file: Some(HistoryFile {
                path: path.to_path_buf(),
                database: database.to_string(),
            }),
            ..Self::new(start)
        }
    }

    /// Continues the history saved at `path` from `start`, the checkpoint's
    /// restart position, forgetting what came before it. Without a file, as after
    /// an upgrade, the history begins at `start`.
    pub fn resume(path: &Path, database: &str, start: Lri) -> anyhow::Result<Self> {
        let mut history = Self::create(path, database, start);
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(history),
            Err(e) => return Err(e).context(format!("reading {}", path.display())),
        };
        let path = path.display();
        let stored: Stored<'_> = serde_json::from_str(&text)
            .with_context(|| format!("{path} is not a valid schema history"))?;
        if stored.version != VERSION {
            bail!("{path} has unsupported version {}", stored.version);
        }
        if stored.database != database {
            bail!(
                "{path} belongs to database {}, but we are connected to {database}",
                stored.database
            );
        }
        if start < stored.start_lri {
            bail!(
                "the checkpoint is at LRI {start}, but the schema history in {path} begins at \
                 {}, so it cannot tell which definitions the changes in between had; restore the \
                 file saved with that checkpoint, or delete it to build a new one from the \
                 catalog and the log",
                stored.start_lri
            );
        }
        for timeline in stored.tables {
            let mut timeline = timeline.into_owned();
            if timeline.epochs.is_empty() || !timeline.epochs.is_sorted_by(|a, b| a.from < b.from) {
                bail!("{path} is not a valid schema history: its positions are out of order");
            }
            let first = timeline.at(start);
            timeline.epochs.drain(..first);
            timeline.epochs[0].from = Lri::new(0, 0);
            timeline.epochs[0].start = Start::Beginning;
            if timeline.epochs.len() > 1 || timeline.epochs[0].definition != Some(Definition::Gone)
            {
                history.tables.insert(timeline.id, timeline);
            }
        }
        Ok(history)
    }

    /// The history of a saved capture, whose definitions were loaded after its last
    /// record. A capture is filtered, so it does not show column renames.
    pub fn from_capture(
        log: &[u8],
        definitions: impl IntoIterator<Item = (TableId, TableSchema)>,
    ) -> anyhow::Result<Self> {
        let mut history = Self::new(Lri::new(0, 0));
        for record in parser::records(log) {
            let record = record.context("parsing the captured log")?;
            let change = match record.body {
                Body::Commit { .. } => Change::Commit,
                Body::Abort => Change::Abort,
                Body::TableAltered(table, alteration) => Change::Altered(table, alteration),
                Body::Rows { .. }
                | Body::Undo { .. }
                | Body::Truncate { .. }
                | Body::Gap { .. }
                | Body::Ignored => continue,
            };
            let key = (record.stream, record.tid);
            if let Some(changes) = history.scan.apply(key, record.lri, change) {
                history.commit(changes, &mut Found::default());
            }
        }
        for (id, table) in definitions {
            let last = history.timeline(id).last();
            last.definition = Some(Definition::Table(table));
        }
        for timeline in history.tables.values_mut() {
            timeline.last().definition.get_or_insert(Definition::Gone);
            // Nor does it show the names of dropped tables. Most are dropped to be
            // created again, so the next table with the ID decides whether the
            // filter lets an unreadable row through.
            let mut next = None;
            for epoch in timeline.epochs.iter_mut().rev() {
                match &epoch.definition {
                    Some(definition) => next = definition.name().cloned().or(next),
                    None => epoch.name.clone_from(&next),
                }
            }
        }
        Ok(history)
    }

    /// What `table` looked like to a record at `lri`.
    pub fn in_force(&self, table: TableId, lri: Lri) -> anyhow::Result<InForce<'_>> {
        if lri < self.start {
            bail!(
                "the change at LRI {lri} is older than the schema history, which begins at {}",
                self.start
            );
        }
        Ok(self
            .tables
            .get(&table)
            .map_or(InForce::Gone, |t| t.in_force(lri)))
    }

    /// The columns of `table`'s primary key for a record at `lri`: empty without a
    /// key, `None` if it is not known. This is the last key seen under that
    /// definition, so a key changed since may be newer than the record.
    pub fn key(&self, table: TableId, lri: Lri) -> Option<&[String]> {
        self.tables.get(&table)?.key(lri)
    }

    /// The latest position from which a restart still finds every definition change,
    /// if that is before what has been read. It is the first change of the oldest
    /// open transaction that changes a definition, or the start of the log that has
    /// not been checked for changes.
    pub fn oldest_needed(&self) -> Option<Lri> {
        self.scan
            .open
            .values()
            .filter_map(|changes| Some(changes.first()?.0))
            .chain(self.unchecked)
            .min()
    }

    /// Makes the history complete for the records in `buf`, which were read up to
    /// `next`. Must be called before any of them is decoded.
    ///
    /// `floor` is the oldest position whose records may still be decoded. Returns
    /// `false` if `stop` was set before it was done.
    pub fn update<S: LogSource + ?Sized>(
        &mut self,
        source: &mut S,
        buf: &[u8],
        next: Lri,
        floor: Lri,
        stop: &AtomicBool,
    ) -> anyhow::Result<bool> {
        if buf.is_empty() && self.checked.is_some_and(|(end, _)| end == next) {
            return Ok(true);
        }
        let mut needed = false;
        let mut with_rows = BTreeSet::new();
        let mut scan = !self.scan.open.is_empty() && self.scanned < next;
        for record in parser::records(buf) {
            // Reported when the record is read for its changes.
            let Ok(record) = record else { break };
            match record.body {
                // An undo that matches no change is a gap in its table.
                Body::Rows { table, .. }
                | Body::Undo { table, .. }
                | Body::Truncate { table, .. }
                | Body::Gap { table, .. } => {
                    needed = true;
                    with_rows.insert(table);
                }
                Body::TableAltered(table, _) => {
                    needed = true;
                    scan |= record.lri >= self.scanned
                        && !self.tables.get(&table).is_some_and(|t| t.knows(record.lri));
                }
                Body::Commit { .. } | Body::Abort | Body::Ignored => {}
            }
        }
        // Other activity in the database moves the log on without a row to decode.
        // Asking the catalog each time would be load for nothing.
        if let Some((end, at)) = self.checked
            && !needed
            && self.scan.open.is_empty()
            && at.elapsed() < self.idle_check_interval
        {
            self.unchecked = Some(end);
            return Ok(true);
        }
        // Asked after the read, so a change that any record in `buf` follows has
        // been committed and shows.
        let latest = self.tables.values().filter_map(|t| t.alter_time.as_deref());
        let listed = source
            .altered_since(latest.max())
            .context("looking for altered tables")?;
        let mut outdated = false;
        for table in &listed {
            if let Some(known) = self.tables.get_mut(&table.id)
                && !known.key_outdated
                && let Some(key) = &known.last().key
                && key.len() != table.key_columns
            {
                known.key_outdated = true;
                outdated = true;
            }
        }
        let altered: BTreeMap<TableId, AlteredTable> = listed
            .into_iter()
            .filter(|t| {
                self.tables
                    .get(&t.id)
                    .is_none_or(|known| known.alter_time.as_ref() != Some(&t.alter_time))
            })
            .map(|t| (t.id, t))
            .collect();
        let mut wanted: BTreeSet<_> = with_rows
            .into_iter()
            .filter(|id| self.tables.get(id).is_none_or(Timeline::lacks_key))
            .collect();
        if scan || !wanted.is_empty() || !altered.is_empty() {
            wanted.extend(altered.keys());
            if !self.load(source, wanted, &altered, floor, stop)? {
                return Ok(false);
            }
            self.save()?;
        } else if outdated {
            self.save()?;
        }
        self.scanned = self.scanned.max(next);
        self.checked = Some((next, Instant::now()));
        self.unchecked = None;
        Ok(true)
    }

    /// Reads ahead to the end of the log, then loads the `wanted` tables and those
    /// found to have changed. See the module documentation for why it scans twice.
    fn load<S: LogSource + ?Sized>(
        &mut self,
        source: &mut S,
        mut wanted: BTreeSet<TableId>,
        altered: &BTreeMap<TableId, AlteredTable>,
        floor: Lri,
        stop: &AtomicBool,
    ) -> anyhow::Result<bool> {
        let mut found = Found::default();
        if !self.scan_ahead(source, &mut found, stop)? {
            return Ok(false);
        }
        loop {
            wanted.extend(self.tables.values().filter_map(|t| {
                t.epochs
                    .last()
                    .is_some_and(|e| e.definition.is_none())
                    .then_some(t.id)
            }));
            // The catalog makes a reader wait for the transaction changing a table
            // to end. Nothing else can have rows in it meanwhile, so skip it: the
            // scan goes on from here, and finds the end.
            wanted.retain(|&id| !self.scan.changes(id, altered.get(&id).map(|t| &t.name)));
            if wanted.is_empty() {
                return Ok(true);
            }
            if wanted.len() > 100 {
                tracing::info!(tables = wanted.len(), "loading table definitions");
            }
            let mut loaded = Vec::with_capacity(wanted.len());
            let ids: Vec<_> = wanted.iter().copied().collect();
            for ids in ids.chunks(LOAD_BATCH) {
                if stop.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                loaded.extend(source.load_all(ids)?);
            }
            let mut since = Found::default();
            if !self.scan_ahead(source, &mut since, stop)? {
                return Ok(false);
            }
            found.names.extend(since.names.iter().cloned());
            wanted.clear();
            for Loaded {
                id,
                definition,
                key,
            } in loaded
            {
                let renamed = |(_, name): &(Lri, TableName)| Some(name) == definition.name();
                if since.altered.contains(&id) || since.names.iter().any(renamed) {
                    wanted.insert(id);
                    continue;
                }
                self.assign(id, definition, &found.names, floor);
                let timeline = self.timeline(id);
                timeline.last().key = Some(key);
                timeline.key_outdated = false;
                if let Some(table) = altered.get(&id) {
                    self.timeline(id).alter_time = Some(table.alter_time.clone());
                }
            }
        }
    }

    /// Reads the unfiltered log from where the last scan ended to its end.
    fn scan_ahead<S: LogSource + ?Sized>(
        &mut self,
        source: &mut S,
        found: &mut Found,
        stop: &AtomicBool,
    ) -> anyhow::Result<bool> {
        let (from, mut bytes, mut buf) = (self.scanned, 0, Vec::new());
        loop {
            if stop.load(Ordering::Relaxed) {
                return Ok(false);
            }
            let read = source.read_unfiltered(self.scanned, &mut buf)?;
            anyhow::ensure!(
                !buf.is_empty() || read.at_end || read.next != self.scanned,
                "db2ReadLog returned nothing from LRI {} without reaching the end of the log; \
                 if LOG_BUFFER_BYTES is set, raise it",
                self.scanned
            );
            for record in unfiltered::records(&buf) {
                let record = record.with_context(|| {
                    format!("looking for definition changes after LRI {}", self.scanned)
                })?;
                let Some(change) = record.change else {
                    continue;
                };
                let key = (record.stream, record.tid);
                if let Some(changes) = self.scan.apply(key, record.lri, change) {
                    self.commit(changes, found);
                }
            }
            self.scanned = read.next;
            bytes += buf.len();
            if read.at_end {
                tracing::debug!(%from, to = %self.scanned, bytes, "looked for definition changes");
                return Ok(true);
            }
        }
    }

    fn timeline(&mut self, id: TableId) -> &mut Timeline {
        self.tables.entry(id).or_insert_with(|| Timeline::new(id))
    }

    /// Records the changes of a committed transaction.
    fn commit(&mut self, changes: Vec<(Lri, Change)>, found: &mut Found) {
        // The names removed since the last record about a table. Dropping or
        // renaming a table removes them just before its own record.
        let mut leaving = BTreeSet::new();
        let mut complete = false;
        for (lri, change) in changes {
            match change {
                Change::Altered(id, alteration) => {
                    complete = true;
                    let name = match alteration {
                        Alteration::Dropped | Alteration::Renamed if leaving.len() == 1 => {
                            leaving.first().cloned()
                        }
                        _ => None,
                    };
                    self.timeline(id).add(lri, Start::Altered(alteration), name);
                    found.altered.insert(id);
                }
                Change::ColumnNameRemoved(name) => {
                    if std::mem::take(&mut complete) {
                        leaving.clear();
                    }
                    for timeline in self.tables.values_mut() {
                        let at = timeline.at(lri);
                        let definition = timeline.epochs[at].definition.as_ref();
                        if definition.and_then(Definition::name) == Some(&name) {
                            timeline.add(lri, Start::ColumnName, None);
                            found.altered.insert(timeline.id);
                        }
                    }
                    found.names.push((lri, name.clone()));
                    leaving.insert(name);
                }
                Change::Commit | Change::Abort => {}
            }
        }
    }

    /// Takes `definition` as what the table is after its last change. `names` are
    /// the column names removed since the table was last known.
    fn assign(
        &mut self,
        id: TableId,
        definition: Definition,
        names: &[(Lri, TableName)],
        floor: Lri,
    ) {
        let scanned = self.scanned;
        let timeline = self.timeline(id);
        // Where the table's name was not known, the removal could not be matched
        // to it until now.
        for (lri, name) in names {
            if Some(name) == definition.name()
                && timeline.epochs[timeline.at(*lri)].definition.is_none()
            {
                timeline.add(*lri, Start::ColumnName, None);
            }
        }
        let last = timeline.last();
        match &last.definition {
            None => last.definition = Some(definition),
            Some(known) if *known == definition => {}
            Some(_) => {
                // Not seen to happen. Nothing shows which rows came first, so none
                // up to here can be trusted to either definition.
                tracing::warn!(
                    tablespace = id.tablespace,
                    object = id.object,
                    from = %floor,
                    to = %scanned,
                    "a table definition changed without a log record that shows where"
                );
                let mut begin = |from, definition| {
                    let last = timeline.last();
                    if from <= last.from {
                        last.definition = definition;
                    } else {
                        timeline.epochs.push(Epoch {
                            from,
                            start: Start::Unexplained,
                            definition,
                            name: None,
                            key: None,
                        });
                    }
                };
                begin(just_before(floor), None);
                begin(just_before(scanned), Some(definition));
            }
        }
    }

    fn save(&self) -> anyhow::Result<()> {
        let Some(HistoryFile { path, database }) = &self.file else {
            return Ok(());
        };
        let stored = Stored {
            version: VERSION,
            database: database.into(),
            start_lri: self.start,
            tables: self.tables.values().map(Cow::Borrowed).collect(),
        };
        replace_file(path, &stored)
    }
}

/// A position that `lri` comes after and nothing earlier in the log does.
fn just_before(lri: Lri) -> Lri {
    match lri.part2.checked_sub(1) {
        Some(part2) => Lri::new(lri.part1, part2),
        None => Lri::new(lri.part1.saturating_sub(1), u64::MAX),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::testing::{dms, record, removed_name, row, unfiltered};
    use crate::pipeline::Read;
    use crate::schema::{Catalog, Column, ColumnType};

    /// The table every `dms` record is about.
    const T: TableId = TableId {
        tablespace: 2,
        object: 4,
    };
    static GO: AtomicBool = AtomicBool::new(false);

    fn table(column: &str) -> Definition {
        Definition::Table(TableSchema {
            name: TableName {
                schema: "S".into(),
                name: "T".into(),
            },
            columns: vec![Column {
                name: column.into(),
                ty: ColumnType::Integer,
                nullable: false,
            }],
        })
    }

    fn at(lsn: u64) -> Lri {
        Lri::new(1, lsn)
    }

    /// A database in which other sessions act at set moments: each `load` first
    /// runs the next of `during_load`.
    #[derive(Default)]
    struct Db {
        unfiltered: Vec<(u64, Vec<u8>)>,
        column: &'static str,
        alter_time: u32,
        during_load: Vec<fn(&mut Db)>,
        loads: usize,
        asked: usize,
    }

    impl Db {
        fn new() -> Self {
            Self {
                column: "A",
                ..Self::default()
            }
        }

        fn rename(&mut self, lsn: u64) {
            let body = removed_name(b"S", b"T", b"A");
            self.unfiltered.push((lsn, unfiltered(0x4E, 9, lsn, &body)));
            self.alter_time += 1;
        }

        fn end(&mut self, kind: u16, lsn: u64) {
            self.unfiltered
                .push((lsn, unfiltered(kind, 9, lsn, &[0; 8])));
        }
    }

    impl Catalog for Db {
        fn load(&mut self, _: TableId) -> anyhow::Result<Definition> {
            self.loads += 1;
            let loaded = table(self.column);
            if !self.during_load.is_empty() {
                self.during_load.remove(0)(self);
            }
            Ok(loaded)
        }

        fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
            self.asked += 1;
            Ok(vec![AlteredTable {
                id: T,
                name: TableName {
                    schema: "S".into(),
                    name: "T".into(),
                },
                alter_time: self.alter_time.to_string(),
                key_columns: 0,
            }])
        }
    }

    impl LogSource for Db {
        fn read(&mut self, _: Lri, _: &mut Vec<u8>) -> anyhow::Result<Read> {
            unreachable!("the history reads only the unfiltered log")
        }

        fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            buf.clear();
            let mut next = from;
            for (lsn, bytes) in self.unfiltered.iter().filter(|(lsn, _)| at(*lsn) >= from) {
                buf.extend(bytes);
                next = at(lsn + 1);
            }
            Ok(Read { next, at_end: true })
        }
    }

    /// The column the table had for a record at `lsn`, if known.
    fn column(history: &History, lsn: u64) -> Option<String> {
        match history.in_force(T, at(lsn)).unwrap() {
            InForce::Table(table) => Some(table.columns[0].name.clone()),
            InForce::Lost { .. } => None,
            other => panic!("{other:?}"),
        }
    }

    /// Updates `history` for a read that ended at `next` with a row in it.
    fn update(history: &mut History, db: &mut Db, next: u64, floor: u64) {
        let mut insert = vec![0, 0];
        insert.extend(row(1));
        let buf = record(0x4E, 1, next - 1, &dms(162, 1, &insert));
        assert!(history.update(db, &buf, at(next), at(floor), &GO).unwrap());
    }

    /// Updates `history` for a read that ended at `next` and returned nothing.
    fn pass(history: &mut History, db: &mut Db, next: u64) {
        assert!(history.update(db, &[], at(next), at(next), &GO).unwrap());
    }

    #[test]
    fn a_rename_takes_effect_at_its_record_not_at_its_commit() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        db.rename(10);
        db.column = "B";
        db.end(0x84, 20);
        update(&mut history, &mut db, 25, 5);
        // A row at 15 is the renaming transaction's own.
        for (lsn, expected) in [(9, "A"), (15, "B"), (30, "B")] {
            assert_eq!(column(&history, lsn).unwrap(), expected, "at {lsn}");
        }
    }

    #[test]
    fn an_open_rename_is_not_waited_for_and_holds_the_restart_point() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        assert_eq!((db.loads, history.oldest_needed()), (1, None));
        db.rename(10);
        update(&mut history, &mut db, 12, 5);
        // Loading the table would wait until the rename commits.
        assert_eq!((db.loads, history.oldest_needed()), (1, Some(at(10))));
        assert_eq!(column(&history, 11).unwrap(), "A");
        db.column = "B";
        db.end(0x84, 20);
        update(&mut history, &mut db, 25, 12);
        assert_eq!((db.loads, history.oldest_needed()), (2, None));
        assert_eq!(column(&history, 11).unwrap(), "B");
    }

    #[test]
    fn a_rename_that_rolls_back_changes_nothing() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        db.rename(10);
        db.end(0x41, 20);
        update(&mut history, &mut db, 25, 5);
        assert_eq!(history.tables[&T].epochs.len(), 1);
        assert_eq!(history.oldest_needed(), None);
        assert_eq!(column(&history, 30).unwrap(), "A");
    }

    #[test]
    fn a_table_changed_while_it_is_loaded_is_loaded_again() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        db.rename(10);
        db.column = "B";
        db.end(0x84, 11);
        // Renamed again after the catalog was read and before the second scan.
        db.during_load.push(|db| {
            db.rename(20);
            db.column = "C";
            db.end(0x84, 21);
        });
        update(&mut history, &mut db, 12, 5);
        assert_eq!(column(&history, 9).unwrap(), "A");
        // "B" was seen, but nothing shows that it was in force at 15 and not "C".
        assert_eq!(column(&history, 15), None);
        assert_eq!(column(&history, 25).unwrap(), "C");
    }

    #[test]
    fn a_change_the_log_does_not_show_makes_the_rows_around_it_unreadable() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        db.column = "B";
        db.alter_time += 1;
        db.end(0x84, 20);
        update(&mut history, &mut db, 15, 8);
        for (lsn, expected) in [(7, Some("A")), (8, None), (20, None), (21, Some("B"))] {
            assert_eq!(column(&history, lsn).as_deref(), expected, "at {lsn}");
        }
    }

    #[test]
    fn a_table_the_catalog_did_not_list_is_loaded_when_its_rows_are_met() {
        struct Unlisted(Db);
        impl Catalog for Unlisted {
            fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
                self.0.load(id)
            }
            fn altered_since(&mut self, _: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
                Ok(vec![])
            }
        }
        impl LogSource for Unlisted {
            fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
                self.0.read(from, buf)
            }
            fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
                self.0.read_unfiltered(from, buf)
            }
        }
        let (mut db, mut history) = (Unlisted(Db::new()), History::new(at(1)));
        let mut insert = vec![0, 0];
        insert.extend(row(1));
        let buf = record(0x4E, 1, 10, &dms(162, 1, &insert));
        for next in [11, 12] {
            history.update(&mut db, &buf, at(next), at(1), &GO).unwrap();
        }
        assert_eq!(column(&history, 10).unwrap(), "A");
        assert_eq!(db.0.loads, 1);
    }

    #[test]
    fn the_catalog_is_not_asked_about_log_with_nothing_to_decode() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        for next in 6..20 {
            pass(&mut history, &mut db, next);
        }
        assert_eq!(db.asked, 1);
        update(&mut history, &mut db, 21, 20);
        assert_eq!(db.asked, 2);
        // Not even once when the log does not move.
        history.idle_check_interval = Duration::ZERO;
        pass(&mut history, &mut db, 21);
        assert_eq!(db.asked, 2);
    }

    #[test]
    fn a_rename_in_log_passed_unchecked_is_found_at_its_record() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        db.rename(10);
        db.column = "B";
        db.end(0x84, 11);
        pass(&mut history, &mut db, 15);
        // A restart from after the rename would never find it.
        assert_eq!(history.oldest_needed(), Some(at(5)));
        update(&mut history, &mut db, 20, 15);
        assert_eq!(history.oldest_needed(), None);
        assert_eq!(column(&history, 9).unwrap(), "A");
        assert_eq!(column(&history, 12).unwrap(), "B");
    }

    #[test]
    fn log_with_nothing_to_decode_does_not_hold_the_restart_point_for_long() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        update(&mut history, &mut db, 5, 1);
        pass(&mut history, &mut db, 10);
        assert_eq!(history.oldest_needed(), Some(at(5)));
        history.idle_check_interval = Duration::ZERO;
        pass(&mut history, &mut db, 10);
        assert_eq!((db.asked, history.oldest_needed()), (2, None));
    }

    #[test]
    fn being_told_to_stop_ends_the_update() {
        let (mut db, mut history) = (Db::new(), History::new(at(1)));
        let stop = AtomicBool::new(true);
        assert!(!history.update(&mut db, &[], at(5), at(1), &stop).unwrap());
    }

    #[test]
    fn a_saved_history_is_the_same_when_resumed_and_forgets_what_is_done() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.json");
        let (mut db, mut history) = (Db::new(), History::create(&path, "DB", at(1)));
        update(&mut history, &mut db, 5, 1);
        db.rename(10);
        db.column = "B";
        db.end(0x84, 11);
        update(&mut history, &mut db, 12, 5);

        let resumed = History::resume(&path, "DB", at(5)).unwrap();
        assert_eq!(column(&resumed, 9).unwrap(), "A");
        assert_eq!(column(&resumed, 15).unwrap(), "B");
        // The first change of an open transaction may be the rename itself.
        let resumed = History::resume(&path, "DB", at(10)).unwrap();
        assert_eq!(resumed.tables[&T].epochs.len(), 2);
        let resumed = History::resume(&path, "DB", at(12)).unwrap();
        assert_eq!(resumed.tables[&T].epochs.len(), 1);
        assert_eq!(column(&resumed, 15).unwrap(), "B");
        let error = resumed.in_force(T, at(11)).unwrap_err().to_string();
        assert!(error.contains("older than the schema history"), "{error}");
    }

    /// A database whose only table has a primary key.
    struct Keyed {
        db: Db,
        key: &'static str,
        /// `DROP PRIMARY KEY` has run, if not committed.
        dropped: bool,
    }

    impl Keyed {
        fn new() -> Self {
            Self {
                db: Db::new(),
                key: "A",
                dropped: false,
            }
        }
    }

    impl Catalog for Keyed {
        fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
            self.db.load(id)
        }
        fn load_all(&mut self, ids: &[TableId]) -> anyhow::Result<Vec<Loaded>> {
            let mut loaded = self.db.load_all(ids)?;
            for table in &mut loaded {
                if !self.dropped {
                    table.key = vec![self.key.into()];
                }
            }
            Ok(loaded)
        }
        fn altered_since(&mut self, since: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
            let mut altered = self.db.altered_since(since)?;
            for table in &mut altered {
                table.key_columns = usize::from(!self.dropped);
            }
            Ok(altered)
        }
    }

    impl LogSource for Keyed {
        fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            self.db.read(from, buf)
        }
        fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
            self.db.read_unfiltered(from, buf)
        }
    }

    /// Updates `history` for a read that ended at `next` with a row in it.
    fn update_keyed(history: &mut History, db: &mut Keyed, next: u64) {
        let mut insert = vec![0, 0];
        insert.extend(row(1));
        let buf = record(0x4E, 1, next - 1, &dms(162, 1, &insert));
        assert!(history.update(db, &buf, at(next), at(1), &GO).unwrap());
    }

    #[test]
    fn a_key_column_has_the_name_it_had_at_each_position() {
        let (mut db, mut history) = (Keyed::new(), History::new(at(1)));
        update_keyed(&mut history, &mut db, 5);
        db.db.rename(10);
        db.db.end(0x84, 11);
        db.db.column = "B";
        db.key = "B";
        update_keyed(&mut history, &mut db, 15);
        assert_eq!(history.key(T, at(9)).unwrap(), ["A"]);
        assert_eq!(history.key(T, at(12)).unwrap(), ["B"]);
    }

    #[test]
    fn a_key_that_changes_alone_leaves_the_definition_as_it_was() {
        let (mut db, mut history) = (Keyed::new(), History::new(at(1)));
        update_keyed(&mut history, &mut db, 5);
        db.key = "B";
        db.db.alter_time += 1;
        update_keyed(&mut history, &mut db, 15);
        assert_eq!(history.tables[&T].epochs.len(), 1);
        assert_eq!(column(&history, 3).unwrap(), "A");
        assert_eq!(history.key(T, at(12)).unwrap(), ["B"]);
    }

    #[test]
    fn a_dropped_key_is_loaded_when_a_row_needs_it_and_not_before() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.json");
        let mut db = Keyed::new();
        let mut history = History::create(&path, "DB", at(1));
        history.idle_check_interval = Duration::ZERO;
        update_keyed(&mut history, &mut db, 5);
        // Db2 does not move ALTER_TIME for this. Loading the table now could wait for
        // the transaction that does it, and hold up every other table.
        db.dropped = true;
        assert!(history.update(&mut db, &[], at(8), at(8), &GO).unwrap());
        assert_eq!((db.db.loads, history.key(T, at(6)).unwrap().len()), (1, 1));
        // Later the catalog may no longer list the table, so it is remembered.
        let mut history = History::resume(&path, "DB", at(8)).unwrap();
        update_keyed(&mut history, &mut db, 10);
        assert_eq!((db.db.loads, history.key(T, at(9)).unwrap().len()), (2, 0));
        update_keyed(&mut history, &mut db, 15);
        assert_eq!(db.db.loads, 2);
    }

    #[test]
    fn a_history_saved_without_keys_loads_them_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.json");
        let mut db = Keyed::new();
        update_keyed(&mut History::create(&path, "DB", at(1)), &mut db, 5);
        let mut stored: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let epoch = stored["tables"][0]["epochs"][0].as_object_mut().unwrap();
        assert!(epoch.remove("key").is_some());
        std::fs::write(&path, stored.to_string()).unwrap();

        let mut history = History::resume(&path, "DB", at(5)).unwrap();
        assert_eq!(history.key(T, at(6)), None);
        for next in [10, 15] {
            update_keyed(&mut history, &mut db, next);
        }
        assert_eq!(history.key(T, at(6)).unwrap(), ["A"]);
        assert_eq!(db.db.loads, 2);
    }

    #[test]
    fn a_history_that_does_not_fit_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.json");
        let mut history = History::create(&path, "DB", at(5));
        update(&mut history, &mut Db::new(), 6, 5);
        let refused = |database, lsn| {
            let error = History::resume(&path, database, at(lsn)).unwrap_err();
            format!("{error:#}")
        };
        assert!(refused("OTHER", 5).contains("belongs to database DB"));
        assert!(refused("DB", 4).contains("begins at 1:5"));
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace("\"version\": 1", "\"version\": 2")).unwrap();
        assert!(refused("DB", 5).contains("unsupported version 2"));
        std::fs::write(&path, "{").unwrap();
        assert!(refused("DB", 5).contains("not a valid schema history"));
    }
}
