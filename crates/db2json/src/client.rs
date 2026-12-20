//! Safe wrapper around `libdb2`: connecting, catalog queries and `db2ReadLog`.
//!
//! All of the crate's `unsafe` code is here.

use std::collections::{BTreeMap, HashMap};
use std::marker::PhantomData;
use std::path::Path;
use std::ptr;
use std::str::FromStr;

use anyhow::{Context, anyhow, bail};
use db2_sys as ffi;

use crate::decode::{CatalogTable, DataCapture};
use crate::lri::Lri;
use crate::parser::{self, TableId, unfiltered};
use crate::pipeline::{LogSource, Read};
use crate::replay::{
    CATALOG_FILE, LOG_FILE, SavedCatalog, SavedTable, UNFILTERED_FILE, tables_to_save,
};
use crate::schema::{
    AlteredTable, Catalog, Column, ColumnType, Definition, LOAD_BATCH, Loaded, TableName,
    TableSchema,
};

/// API level whose structure layouts we use. Works against Db2 11.5.8 and later.
const API_VERSION: u32 = ffi::db2Version11580;

// bindgen checks the bindings against the headers, but not that the headers still
// describe what API_VERSION means, nor what the parser takes for granted. If one of
// these fails after a change of headers, a struct has grown: check which API version
// the new fields belong to before changing the number.
const _: () = {
    assert!(size_of::<ffi::db2LRI>() == 24);
    assert!(size_of::<ffi::db2ReadLogInfoStruct>() == 152);
    assert!(size_of::<ffi::db2ReadLogStruct>() == 64);
    assert!(size_of::<ffi::db2ReadLogFilterData>() == parser::FILTER_DATA_LEN);
    assert!(size_of::<ffi::db2ReadLogFilterDataOff>() == unfiltered::PREFIX_LEN);
};

/// Positions reported by the log manager.
#[derive(Debug, Clone, Copy)]
pub struct LogRange {
    /// Where the log stood when the database was last activated.
    pub activation: Lri,
    /// The end of the log.
    pub current: Lri,
}

struct Handle {
    kind: i16,
    raw: ffi::SQLHANDLE,
}

impl Handle {
    fn new(kind: i16, parent: ffi::SQLHANDLE) -> anyhow::Result<Self> {
        let mut raw = Default::default();
        // SAFETY: `raw` is a valid place to write one handle, and `parent` is
        // either null (for an environment) or a live handle of the parent kind.
        let rc = unsafe { ffi::SQLAllocHandle(kind, parent, &mut raw) };
        if !succeeded(rc) {
            bail!("SQLAllocHandle({kind}) failed with {rc}");
        }
        Ok(Self { kind, raw })
    }

    /// The first diagnostic on this handle.
    fn diagnostic(&self) -> anyhow::Error {
        let mut state = [0u8; 6];
        let mut message = [0u8; 1024];
        let (mut native, mut len) = (0, 0);
        // SAFETY: the buffers outlive the call and the lengths passed are theirs.
        let rc = unsafe {
            ffi::SQLGetDiagRec(
                self.kind,
                self.raw,
                1,
                state.as_mut_ptr(),
                &mut native,
                message.as_mut_ptr(),
                message.len() as i16,
                &mut len,
            )
        };
        if !succeeded(rc) {
            return anyhow!(
                "no diagnostic from Db2; if this happens on connect, check that DB2INSTANCE \
                 names a client instance (see README)"
            );
        }
        let message = c_text(&message).trim().to_string();
        if &state[..5] == b"40001" {
            return LockTimeout(message).into();
        }
        anyhow!(message)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: `raw` was allocated by `new` and is freed only here.
        unsafe { ffi::SQLFreeHandle(self.kind, self.raw) };
    }
}

/// Db2 gave up waiting for a lock, or chose this connection to end a deadlock.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct LockTimeout(String);

fn succeeded(rc: i16) -> bool {
    i32::from(rc) == ffi::SQL_SUCCESS as i32 || i32::from(rc) == ffi::SQL_SUCCESS_WITH_INFO as i32
}

fn c_text(buf: &[u8]) -> String {
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

/// One connection to Db2.
///
/// `db2ReadLog` takes no connection argument: it uses whichever one the calling
/// *thread* opened, and fails with SQL1024N on any other thread. This type is
/// deliberately not `Send`.
pub struct Client {
    // Declared before `env` so that it is freed first.
    dbc: Handle,
    _env: Handle,
    buffer_bytes: u32,
    database: String,
    /// CLI handles are plain integers on some platforms, so say it explicitly.
    _not_send: PhantomData<*const ()>,
}

impl Client {
    pub fn connect(dsn: &str, buffer_bytes: u32) -> anyhow::Result<Self> {
        let env = Handle::new(ffi::SQL_HANDLE_ENV as i16, Default::default())?;
        let dbc = Handle::new(ffi::SQL_HANDLE_DBC as i16, env.raw)?;
        let mut dsn = dsn.as_bytes().to_vec();
        let dsn_len = i16::try_from(dsn.len()).context("the connection string is too long")?;
        // SAFETY: `dsn` outlives the call and `dsn_len` is its length. The
        // remaining pointers are optional outputs.
        let rc = unsafe {
            ffi::SQLDriverConnect(
                dbc.raw,
                Default::default(),
                dsn.as_mut_ptr(),
                dsn_len,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
                ffi::SQL_DRIVER_NOPROMPT as u16,
            )
        };
        if !succeeded(rc) {
            return Err(dbc.diagnostic().context("connecting to Db2"));
        }
        let mut client = Self {
            dbc,
            _env: env,
            buffer_bytes,
            database: String::new(),
            _not_send: PhantomData,
        };
        let rows = client.query("VALUES CURRENT SERVER")?;
        client.database = rows
            .into_iter()
            .flatten()
            .next()
            .flatten()
            .context("Db2 did not report the database name")?
            .trim()
            .to_string();
        Ok(client)
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    /// The server's version and fix pack, such as `DB2 v12.1.6.0`.
    pub fn server_version(&mut self) -> anyhow::Result<String> {
        let rows = self
            .query("SELECT SERVICE_LEVEL FROM SYSIBMADM.ENV_INST_INFO")
            .context("asking for the server's version")?;
        let level = rows.into_iter().flatten().next().flatten();
        Ok(level
            .context("Db2 did not report its version")?
            .trim()
            .to_string())
    }

    /// Whether the database runs on pureScale: only a pureScale instance has a
    /// cluster caching facility. A failed query is an error, not a "no".
    pub fn is_purescale(&mut self) -> anyhow::Result<bool> {
        let rows = self
            .query("SELECT COUNT(*) FROM SYSIBMADM.DB2_CF")
            .context("checking whether the database is pureScale")?;
        let count = rows
            .into_iter()
            .flatten()
            .next()
            .flatten()
            .context("Db2 did not report how many caching facilities it has")?;
        let count: u64 = count
            .trim()
            .parse()
            .with_context(|| format!("unexpected caching facility count {count:?}"))?;
        Ok(count > 0)
    }

    /// Every table whose changes could be emitted.
    pub fn tables(&mut self) -> anyhow::Result<Vec<CatalogTable>> {
        self.query(
            "SELECT TABSCHEMA, TABNAME, DATACAPTURE FROM SYSCAT.TABLES \
             WHERE TYPE IN ('T', 'S', 'H', 'U')",
        )
        .context("listing tables")?
        .into_iter()
        .map(|row| {
            let [Some(schema), Some(name), Some(capture)] = &row[..] else {
                bail!("unexpected catalog row {row:?}")
            };
            let data_capture = match capture.trim() {
                "N" => DataCapture::None,
                // L also logs LONG VARCHAR columns in full.
                "Y" | "L" => DataCapture::Changes,
                other => bail!("{schema}.{name} has unknown DATACAPTURE {other:?}"),
            };
            Ok(CatalogTable {
                schema: schema.trim_end().to_string(),
                name: name.clone(),
                data_capture,
            })
        })
        .collect()
    }

    /// Runs a query with a special register set to `value`, then sets it back.
    fn query_with(
        &mut self,
        register: &str,
        value: &str,
        query: impl FnOnce(&mut Self) -> anyhow::Result<Vec<Vec<Option<String>>>>,
    ) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let before = self
            .query(&format!("VALUES CURRENT {register}"))?
            .into_iter()
            .flatten()
            .next()
            .with_context(|| format!("Db2 did not report CURRENT {register}"))?;
        self.query(&format!("SET CURRENT {register} = {value}"))?;
        let rows = query(self);
        // Without a value, the lock timeout is the database's own.
        let before = before.as_deref().map_or("NULL", str::trim);
        self.query(&format!("SET CURRENT {register} = {before}"))?;
        rows
    }

    /// The catalog's rows for `definitions`.
    fn definition_rows(&mut self, ids: &[TableId]) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let wanted: Vec<_> = ids
            .iter()
            .map(|id| format!("({}, {})", id.tablespace, id.object))
            .collect();
        // LATERAL, because these views are unions, and Db2 12.1.1 would build all of one
        // before an ordinary join. A distinct type's attributes are with the type, not
        // the column.
        let sql = format!(
            "WITH W (S, O) AS (VALUES {}), \
             N (S, O, TABSCHEMA, TABNAME) AS ( \
             SELECT W.S, W.O, T.TABSCHEMA, T.TABNAME FROM W JOIN SYSCAT.TABLES T \
             ON T.TBSPACEID = W.S AND T.TABLEID = W.O AND T.TYPE IN ('T', 'S', 'H', 'U') \
             UNION \
             SELECT W.S, W.O, P.TABSCHEMA, P.TABNAME FROM W JOIN SYSCAT.DATAPARTITIONS P \
             ON P.TBSPACEID = W.S AND P.PARTITIONOBJECTID = W.O) \
             SELECT N.S, N.O, N.TABSCHEMA, N.TABNAME, \
             C.COLNAME, COALESCE(D.SOURCENAME, C.TYPENAME), \
             COALESCE(D.LENGTH, C.LENGTH), COALESCE(D.SCALE, C.SCALE), C.NULLS, \
             COALESCE(D.CODEPAGE, C.CODEPAGE), \
             CASE C.TYPESTRINGUNITS WHEN 'CODEUNITS32' THEN C.STRINGUNITSLENGTH END, \
             C.KEYSEQ \
             FROM N LEFT JOIN LATERAL (SELECT * FROM SYSCAT.COLUMNS C \
             WHERE C.TABSCHEMA = N.TABSCHEMA AND C.TABNAME = N.TABNAME) C ON 1 = 1 \
             LEFT JOIN LATERAL (SELECT * FROM SYSCAT.DATATYPES D \
             WHERE D.TYPESCHEMA = C.TYPESCHEMA AND D.TYPENAME = C.TYPENAME \
             AND C.TYPESCHEMA <> 'SYSIBM') D ON 1 = 1 \
             ORDER BY N.S, N.O, N.TABSCHEMA, N.TABNAME, C.COLNO",
            wanted.join(", ")
        );
        // With statistics on its catalog, Db2 may scan a whole table of it, stopping at the
        // first row an open DDL transaction has locked. At optimization level 0 it only
        // considers nested loop joins and index scans.
        self.query_with("QUERY OPTIMIZATION", "0", |db| db.query(&sql))
    }

    /// Runs a statement and returns every value as text, with `None` for NULL.
    fn query(&mut self, sql: &str) -> anyhow::Result<Vec<Vec<Option<String>>>> {
        let stmt = Handle::new(ffi::SQL_HANDLE_STMT as i16, self.dbc.raw)?;
        let mut text = sql.as_bytes().to_vec();
        let len = i32::try_from(text.len()).context("query too long")?;
        // SAFETY: `text` outlives the call and `len` is its length.
        let rc = unsafe { ffi::SQLExecDirect(stmt.raw, text.as_mut_ptr(), len) };
        if !succeeded(rc) {
            return Err(stmt.diagnostic().context(format!("running {sql:?}")));
        }
        let columns = Self::column_count(&stmt)?;
        let mut rows = Vec::new();
        if columns == 0 {
            // Not a query, so there is nothing to fetch.
            return Ok(rows);
        }
        loop {
            // SAFETY: the statement has an open cursor.
            let rc = unsafe { ffi::SQLFetch(stmt.raw) };
            if i32::from(rc) == ffi::SQL_NO_DATA as i32 {
                return Ok(rows);
            }
            if !succeeded(rc) {
                return Err(stmt.diagnostic().context("fetching a row"));
            }
            rows.push(
                (1..=columns)
                    .map(|i| Self::value(&stmt, i))
                    .collect::<Result<_, _>>()?,
            );
        }
    }

    fn column_count(stmt: &Handle) -> anyhow::Result<u16> {
        let mut count = 0;
        // SAFETY: `count` is a valid place to write the result.
        let rc = unsafe { ffi::SQLNumResultCols(stmt.raw, &mut count) };
        if !succeeded(rc) {
            return Err(stmt.diagnostic().context("describing a result"));
        }
        u16::try_from(count).context("a result has a negative number of columns")
    }

    fn value(stmt: &Handle, column: u16) -> anyhow::Result<Option<String>> {
        // Longer than any catalog column we select.
        let mut buf = vec![0u8; 64 << 10];
        let mut len = 0;
        // SAFETY: `buf` outlives the call and its real size is passed.
        let rc = unsafe {
            ffi::SQLGetData(
                stmt.raw,
                column,
                ffi::SQL_C_CHAR as i16,
                buf.as_mut_ptr().cast(),
                buf.len() as _,
                &mut len,
            )
        };
        if !succeeded(rc) {
            return Err(stmt.diagnostic().context("reading a value"));
        }
        if i64::from(len) == i64::from(ffi::SQL_NULL_DATA) {
            return Ok(None);
        }
        // `len` is the whole length, even when the value was cut to leave room
        // for the final NUL.
        let bytes = usize::try_from(len)
            .ok()
            .filter(|&len| len < buf.len())
            .and_then(|len| buf.get(..len))
            .context("a catalog value is too long for its buffer")?;
        // Names go into events, so they must be exact.
        let text = std::str::from_utf8(bytes).context("a catalog value is not UTF-8")?;
        Ok(Some(text.to_string()))
    }

    pub fn log_range(&mut self) -> anyhow::Result<LogRange> {
        let (info, _) = self.read_log(
            ffi::DB2READLOG_QUERY,
            ffi::DB2READLOG_FILTER_ON,
            None,
            &mut [],
        )?;
        Ok(LogRange {
            activation: lri(info.initialLRI)?,
            current: lri(info.nextStartLRI)?,
        })
    }

    /// Calls `db2ReadLog` and returns its log information and sqlcode.
    fn read_log(
        &mut self,
        action: u32,
        filter: u32,
        from: Option<Lri>,
        buffer: &mut [u8],
    ) -> anyhow::Result<(ffi::db2ReadLogInfoStruct, i32)> {
        let buffer_size = u32::try_from(buffer.len()).context("the log buffer is too large")?;
        let raw = |part1, part2| ffi::db2LRI {
            lriType: ffi::DB2READLOG_LRI_1.into(),
            part1,
            part2,
        };
        let mut start = from.map(|l| raw(l.part1, l.part2));
        let mut end = raw(u64::MAX, u64::MAX);
        let mut info = ffi::db2ReadLogInfoStruct::default();
        let mut sqlca = ffi::sqlca::default();
        let mut input = ffi::db2ReadLogStruct {
            iCallerAction: action,
            piStartLRI: start.as_mut().map_or(ptr::null_mut(), |s| s),
            piEndLRI: if from.is_some() {
                &mut end
            } else {
                ptr::null_mut()
            },
            poLogBuffer: buffer.as_mut_ptr().cast(),
            iLogBufferSize: buffer_size,
            iFilterOption: filter,
            poReadLogInfo: &mut info,
            piMinRequiredLRI: ptr::null_mut(),
            piStartTime: ptr::null_mut(),
        };
        // SAFETY: every pointer in `input` is null where the API allows it or
        // points at a local that outlives the call; the buffer size is exact.
        let rc = unsafe { ffi::db2ReadLog(API_VERSION, (&raw mut input).cast(), &mut sqlca) };
        // Copied out because the struct is packed.
        let code = sqlca.sqlcode;
        if rc != 0 || code < 0 {
            let detail = sqlca.sqlerrmc;
            let detail: Vec<u8> = detail.iter().map(|&c| c as u8).collect();
            let detail = c_text(&detail).replace('\u{FFFD}', " ");
            let detail = detail.trim();
            let hint = match code {
                ffi::SQLU_RLOG_DB_NOT_READABLE => {
                    ": the database uses circular logging; set LOGARCHMETH1 and take a backup"
                }
                // The tokens usually name the missing file, but not always.
                ffi::SQLU_RLOG_EXTENT_REQUIRED => {
                    ": a log file it needs is in neither the log path nor the archive; \
                     restore it there. If it is lost, so are the changes in it: to go on \
                     without them, delete the checkpoint and set START_FROM"
                }
                // Seen for 0:0 and for LSN 0, with tokens "piStartLRI db2ReadLog 4".
                -2650 if detail.starts_with("piStartLRI") => {
                    ": Db2 does not accept the start position; use one it reported, such as \
                     an event's lri, or START_FROM=current"
                }
                -1092 => ": reading the log needs SYSADM or DBADM authority",
                -1273 => {
                    ": the log was written before a pureScale member was dropped and cannot \
                     be read; start from a later position"
                }
                _ => "",
            };
            let detail = if detail.is_empty() {
                String::new()
            } else {
                format!(" ({detail})")
            };
            bail!("db2ReadLog failed with SQL{code}{detail}{hint}");
        }
        Ok((info, code))
    }

    /// Reads from `from` to the current end of the log, and returns where that is.
    fn read_to_end(&mut self, filter: u32, from: Lri) -> anyhow::Result<(Vec<u8>, Lri)> {
        let (mut log, mut buf, mut next) = (Vec::new(), Vec::new(), from);
        loop {
            let read = self.read_records(filter, next, &mut buf)?;
            log.extend(&buf);
            next = read.next;
            if read.at_end {
                return Ok((log, next));
            }
        }
    }

    /// Saves the log from `from` to its current end, with table definitions.
    pub fn capture(
        &mut self,
        from: Lri,
        dir: &Path,
        purescale: bool,
        unfiltered: bool,
    ) -> anyhow::Result<()> {
        let (log, next) = self.read_to_end(ffi::DB2READLOG_FILTER_ON, from)?;
        // The log is saved first: one that cannot be parsed is what captures are for.
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let log_path = dir.join(LOG_FILE);
        std::fs::write(&log_path, &log)
            .with_context(|| format!("writing {}", log_path.display()))?;
        if unfiltered {
            let (log, _) = self.read_to_end(ffi::DB2READLOG_FILTER_OFF, from)?;
            let path = dir.join(UNFILTERED_FILE);
            std::fs::write(&path, &log).with_context(|| format!("writing {}", path.display()))?;
        }
        let ids = tables_to_save(&log).with_context(|| {
            format!(
                "saved {}, but could not read it to choose table definitions",
                log_path.display()
            )
        })?;
        let mut tables = Vec::new();
        let ids: Vec<_> = ids.into_iter().collect();
        let mut loaded = Vec::with_capacity(ids.len());
        for ids in ids.chunks(LOAD_BATCH) {
            loaded.extend(self.load_all(ids)?);
        }
        for Loaded { id, definition, .. } in loaded {
            match definition {
                Definition::Table(definition) => tables.push(SavedTable { id, definition }),
                Definition::Unreadable { name, reason } => {
                    tracing::warn!(%name, reason, "left a table out of the capture");
                }
                Definition::Gone => {}
            }
        }
        let catalog = SavedCatalog {
            database: self.database.clone(),
            purescale,
            tables,
        };
        let definitions =
            serde_json::to_vec_pretty(&catalog).context("serializing the table definitions")?;
        let catalog_path = dir.join(CATALOG_FILE);
        std::fs::write(&catalog_path, definitions)
            .with_context(|| format!("writing {}", catalog_path.display()))?;
        tracing::info!(bytes = log.len(), tables = catalog.tables.len(), %next, "captured");
        Ok(())
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // IBM says to end the unit of work after the last db2ReadLog, or the
        // disconnect can fail with CLI0116E. Nothing here writes, so rolling back
        // loses nothing.
        // SAFETY: the connection handle is live until its field is dropped.
        let rc = unsafe {
            ffi::SQLEndTran(
                ffi::SQL_HANDLE_DBC as i16,
                self.dbc.raw,
                ffi::SQL_ROLLBACK as i16,
            )
        };
        if !succeeded(rc) {
            tracing::warn!(
                "ending the transaction before disconnecting failed: {:#}",
                self.dbc.diagnostic()
            );
        }
        // SAFETY: the connection handle is live until its field is dropped, and
        // only `connect` creates a `Client`, after connecting.
        let rc = unsafe { ffi::SQLDisconnect(self.dbc.raw) };
        if !succeeded(rc) {
            tracing::warn!("disconnecting from Db2 failed: {:#}", self.dbc.diagnostic());
        }
    }
}

fn lri(raw: ffi::db2LRI) -> anyhow::Result<Lri> {
    if raw.lriType != u64::from(ffi::DB2READLOG_LRI_1) {
        bail!("db2ReadLog returned an LRI of type {}", raw.lriType);
    }
    Ok(Lri::new(raw.part1, raw.part2))
}

impl Client {
    fn read_records(&mut self, filter: u32, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        buf.resize(self.buffer_bytes as usize, 0);
        let (info, code) = self
            .read_log(ffi::DB2READLOG_READ, filter, Some(from), buf)
            .with_context(|| format!("reading the log from LRI {from}"))?;
        if code == ffi::SQLU_RLOG_LSNS_REUSED as i32 {
            bail!(
                "log positions from {from} on were reused after a restore or rollforward; the \
                 checkpoint no longer describes this database"
            );
        }
        buf.truncate(info.logBytesWritten as usize);
        Ok(Read {
            next: lri(info.nextStartLRI)?,
            at_end: code == ffi::SQLU_RLOG_READ_TO_CURRENT as i32,
        })
    }
}

impl LogSource for Client {
    fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        self.read_records(ffi::DB2READLOG_FILTER_ON, from, buf)
    }

    fn read_unfiltered(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        self.read_records(ffi::DB2READLOG_FILTER_OFF, from, buf)
    }
}

impl Catalog for Client {
    fn load(&mut self, id: TableId) -> anyhow::Result<Definition> {
        let loaded = self.load_all(&[id])?;
        Ok(loaded
            .into_iter()
            .next()
            .map_or(Definition::Gone, |loaded| loaded.definition))
    }

    fn load_all(&mut self, ids: &[TableId]) -> anyhow::Result<Vec<Loaded>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        // One query for all of them: Db2 takes far longer to prepare a query than to
        // look up a table. It must not wait for changes to tables that are not in
        // `ids`: one transaction left open would hold up every table. For one table Db2
        // uses the indexes; for more, 12.1.0 and 12.1.1 read the whole catalog, and stop
        // at any locked row. So if a lock is in the way, ask for one table at a time, and
        // wait only for those that are wanted.
        let rows = if let [id] = ids {
            self.definition_rows(&[*id])?
        } else {
            let together = self.query_with("LOCK TIMEOUT", "1", |db| db.definition_rows(ids));
            match together {
                Err(e) if e.downcast_ref::<LockTimeout>().is_some() => {
                    tracing::debug!(tables = ids.len(), "catalog locked, loading one by one");
                    let mut rows = Vec::new();
                    for &id in ids {
                        rows.extend(self.definition_rows(&[id])?);
                    }
                    rows
                }
                rows => rows?,
            }
        };
        let mut found = definitions(rows)?;
        Ok(ids
            .iter()
            .map(|&id| {
                let (definition, key) = found.remove(&id).unwrap_or((Definition::Gone, Vec::new()));
                Loaded {
                    id,
                    definition,
                    key,
                }
            })
            .collect())
    }

    fn altered_since(&mut self, since: Option<&str>) -> anyhow::Result<Vec<AlteredTable>> {
        // Both are local time, which can step back an hour. Db2 12.1 leaves ALTER_TIME as
        // it was on DROP PRIMARY KEY. CREATE INDEX moves INVALIDATE_TIME too, so that
        // alone is no reason to load a table, which would wait for the index.
        let recent = match since {
            Some(time) => format!(
                "AND (T.ALTER_TIME > TIMESTAMP('{time}') - 1 DAY \
                 OR T.INVALIDATE_TIME > TIMESTAMP('{time}') - 1 DAY)"
            ),
            None => String::new(),
        };
        // Table space 0 holds the catalog. A partitioned table has no object of its
        // own, only its partitions do. UR, because a reader would otherwise wait for
        // every transaction that has changed any table.
        let rows = self.query(&format!(
            "SELECT T.TBSPACEID, T.TABLEID, T.TABSCHEMA, T.TABNAME, T.ALTER_TIME, T.KEYCOLUMNS \
             FROM SYSCAT.TABLES T \
             WHERE T.TYPE IN ('T', 'S', 'H', 'U') AND T.TBSPACEID > 0 {recent} \
             UNION \
             SELECT P.TBSPACEID, P.PARTITIONOBJECTID, T.TABSCHEMA, T.TABNAME, T.ALTER_TIME, T.KEYCOLUMNS \
             FROM SYSCAT.DATAPARTITIONS P JOIN SYSCAT.TABLES T \
             ON T.TABSCHEMA = P.TABSCHEMA AND T.TABNAME = P.TABNAME \
             WHERE T.TYPE IN ('T', 'S', 'H', 'U') AND P.TBSPACEID > 0 {recent} \
             WITH UR"
        ))?;
        let mut tables = Vec::with_capacity(rows.len());
        for row in rows {
            let [
                Some(tablespace),
                Some(object),
                Some(schema),
                Some(name),
                Some(time),
                Some(key_columns),
            ] = &row[..]
            else {
                bail!("unexpected catalog row {row:?}")
            };
            // TABLEID is a SMALLINT, so IDs above 32767 come out negative. The second
            // half of the query lists those tables too, with the real ID.
            let (Ok(tablespace), Ok(object)) = (tablespace.trim().parse(), object.trim().parse())
            else {
                continue;
            };
            tables.push(AlteredTable {
                id: TableId { tablespace, object },
                name: TableName {
                    schema: schema.trim_end().to_string(),
                    name: name.clone(),
                },
                alter_time: time.trim().to_string(),
                key_columns: number(name, "KEYCOLUMNS", key_columns)?,
            });
        }
        Ok(tables)
    }
}

/// Puts together the rows of `load_all`, one for each column of each table, into each
/// table's definition and the columns of its primary key.
fn definitions(
    rows: Vec<Vec<Option<String>>>,
) -> anyhow::Result<HashMap<TableId, (Definition, Vec<String>)>> {
    struct Partial {
        name: TableName,
        columns: anyhow::Result<Vec<Column>>,
        /// Column names by their place in the key, from 1.
        key: BTreeMap<u16, String>,
    }
    let mut tables: HashMap<TableId, Partial> = HashMap::new();
    for mut row in rows {
        anyhow::ensure!(row.len() == 12, "unexpected catalog row {row:?}");
        let key_place = row.pop().flatten();
        let attributes = row.split_off(4);
        let [Some(tablespace), Some(object), Some(schema), Some(name)] = &row[..] else {
            bail!("unexpected catalog row {row:?}")
        };
        let id = TableId {
            tablespace: number(name, "TBSPACEID", tablespace)?,
            object: number(name, "TABLEID", object)?,
        };
        let name = TableName {
            schema: schema.trim_end().to_string(),
            name: name.clone(),
        };
        let table = tables.entry(id).or_insert_with(|| Partial {
            name: name.clone(),
            columns: Ok(Vec::new()),
            key: BTreeMap::new(),
        });
        // A partition being detached can be listed under two names. The first is taken.
        if table.name != name {
            continue;
        }
        if let (Some(place), Some(column)) = (key_place, &attributes[0]) {
            let place = number(column, "KEYSEQ", &place)?;
            table.key.insert(place, column.clone());
        }
        // Without a column name, the table has no columns.
        if attributes[0].is_some()
            && let Ok(so_far) = &mut table.columns
        {
            match column(attributes) {
                Ok(column) => so_far.push(column),
                Err(e) => table.columns = Err(e),
            }
        }
    }
    // Every table is loaded, also those the filter leaves out, so one that cannot be
    // read must not stop us here.
    Ok(tables
        .into_iter()
        .map(|(id, Partial { name, columns, key })| {
            let definition = match columns {
                Ok(columns) => Definition::Table(TableSchema { name, columns }),
                Err(e) => Definition::Unreadable {
                    name,
                    reason: format!("{e:#}"),
                },
            };
            (id, (definition, key.into_values().collect()))
        })
        .collect())
}

fn column(row: Vec<Option<String>>) -> anyhow::Result<Column> {
    let [
        Some(name),
        Some(ty),
        Some(length),
        Some(scale),
        Some(nulls),
        Some(codepage),
        chars,
    ] = <[_; 7]>::try_from(row).map_err(|row| anyhow!("unexpected catalog row {row:?}"))?
    else {
        bail!("SYSCAT.COLUMNS returned a null where none is allowed");
    };
    let chars = chars
        .map(|n| number(&name, "STRINGUNITSLENGTH", &n))
        .transpose()?;
    let ty = ColumnType::from_catalog(
        ty.trim(),
        number(&name, "LENGTH", &length)?,
        number(&name, "SCALE", &scale)?,
        number(&name, "CODEPAGE", &codepage)?,
        chars,
    )
    .with_context(|| format!("column {name}"))?;
    Ok(Column {
        name,
        ty,
        nullable: nulls == "Y",
    })
}

/// Parses one numeric attribute of a column.
fn number<T>(column: &str, attribute: &str, text: &str) -> anyhow::Result<T>
where
    T: FromStr<Err = std::num::ParseIntError>,
{
    text.trim()
        .parse()
        .with_context(|| format!("column {column} has {attribute} {text:?}"))
}
