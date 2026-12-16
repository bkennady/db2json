//! Safe wrapper around `libdb2`: connecting, catalog queries and `db2ReadLog`.
//!
//! All of the crate's `unsafe` code is here.

use std::marker::PhantomData;
use std::path::Path;
use std::ptr;
use std::str::FromStr;

use anyhow::{Context, anyhow, bail};
use db2_sys as ffi;

use crate::decode::{CatalogTable, DataCapture};
use crate::lri::Lri;
use crate::parser::TableId;
use crate::pipeline::{LogSource, Read};
use crate::replay::{CATALOG_FILE, LOG_FILE, SavedCatalog, SavedTable, tables_to_save};
use crate::schema::{Catalog, Column, ColumnType, TableSchema};

/// API level whose structure layouts we use. Works against Db2 11.5.8 and later.
const API_VERSION: u32 = ffi::db2Version11580;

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
        anyhow!("{}", c_text(&message).trim())
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: `raw` was allocated by `new` and is freed only here.
        unsafe { ffi::SQLFreeHandle(self.kind, self.raw) };
    }
}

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

    /// Runs a query and returns every value as text, with `None` for NULL.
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
        let (info, _) = self.read_log(ffi::DB2READLOG_QUERY, None, &mut [])?;
        Ok(LogRange {
            activation: lri(info.initialLRI)?,
            current: lri(info.nextStartLRI)?,
        })
    }

    /// Calls `db2ReadLog` and returns its log information and sqlcode.
    fn read_log(
        &mut self,
        action: u32,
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
            iFilterOption: ffi::DB2READLOG_FILTER_ON,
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

    /// Saves the log from `from` to its current end, with table definitions.
    pub fn capture(&mut self, from: Lri, dir: &Path, purescale: bool) -> anyhow::Result<()> {
        let (mut log, mut buf, mut next) = (Vec::new(), Vec::new(), from);
        loop {
            let read = self.read(next, &mut buf)?;
            log.extend(&buf);
            next = read.next;
            if read.at_end {
                break;
            }
        }
        // The log is saved first: one that cannot be parsed is what captures are for.
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        let log_path = dir.join(LOG_FILE);
        std::fs::write(&log_path, &log)
            .with_context(|| format!("writing {}", log_path.display()))?;
        let ids = tables_to_save(&log).with_context(|| {
            format!(
                "saved {}, but could not read it to choose table definitions",
                log_path.display()
            )
        })?;
        let mut tables = Vec::new();
        for id in ids {
            if let Some(definition) = self.load(id)? {
                tables.push(SavedTable { id, definition });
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

impl LogSource for Client {
    fn read(&mut self, from: Lri, buf: &mut Vec<u8>) -> anyhow::Result<Read> {
        buf.resize(self.buffer_bytes as usize, 0);
        let (info, code) = self
            .read_log(ffi::DB2READLOG_READ, Some(from), buf)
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

impl Catalog for Client {
    fn load(&mut self, id: TableId) -> anyhow::Result<Option<TableSchema>> {
        let TableId { tablespace, object } = id;
        let tables = self.query(&format!(
            "SELECT TABSCHEMA, TABNAME FROM SYSCAT.TABLES \
             WHERE TBSPACEID = {tablespace} AND TABLEID = {object} AND TYPE IN ('T', 'S', 'H', 'U') \
             UNION \
             SELECT TABSCHEMA, TABNAME FROM SYSCAT.DATAPARTITIONS \
             WHERE TBSPACEID = {tablespace} AND PARTITIONOBJECTID = {object}"
        ))?;
        let Some(row) = tables.into_iter().next() else {
            return Ok(None);
        };
        let [Some(schema), Some(name)] = &row[..] else {
            bail!("unexpected catalog row {row:?}")
        };
        let (schema, name) = (schema.trim_end().to_string(), name.clone());

        let quote = |s: &str| s.replace('\'', "''");
        let rows = self.query(&format!(
            // A distinct type's attributes are with the type, not the column.
            "SELECT C.COLNAME, COALESCE(D.SOURCENAME, C.TYPENAME), \
             COALESCE(D.LENGTH, C.LENGTH), COALESCE(D.SCALE, C.SCALE), C.NULLS, \
             COALESCE(D.CODEPAGE, C.CODEPAGE), \
             CASE C.TYPESTRINGUNITS WHEN 'CODEUNITS32' THEN C.STRINGUNITSLENGTH END \
             FROM SYSCAT.COLUMNS C LEFT JOIN SYSCAT.DATATYPES D \
             ON D.TYPESCHEMA = C.TYPESCHEMA AND D.TYPENAME = C.TYPENAME \
             AND C.TYPESCHEMA <> 'SYSIBM' \
             WHERE C.TABSCHEMA = '{}' AND C.TABNAME = '{}' ORDER BY C.COLNO",
            quote(&schema),
            quote(&name)
        ))?;
        let columns = rows
            .into_iter()
            .map(column)
            .collect::<anyhow::Result<_>>()
            .with_context(|| format!("reading the definition of {schema}.{name}"))?;
        Ok(Some(TableSchema {
            schema,
            name,
            columns,
        }))
    }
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
