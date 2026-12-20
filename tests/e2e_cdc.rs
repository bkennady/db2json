//! Runs SQL against Db2 in Docker and checks what reaches the mock sink.
//!
//! ```sh
//! cargo test --test e2e_cdc -- --ignored
//! ```
//!
//! Builds and starts the stack in `docker/` if needed, and leaves it running.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use db2json::event::{ChangeEvent, Operation};
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(60);
/// Long enough for a duplicate or a leaked rollback to show up.
const SETTLE: Duration = Duration::from_secs(2);

fn compose(args: &[&str], stdin: &str) -> String {
    compose_with(args, stdin, "")
}

/// Runs `docker compose` with `IGNORE_GAPS` set to `ignore_gaps`, so that the
/// shell running the test cannot change what db2json is started with.
fn compose_with(args: &[&str], stdin: &str, ignore_gaps: &str) -> String {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/docker-compose.yml");
    let mut child = Command::new("docker")
        .args(["compose", "-f"])
        .arg(file)
        .args(args)
        .env("IGNORE_GAPS", ignore_gaps)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("docker is installed");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let output = child.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "docker compose {args:?} failed:\n{text}"
    );
    text
}

/// Runs statements in one session with autocommit off.
fn sql(statements: &str) {
    // The command line processor wants one statement per line.
    let statements = statements.replace("; ", ";\n");
    // -s stops at the first error; a lone warning (exit code 2) is fine.
    let script = "cat > /tmp/e2e.$$ && db2 connect to TESTDB && db2 +c -stvf /tmp/e2e.$$; rc=$?; \
                  rm -f /tmp/e2e.$$; db2 connect reset; [ $rc -lt 4 ]";
    compose(
        &["exec", "-T", "db2", "su", "-", "db2inst1", "-c", script],
        &statements,
    );
}

/// Closes the current log file and archives it. Db2 refuses this from a
/// session that is connected to the database (SQL1493N).
fn archive_log() {
    compose(
        &[
            "exec",
            "-T",
            "db2",
            "su",
            "-",
            "db2inst1",
            "-c",
            "db2 archive log for database TESTDB",
        ],
        "",
    );
}

struct Sink {
    http: reqwest::Client,
    base: String,
}

impl Sink {
    fn new() -> Self {
        let port = std::env::var("SINK_PORT").unwrap_or_else(|_| "9090".into());
        Self {
            http: reqwest::Client::new(),
            base: format!("http://127.0.0.1:{port}"),
        }
    }

    async fn events(&self) -> Vec<ChangeEvent> {
        let url = format!("{}/events", self.base);
        let body = self
            .http
            .get(url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        body.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// Waits for `count` events, then checks that no more follow.
    async fn expect(&self, count: usize) -> Vec<ChangeEvent> {
        let start = Instant::now();
        while self.events().await.len() < count {
            assert!(start.elapsed() < TIMEOUT, "got {:#?}", self.events().await);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(SETTLE).await;
        let events = self.events().await;
        assert_eq!(events.len(), count, "{events:#?}");
        events
    }

    async fn clear(&self) {
        self.http
            .delete(format!("{}/events", self.base))
            .send()
            .await
            .unwrap();
    }

    async fn fail_next(&self, n: u32) {
        self.http
            .post(format!("{}/fail?n={n}", self.base))
            .send()
            .await
            .unwrap();
    }
}

fn ids(events: &[ChangeEvent]) -> Vec<i64> {
    let row = |e: &ChangeEvent| e.after.clone().or(e.before.clone()).unwrap();
    events
        .iter()
        .map(|e| row(e)["ORDER_ID"].as_i64().unwrap())
        .collect()
}

fn checkpoint() -> Value {
    let text = compose(
        &[
            "exec",
            "-T",
            "db2json",
            "cat",
            "/var/lib/db2json/checkpoint.json",
        ],
        "",
    );
    serde_json::from_str(&text).unwrap()
}

/// Waits until the service has saved a position to start from. Without one it starts
/// at the end of the log as of when it connects, and the container counts as up
/// before that: on a new stack, a row written at once would come before the start.
fn wait_for_start_position() {
    let saved = "for i in $(seq 300); do \
                 test -f /var/lib/db2json/checkpoint.json && exit 0; sleep 0.2; done; exit 1";
    compose(&["exec", "-T", "db2json", "sh", "-c", saved], "");
}

/// Held by tests that write to TESTDB tables the service emits, so that their
/// events cannot reach the sink while `sql_to_json` counts what arrives, and while
/// NOARCH is created.
static TESTDB_WRITES: Mutex<()> = Mutex::new(());

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker; takes minutes on first run"]
#[allow(
    clippy::await_holding_lock,
    reason = "the lock is only taken by other tests, each on its own thread"
)]
async fn sql_to_json() {
    let _writes = TESTDB_WRITES.lock().unwrap_or_else(|e| e.into_inner());
    // A run that failed during the LOAD step leaves db2json stopped at that gap.
    // Allow it, as an operator would.
    let stuck = stuck_at_the_load_gap();
    compose_with(
        &[
            "up",
            "--detach",
            "--build",
            "--wait",
            "--wait-timeout",
            "900",
        ],
        "",
        stuck.as_deref().unwrap_or_default(),
    );
    wait_for_start_position();
    let sink = Sink::new();

    // Wait for the pipeline to catch up with whatever ran before. The marker is
    // different every run, so nothing left over can be mistaken for it.
    let marker = std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
    sql(&format!(
        "DELETE FROM ORDERS; INSERT INTO ORDERS VALUES ({marker}, 'MARKER', 0); COMMIT;"
    ));
    let start = Instant::now();
    let is_marker = |e: &ChangeEvent| {
        e.after.as_ref().is_some_and(|row| {
            row.get("STATUS") == Some(&"MARKER".into())
                && row.get("ORDER_ID") == Some(&marker.into())
        })
    };
    while !sink.events().await.last().is_some_and(is_marker) {
        assert!(start.elapsed() < TIMEOUT, "the marker row never arrived");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if stuck.is_some() {
        compose(&["up", "--detach", "--wait", "db2json"], "");
    }
    // Tables a failed run left behind. Safe to drop now that db2json has caught up.
    sql(
        "DROP TABLE IF EXISTS E2E_DDL; DROP TABLE IF EXISTS E2E_RENAMED; \
         DROP TABLE IF EXISTS E2E_LOAD; COMMIT;",
    );
    sink.clear().await;

    // Committed changes arrive in order; the rolled back one does not.
    sql(include_str!("sql/workload.sql"));
    let events = sink.expect(3).await;
    let pending = json!({"ORDER_ID": 1001, "STATUS": "PENDING", "AMOUNT": "149.50"});
    let shipped = json!({"ORDER_ID": 1001, "STATUS": "SHIPPED", "AMOUNT": "149.50"});
    let changes: Vec<_> = events
        .iter()
        .map(|e| json!([e.metadata.operation, e.before, e.after]))
        .collect();
    assert_eq!(changes[0], json!(["INSERT", null, pending]));
    assert_eq!(changes[1], json!(["UPDATE", pending, shipped]));
    assert_eq!(changes[2], json!(["DELETE", shipped, null]));
    assert!(events.is_sorted_by(|a, b| a.metadata.lri < b.metadata.lri));

    // The checkpoint has moved past the last of them.
    let committed = checkpoint()["committed_lri"].clone();
    let committed: db2json::lri::Lri = serde_json::from_value(committed).unwrap();
    assert!(committed > events[2].metadata.lri);
    assert!(committed >= events[2].metadata.commit_lri.unwrap());
    assert!(
        events
            .iter()
            .all(|e| Some(e.metadata.lri) < e.metadata.commit_lri)
    );
    assert_eq!(
        events[0].metadata.source_version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );

    // Restart while one transaction is open and a later one has been delivered.
    sink.clear().await;
    let open = tokio::task::spawn_blocking(|| {
        sql("INSERT INTO ORDERS VALUES (2001, 'OPEN', 1);
             ! sleep 25;
             INSERT INTO ORDERS VALUES (2002, 'OPEN', 2);
             COMMIT;");
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    sql("INSERT INTO ORDERS VALUES (2003, 'QUICK', 3); COMMIT;");
    assert_eq!(ids(&sink.expect(1).await), [2003]);
    compose(&["restart", "db2json"], "");
    open.await.unwrap();
    assert_eq!(ids(&sink.expect(3).await), [2003, 2001, 2002]);

    // An outage at the receiver delays events but neither loses nor repeats them.
    sink.clear().await;
    sink.fail_next(3).await;
    sql("INSERT INTO ORDERS VALUES (3001, 'RETRY', 1); COMMIT;");
    assert_eq!(ids(&sink.expect(1).await), [3001]);

    // DDL and a change that depends on it, in the same transaction.
    sink.clear().await;
    sql(
        "CREATE TABLE E2E_DDL (ORDER_ID INT NOT NULL) DATA CAPTURE CHANGES;
         INSERT INTO E2E_DDL VALUES (1);
         COMMIT;
         ALTER TABLE E2E_DDL ADD COLUMN NOTE VARCHAR(20);
         INSERT INTO E2E_DDL VALUES (2, 'new column');
         COMMIT;",
    );
    let events = sink.expect(2).await;
    assert_eq!(ids(&events), [1, 2]);
    assert_eq!(events[1].after.as_ref().unwrap()["NOTE"], "new column");

    // A column dropped while the service is running.
    sink.clear().await;
    sql("ALTER TABLE E2E_DDL DROP COLUMN NOTE;
         COMMIT;
         CALL SYSPROC.ADMIN_CMD('REORG TABLE E2E_DDL');
         TRUNCATE TABLE E2E_DDL IMMEDIATE;
         INSERT INTO E2E_DDL VALUES (3);
         COMMIT;");
    let events = sink.expect(2).await;
    assert_eq!(events[0].metadata.operation, Operation::Truncate);
    assert_eq!(
        Value::from(events[1].after.clone().unwrap()),
        json!({"ORDER_ID": 3})
    );

    // A rename logs no names. db2json has E2E_DDL's definition cached by now,
    // and must read the new name from the catalog.
    sink.clear().await;
    sql("RENAME TABLE E2E_DDL TO E2E_RENAMED;
         COMMIT;
         INSERT INTO E2E_RENAMED VALUES (4);
         COMMIT;");
    let events = sink.expect(1).await;
    assert_eq!(events[0].metadata.table, "E2E_RENAMED");
    assert_eq!(ids(&events), [4]);
    sql("RENAME TABLE E2E_RENAMED TO E2E_DDL; COMMIT;");

    // LOAD writes rows without logging them. db2json stops at the gap, and goes
    // on only once IGNORE_GAPS allows it.
    sink.clear().await;
    sql(
        "CREATE TABLE E2E_LOAD (ORDER_ID INT NOT NULL) DATA CAPTURE CHANGES;
         INSERT INTO E2E_LOAD VALUES (1);
         COMMIT;",
    );
    assert_eq!(ids(&sink.expect(1).await), [1]);
    sink.clear().await;
    sql("DECLARE E2E_CUR CURSOR FOR
           SELECT 100 + ROW_NUMBER() OVER () FROM SYSCAT.TABLES FETCH FIRST 2 ROWS ONLY;
         LOAD FROM E2E_CUR OF CURSOR INSERT INTO E2E_LOAD NONRECOVERABLE;
         INSERT INTO E2E_LOAD VALUES (3);
         COMMIT;");
    let container = compose(&["ps", "--all", "--quiet", "db2json"], "");
    let start = Instant::now();
    while exit_code(container.trim()) != Some(3) {
        assert!(
            start.elapsed() < TIMEOUT,
            "db2json did not exit with status 3"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let logs = compose(&["logs", "--no-color", "db2json"], "");
    let rule = gap_rule(&logs).unwrap_or_else(|| panic!("no IGNORE_GAPS rule in the log:\n{logs}"));
    assert!(rule.starts_with("load:DB2INST1.E2E_LOAD@"), "{rule}");
    // Neither the loaded rows nor the insert after them were sent.
    sink.expect(0).await;

    let up = ["up", "--detach", "--wait", "db2json"];
    compose_with(&up, "", &rule);
    assert_eq!(ids(&sink.expect(1).await), [3]);
    // Back to the default, so that later runs start without the rule.
    compose(&up, "");

    // The log moves on to new files while db2json reads it, and while it is
    // stopped: on restart it reads from its checkpoint through the closed files.
    sink.clear().await;
    sql("INSERT INTO ORDERS VALUES (4001, 'ARCHIVE', 1); COMMIT;");
    archive_log();
    sql("INSERT INTO ORDERS VALUES (4002, 'ARCHIVE', 2); COMMIT;");
    assert_eq!(ids(&sink.expect(2).await), [4001, 4002]);
    sink.clear().await;
    compose(&["stop", "db2json"], "");
    sql("INSERT INTO ORDERS VALUES (4003, 'ARCHIVE', 3); COMMIT;");
    for _ in 0..3 {
        archive_log();
    }
    sql("INSERT INTO ORDERS VALUES (4004, 'ARCHIVE', 4); COMMIT;");
    compose(&up, "");
    assert_eq!(ids(&sink.expect(2).await), [4003, 4004]);

    sql("DROP TABLE E2E_DDL; DROP TABLE E2E_LOAD; DELETE FROM ORDERS; COMMIT;");
}

/// The exit status a stopped container last returned. A running one has none.
/// One waiting to be restarted counts as stopped, although Docker reports it as
/// running.
fn exit_code(container: &str) -> Option<i32> {
    let output = Command::new("docker")
        .args([
            "inspect",
            "--format",
            "{{.State.Status}} {{.State.ExitCode}}",
        ])
        .arg(container)
        .output()
        .unwrap();
    let state = String::from_utf8(output.stdout).unwrap();
    match state.split_whitespace().collect::<Vec<_>>()[..] {
        ["exited" | "restarting", code] => code.parse().ok(),
        _ => None,
    }
}

/// The rule that allows the gap db2json last stopped at, if it is stopped at the
/// LOAD of an earlier run.
fn stuck_at_the_load_gap() -> Option<String> {
    let container = compose(&["ps", "--all", "--quiet", "db2json"], "");
    if container.trim().is_empty() || exit_code(container.trim()) != Some(3) {
        return None;
    }
    let logs = compose(&["logs", "--no-color", "--tail", "20", "db2json"], "");
    gap_rule(&logs).filter(|rule| rule.starts_with("load:DB2INST1.E2E_LOAD@"))
}

/// The last `IGNORE_GAPS` rule db2json suggested in `logs`.
fn gap_rule(logs: &str) -> Option<String> {
    logs.lines().rev().find_map(|line| {
        line.split_once("IGNORE_GAPS=")
            .map(|(_, rule)| rule.trim().to_string())
    })
}

/// Starts Db2 and builds db2json, once for all the tests below.
fn stack() {
    static READY: OnceLock<()> = OnceLock::new();
    READY.get_or_init(|| {
        compose(&["build", "db2json"], "");
        compose(
            &["up", "--detach", "--wait", "--wait-timeout", "900", "db2"],
            "",
        );
    });
}

/// Runs a shell command as the instance owner in the Db2 container.
fn db2_shell(script: &str) -> String {
    compose(
        &["exec", "-T", "db2", "su", "-", "db2inst1", "-c", script],
        "",
    )
}

/// Runs a shell command in a one-off db2json container, which sees the
/// service's state volume.
fn db2json_shell(script: &str, stdin: &str) -> String {
    compose(
        &[
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "--entrypoint",
            "sh",
            "db2json",
            "-c",
            script,
        ],
        stdin,
    )
}

/// Runs db2json once beside the service, and returns its exit status and log.
/// `env` is added to the service's environment; the default database is TESTDB.
fn run_once(env: &[(&str, &str)], args: &[&str]) -> (Option<i32>, String) {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/docker-compose.yml");
    let mut command = Command::new("docker");
    command.args(["compose", "-f"]).arg(file).args([
        "run",
        "--rm",
        "--no-deps",
        "-T",
        "-e",
        "IGNORE_GAPS=",
    ]);
    for (key, value) in env {
        command.arg("-e").arg(format!("{key}={value}"));
    }
    let output = command
        .arg("db2json")
        .args(args)
        .stdin(Stdio::null())
        .output()
        .expect("docker is installed");
    let log = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status.code(), log)
}

/// The connection string for another database on the test server.
fn dsn(database: &str) -> String {
    let password = std::env::var("DB2_PASSWORD").unwrap_or_else(|_| "Password123!".into());
    format!(
        "DATABASE={database};HOSTNAME=db2;PORT=50000;PROTOCOL=TCPIP;UID=db2inst1;PWD={password};"
    )
}

/// A database left with circular logging, as `CREATE DATABASE` makes it, holding
/// a table without `DATA CAPTURE CHANGES`. Created on first use, which takes a
/// few minutes, and kept.
fn noarch() -> String {
    static READY: OnceLock<()> = OnceLock::new();
    READY.get_or_init(|| {
        stack();
        // While Db2 creates a database, db2json needs a minute instead of a second to
        // start reading another, and tests that wait for its events time out.
        let _writes = TESTDB_WRITES.lock().unwrap_or_else(|e| e.into_inner());
        db2_shell(
            "db2 list database directory | grep -q 'Database name *= NOARCH$' \
             || db2 create database NOARCH",
        );
        db2_shell(
            "db2 connect to NOARCH && \
             { db2 \"SELECT 1 FROM SYSCAT.TABLES WHERE TABNAME = 'E2E_NOCAPTURE'\" | grep -q '1 record' \
               || db2 'CREATE TABLE E2E_NOCAPTURE (ID INT)'; }; rc=$?; db2 connect reset; exit $rc",
        );
    });
    dsn("NOARCH")
}

/// Moves `S0000000.LOG`, the file that LRI 1:1 is in, out of the log and
/// archive paths until dropped, so that the tests can rely on it being gone.
struct FirstLogHidden(#[allow(dead_code, reason = "held for its Drop")] MutexGuard<'static, ()>);

const HIDE_FIRST_LOG: &str = "for f in $(find /database/logs/db2inst1/TESTDB \
     /database/data/db2inst1/NODE0000/SQL00001 -name S0000000.LOG); do mv $f $f.e2e; done";
const SHOW_FIRST_LOG: &str = "for f in $(find /database/logs/db2inst1/TESTDB \
     /database/data/db2inst1/NODE0000/SQL00001 -name S0000000.LOG.e2e); do mv $f ${f%.e2e}; done";

impl FirstLogHidden {
    fn new() -> Self {
        static LOCK: Mutex<()> = Mutex::new(());
        let guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
        db2_shell(HIDE_FIRST_LOG);
        Self(guard)
    }
}

impl Drop for FirstLogHidden {
    fn drop(&mut self) {
        db2_shell(SHOW_FIRST_LOG);
    }
}

/// The last error db2json logged.
fn error_line(log: &str) -> &str {
    log.lines()
        .rev()
        .find(|line| line.contains("ERROR"))
        .unwrap_or_else(|| panic!("no error in the log:\n{log}"))
}

#[test]
#[ignore = "needs Docker; creates a database on first run, which takes minutes"]
fn a_database_with_circular_logging_is_refused_at_startup() {
    let dsn = noarch();
    let env = [
        ("DB2_DSN", dsn.as_str()),
        ("CHECKPOINT_PATH", "/tmp/checkpoint.json"),
        ("TABLES", "DB2INST1.E2E_NOCAPTURE"),
        ("EXCLUDE_TABLES", "DB2INST1.E2E_NOCAPTURE"),
    ];
    let (status, log) = run_once(&env, &[]);
    assert_eq!(status, Some(1), "{log}");
    let error = error_line(&log);
    assert!(error.contains("SQL-2651"), "{error}");
    assert!(
        error.contains("circular logging; set LOGARCHMETH1"),
        "{error}"
    );
}

#[test]
#[ignore = "needs Docker; creates a database on first run, which takes minutes"]
fn a_table_without_data_capture_stops_startup_unless_excluded() {
    let dsn = noarch();
    let base = [
        ("DB2_DSN", dsn.as_str()),
        ("CHECKPOINT_PATH", "/tmp/checkpoint.json"),
    ];
    let (status, log) = run_once(&base, &[]);
    assert_eq!(status, Some(1), "{log}");
    let error = error_line(&log);
    assert!(error.contains("DATA CAPTURE NONE"), "{error}");
    assert!(error.contains("DB2INST1.E2E_NOCAPTURE"), "{error}");
    assert!(
        !error.contains("SYS"),
        "Db2's own tables are not listed: {error}"
    );

    // Excluded, it is no longer in the way: startup gets as far as reading the
    // log, which circular logging then stops.
    let excluded = [
        base[0],
        base[1],
        ("EXCLUDE_TABLES", "DB2INST1.E2E_NOCAPTURE"),
    ];
    let (status, log) = run_once(&excluded, &[]);
    assert_eq!(status, Some(1), "{log}");
    assert!(error_line(&log).contains("SQL-2651"), "{log}");
}

#[test]
#[ignore = "needs Docker"]
fn a_start_position_db2_cannot_read_stops_and_is_not_saved() {
    stack();
    let _hidden = FirstLogHidden::new();
    let path = "/var/lib/db2json/e2e-start-from.json";
    db2json_shell(&format!("rm -f {path}"), "");

    // Older than any log Db2 still has.
    let env = [("START_FROM", "1:1"), ("CHECKPOINT_PATH", path)];
    let (status, log) = run_once(&env, &[]);
    assert_eq!(status, Some(1), "{log}");
    let error = error_line(&log);
    assert!(error.contains("reading the log from LRI 1:1"), "{error}");
    assert!(error.contains("SQL-2657"), "{error}");
    assert!(error.contains("set START_FROM"), "{error}");

    // Not a position at all.
    let env = [("START_FROM", "0:0"), ("CHECKPOINT_PATH", path)];
    let (status, log) = run_once(&env, &[]);
    assert_eq!(status, Some(1), "{log}");
    let error = error_line(&log);
    assert!(error.contains("SQL-2650 (piStartLRI"), "{error}");
    assert!(
        error.contains("does not accept the start position"),
        "{error}"
    );

    // Either would have been read again on every restart.
    assert_eq!(
        db2json_shell(&format!("test -e {path} && echo saved || echo none"), "").trim(),
        "none"
    );
}

#[test]
#[ignore = "needs Docker"]
fn a_saved_position_whose_log_is_gone_stops_and_keeps_the_checkpoint() {
    stack();
    let _hidden = FirstLogHidden::new();
    let path = "/var/lib/db2json/e2e-pruned.json";
    let saved = json!({
        "version": 1,
        "database": "TESTDB",
        "restart_lri": {"type": 1, "part1": 1, "part2": 1},
        "committed_lri": null,
    })
    .to_string();
    db2json_shell(&format!("cat > {path}"), &saved);

    let (status, log) = run_once(&[("CHECKPOINT_PATH", path)], &[]);
    assert_eq!(status, Some(1), "{log}");
    let error = error_line(&log);
    assert!(error.contains("reading the log from LRI 1:1"), "{error}");
    assert!(error.contains("SQL-2657"), "{error}");

    // Neither moved forward past the lost changes nor rewritten.
    assert_eq!(db2json_shell(&format!("cat {path}; rm {path}"), ""), saved);
}

#[test]
#[ignore = "needs Docker"]
fn reading_the_log_ends_with_a_clean_disconnect() {
    stack();
    let env = [
        ("START_FROM", "current"),
        ("CHECKPOINT_PATH", "/tmp/checkpoint.json"),
    ];
    let (status, log) = run_once(&env, &["capture", "/tmp/capture"]);
    assert_eq!(status, Some(0), "{log}");
    assert!(log.contains("captured"), "{log}");
    assert!(!log.contains("WARN"), "{log}");
}

/// `text` without terminal colour codes, which `tracing` writes into the log.
fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            chars.by_ref().find(|&c| c == 'm');
        } else {
            plain.push(c);
        }
    }
    plain
}

/// One value from `MON_GET_TRANSACTION_LOG`, such as `CURRENT_ACTIVE_LOG`.
fn log_number(column: &str) -> u64 {
    let output = db2_shell(&format!(
        "db2 connect to TESTDB >/dev/null && \
         db2 -x 'SELECT {column} FROM TABLE(MON_GET_TRANSACTION_LOG(-1))'; \
         rc=$?; db2 connect reset >/dev/null; exit $rc"
    ));
    output
        .trim()
        .parse()
        .unwrap_or_else(|_| panic!("{column}: {output}"))
}

#[test]
#[ignore = "needs Docker"]
fn records_whose_log_file_is_only_in_the_archive_are_read() {
    stack();
    let _writes = TESTDB_WRITES.lock().unwrap_or_else(|e| e.into_inner());
    sql("DROP TABLE IF EXISTS E2E_ARCHIVE;
         CREATE TABLE E2E_ARCHIVE (ID INT NOT NULL) DATA CAPTURE CHANGES;
         COMMIT;");

    // Where the log ends, and the file it ends in, before the change.
    let (status, log) = run_once(&[("START_FROM", "current")], &["capture", "/tmp/capture"]);
    assert_eq!(status, Some(0), "{log}");
    let log = strip_ansi(&log);
    let from = log
        .split_once("next=")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no position in the log:\n{log}"))
        .to_string();
    let file = log_number("CURRENT_ACTIVE_LOG");
    sql("INSERT INTO E2E_ARCHIVE VALUES (7); COMMIT;");

    // Close files until the one holding the change has left the log path. A
    // file stays active while the buffer pool holds pages changed in it, and an
    // inactive one is removed from the log path only at a later switch.
    let name = format!("S{file:07}.LOG");
    let copies = || -> Vec<String> {
        db2_shell(&format!(
            "find /database/data/db2inst1/NODE0000/SQL00001 /database/logs/db2inst1/TESTDB \
             -name {name}"
        ))
        .lines()
        .map(str::to_string)
        .collect()
    };
    let archived_only =
        |found: &[String]| found.len() == 1 && found[0].starts_with("/database/logs/");
    let mut found = copies();
    for _ in 0..8 {
        if archived_only(&found) {
            break;
        }
        sql("FLUSH BUFFERPOOLS ALL;");
        archive_log();
        found = copies();
    }
    assert!(
        archived_only(&found),
        "{name} should be in the archive only: {found:?}"
    );

    let events = db2json_shell(
        &format!(
            "START_FROM={from} db2json capture /tmp/capture >/dev/null 2>&1 \
             && db2json replay /tmp/capture 2>/dev/null"
        ),
        "",
    );
    let ids: Vec<_> = events
        .lines()
        .map(|line| serde_json::from_str::<ChangeEvent>(line).unwrap())
        .filter(|e| e.metadata.table == "E2E_ARCHIVE")
        .map(|e| e.after.unwrap()["ID"].clone())
        .collect();
    assert_eq!(ids, [json!(7)]);

    sql("DROP TABLE E2E_ARCHIVE; COMMIT;");
}

impl Sink {
    /// Waits for `count` events from `tables`, ignoring any others, then
    /// checks that no more of theirs follow.
    async fn expect_from(&self, tables: &[&str], count: usize) -> Vec<Value> {
        let ours = |events: Vec<ChangeEvent>| -> Vec<Value> {
            events
                .into_iter()
                .filter(|e| tables.contains(&e.metadata.table.as_str()))
                .map(|e| json!([e.metadata.table, e.metadata.operation, e.before, e.after]))
                .collect()
        };
        let start = Instant::now();
        while ours(self.events().await).len() < count {
            assert!(start.elapsed() < TIMEOUT, "got {:#?}", self.events().await);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        tokio::time::sleep(SETTLE).await;
        let events = ours(self.events().await);
        assert_eq!(events.len(), count, "{events:#?}");
        events
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
#[allow(
    clippy::await_holding_lock,
    reason = "the lock is only taken by other tests, each on its own thread"
)]
async fn a_reader_that_keeps_up_follows_recreated_tables_and_moved_partitions() {
    stack();
    // Taken before starting the service, which `sql_to_json` also starts.
    let _writes = TESTDB_WRITES.lock().unwrap_or_else(|e| e.into_inner());
    compose(&["up", "--detach", "--wait", "db2json"], "");
    wait_for_start_position();
    let sink = Sink::new();
    let cleanup = "DROP TABLE IF EXISTS E2E_RC; DROP TABLE IF EXISTS E2E_RC_PART; \
                   DROP TABLE IF EXISTS E2E_RC_NEW; DROP TABLE IF EXISTS E2E_RC_OLD; COMMIT;";
    sql(cleanup);
    sink.clear().await;

    // Db2 gives the recreated table the old one's table ID, so only the drop
    // and create records tell db2json to read its definition again.
    sql(
        "CREATE TABLE E2E_RC (ID INT NOT NULL, V INT) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO E2E_RC VALUES (1, 1);
         COMMIT;",
    );
    assert_eq!(
        sink.expect_from(&["E2E_RC"], 1).await,
        [json!(["E2E_RC", "INSERT", null, {"ID": 1, "V": 1}])]
    );
    sink.clear().await;
    sql("DROP TABLE E2E_RC;
         COMMIT;
         CREATE TABLE E2E_RC (ID INT NOT NULL, V VARCHAR(10)) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO E2E_RC VALUES (2, 'new');
         COMMIT;");
    assert_eq!(
        sink.expect_from(&["E2E_RC"], 1).await,
        [json!(["E2E_RC", "INSERT", null, {"ID": 2, "V": "new"}])]
    );

    // An attached table becomes a partition under the same table ID, and a
    // detached partition becomes a table. Changes made through the partitioned
    // table carry its name.
    sink.clear().await;
    sql(
        "CREATE TABLE E2E_RC_PART (ID INT NOT NULL) PARTITION BY RANGE (ID) \
         (PARTITION P1 STARTING 1 ENDING 100, PARTITION P2 STARTING 101 ENDING 200) \
         DATA CAPTURE CHANGES;
         CREATE TABLE E2E_RC_NEW (ID INT NOT NULL) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO E2E_RC_PART VALUES (1);
         INSERT INTO E2E_RC_NEW VALUES (201);
         COMMIT;",
    );
    assert_eq!(
        sink.expect_from(&["E2E_RC_PART", "E2E_RC_NEW"], 2).await,
        [
            json!(["E2E_RC_PART", "INSERT", null, {"ID": 1}]),
            json!(["E2E_RC_NEW", "INSERT", null, {"ID": 201}]),
        ]
    );
    sink.clear().await;
    sql(
        "ALTER TABLE E2E_RC_PART ATTACH PARTITION P3 STARTING 201 ENDING 300 FROM E2E_RC_NEW;
         COMMIT;
         SET INTEGRITY FOR E2E_RC_PART IMMEDIATE CHECKED;
         COMMIT;
         INSERT INTO E2E_RC_PART VALUES (202);
         COMMIT;
         ALTER TABLE E2E_RC_PART DETACH PARTITION P1 INTO E2E_RC_OLD;
         COMMIT;
         INSERT INTO E2E_RC_PART VALUES (150);
         COMMIT;",
    );
    assert_eq!(
        sink.expect_from(&["E2E_RC_PART", "E2E_RC_NEW"], 2).await,
        [
            json!(["E2E_RC_PART", "INSERT", null, {"ID": 202}]),
            json!(["E2E_RC_PART", "INSERT", null, {"ID": 150}]),
        ]
    );
    sql(cleanup);
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Docker"]
#[allow(
    clippy::await_holding_lock,
    reason = "the lock is only taken by other tests, each on its own thread"
)]
async fn rows_keep_the_definition_they_were_written_with() {
    stack();
    let _writes = TESTDB_WRITES.lock().unwrap_or_else(|e| e.into_inner());
    let up = ["up", "--detach", "--wait", "db2json"];
    compose(&up, "");
    wait_for_start_position();
    let sink = Sink::new();
    let cleanup = "DROP TABLE IF EXISTS E2E_HIST; DROP TABLE IF EXISTS E2E_HIST_OPEN; \
         DROP TABLE IF EXISTS E2E_HIST_NEW1; DROP TABLE IF EXISTS E2E_HIST_NEW2; COMMIT;";
    sql(cleanup);
    sink.clear().await;
    let inserted = |row: Value| json!(["E2E_HIST", "INSERT", null, row]);

    sql(
        "CREATE TABLE E2E_HIST (ID INT NOT NULL, A INT) DATA CAPTURE CHANGES;
         CREATE TABLE E2E_HIST_OPEN (ID INT NOT NULL, A INT) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO E2E_HIST VALUES (1, 1);
         COMMIT;",
    );
    assert_eq!(
        sink.expect_from(&["E2E_HIST"], 1).await,
        [inserted(json!({"ID": 1, "A": 1}))]
    );

    // The filtered log says nothing of a column rename.
    sink.clear().await;
    sql("ALTER TABLE E2E_HIST RENAME COLUMN A TO B;
         INSERT INTO E2E_HIST VALUES (2, 2);
         COMMIT;");
    assert_eq!(
        sink.expect_from(&["E2E_HIST"], 1).await,
        [inserted(json!({"ID": 2, "B": 2}))]
    );

    // A rename left open makes readers of its catalog rows wait, but must not
    // hold up the changes of other tables, nor the loading of their definitions.
    // Creating a table would itself wait, so the new ones come first, while db2json
    // is paused and cannot load them yet.
    sink.clear().await;
    compose(&["pause", "db2json"], "");
    // With statistics, which Db2 also collects by itself, it would rather scan the
    // catalog than look up two tables, and would stop at the renamed column.
    sql(
        "RUNSTATS ON TABLE SYSIBM.SYSTABLES WITH DISTRIBUTION AND DETAILED INDEXES ALL;
         RUNSTATS ON TABLE SYSIBM.SYSCOLUMNS WITH DISTRIBUTION AND DETAILED INDEXES ALL;
         COMMIT;
         CREATE TABLE E2E_HIST_NEW1 (ID INT NOT NULL) DATA CAPTURE CHANGES;
         CREATE TABLE E2E_HIST_NEW2 (ID INT NOT NULL, V VARCHAR(5)) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO E2E_HIST_NEW1 VALUES (1);
         INSERT INTO E2E_HIST_NEW2 VALUES (2, 'x');
         COMMIT;",
    );
    let renamed = Instant::now();
    let open = tokio::task::spawn_blocking(|| {
        sql("ALTER TABLE E2E_HIST_OPEN RENAME COLUMN A TO B;
             ! sleep 40;
             COMMIT;");
    });
    tokio::time::sleep(Duration::from_secs(5)).await;
    compose(&["unpause", "db2json"], "");
    let resumed = renamed.elapsed();
    sql("INSERT INTO E2E_HIST VALUES (3, 3); COMMIT;");
    let written = renamed.elapsed();
    let tables = ["E2E_HIST", "E2E_HIST_NEW1", "E2E_HIST_NEW2"];
    assert_eq!(
        sink.expect_from(&tables, 3).await,
        [
            json!(["E2E_HIST_NEW1", "INSERT", null, {"ID": 1}]),
            json!(["E2E_HIST_NEW2", "INSERT", null, {"ID": 2, "V": "x"}]),
            inserted(json!({"ID": 3, "B": 3})),
        ]
    );
    // Says who waited: the insert, for Db2, or db2json.
    assert!(
        !open.is_finished(),
        "the rename was committed before the changes arrived: db2json resumed after \
         {resumed:?}, the last change was written after {written:?} and had arrived after {:?}",
        renamed.elapsed()
    );
    open.await.unwrap();

    // Behind the log, each row gets the names of its own time.
    sink.clear().await;
    compose(&["stop", "db2json"], "");
    sql("INSERT INTO E2E_HIST VALUES (4, 4);
         COMMIT;
         ALTER TABLE E2E_HIST RENAME COLUMN B TO C;
         COMMIT;
         INSERT INTO E2E_HIST VALUES (5, 5);
         INSERT INTO E2E_HIST_OPEN VALUES (6, 6);
         COMMIT;");
    compose(&up, "");
    assert_eq!(
        sink.expect_from(&["E2E_HIST", "E2E_HIST_OPEN"], 3).await,
        [
            inserted(json!({"ID": 4, "B": 4})),
            inserted(json!({"ID": 5, "C": 5})),
            json!(["E2E_HIST_OPEN", "INSERT", null, {"ID": 6, "B": 6}]),
        ]
    );

    // So do the rows of a table that is gone by the time they are read.
    sink.clear().await;
    compose(&["stop", "db2json"], "");
    sql("INSERT INTO E2E_HIST VALUES (7, 7);
         COMMIT;
         DROP TABLE E2E_HIST;
         COMMIT;");
    compose(&up, "");
    assert_eq!(
        sink.expect_from(&["E2E_HIST"], 1).await,
        [inserted(json!({"ID": 7, "C": 7}))]
    );
    sql(cleanup);
}
