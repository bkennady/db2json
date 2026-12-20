//! Runs SQL against Db2 and checks what Debezium's JDBC sink writes to Postgres.
//!
//! ```sh
//! cargo test --test e2e_debezium -- --ignored
//! ```
//!
//! Builds and starts the stack in `examples/debezium/` if needed, and leaves it
//! running.

use std::io::Write;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const TIMEOUT: Duration = Duration::from_secs(90);

fn compose(args: &[&str], stdin: &str) -> String {
    let file =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/debezium/docker-compose.yml");
    let mut child = Command::new("docker")
        .args(["compose", "-f"])
        .arg(file)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("docker is installed");
    let mut input = child.stdin.take().unwrap();
    input.write_all(stdin.as_bytes()).unwrap();
    drop(input);
    let output = child.wait_with_output().unwrap();
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "docker compose {args:?} failed:\n{text}"
    );
    text
}

/// Starts the stack once. Holds the lock, because one test stops Kafka.
fn stack() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    static STARTED: OnceLock<()> = OnceLock::new();
    let guard = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    STARTED.get_or_init(|| {
        compose(
            &["up", "--detach", "--build", "--wait", "db2json", "connect"],
            "",
        );
        compose(&["run", "--rm", "connect-setup"], "");
    });
    guard
}

/// Runs statements, one on each line, in one session with autocommit off.
fn sql(statements: &str) {
    let script = "cat > /tmp/e2e.$$ && db2 connect to TESTDB && db2 +c -stvf /tmp/e2e.$$; rc=$?; \
                  rm -f /tmp/e2e.$$; db2 connect reset; [ $rc -lt 4 ]";
    compose(
        &["exec", "-T", "db2", "su", "-", "db2inst1", "-c", script],
        statements,
    );
}

/// A table name no earlier run used, since the topics and tables stay.
fn table(name: &str) -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    format!("{name}_{}", now.as_millis())
}

fn postgres(query: &str) -> String {
    // A table that does not exist yet is an error in psql, but not to us.
    let script = "psql -U postgres -At 2>&1; true";
    compose(&["exec", "-T", "postgres", "sh", "-c", script], query)
        .trim()
        .to_string()
}

fn expect(query: &str, expected: &str) {
    let start = Instant::now();
    loop {
        let found = postgres(query);
        if found == expected {
            return;
        }
        assert!(
            start.elapsed() < TIMEOUT,
            "{query}\n{found}\nis not\n{expected}"
        );
        std::thread::sleep(Duration::from_millis(500));
    }
}

#[test]
#[ignore = "needs Docker"]
fn every_kind_of_change_reaches_postgres() {
    let _stack = stack();
    let t = table("KINDS");
    sql(&format!(
        "CREATE TABLE {t} (ID INT NOT NULL PRIMARY KEY, NOTE VARCHAR(20)) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');
         COMMIT;
         UPDATE {t} SET NOTE = NULL WHERE ID = 1;
         DELETE FROM {t} WHERE ID = 2;
         UPDATE {t} SET ID = 30 WHERE ID = 3;
         COMMIT;
         UPDATE {t} SET NOTE = 'never' WHERE ID = 4;
         ROLLBACK;
         INSERT INTO {t} VALUES (5, 'last');
         COMMIT;"
    ));
    let rows = format!("SELECT id, note FROM {t} ORDER BY id;");
    expect(&rows, "1|\n4|d\n5|last\n30|c");
    sql(&format!(
        "TRUNCATE TABLE {t} IMMEDIATE;
         COMMIT;
         INSERT INTO {t} VALUES (6, 'after');
         COMMIT;"
    ));
    expect(&rows, "6|after");
}

#[test]
#[ignore = "needs Docker"]
fn values_arrive_as_they_are_in_db2() {
    let _stack = stack();
    let t = table("VALS");
    sql(&format!(
        "CREATE TABLE {t} (ID BIGINT NOT NULL PRIMARY KEY, D DECIMAL(31,3), F DECFLOAT, R DOUBLE, \
         DT DATE, TM TIME, TS0 TIMESTAMP(0), TS6 TIMESTAMP(6), TS12 TIMESTAMP(12), \
         B VARBINARY(8), O BOOLEAN, S VARCHAR(20)) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO {t} VALUES (9223372036854775807, -1234567890123456789012345678.901, 1.50, 0.1, \
         '9999-12-31', '23:59:59', '1969-12-31-23.59.59', '2026-07-01-12.00.00.123456', \
         '0001-01-01-00.00.00.123456789012', BX'00FF', TRUE, 'é€');
         INSERT INTO {t} (ID) VALUES (-1);
         COMMIT;"
    ));
    expect(
        &format!(
            "SET TIME ZONE 'UTC'; \
             SELECT id, d, f, r, dt, tm, ts0, ts6, ts12, b, o, s FROM {t} ORDER BY id DESC;"
        ),
        "SET\n9223372036854775807|-1234567890123456789012345678.901|1.50|0.1|9999-12-31|23:59:59|\
         1969-12-31 23:59:59|2026-07-01 12:00:00.123456|0001-01-01T00:00:00.123456789012|\\x00ff|t|é€\n\
         -1|||||||||||",
    );
}

#[test]
#[ignore = "needs Docker"]
fn a_value_the_log_does_not_carry_never_becomes_null() {
    let _stack = stack();
    let t = table("LOBS");
    sql(&format!(
        "CREATE TABLE {t} (ID INT NOT NULL PRIMARY KEY, N INT, C CLOB(1M) INLINE LENGTH 200) \
         DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO {t} VALUES (1, 1, 'short');
         COMMIT;
         UPDATE {t} SET N = 2, C = REPEAT(CAST('x' AS CLOB(1M)), 50000);
         COMMIT;"
    ));
    // The old value stays; the event names the column in source.unavailable_columns.
    expect(&format!("SELECT id, n, c FROM {t};"), "1|2|short");
}

#[test]
#[ignore = "needs Docker"]
fn changes_made_while_kafka_is_away_arrive_once_it_is_back() {
    let _stack = stack();
    let t = table("AWAY");
    sql(&format!(
        "CREATE TABLE {t} (ID INT NOT NULL PRIMARY KEY, N INT) DATA CAPTURE CHANGES;
         COMMIT;
         INSERT INTO {t} VALUES (0, 0);
         COMMIT;"
    ));
    let count = format!("SELECT count(*), sum(n) FROM {t};");
    expect(&count, "1|0");
    compose(&["stop", "kafka"], "");
    let insert = |from: i32, to: i32| {
        sql(&format!(
            "INSERT INTO {t} WITH S (I) AS (VALUES {from} UNION ALL SELECT I + 1 FROM S \
             WHERE I < {to}) SELECT I, I FROM S;
             COMMIT;"
        ));
    };
    insert(1, 1000);
    // Stopped with a delivery under way, it has to send it again.
    compose(&["restart", "db2json"], "");
    insert(1001, 2000);
    compose(&["up", "--detach", "--wait", "kafka"], "");
    expect(&count, "2001|2001000");
}
