# db2json

Change data capture for IBM Db2 LUW. Reads the transaction log through IBM's `db2ReadLog`
API and emits each committed row change as one line of JSON, to stdout or an HTTP endpoint, or to
Kafka in Debezium's format.

```json
{"metadata":{"source":"db2json","database":"TESTDB","schema":"DB2INST1","table":"ORDERS","operation":"UPDATE","tx_id":"00000000000004A2","tx_seq":0,"lri":{"type":1,"part1":412,"part2":8910421},"commit_ts":"2026-12-15T19:22:04Z","commit_lri":{"type":1,"part1":412,"part2":8910433},"source_version":"0.1.0"},"before":{"ORDER_ID":1001,"STATUS":"PENDING","AMOUNT":"149.50"},"after":{"ORDER_ID":1001,"STATUS":"SHIPPED","AMOUNT":"149.50"}}
```

## Quick start

Requires Docker and about 5 GB of disk. Starts Db2 Community Edition (accepting IBM's
license), db2json and a mock receiver.

```sh
docker compose -f docker/docker-compose.yml up --detach --build --wait

docker compose -f docker/docker-compose.yml exec db2 su - db2inst1 -c \
  "db2 connect to TESTDB; db2 \"INSERT INTO ORDERS VALUES (1, 'NEW', 9.99)\""

curl http://localhost:9090/events
```

For development only: the `db2` container is privileged and has a default password
(override with `DB2_PASSWORD`).

## Usage

### Database requirements

- Archive logging: `LOGARCHMETH1` is not `OFF`.
- On each captured table: `ALTER TABLE <name> DATA CAPTURE CHANGES`.
- A user with `DBADM` or `SYSADM`, as `db2ReadLog` requires.

### Run

```sh
docker build -f docker/Dockerfile.db2json -t db2json:0.1.0 .

docker run --restart unless-stopped -v db2json_state:/var/lib/db2json \
  -e DB2_DSN='DATABASE=MYDB;HOSTNAME=db.example.com;PORT=50000;PROTOCOL=TCPIP;UID=cdc;PWD=...;' \
  -e SINK_MODE=http -e SINK_HTTP_URL=https://example.com/events \
  db2json:0.1.0
```

The volume holds the checkpoint and, beside it, the history of table definitions
(`checkpoint.schemas.json`). Keep, copy and restore the two together. db2json exits on errors it
cannot safely handle, including a lost connection, and resumes from the checkpoint when restarted.

Exit status 3 means a **data gap**: a table db2json emits was changed without logging the rows
(see [Data gaps](#data-gaps)). Restarting stops at the same place again, so alert on it rather
than only restarting. With systemd, `RestartPreventExitStatus=3` stops the restart loop.

### Configuration

Precedence: flag, environment variable, TOML file (`--config` or `DB2JSON_CONFIG`). Flags
are the variable names in kebab case (`--batch-size`), TOML keys in snake case
(`batch_size`). Exception: `DB2_DSN` is `--dsn` and `dsn`.

| Variable | Default | Description |
|---|---|---|
| `DB2_DSN` | required | Db2 CLI connection string |
| `TABLES` | all | Comma-separated `SCHEMA.TABLE` or `SCHEMA.*`, case-sensitive, names as Db2 stores them, without quotes |
| `EXCLUDE_TABLES` | none | Same form; never emitted, even if `TABLES` includes them |
| `START_FROM` | `current` | Without a checkpoint: `current`, `activation` or `PART1:PART2` |
| `CHECKPOINT_PATH` | `checkpoint.json` | In the image: `/var/lib/db2json/checkpoint.json` |
| `SINK_MODE` | `stdout` | `stdout`, `http` or `kafka` |
| `SINK_HTTP_URL` | | Required for `http` |
| `SINK_HTTP_AUTHORIZATION` | | `Authorization` header value |
| `SINK_HTTP_TIMEOUT_MS` | `30000` | Request timeout |
| `SINK_HTTP_MAX_ATTEMPTS` | `0` | `0` retries forever |
| `SINK_KAFKA_BROKERS` | | Required for `kafka`: `HOST:PORT`, comma separated |
| `SINK_KAFKA_TOPIC_PREFIX` | | Required for `kafka`; see [Kafka](#kafka) |
| `SINK_KAFKA_PROPERTIES_FILE` | none | More [librdkafka settings](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md), one `NAME=VALUE` on each line, such as `security.protocol` and `sasl.password` |
| `BATCH_SIZE` | `500` | Maximum events per delivery |
| `POLL_INTERVAL_MS` | `200` | Pause at the end of the log; see [Load on the database](#load-on-the-database) |
| `LOG_BUFFER_BYTES` | `1048576` | Read buffer, at least `65536` |
| `ON_DECODE_ERROR` | `halt` | `skip` logs the error and **drops the event** |
| `IGNORE_GAPS` | none | Data gaps to log and continue past, comma separated. See [Data gaps](#data-gaps) |
| `SPILL_THRESHOLD_BYTES` | `67108864` | Memory per transaction before spilling to disk |
| `SPILL_DIR` | system temp | Spill location |
| `ALLOW_PURESCALE` | `false` | Read a pureScale database. Experimental, see [Limitations](#limitations) |

`RUST_LOG` sets the log level (default `info`). Logs go to stderr.

## Output

**Delivery** is at least once, in commit order. Deduplicate on `metadata.lri` plus
`metadata.tx_seq`.

`metadata.lri` is where the change is in the log, and `metadata.commit_lri` where its
transaction committed: the same on every event of a transaction, and increasing from one
transaction to the next. `metadata.source_version` is the db2json version that wrote the
event. It is not part of the event's identity, so an event sent again after an upgrade may
differ in it.

At startup db2json warns about each pattern in `TABLES` or `EXCLUDE_TABLES` that matches no
table, and when the two leave no table to emit. It still starts, since the table may be
created later. It stops if a table they let through has `DATA CAPTURE NONE`, since that
table's changes cannot be read: turn capture on, or add the table to `EXCLUDE_TABLES`. With
no `TABLES`, that covers every table outside Db2's own `SYS*` schemas.

On first start db2json reads the log once at the start position before saving it, so a
`START_FROM` that Db2 cannot read stops db2json without being saved. A saved position whose
log file has been deleted stops db2json naming the position and, usually, the file, and the
checkpoint stays where it was.

**HTTP** batches are POSTed as `application/x-ndjson`. Any 2xx accepts the whole batch.
Network errors, 408, 429 and 5xx are retried with backoff. Anything else, including a
redirect, stops db2json.

| Operation | `before` | `after` |
|---|---|---|
| `INSERT` | null | row |
| `UPDATE` | row | row |
| `DELETE` | row | null |
| `TRUNCATE` | null | null |

| Db2 type | JSON |
|---|---|
| `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE` | number (`BIGINT` can exceed JavaScript's safe range) |
| `DECIMAL`, `DECFLOAT` | string |
| `CHAR`, `VARCHAR`, `CLOB`, `GRAPHIC`, `VARGRAPHIC`, `DBCLOB` | string (fixed-length types keep padding) |
| `BOOLEAN` | boolean |
| `DATE`, `TIME`, `TIMESTAMP` | ISO 8601 string, no time zone |
| `BINARY`, `VARBINARY`, `BLOB`, `FOR BIT DATA` | lowercase hex string |

Values missing from the log are null and listed in `metadata.unavailable_columns`:

- LOBs not stored inline, `XML`, `LONG VARCHAR`, `LONG VARGRAPHIC`
- `VARCHAR` columns moved out of a row too large for its page
- columns added after the row was last written

The list covers `before` and `after` together; a non-null value in either is valid.

On pureScale, `metadata.log_stream` names the member's log stream the transaction ran in.
`tx_id` is only unique within one stream. The field is absent on other databases.

### Kafka

`SINK_MODE=kafka` writes what a Debezium source connector would: JSON with its schema, one topic for
each table, named `PREFIX.SCHEMA.TABLE`, with the primary key as the message key.
[examples/debezium](examples/debezium) is a full setup that applies the changes to Postgres.

- **Operations:** `op` is `c`, `u`, `d` or `t` (truncate). A delete is followed by a tombstone. An
  update of the primary key becomes a delete, a tombstone and a create.
- **Position:** `source` has `lri`, `commit_lri`, `tx_id` and `tx_seq`, as in `metadata`. Delivery is
  at least once here too.
- **Unavailable values** are left out of the row and its schema, not sent as null, and named in
  `source.unavailable_columns`.
- **Order:** everything goes to partition 0, so that each table's changes stay in commit order, also
  a `TRUNCATE` and changes to a table without a primary key. More partitions stay empty.
- **Topics** are created by the broker if it allows that. Characters Kafka does not allow become `_`.
  db2json stops if two tables would then share a topic.
- **The primary key** is the last one db2json saw. After a change of key, rows written just before it
  may arrive under the new one.
- A batch is accepted when all in-sync replicas have it. db2json waits for a broker that is away, and
  stops if Kafka refuses a message.

| Db2 type | Kafka Connect or Debezium type |
|---|---|
| `SMALLINT`, `INTEGER`, `BIGINT`, `REAL`, `DOUBLE`, `BOOLEAN` | `int16`, `int32`, `int64`, `float`, `double`, `boolean` |
| `DECIMAL` | `org.apache.kafka.connect.data.Decimal` |
| `DATE`, `TIME` | `io.debezium.time.Date`, `io.debezium.time.Time` |
| `TIMESTAMP(0)` to `(3)`, `(4)` to `(6)` | `io.debezium.time.Timestamp`, `io.debezium.time.MicroTimestamp` |
| `TIMESTAMP(7)` to `(12)`, `DECFLOAT` | string, which keeps every digit |
| `BINARY`, `VARBINARY`, `BLOB`, `FOR BIT DATA` | bytes |
| other text types | string |

`NaN` and infinity in a `REAL` or `DOUBLE` have no such form, and stop db2json.

## Data gaps

Some Db2 operations change rows without logging them, so db2json cannot capture those rows.
When it finds one in a table it emits, db2json stops before that transaction with exit
status 3 and a message naming the table, the LRI and the rule that would allow it. Gaps in
tables outside `TABLES`, and in transactions that roll back, are ignored.

| Kind | Caused by | What is missing |
|---|---|---|
| `load` | the `LOAD` utility | every row it wrote |
| `not_logged` | `ALTER TABLE ... ACTIVATE NOT LOGGED INITIALLY`, or `CREATE TABLE ... NOT LOGGED INITIALLY` | changes in that transaction |
| `capture_disabled` | `ALTER TABLE ... DATA CAPTURE NONE` | every later change, until `DATA CAPTURE CHANGES` |
| `dictionary` | `REORG ... RESETDICTIONARY` on a `COMPRESS YES` table, twice or more while db2json is behind | each change compressed with a dictionary Db2 no longer keeps |
| `unknown_record` | a data manager log record db2json has never seen, such as attaching a range partition | whatever that record changed; a warning names its function code. Please report it |
| `unmatched_undo` | part of a transaction was rolled back, and db2json did not find a change that was undone. Never seen from a real Db2 | nothing, but a row that was rolled back may be among the events. Please report it |

`INGEST` and `IMPORT` log every row, so loading a captured table with either of them instead of
`LOAD` leaves no gap.

To continue, bring the receiver's copy of the table up to date some other way, then add a rule
to `IGNORE_GAPS` and restart. With the compose file in
`docker/`, `IGNORE_GAPS=... docker compose -f docker/docker-compose.yml up -d db2json` applies a rule. A rule is `KIND[:SCHEMA.TABLE][@PART1:PART2]`:

| Rule | Allows |
|---|---|
| `load:APP.ORDERS@8608:5084389` | that one gap, as given in the error (safest) |
| `load:APP.STAGING` | every `LOAD` into one table |
| `not_logged:APP.*` | `NOT LOGGED INITIALLY` on any table in a schema |
| `dictionary:APP.ORDERS` | every unreadable compressed change in one table, as given in the error |
| `load,not_logged,capture_disabled,dictionary,unknown_record,unmatched_undo` | everything: warn and continue |

In TOML: `ignore_gaps = ["load:APP.STAGING", "capture_disabled"]`. Every gap a rule allows is
still logged as a warning. A table created `NOT LOGGED INITIALLY` counts as a gap even if
nothing was inserted in the creating transaction, because the log cannot show which it was.
Gaps are detected the same way on Db2 11.5.9 and 12.1.

Db2 keeps the current compression dictionary and the one before it, so one dictionary rebuild
while db2json is behind costs nothing. After a second, the changes compressed with the oldest
dictionary cannot be expanded. Each one is its own gap, so the error suggests a rule for the
whole table rather than one LRI; remove it once db2json has caught up. A change of this kind
that is undone by `ROLLBACK TO SAVEPOINT` still stops db2json, because Db2 does not say which
row it was. Only the 12.1 capture shows this case.

## Limitations

- **Versions:** tested on Db2 12.1, and on captured logs from 11.5.9. Requires 11.5.8 or later.
- **Column-organized tables** cannot be captured: Db2 refuses `DATA CAPTURE CHANGES` on them
  (SQL0270N, reason 134; tried on 12.1.6). db2json refuses to start if `TABLES` lets one through.
- **pureScale: experimental, never run on a cluster.** db2json refuses a pureScale database
  unless `ALLOW_PURESCALE=true`. `db2ReadLog` merges the members' logs itself. db2json
  keys transactions by member and stops if the merged log breaks what the checkpoint
  relies on (positions that only increase). `db2ReadLog` may wait for member crash
  recovery, so a stop can be delayed until it returns; the checkpoint is behind, so
  nothing is lost. If you run pureScale, please share a `db2json capture` (no opt-in
  needed) of synthetic data.
- **Not yet supported (planned):** multi-partition (DPF) databases.
- **Encodings:** only code pages 1208 (UTF-8), 819 and 1252. Invalid text is a decode error.
- **Never captured:** changes made by `LOAD`, under `NOT LOGGED INITIALLY`, or with
  `DATA CAPTURE NONE`. db2json stops when it meets one; see [Data gaps](#data-gaps). Only
  `LOAD ... INSERT` has been captured so far; other `LOAD` modes may log differently.
- **First start:** transactions already open are delivered without their earlier changes. If one
  then undoes such a change with `ROLLBACK TO SAVEPOINT`, there is nothing to cancel and db2json
  carries on.
- **Moves between partitions or MDC cells** arrive as `DELETE` plus `INSERT`.
- **Rows Db2 writes for a statement**, by a trigger, an `ON DELETE` cascade, system-period
  history or `REFRESH TABLE`, arrive as ordinary events in that statement's transaction. They
  are not marked as such.
- **`TRUNCATE`** of a partitioned table emits one event per partition. Db2 does not undo a
  `TRUNCATE` when its transaction rolls back, so it is emitted all the same. Its `commit_lri` is then
  where the transaction rolled back, and its `commit_ts` when the table was truncated.
- **Schema changes:** each row is decoded with the definition its table had when it was
  written, also after a restart and for a table dropped since. But db2json can only know a
  definition it saw. If a table changes twice while db2json is stopped or far behind, the one in
  between is lost, and db2json stops at the first row that needs it. The same goes for rows from
  before a change if `START_FROM` is in the past. New columns, defaults, `SET`/`DROP NOT NULL`
  and longer `VARCHAR`s are no problem. For the rest, let db2json catch up between changes.
  Changes to a table created *and* dropped while db2json was not looking are skipped with a
  warning.

## Load on the database

Besides reading the log, db2json asks the catalog which tables were altered, after each read of
the log that brings changes to captured tables. Otherwise it asks at most every 5 seconds, and not
at all while the log stands still. The query takes no row locks, but its cost grows with the number
of tables in the database. Measured on Db2 12.1 in a container, with the catalog in memory:

| Tables | CPU per query |
|---|---|
| 500 | 0.6 ms |
| 10,000 | 5 ms |
| 10,000, all created or altered in the last day | 21 ms |

With many thousands of tables, raise `POLL_INTERVAL_MS`: at `1000`, db2json asks about once a second
at most once it has caught up, and events can arrive up to a second later.

The first start loads the definition of every table, 500 to a query. That took 0.6 seconds for 2,000
tables. Every start waits for open transactions that have changed any table's definition, because it
checks which tables have `DATA CAPTURE CHANGES`.

## Development

```sh
cargo test                                # offline, no IBM software needed
cargo test --test e2e_cdc -- --ignored    # end to end, needs Docker
cargo test --features kafka               # also the Kafka sink; compiles librdkafka
cargo test --test e2e_debezium -- --ignored  # Db2 to Postgres through Debezium, needs Docker
scripts/check-db2.sh                      # clippy with the `db2` feature
scripts/matrix.py 11.5.9.0 12.1.6.0       # every workload against these Db2 versions
scripts/random_workload.py 12.1.6.0       # random SQL, checked against Db2's own data
scripts/large_transaction.py 12.1.6.0     # 100,000 rows, with 128 MB of memory
```

`scripts/random_workload.py` changes tables of every storage format and type from several sessions
at once, kills and restarts db2json meanwhile, and checks that the tables built from the events are
what Db2 exports. It keeps a capture of the log in `target/random/`, and `--recheck` repeats the
checks on it without Db2.

`scripts/matrix.py` starts a throwaway Db2 of each version, runs the workloads in
`tests/fixtures/` while db2json reads the log, and compares the events with the checked-in ones.
It prints one line per case and writes logs and diffs to `target/matrix/`. `--all` runs every
version in `docker/db2-versions.txt`. `--e2e` adds the end-to-end tests, on the same Db2, and
`--e2e-only` runs just those. `--keep --case NAME` reruns one case quickly, and `--prune` deletes
the images it downloaded, about 5 GB each.

Connecting to Db2 requires the `db2` feature, which needs IBM's headers and `libdb2.so`. None of
IBM's files are in this repository. There are three ways to get them:

- **Docker:** `docker/Dockerfile.db2json` builds inside the Db2 Community Edition image, which
  has both. Nothing else is needed.
- **Type-checking only:** `scripts/check-db2.sh` runs `scripts/fetch-db2-sdk.sh` on first use,
  which copies the headers out of the Db2 image into `.db2sdk/` (git-ignored). This is enough
  for clippy but not for linking.
- **An existing Db2 install:** point `DB2_HOME` at it (default `/opt/ibm/db2/V12.1`). The build
  reads `$DB2_HOME/include` and links `$DB2_HOME/lib64/libdb2.so`. `bindgen` also needs
  libclang.

  ```sh
  DB2_HOME=/opt/ibm/db2/V12.1 cargo build --release --features db2
  ```

  Add `,kafka` for the Kafka sink, which also needs a C compiler, make and perl.

  To run it, put `$DB2_HOME/lib64` on `LD_LIBRARY_PATH` and set `DB2INSTANCE` to a Db2 instance,
  because `libdb2` will not connect without one. A client instance (`db2icrt -s client`) is
  enough.

A built `db2json` image contains Db2 itself. Build it yourself. Do not push it to a public
registry.

To debug decoding, capture the log and replay it offline. Captures contain table data.

```sh
db2json capture ./captures/problem --start-from 5730:371142
db2json replay ./captures/problem
```

A capture has the definitions of the time it was taken, so `replay` stops at rows from before most
schema changes, and does not notice a renamed column. `capture --unfiltered` also saves the log as
Db2 gives it without the filter, with the changes to **every** table in the database.

See [docs/architecture.md](docs/architecture.md) for the design and
[docs/log-format.md](docs/log-format.md) for the log format.

## Licensing

db2json is MIT licensed (see [LICENSE](LICENSE)). This repository contains no IBM software. The
Db2 headers and `libdb2.so` that the `db2` feature needs are fetched at build time from your
own Db2 install or from IBM's Db2 Community Edition image, and IBM's license terms apply to
them. Running db2json against a database requires a Db2 license that covers that database. The
Docker setup here uses Community Edition for development and testing.

db2json is not affiliated with or endorsed by IBM. IBM and Db2 are trademarks of International
Business Machines Corporation.
