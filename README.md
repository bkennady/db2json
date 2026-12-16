# db2json

Change data capture for IBM Db2 LUW. Reads the transaction log through IBM's `db2ReadLog`
API and emits each committed row change as one line of JSON, to stdout or an HTTP endpoint.

```json
{"metadata":{"source":"db2json","database":"TESTDB","schema":"DB2INST1","table":"ORDERS","operation":"UPDATE","tx_id":"00000000000004A2","tx_seq":0,"lri":{"type":1,"part1":412,"part2":8910421},"commit_ts":"2026-12-15T19:22:04Z"},"before":{"ORDER_ID":1001,"STATUS":"PENDING","AMOUNT":"149.50"},"after":{"ORDER_ID":1001,"STATUS":"SHIPPED","AMOUNT":"149.50"}}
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
docker build -f docker/Dockerfile.db2json -t db2json:1.0.0 .

docker run --restart unless-stopped -v db2json_state:/var/lib/db2json \
  -e DB2_DSN='DATABASE=MYDB;HOSTNAME=db.example.com;PORT=50000;PROTOCOL=TCPIP;UID=cdc;PWD=...;' \
  -e SINK_MODE=http -e SINK_HTTP_URL=https://example.com/events \
  db2json:1.0.0
```

The volume holds the checkpoint. db2json exits on errors it cannot safely handle, including
a lost connection, and resumes from the checkpoint when restarted.

### Configuration

Precedence: flag, environment variable, TOML file (`--config` or `DB2JSON_CONFIG`). Flags
are the variable names in kebab case (`--batch-size`), TOML keys in snake case
(`batch_size`). Exception: `DB2_DSN` is `--dsn` and `dsn`.

| Variable | Default | Description |
|---|---|---|
| `DB2_DSN` | required | Db2 CLI connection string |
| `TABLES` | all | Comma-separated `SCHEMA.TABLE` or `SCHEMA.*`, case-sensitive |
| `START_FROM` | `current` | Without a checkpoint: `current`, `activation` or `PART1:PART2` |
| `CHECKPOINT_PATH` | `checkpoint.json` | In the image: `/var/lib/db2json/checkpoint.json` |
| `SINK_MODE` | `stdout` | `stdout` or `http` |
| `SINK_HTTP_URL` | | Required for `http` |
| `SINK_HTTP_AUTHORIZATION` | | `Authorization` header value |
| `SINK_HTTP_TIMEOUT_MS` | `30000` | Request timeout |
| `SINK_HTTP_MAX_ATTEMPTS` | `0` | `0` retries forever |
| `BATCH_SIZE` | `500` | Maximum events per delivery |
| `POLL_INTERVAL_MS` | `200` | Pause at the end of the log |
| `LOG_BUFFER_BYTES` | `1048576` | Read buffer, at least `65536` |
| `ON_DECODE_ERROR` | `halt` | `skip` logs the error and **drops the event** |
| `SPILL_THRESHOLD_BYTES` | `67108864` | Memory per transaction before spilling to disk |
| `SPILL_DIR` | system temp | Spill location |

`RUST_LOG` sets the log level (default `info`). Logs go to stderr.

## Output

**Delivery** is at least once, in commit order. Deduplicate on `metadata.lri` plus
`metadata.tx_seq`.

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

## Limitations

- **Versions:** tested on Db2 12.1, and on captured logs from 11.5.9. Requires 11.5.8 or later.
- **Untested:** column-organized tables, pureScale, multi-partition (DPF) databases.
- **Encodings:** only code pages 1208 (UTF-8), 819 and 1252. Invalid text is a decode error.
- **Never captured:** changes made by `LOAD`, under `NOT LOGGED INITIALLY`, or with
  `DATA CAPTURE NONE`.
- **First start:** transactions already open are delivered without their earlier changes.
- **Moves between partitions or MDC cells** arrive as `DELETE` plus `INSERT`.
- **`TRUNCATE`** of a partitioned table emits one event per partition.
- **Schema changes:** let db2json catch up before dropping a column or table. Otherwise it may
  stop on a dropped column, or skip a dropped table's changes with a warning. A changed
  table with the same physical layout as before cannot be detected, and may decode wrongly.

## Development

```sh
cargo test                                # offline, no IBM software needed
cargo test --test e2e_cdc -- --ignored    # end to end, needs Docker
scripts/check-db2.sh                      # clippy with the `db2` feature
```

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
