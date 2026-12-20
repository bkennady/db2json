# Production readiness

What has to be true before db2json reads a production database, and the order to get there.
Written 2026-12-18 from a review of the `schema-history` working tree. Update the status column
as items land, the way `TEST_PLAN.md` is kept.

## Where it stands

Checked on 2026-12-18, on the uncommitted `schema-history` tree:

| Check | Result |
|---|---|
| `cargo test` | 205 passed |
| `cargo clippy --all-targets -- -D warnings` | clean |
| `scripts/check-db2.sh` | clean |
| `cargo test --test e2e_cdc -- --ignored` | 9 of 9 passed, Db2 12.1.6 Community Edition in Docker |

What is solid: the checkpoint moves only after the sink accepts, a restart resumes from the oldest
open transaction, unknown records and rows stop the process instead of being guessed at, and the
decoder is tested against captured bytes rather than invented ones.

What is not: the code is three days old, has met one synthetic workload on one single-member
container, and has never run for longer than a test. Nothing below is a rewrite. It is evidence,
operations and a short list of holes.

### Progress

Updated 2026-12-19. Items not listed have not been started.

| Item | State |
|---|---|
| 0.1 | Done: merged |
| 0.3, 0.4 | `.github/workflows/ci.yml` runs on every pull request. `db2-matrix.yml` is written, not yet run on GitHub: two Db2 versions on pull requests that touch code, tests, scripts or Docker files, every version weekly and by hand. Making a red check block a merge is a repository setting |
| 0.5, 0.6, 0.7 | Done |
| 1.7 | Done: compile-time size checks in `client.rs` |
| 5.1 | Done, except recording in the binary which Db2 client it was built against |
| 1.6, randomized | Against a real Db2: `scripts/random_workload.py`. Not the offline property test, fuzzing or crash tests of the state files |
| 6, version differences | `scripts/matrix.py` runs every workload, live and replayed, on each version in `docker/db2-versions.txt` |

Also found and fixed on the way: a `TRUNCATE` in a transaction that rolls back was lost, though Db2 does not undo
it; a filter pattern that could never match was accepted; db2json stopped after some `ALTER`s on
11.5.9; and a DDL transaction left open could hold up the events of every table
(`docs/WAL2JSON_TESTS.md`, `CHANGELOG.md`).

## What "production ready" means here

All of these, not most:

1. **No silent loss.** Every way a captured table can change without an event either produces an
   event, or stops the process, or is a documented limitation the operator accepted in writing
   (`IGNORE_GAPS`, the Limitations section of the README).
2. **No wrong values.** Shown by reconciling the receiver against the source on a real workload,
   not only by fixtures.
3. **It stops rarely enough to run.** Stop-on-unknown is the right rule, but a tool that halts
   weekly on a real workload is not usable. The halt rate on the target workload is measured and
   acceptable.
4. **An operator can run it without reading the source.** Lag, position and the reason for a stop
   are visible, and every stop has a written recovery.
5. **It keeps up.** Sustained throughput exceeds the target database's peak log rate, with
   measured headroom, and catch-up after an outage finishes before the archive is pruned.
6. **The build is reproducible** and its inputs are pinned.
7. **Every topology and Db2 version it will be pointed at has been captured and replayed.**

## Decisions needed first

These change the scope of everything after. Answer them before phase 2.

| # | Question | Why it matters |
|---|---|---|
| D1 | Which Db2 version and fix pack is production on? | Only 12.1.6 has the full workload capture. 11.5.9 has the gaps capture only (TEST_PLAN 12.1). |
| D2 | Single member, HADR, pureScale or DPF? | HADR has no test at all (11.3). pureScale is hand-built bytes only. DPF is not implemented. |
| D3 | Database code page? | Only 1208, 819 and 1252 are supported. |
| D4 | Do captured tables hold LOB, XML or LONG columns whose values the receiver needs? | Out-of-row values are emitted as null and listed in `unavailable_columns`. Following LOB records is new parser work (8.22). |
| D5 | How does the receiver get the rows that existed before db2json started? | There is no snapshot. Either build one, or load the receiver another way and start db2json from a position taken before that load. |
| D6 | What is the real sink? | Stdout, a generic HTTP POST and Kafka in Debezium's format exist. The receiver must deduplicate on `lri` + `tx_seq`. |
| D7 | Are `LOAD`, `NOT LOGGED INITIALLY` or `REORG ... RESETDICTIONARY` part of normal operations on captured tables? | Each stops db2json by design. If they are routine, a resync procedure is needed, not just a rule in `IGNORE_GAPS`. |
| D8 | Will the DBAs grant DBADM or SYSADM to the reader? | `db2ReadLog` needs it, and label-based access control does not apply to log reads. |
| D9 | How many tables, what peak log rate (MB/s), what is the largest transaction, how long are archive logs kept? | Sets the targets for phase 4. |
| D10 | Where does it run, and what restarts it? | Decides packaging, where the state volume lives, and how alerts are raised. |

## Phase 0: land what exists

Nothing else is trustworthy until the tree is committed and checked on every change.

| # | Work | Done when |
|---|---|---|
| 0.1 | Commit and merge `schema-history`: about 900 changed lines, `history.rs`, `parser/unfiltered.rs`, `tests/history.rs` and the `db2-12.1-history` fixture are all uncommitted | `main` contains them |
| 0.2 | Independent review of `history.rs` before it merges. It is the most intricate module (1,100 lines), it decides which definition decodes every row, and one person wrote it in one sitting. Review the two-scan argument in its module comment, `Timeline::add`, `worked_out`, `assign` and `resume` | Review findings fixed or recorded here |
| 0.3 | CI on every push: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `scripts/check-db2.sh`. There is no `.github/workflows` today | A red check blocks merge |
| 0.4 | CI job for `e2e_cdc`, nightly or on demand. It needs the Db2 image (about 5 GB, privileged) and takes 4 minutes warm | Runs unattended and reports |
| 0.5 | Set the version to `0.x`. `1.0.0` promises a stability the tool has not shown. Decide what 1.0 means: suggested, the exit of phase 8 | `Cargo.toml` and README agree |
| 0.6 | Add `CHANGELOG.md`. The JSON shape, the checkpoint file and the schema-history file are contracts and each has a `version` field; record every change to them | File exists |
| 0.7 | Fix `docs/PAPERCUTS.md`: it says cargo is not on the host, which is no longer true | Corrected |

## Phase 1: close the known holes

Each of these is a way to lose data, emit a partial picture, or stop for a bad reason. They are in
priority order.

### 1.1 Tables that lose or never had `DATA CAPTURE CHANGES` after startup

`check_tables` runs once, in `live::run` (`main.rs`). A table created afterwards in an included
schema has `DATA CAPTURE NONE` by default. Db2's filter returns nothing for it, so db2json emits
nothing and says nothing. The next restart then refuses to start because of that same table. Both
halves break rule 1.

- The history already asks the catalog which tables were created or altered
  (`Catalog::altered_since`). Add `DATACAPTURE` to what it returns and apply the startup rule to
  each new or altered table the filter lets through.
- Decide the behaviour: stop with a `capture_disabled` gap (consistent with `ALTER ... DATA
  CAPTURE NONE`), so that `IGNORE_GAPS=capture_disabled:APP.SCRATCH` is the recorded way past it.
- Tests: a workload case that creates a table without capture while db2json runs; an e2e case for
  the live path.

### 1.2 Transactions open at first start

The README says they "are delivered without their earlier changes". That is a partial transaction
presented as a whole one. An update whose row moved can also fail with "the log does not contain
the bytes of a moved row" for the same reason.

- Options: (a) at first start, find the oldest open transaction (`MON_GET_UNIT_OF_WORK`, or the
  log manager's oldest-transaction position) and start reading there, ignoring commits before the
  chosen start; (b) mark such transactions and drop them entirely with a warning that names them;
  (c) keep the behaviour and add a `metadata` flag.
- (a) is correct and (b) is honest. (c) pushes the problem to every receiver. Pick (a) if Db2
  reports the position reliably, otherwise (b).
- Test with a transaction held open across the first start in `e2e_cdc`.

### 1.3 The unfiltered scan meets every record type in the database

`history::scan_ahead` parses the log with the filter off. `parser::unfiltered::change` returns an
error, which stops the pipeline, when a record of a matching component and function is shorter
than the layout seen in captures. Only 12.1.6 and 11.5.9 containers have been captured unfiltered.

- Capture the unfiltered log of the dev database (phase 2) and run it through
  `unfiltered::records` offline before running live. Add a `replay`-style command or test helper
  for this so it is one command.
- Review each `?` in `unfiltered::change` and `removed_key`: an unexpected shape in a record that
  is not about a captured table should be counted and logged, not fatal, as long as the
  conservative outcome (treat the table as altered) is still reached. Where it cannot be reached,
  stopping stays right.
- `SYSCOLUMNS` is identified by table space 0, object 6, observed on two versions. Verify it at
  startup with a catalog query and stop if it differs.

### 1.4 Record types that exist only as hand-built bytes

A hand-built record tests our reading of IBM's documentation, which `CLAUDE.md` says not to trust
alone. Produce each from a real Db2 and replace or confirm the hand-built test.

| Item | TEST_PLAN | How to produce it |
|---|---|---|
| Multi-row insert, DMS 167 and its undo 168 | 3.15 | Array insert through CLI, `IMPORT`, `INGEST`; none of the workloads tried so far wrote one |
| XA prepare then commit, `0x007C` | 4.11 | A two-phase commit through an XA client or a federated two-database transaction |
| Heuristic commit and abort, `0x0087`, `0x0049` | 4.10 | `LIST INDOUBT TRANSACTIONS WITH PROMPTING` after killing an XA coordinator |
| Pending list records `0x008A` after a commit, `0x0051` | 4.12 | DDL inside XA |
| Subtransaction records `0x0046` | 4.13 | Not yet known; no layout from IBM. If none can be produced, make the parser stop on one |
| Singular-transaction flag `0x0010` | 4.14 | Never captured; current rule is stop, keep it |
| `LOAD ... REPLACE`, `LOAD RESTART`/`TERMINATE`, `IMPORT ... REPLACE` | 3.10, 3.19 | Run each; an unknown load tag is already an error |
| `SET INTEGRITY` | 3.23 | After a `LOAD` into a table with constraints |
| SQL1273N | 2.13 | pureScale only |

### 1.5 Remaining TEST_PLAN items

- 2.6: unknown record *types* (outside DMS) are ignored by design, marked **Decide**. Decide it:
  list the types seen in captures as known-ignorable, and at least count and log any other type
  once per type. Silent ignore of a never-seen type is a gap in rule 1.
- 2.10: split permanent from retryable sqlcodes in the filter prefix.
- 4.8: live 100,000-row and multi-gigabyte transactions, with a rollback of each (phase 4).
- 7.8: live test of `ALTER TABLE ... DATA CAPTURE NONE`.
- 7.10: a transaction that is open, holding DDL, while the history is first built.
- 8.15: source column type in the event, if the receiver needs it (adding a field is allowed).
- 10.6: assert that no log line carries row data, across a whole e2e run.

### 1.6 Tests that attack the code, not confirm it

- **Fuzzing.** `cargo fuzz` targets for `parser::records`, `parser::unfiltered::records`,
  `dms_row::decode` and the spill reader, seeded with the fixtures. The property is "returns, and
  never panics". The existing truncation tests cover one mutation; fuzzing covers the rest.
- **Property test of the delivery invariant.** Generate random interleavings of transactions,
  commits, rollbacks and savepoint undos, and random kill points for reader and sink. Assert: the
  set of events delivered across all runs equals the committed changes, per-transaction order
  holds, and the checkpoint never passes an undelivered event or the first change of an open
  transaction. `pipeline.rs` already has the fakes for this (`FakeLog`, `ScriptedLog`, `Collect`).
- **Crash testing of the state files.** Kill between the schema-history save and the checkpoint
  save, and between the two renames, and restart. The two files are written separately; confirm
  every ordering restarts correctly or refuses with the existing message.
- **Model check of the history.** For random sequences of DDL and rows, with the reader stopped
  and started at random points, compare the definition `History::in_force` returns against a
  model that knows the truth. It may answer `Lost`; it may never answer with the wrong table.

### 1.7 FFI checks the project rules ask for

`.claude/rules/rust.md` asks for compile-time size and offset assertions on every `#[repr(C)]`
struct, checked against the header. The bindings are generated by bindgen, which makes a mismatch
unlikely, but `API_VERSION` is a hand-picked constant (`db2Version11580`) that must match the
struct definitions. Add assertions for `db2ReadLogStruct`, `db2ReadLogInfoStruct`, `db2LRI` and
the filter prefix sizes (48 and 56 bytes, which the parser hard-codes).

**Exit of phase 1:** every item above is done or has a written decision, and TEST_PLAN has no
**Decide** rows.

## Phase 2: dev environment trial

The first contact with a real schema and a real workload. db2json only reads: the log through
`db2ReadLog`, and the catalog through queries. The only change to the database is `DATA CAPTURE
CHANGES` on the chosen tables, which makes Db2 log more for them.

### 2.1 Preparation

- Confirm D1 to D3 for the dev database. Confirm `LOGARCHMETH1` is set.
- A dedicated user with DBADM. Record who approved it.
- Pick 5 to 20 tables that between them cover the types and features production uses: wide rows,
  compression, partitioning, LOBs, identity columns, triggers, the busiest table.
- `ALTER TABLE ... DATA CAPTURE CHANGES` on each. Set `TABLES` explicitly. Without it, startup
  refuses if any table outside `SYS*` lacks capture.
- Build the image against the same client version that production will use (phase 5).

### 2.2 Offline first

1. `db2json capture --unfiltered ./captures/dev-1` during normal activity.
2. `db2json replay ./captures/dev-1` and read every warning and error.
3. Run the unfiltered file through the scanner (1.3).
4. For every unknown record, unknown row format or decode error: add the case to a workload,
   capture it from the container if it can be reproduced there, document it in
   `docs/log-format.md`, and fix or classify it.

Captures hold real row data, and an unfiltered one holds changes to every table in the database.
Keep them off shared storage, never commit them, and delete them when done. Fixtures come only
from synthetic data.

### 2.3 Live, to stdout, then to the real sink

Run with `SINK_MODE=stdout` into a file for a day, then against the real receiver.

Deliberate faults, each with the expected result written down before it is tried:

| Fault | Expected |
|---|---|
| `kill -9` during a large transaction | Restart resends the whole transaction with identical IDs; nothing lost |
| Sink down for an hour | Reader stops reading; memory flat; catches up; no gap |
| Sink answers 400 | Stops; checkpoint unchanged |
| Db2 restarted, connection dropped | Exits; restart resumes |
| Db2 deactivated and activated | Resumes from the checkpoint |
| db2json stopped across several `ARCHIVE LOG` runs | Reads from the archive |
| db2json stopped until its log file is pruned | Stops naming the position; checkpoint unchanged |
| `ALTER TABLE` add, drop, retype column while running | Rows before and after decode correctly |
| The same while stopped, once and twice | Once: decodes. Twice: stops naming the table and position |
| Drop and recreate a table | Old and new rows carry their own layouts |
| `LOAD`, `NOT LOGGED INITIALLY`, `REORG`, `RUNSTATS`, online backup | Gaps stop with exit 3; utilities that log nothing relevant change nothing |
| Transaction of 1 million rows, committed; another rolled back | Spills to disk; emitted once, or not at all |
| A session idle in a transaction for hours | Restart position held back; visible in the lag metric (phase 3) |
| State volume full | Stops with a clear error; no corrupt checkpoint |
| Clock change and DST on the Db2 host | `altered_since` still finds changes (it allows a day of slack) |

### 2.4 Reconciliation

The only proof of rule 2. Build a small tool or script, kept in `scripts/`:

1. Load a copy of each captured table into the receiver at a known log position.
2. Apply db2json's events to that copy.
3. At a quiet moment, compare the copy with the source: row counts, and a per-row hash over the
   columns db2json emits. Exclude columns listed in `unavailable_columns`.
4. Any difference is a bug with a reproducer: the row's key leads to its events and their LRIs,
   and a capture from that position replays it offline.

Run it daily during the soak.

### 2.5 Soak

Two weeks continuous on dev, without manual intervention other than the planned faults.

**Exit of phase 2:**

- Reconciliation shows zero differences for 14 consecutive days.
- Every stop in that period is explained and is either a fixed bug or a correct stop.
- Unplanned stops caused by db2json's own limits (unknown record, unknown row format, parser
  error) in the last 7 days: none.
- Memory and file-descriptor counts are flat over the period.

## Phase 3: observability and operations

Today the only signals are stderr lines and the exit status.

### 3.1 Metrics

Needs a decision on a dependency (project rule: ask first). A small HTTP listener serving
Prometheus text is enough; the runtime and `tokio` net feature are already there.

| Metric | Why |
|---|---|
| Lag in seconds: now minus `commit_ts` of the last delivered transaction | The one number to alert on |
| Lag in log bytes or LRI distance: end of log minus read position | Lag when the database is idle |
| Checkpoint `restart` and `committed` positions, and time of last save | Shows a pinned restart point |
| Age of the oldest open transaction held in the buffer | Finds the idle-in-transaction session before the archive is pruned past it |
| Events and transactions delivered, by table and operation | Throughput, and a table that went quiet |
| Sink attempts, failures by class, request latency | Receiver health |
| Bytes read, records parsed, filtered and unfiltered | Reader throughput |
| Open transactions, buffered bytes, spilled bytes, spill files | Memory and disk pressure |
| Decode errors skipped (`ON_DECODE_ERROR=skip`) and gaps ignored, by kind and table | These are data loss the operator allowed; they must be countable |
| Catalog queries, definitions loaded, unfiltered scan duration | Load on the database |
| Schema-history tables and file size | Growth on large catalogs |

### 3.2 Health and logs

- A liveness endpoint, and a readiness state that is true once the first read succeeds.
- `RUST_LOG` format option for JSON lines, so a log pipeline can parse fields.
- A periodic info line (once a minute) with position and lag, for sites without metrics.
- One log line at each stop that states the class of stop. Suggested exit statuses: keep 1 for
  general failure and 3 for a data gap; add distinct ones for configuration error, sink rejection,
  lost log file, and decode error, so a supervisor can tell "restart" from "page someone".

### 3.3 Runbook

A new `docs/RUNBOOK.md`, one section per stop, each with: what the message looks like, what it
means, what was and was not delivered, how to recover, and what to tell the receiver's owner.

- Data gap, per kind, including how to resync one table and which `IGNORE_GAPS` rule to add and
  later remove.
- Decode error on a row; lost definition after two schema changes.
- Log file gone (SQL2657N); positions reused after a restore or rollforward.
- Checkpoint and schema history out of step, or one of them lost.
- Sink rejects; sink unreachable.
- Table without `DATA CAPTURE CHANGES`.
- Unknown record or row format: how to take a capture, with synthetic data, to report it.
- Planned work: Db2 fix pack, in-place upgrade, restore, HADR takeover, moving db2json to another
  host, upgrading db2json, adding a table to `TABLES`, rolling back a db2json release.

### 3.4 State management

- Back up `checkpoint.json` and `checkpoint.schemas.json` together. Decide where the volume
  lives and what happens when the host is lost: the fallback is `START_FROM` at an LRI taken from
  the receiver's last event, with a fresh schema history, and it has the limits described under
  "Schema changes" in the README. Test that path.
- Only one db2json may use a checkpoint. Add a lock file so a second instance refuses to start.
- Document the upgrade rule for the `version` field in both files: a newer db2json reads older
  files or refuses with a migration instruction; an older one refuses newer files (it does today).

### 3.5 Supervision

- `restart: unless-stopped` restarts at once on every failure, including the permanent ones. The
  local container restarted once a minute for two days while Db2 was down. Use the exit statuses
  from 3.2 with `RestartPreventExitStatus` (systemd) or the equivalent, and a restart backoff.
- Alerts: lag above threshold, process not running, exit status 3, restart count, oldest open
  transaction age, state volume usage, `skip`/`IGNORE_GAPS` counters above zero.

**Exit of phase 3:** someone who did not write db2json recovers from each runbook scenario on dev
using only the runbook and the dashboards.

## Phase 4: performance and scale

Nothing is measured today except catalog query cost.

### 4.1 Targets

From D9: peak log rate, largest transaction, table count, archive retention. Derive:

- sustained throughput at least 3 times the peak rate of captured-table changes;
- catch-up after the longest planned outage finishes well inside the archive retention. Catch-up
  reads the log twice, once unfiltered for the schema history and once filtered, so it is bounded
  by the *whole* database's log rate, not only by the captured tables.

### 4.2 Benchmarks to add

| Benchmark | Measures |
|---|---|
| Replay of a large synthetic capture, no database | Parser and decoder events per second, per core |
| Live against the container: sustained inserts and updates at increasing rates | End-to-end throughput and lag; where it saturates |
| Same with the HTTP sink at 1, 10, 100 ms per request | Whether one sequential POST per batch is the bottleneck; whether `BATCH_SIZE` needs a byte limit |
| One transaction of 10 million rows, commit and rollback | Spill throughput, disk use, time to emit, and rollback cost |
| 1,000 concurrent small transactions | `TxBuffer` and the restart-point calculation |
| Cold catch-up over 10, 50, 100 GB of log | Unfiltered scan speed; time to first event |
| First start on 10,000 and 100,000 tables | Definition load time and memory; schema-history file size and save time |

### 4.3 Known costs to look at

- `Client::value` (`client.rs`) allocates and zeroes a 64 KiB buffer for every cell of every
  catalog row. First start on a large catalog reads every column of every table. Reuse one buffer.
- `History::save` rewrites every table's timeline and fsyncs on each change. On a catalog of tens
  of thousands of tables that is a large write per DDL statement anywhere in the database.
- The catalog is asked which tables changed after every read that brings captured changes.
  Measured at 5 ms for 10,000 tables; measure at production's table count and rate.
- Every `DATA CAPTURE CHANGES` table is buffered, and spilled, whether or not `TABLES` includes
  it. Resolve the filter before buffering once the definition is known.
- `Entry` copies each row image out of the read buffer. Fine at current rates; measure.
- Spill files go to the system temp directory by default. In a container that is the writable
  layer. Require `SPILL_DIR` on a volume with a size alert, and document the worst case: the
  largest transaction's log volume.
- The channel between reader and sink holds 16 messages of up to `BATCH_SIZE` events with no byte
  bound. With wide rows that is the memory ceiling; measure it and bound by bytes if needed.

**Exit of phase 4:** targets from 4.1 are met on hardware like production's, with the numbers
recorded in the README's "Load on the database" section.

## Phase 5: build, packaging and security

### 5.1 Reproducible build

- Pin the Db2 image by digest in `docker/Dockerfile.db2json`, `docker-compose.yml` and
  `scripts/fetch-db2-sdk.sh`. All three use `latest` today, so the headers, the client library and
  the test server change without notice.
- The Dockerfile and `db2-sys/build.rs` hard-code `/opt/ibm/db2/V12.1`. Take it from a build
  argument so an 11.5 client can be built.
- Pin the Rust toolchain (`rust-toolchain.toml`); the Dockerfile installs whatever rustup offers.
- Record in the binary which Db2 client it was built against, and log it at startup beside the
  server version, which should also be queried and logged.

### 5.2 Runtime image

- The runtime stage is the whole Db2 server image, several gigabytes, with a server's attack
  surface. Build on IBM's Data Server Runtime Client or the CLI driver instead, if `db2ReadLog`
  works from it. Test this early: the API may need more than the CLI driver ships, in which case
  the runtime client is the floor.
- **Licensing.** Community Edition is for development and has size limits. Confirm with whoever
  owns the IBM contract which client package may be redistributed in an image and run against the
  production database. This is a blocker, not a detail.
- Client and server version matrix: decide whether one 12.1 client serves 11.5 servers
  (`API_VERSION` is `db2Version11580`) and test the pairs that will exist.

### 5.3 Security

- **Authority.** DBADM or SYSADM on production is a large grant. Document for the DBAs exactly
  what db2json does with it: `db2ReadLog`, and `SELECT` on `SYSCAT.TABLES`, `SYSCAT.COLUMNS`,
  `SYSCAT.DATATYPES`, `SYSCAT.DATAPARTITIONS` and `SYSIBMADM.DB2_CF`. No DML, no DDL.
- **What the process can see.** With the filter off, the reader's memory holds changes to every
  table, including ones outside `TABLES` and ones protected by LBAC or row permissions. Nothing
  outside `TABLES` is emitted, logged or spilled in decoded form, but spill files hold raw row
  images of every captured table. Put `SPILL_DIR` on encrypted storage with tight permissions.
- **Transport.** Require TLS to Db2 (`SECURITY=SSL` in the DSN, with the server certificate) and
  refuse a plain-HTTP sink URL unless a flag allows it.
- **Secrets.** `DB2_DSN` and the authorization header come from the environment. Support reading
  each from a file, for container secret mounts. `Secret` already keeps them out of logs.
- **Supply chain.** `cargo audit` and `cargo deny` in CI; an SBOM for the image; signed images.
- **Captures.** `capture` writes table data to disk. State this in the command's help and the
  runbook, and write the files with mode 0600.

### 5.4 Release process

- Tagged releases with the changelog, the image digest and the Db2 versions tested.
- A release gate: CI green, e2e green, replay of every fixture unchanged against the previous
  release (diff the NDJSON), benchmarks within tolerance.
- A rule for contract changes: JSON fields are only added; checkpoint and history versions change
  only with a migration and a test that reads the previous version's files.

## Phase 6: platform coverage

Only what production needs (D1, D2). Each row is its own project.

| Platform | State | Needed |
|---|---|---|
| Db2 12.1.x single member | Full workload captured on 12.1.6 | Re-capture on each fix pack (TEST_PLAN 12.4) |
| Db2 11.5.8+ single member | Gaps capture on 11.5.9 only | Capture every workload on 11.5.9, replay to identical events, add to CI (12.1); live e2e against the 11.5 container |
| Version differences | None handled | Layouts chosen by version; a never-captured version is an error (12.2, 12.3); log written before an in-place upgrade (12.5) |
| HADR | Nothing | Refuse a standby at startup. Test takeover: confirm LRIs carry over to the new primary, that archived logs are reachable from it, and that the checkpoint resumes without loss or reuse. Confirm the DSN can follow the primary (ACR) |
| Restore and rollforward | Position reuse is detected from the sqlcode | A live test that restores to a point in time and confirms db2json stops |
| pureScale | Hand-built bytes; refused without `ALLOW_PURESCALE` | A real cluster capture; confirm the three open assumptions in `log-format.md` (TID reuse across members, increasing type 1 LRIs, member crash recovery records); member add and stop |
| DPF | Not implemented | One reader per partition, a merge stage, a per-partition checkpoint (TEST_PLAN 11.1, 11.4, 11.5). The largest single piece of new design in this document |
| Column-organized tables | Untested | Capture or refuse at startup |
| Other code pages | Refused | Add per need, each with a capture |

## Phase 7: features, by need

Build only what D4 to D7 require.

- **Initial snapshot (D5).** The usual shape: record the current LRI, export each table under a
  consistent read, emit the rows as `INSERT`-like events marked as snapshot, then stream from the
  recorded LRI with the receiver applying changes idempotently. An alternative that needs no code
  here: the receiver is loaded by `EXPORT` and db2json starts from an LRI taken before it. Either
  way the procedure needs writing down and testing with the reconciliation tool.
- **Resync of one table.** The recovery for every data gap. Without it, each `LOAD` on a captured
  table is a manual incident. It is the snapshot applied to one table while the stream runs.
- **Out-of-row LOB and XML values (D4).** Follow the LOB manager records (TEST_PLAN 8.22), or
  fetch by key after the fact and say so in the event. `NOT LOGGED` LOBs can never come from the
  log.
- **Sinks (D6).** If the target is Kafka or a queue, a native sink with its own acknowledgement
  semantics is safer than an HTTP bridge. The `EventSink` trait is the right seam. Kafka is
  done, in Debezium's format (`SINK_MODE=kafka`); TLS and SASL have not been tried against a broker.
- **Heartbeat events.** So a receiver can tell an idle database from a dead reader.
- **Schema change events.** The history knows when a definition changed; receivers that keep
  typed tables need to be told.
- **Transaction boundary markers**, if a receiver applies transactions atomically.

## Phase 8: rollout

1. **Staging, shadow mode.** A copy or a restore of production, or production's HADR-independent
   QA system, with the production schema and a replayed or representative workload. Run with the
   real sink pointed at a test receiver. Two weeks, with reconciliation.
2. **Production, read-only pilot.** A small set of low-risk tables. Enabling `DATA CAPTURE
   CHANGES` is a change-controlled step: measure the log volume increase on staging first. Sink
   output goes to a receiver nothing depends on. Reconcile daily. Two weeks.
3. **Production, widened.** Add tables in groups. Each addition is a restart with a new `TABLES`
   value; the schema history already holds every table, so no position change is needed.
4. **A consumer depends on it.** Only after the pilot's exit criteria, and with the resync
   procedure rehearsed.

**Rollback at any step:** stop db2json. It holds nothing in the database. Revert `DATA CAPTURE
CHANGES` only if the log volume matters.

**Go-live checklist:**

- [ ] Phases 0 to 5 complete; phase 6 rows for the production platform complete.
- [ ] D1 to D10 answered and recorded here.
- [ ] 14 days on staging and 14 days of pilot with zero reconciliation differences.
- [ ] No unexplained stop in the last 14 days.
- [ ] Throughput and catch-up targets met with measured headroom.
- [ ] Alerts firing to a person, tested by causing each one.
- [ ] Runbook rehearsed by someone other than the author.
- [ ] State backup and host-loss recovery rehearsed.
- [ ] Archive log retention longer than the longest tolerated db2json outage plus catch-up time.
- [ ] Client licensing confirmed in writing.
- [ ] DBADM grant approved, with the access description from 5.3.
- [ ] Image pinned by digest, built by CI, scanned.
- [ ] The receiver deduplicates on `lri` + `tx_seq`, tested by replaying a batch.

## Risks

| Risk | Likelihood | Effect | Handling |
|---|---|---|---|
| A real workload writes records no capture has | High | Stops, possibly often | Phase 2 offline captures before going live; 1.3, 1.4 |
| The schema history picks a wrong definition in a case no test covers | Low to medium | Wrong values, the worst outcome | 0.2 review, 1.6 model check, reconciliation |
| A Db2 fix pack changes a layout | Medium, over years | Stops, or wrong values if the change is subtle | Pinned versions, re-capture per fix pack, 12.3 |
| IBM's documentation is wrong somewhere not yet checked | Known to happen | Either | Hand-built cases replaced by captures (1.4) |
| Operators add broad `IGNORE_GAPS` or `ON_DECODE_ERROR=skip` to stop the paging | Medium | Loss that was chosen but then forgotten | Counters and alerts on both (3.1); narrow rules in the runbook |
| An idle transaction pins the restart point past archive retention | Medium | Stop at next restart, with lost changes | Oldest-open-transaction metric and alert |
| Catch-up cannot outrun the log after a long outage | Unknown until measured | Permanent lag, then lost log files | Phase 4 |
| Single maintainer | Certain today | Everything waits on one person | A second reviewer on `history.rs`, parser and pipeline; the runbook |
| Client licensing does not allow the planned image | Unknown | Blocks deployment | 5.2, ask early |

## Order and rough size

Sizes are for one person who knows the code, and exclude waiting on other people.

| Phase | Size | Depends on |
|---|---|---|
| 0 Land what exists | Days | Nothing |
| 1 Close the holes | 2 to 3 weeks; XA and heuristic captures may take longer to produce | 0 |
| 2 Dev trial | 1 week of setup and fixes, then a 2-week soak | 0, 1.1 to 1.3, D1 to D3 |
| 3 Observability and operations | 2 weeks | 0; can run beside 1 and 2 |
| 4 Performance | 1 to 2 weeks, more if a bottleneck needs redesign | 0, D9 |
| 5 Build and security | 1 week, plus the licensing answer | 0 |
| 6 Platform | 11.5: 1 week. HADR: 1 to 2 weeks. pureScale: needs a cluster. DPF: a month or more | D1, D2 |
| 7 Features | Snapshot and resync: 2 to 3 weeks. LOB values: 2 weeks or more | D4 to D7 |
| 8 Rollout | 6 weeks of calendar time at minimum | Everything it needs |

For a single-member 12.1 database with no LOB requirement and an HTTP receiver, the shortest
honest path is phases 0 to 5 and 8: about two months of work and soak before a pilot, and about
three before anything depends on it.
