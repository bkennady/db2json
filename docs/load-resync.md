# Reading rows written by LOAD back with SELECT

Status: exploration, 2026-12-16. Nothing here is built. db2json still stops at a `LOAD` on a
table it emits (`GapKind::Load`, exit status 3) until the user resyncs the receiver and adds
an `IGNORE_GAPS` rule.

The question: when `LOAD` puts rows in a captured table without logging them, can db2json
notice, read those rows with an ordinary `SELECT`, and send them, so that nobody has to step
in?

**Short answer.** Yes, for most loads, but only if a few things hold. The log shows exactly
when the loaded rows become visible, whether the load replaced the table, and whether it
failed. What the log does not show is *which* rows the load wrote, so db2json would have to
re-read more than the load wrote: the whole table, or a range narrowed by a column the user
names. And a `SELECT` reads the table as it is now, not as it was at the load, so the
receiver must upsert. The cheapest fix is still to not use `LOAD` on captured tables:
`INGEST` and `IMPORT` are logged row by row, and db2json already captures them.

Markers: **Observed** means seen on Db2 12.1.6 in the captures listed under
[Experiments](#experiments). **Documented** means IBM says so and we have not checked.
**Unconfirmed** is our inference.

## Findings

### What the log shows about a load

**Observed** (captures `e1`–`e4`):

1. `LOAD` writes `0x004A` `LD01` in its own transaction, which commits at once. That is
   where db2json reports the gap today.
2. Right after, it opens a second transaction holding `0x004A` `LD02` and a DOM 12
   (`040c`, in a `0x0052` record) for the table. **That transaction stays open for the whole
   load** (5 s for 3 million rows, 45 s for 30 million) and commits (`0x008A`) when the
   loaded rows become visible. Its commit is the right place to resync, not `LD01`.
3. `LOAD REPLACE` puts a DOM 11 (truncate) in that same `LD02` transaction, before the
   DOM 12. db2json already turns DOM 11 into a `TRUNCATE` event. `LOAD INSERT` has no DOM 11.
4. Nothing in `LD01` or `LD02` says INSERT or REPLACE, or gives a row count, a timestamp
   or a page range. The `u32` at body offset 8 is the number of objects that follow: 1 for a
   table, 2 with an index. It is not the mode, although one sample of each first suggested so.
5. A load that fails at once (here, a division by zero in its cursor) still writes `LD01`,
   then an `LD02` transaction **without** DOM 12, which commits. The table keeps its old
   rows. Today db2json stops for this load, though it changed nothing.
6. A load forced off with `FORCE APPLICATION` aborts its `LD02` transaction (`0x0041`) and
   leaves the table in Load Pending, unreadable (SQL0668N reason 3). `LOAD ... TERMINATE`
   then writes a lone `LD02` in a new transaction, with no `LD01` and no DOM 12, which
   commits. After the TERMINATE of a `LOAD INSERT`, the table holds only its rows from before.
7. `LOAD ... RESTART` is refused on 12.1.6 with SQL3033N (through the CLP and `ADMIN_CMD`,
   with or without `SAVECOUNT`), so what it writes is unknown. `SAVECOUNT` is refused for a
   cursor source (SQL3525N).
8. A load into a table with a foreign key or check constraint leaves it set integrity
   pending, unreadable (SQL0668N reason 1), until `SET INTEGRITY` runs. `SET INTEGRITY ...
   FOR EXCEPTION` moves the violating rows out as **logged** DMS 161 deletes with flag `0x40`:
   deletes of rows that db2json never emitted.
9. The delete phase that removes loaded rows that break a unique index logs no row records.

So the rule is: **the commit of an `LD02` transaction that has a DOM 12 for the table means
loaded rows became visible there.** It also has a DOM 11 if the table was emptied first.
Without the DOM 12 (a failed load, a TERMINATE), the table did not gain rows.

### Which rows did the load write?

The log does not say. The options, from most to least general:

| Option | Works for | Cost | Verdict |
|---|---|---|---|
| Re-read the whole table | Any table | Reads every row, not only the new ones | **Default.** Always correct with an upserting receiver |
| `LOAD REPLACE`: the whole table | REPLACE only (DOM 11 in the `LD02` transaction) | Same as the load | Exact: `TRUNCATE`, then every row |
| A `ROW CHANGE TIMESTAMP` column between the `LD01` commit and the `LD02` commit | Tables that have one | An index on it, or a scan | Good narrowing, opt-in per table |
| An identity column above its pre-load maximum | Tables with `GENERATED ALWAYS AS IDENTITY` | Pre-load maximum must be recorded at `LD01`, which db2json cannot do when it is behind | Rejected |
| `RID_BIT()` on pages past the table's pre-load end | — | Pre-load end is not in the log, and later inserts reuse those pages | Rejected |
| A predicate the user writes per table | Tables with a batch column | User effort, and a wrong predicate loses rows silently | Possible later; not first |
| `SYSIBMADM.DB_HISTORY` | Telling INSERT from REPLACE, timing | The log already gives both | Not needed |

**Observed** for the `ROW CHANGE TIMESTAMP` option (table `D_RCT`, 300,000 rows from a DEL
file): every loaded row got its own timestamp (300,000 distinct values), all within
`19:48:41.377`–`.707`. The `LD01` commit record says `19:48:41` and the `LD02` commit
`19:48:42` (commit records carry whole seconds). `DB_HISTORY` gives
`LOADID ... 19.48.41.375705` and `END_TIME 20261216194842`. The rows inserted before the
load had earlier timestamps. The identity column got 4…300,003, contiguous above the
two rows from before. With a cursor source (table `L_INS`, before the captures), timestamps
fell *before* the time `LOAD` printed for its load phase, but after the `LOADID` time.

Selecting too many rows is safe, because the receiver upserts; selecting too few loses data.
So a window on `ROW CHANGE TIMESTAMP` must start at the `LD01` commit's second and end one
second after the `LD02` commit's, and the table must not be written to in between by anything
else. **Documented:** `LOAD` holds the table exclusively (`ALLOW NO ACCESS`) or allows only
readers (`ALLOW READ ACCESS`) until it ends. A row updated after the load gets a new
timestamp and falls out of the window, but its update event carries the whole row, so the
receiver still gets it. Clock changes on the Db2 host would break the window. That is one
reason this should be opt-in.

### When is the SELECT true?

The `SELECT` sees the table now. The gap is at an older position, and db2json may be far
behind. Two ways to give the snapshot an exact place in the stream:

**Lock and read (recommended).** In one transaction: `LOCK TABLE t IN SHARE MODE`, take the
end of the log with `DB2READLOG_QUERY` (`Client::log_range`), `SELECT`, commit. The share lock
waits for every open writer to finish and keeps new ones out, so the rows are exactly the
table at that log position. **Observed:** `LOCK TABLE F_LOCK IN SHARE MODE` waited 6 s for
an uncommitted insert in another session, and then saw its row. **Unconfirmed:** that the
current LRI from `DB2READLOG_QUERY`, taken under the lock, is past the commit record of every
transaction the lock waited for. This must be tested before building on it. Cost: writers to
that table wait for the length of the read.

**Watermarks** (the DBLog algorithm, Debezium's incremental snapshot). Take the log end
before and after each chunk of a keyed `SELECT`, no lock held. When the reader passes the
second position, drop snapshot rows whose key changed between the two, and send the rest
there. No writer waits, and the table is read in pieces. It needs a primary key, and is
much more code. Keep it for when locking is not acceptable.

In both cases the snapshot lands *after* the `LD02` commit, and events in between may touch
loaded rows that the receiver does not have yet: an update of a row it never received, or a
delete of one. **The receiver has to upsert, and ignore deletes of unknown rows.** That is a
new requirement on receivers, so it must be opt-in and in the README.

The snapshot can wait for its turn. If db2json is behind, it takes the snapshot when it reaches
the `LD02` commit. The rows then describe the table at some later position *L*. They are held,
spilled to disk like a large transaction if need be, and sent when the reader reaches *L*. In
between, events for that table go out as usual. A table still in Load Pending or set integrity
pending cannot be read. db2json retries, while watching for shutdown, until it can.

## Future work

In order of value for effort. Nothing here is built.

### Next steps

1. **Now, without code (done in this branch):** the README tells users to load captured
   tables with `INGEST` or `IMPORT` rather than `LOAD`. **Observed:** both wrote one DMS 162
   per row into a `DATA CAPTURE CHANGES` table (50 of 50 for each) and no `0x004A` record, so db2json
   captures them as normal inserts.
2. **Small fix worth doing on its own:** move the gap from `LD01` to the `LD02` transaction's
   DOM 12. A failed or terminated load then no longer stops db2json, and the gap carries the
   position where rows actually appeared. It needs a capture fixture
   (`tests/fixtures/db2-12.1-load`) of a successful INSERT, a REPLACE, a failing load and a
   forced load with TERMINATE, plus `tests/replay.rs` assertions.
3. **If resync is wanted:** opt-in `LOAD_RESYNC`, using lock-and-read of the whole table,
   narrowed by `ROW CHANGE TIMESTAMP` where the user names one. It requires the receiver to
   upsert. Build watermarks only if someone cannot accept writers waiting on the lock.

### What resync (step 3) would change

- **Parser:** report a load at the `LD02` transaction's DOM 12, not at `LD01`. A new
  `Op::Loaded` in the `LD02` transaction, so a rolled-back load (case 6) cancels it like
  any other change. `LD01` alone, a failed load (5) and a TERMINATE (6) then stop being gaps,
  which fixes today's false stop for loads that changed nothing.
- **Settings:** `LOAD_RESYNC` with the tables it applies to, and optionally the
  `ROW CHANGE TIMESTAMP` column to narrow by. Without it, a load stays a gap and stops as
  today, so nothing changes for anyone who has not asked for it.
- **Client:** `LOCK TABLE`, `log_range`, a `SELECT` that streams rows, on the connection that
  reads the log, off the runtime workers, since Db2 calls block. Rows come back as SQL values,
  not log images, so they need a second decoder from CLI types to the same JSON as
  `decode.rs` produces. That is the largest piece of work.
- **Events:** snapshot rows are `INSERT` events with a new metadata field (for example
  `"snapshot": true`), and no `before`. Adding a field is allowed. A new `Operation` variant
  could break consumers that match on it, so we do not add one. `tx_id`, `lri` and
  `commit_lri` must still identify each event uniquely and stay the same on redelivery: use
  the `LD02` commit's position and a sequence number by key order.
- **Checkpoint:** do not move past the `LD02` commit until every snapshot row has been
  accepted by the sink. On restart the snapshot is taken again, so a crash midway resends
  rows, which an upserting receiver absorbs.

### Open questions

- Whether `DB2READLOG_QUERY`'s current LRI, taken under the share lock, is past the commits
  that the lock waited for (see above).
- What `LOAD RESTART` writes, on a Db2 that accepts it (11.5?).
- `LOAD ... COPY YES` and recoverable loads: same records? Not tried; every load here was
  `NONRECOVERABLE`.
- `LOAD` into a partitioned table, an MDC table, and a table with `COMPRESS YES`.
- Whether Db2 11.5.9 writes the same records (the `db2-11.5-gaps` fixture has `LD01`).
- pureScale: which member's stream the `LD02` transaction lands in.

## Experiments

Run on 2026-12-16 against Db2 12.1.6 in `docker/docker-compose.yml`, in a separate database
(`LOADX`, created with `LOGARCHMETH1 DISK:`) so the running db2json on `TESTDB` was not
stopped. Each capture was taken with `db2json capture` from the log end noted before the
workload. Captures are not committed, since nothing tests them yet:

| Capture | Workload |
|---|---|
| `e1` | `LOAD INSERT` from a cursor into a table with a primary key and `ROW CHANGE TIMESTAMP`; `LOAD REPLACE` into a table without an index |
| `e2` | The same two the other way round (INSERT without index, REPLACE with one); a load whose cursor divides by zero; `LOAD RESTART` (refused) |
| `e3` | `LOAD INSERT` of 3 and 30 million rows from a DEL file with `SAVECOUNT`; a third forced off with `FORCE APPLICATION`, then `TERMINATE` |
| `e4` | `LOAD INSERT ... ALLOW READ ACCESS` of 300,000 rows into a table with identity and `ROW CHANGE TIMESTAMP` (and again, all rows duplicates); a load into a table with a foreign key and check, then `SET INTEGRITY ... FOR EXCEPTION` |
| `e5` | `INGEST` and `IMPORT` of 50 rows each |
