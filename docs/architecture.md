# Architecture

```text
 calling thread                                          async task
┌────────────────────────────────────────────────┐     ┌──────────────────────┐
│ client ──► parser ──► tx_buffer ──► decode     │ ──► │ sink ──► checkpoint  │
│ db2ReadLog  records   until commit   events    │     │                      │
└────────────────────────────────────────────────┘     └──────────────────────┘
                                            bounded channel
```

| Module | Job |
|---|---|
| `client` | The only `unsafe` code. Connects, queries the catalog, calls `db2ReadLog`. |
| `parser` | Splits a buffer into records and classifies them. Knows nothing about columns. |
| `tx_buffer` | Holds raw row images per transaction until commit. |
| `spill` | Puts the changes of large transactions on disk. |
| `schema` | What a table definition is, and the catalog it comes from. |
| `history` | Which definition each table had at each point in the log. |
| `parser::dms_row` | Decodes one row image using a table definition. |
| `decode` | Turns a committed transaction into events. |
| `debezium` | Turns events into Kafka messages in Debezium's format. |
| `pipeline` | Runs the above and connects it to the sink. |
| `checkpoint` | Saves how far delivery has got. |
| `replay` | Decodes a saved capture offline. |
| `topology` | Single member or pureScale; checks that log positions increase. |

## Decisions

**Reading stays on the thread that connected.** `db2ReadLog` has no connection parameter.
It uses the connection opened by the calling thread and fails with SQL1024N on any other.
`Client` is therefore not `Send`, and `pipeline::run` blocks its caller while delivery runs
on the async runtime.

**The checkpoint has two positions.** Transactions overlap in the log. Suppose A starts, B
starts and commits, and db2json restarts before A commits. Resuming after B would lose A's
early changes. So the checkpoint stores `restart_lri`, the first change of the oldest open
transaction, and `committed_lri`, the last commit delivered. After a restart, reading
resumes at the first, and commits up to the second are ignored.

**Rows are decoded at commit.** The definition a row needs may come from DDL earlier in its
own transaction, which the catalog shows only after commit. Db2 locks a table during DDL,
so decoding in commit order still applies definitions in the right order per table. The schema history
relies on the same lock: nobody else's rows lie between a DDL record and its commit.
Loading a definition must not wait for that lock on *another* table, or one transaction left open would hold up
everything. Db2 locks catalog rows, and a query waits for those it passes over as well as those it wants. So
`Client` runs it at optimization level 0, because the default level scanned once the catalog had statistics.
For one table Db2 then uses the indexes. For several at once, 12.1.0 and 12.1.1 still scan. So a query for
several tables gives up after a second behind a lock, and `load_all` asks again for one table at a time.
`e2e_cdc` checks this with an open rename.

**Compensation records cancel changes one at a time.** `ROLLBACK TO SAVEPOINT` does not
abort the transaction. It logs a compensation record for each change undone. Dropping
transactions only on abort would emit changes that were rolled back. Each compensation record
names the record it undoes (see `log-format.md`), and `TxBuffer` cancels that one and no other.
If it is not there, one of two things is true. It lies before the first record read, which
happens only to a transaction already open when db2json first started, and there is nothing to
cancel. Or db2json missed it, and the transaction may hold a row that is gone: that is an
`unmatched_undo` gap. A change Db2 could not expand already is a gap, which stays.

**A `TRUNCATE` outlives its transaction.** Db2 does not undo one, so a transaction that truncated a
table and rolled back still delivers the truncate, and nothing else, at its abort record.

**Unknown means stop.** A row that does not match its table's definition is never decoded
on a best guess. The process exits with the checkpoint still before that transaction,
unless `ON_DECODE_ERROR=skip`.

**A gap means stop.** `LOAD`, `NOT LOGGED INITIALLY` and `DATA CAPTURE NONE` change rows without
logging them. The parser turns each into a gap entry in its transaction, so a rollback cancels
it. At commit the decoder checks it like a row: a table we do not emit is skipped, and one we do
emit stops the process with `gaps::DataGap` (exit status 3) unless a rule in `IGNORE_GAPS`
allows it. `ON_DECODE_ERROR=skip` does not cover gaps. The rules are a list the user writes, so
continuing past missing data is always a recorded decision.

**Each Db2 version's layout is chosen, not assumed** (planned). Where record layouts differ
between versions, `parser/` picks one from the log's version or record flags, and a version
never captured is an error. See TEST_PLAN section 12.

**pureScale is merged by Db2** (experimental). `db2ReadLog` returns every member's records as
one stream, so one `Client` reads them all. Transactions are keyed by log stream and TID,
because a TID may repeat on another member. The checkpoint keeps one `restart`/`committed`
pair. That is correct only if type 1 LRIs strictly increase through the merge, which IBM
does not promise, so `topology::LogOrder` checks every record and stops otherwise. pureScale
is refused without `ALLOW_PURESCALE`, because it has never been captured. See TEST_PLAN 11.2.

**Several partitions feed one merge** (planned). `db2ReadLog` returns only the connected
partition's log on DPF. So one reader per partition (`client.rs`, each on its own thread,
since `Client` is `!Send`) will feed a merge stage in `pipeline.rs` ahead of `TxBuffer`. The
merge waits for the slowest partition, and the checkpoint (`checkpoint.rs`) holds a position
per partition. See TEST_PLAN section 11.

**Definitions come from a schema history.** The catalog shows tables as they are now, and the
log may be older. `history` keeps, for every table (also those the filter leaves out), the LRIs
at which its definition changed and the definition in between. A row is decoded with the one in
force at its own LRI.

- *When* a definition changed comes from the log, read ahead to its end **without the filter**,
  because the filtered log says nothing of `RENAME COLUMN`. *What* it changed to comes from the
  catalog, read between two such scans. If the second scan shows no change to the table, the
  loaded definition is the one in force since the last change; otherwise it is loaded again.
- Reading ahead happens only when there is a reason to. After each read of the log, one query
  asks which tables have a new `ALTER_TIME`. It comes after the read, so any change that a row
  in the buffer follows has been committed and shows.
- That query costs more the more tables there are, so it is left out when the buffer has nothing
  to decode, for up to 5 seconds. Until it is made, the restart position stays where the last one
  was: from any later, a restart would not find the record of a change in between.
- A table in an open DDL transaction is left alone until that ends, since the catalog would
  make us wait for it. Its first record holds the restart position back.
- A definition replaced before db2json saw it is **lost**. `ADD COLUMN`, a changed default,
  `SET`/`DROP NOT NULL` and a longer `VARCHAR` are worked out from the next definition. After
  anything else the rows stop the process; they are never decoded with a later definition.
  Dropped tables keep the definition they had.
- Definitions are loaded many to a query, because Db2 spends far longer preparing a query than
  finding a table. The query reaches each table through an index, so it does not wait for an open
  change to a table outside the batch.
- The primary key is kept beside the definition, not in it: rows decode the same with any key, and a
  key that changes alone must not look like a definition changed without a log record. Dropping a key
  does not move `ALTER_TIME`, so the same query also returns the number of key columns. If that
  differs, the table is loaded when a row of it arrives and not before, because the change may be
  uncommitted and loading would wait for it. `INVALIDATE_TIME` alone is no reason to load a table:
  `CREATE INDEX` moves it too, and a long one would hold up every table.
- It is saved beside the checkpoint (`checkpoint.schemas.json`) before any event that depends
  on it is sent, so it is never behind the checkpoint. On restart, what lies before the restart
  position is forgotten. A checkpoint older than the history is refused. Without a file it
  begins at the checkpoint, and is checked against the log like any other.
- `replay` builds its history from the capture alone, which is filtered and has one catalog. So
  it cannot show a column rename, and stops where the live reader may have known more.

**Large transactions go to disk whole.** Once a transaction passes the threshold, everything
it holds is written out as a segment, so memory does not grow with its row count. Undo works
newest first, so it reads back the last segment, then the one before.

**Kafka gets one partition per table.** A `TRUNCATE` and a table without a primary key have no
message key to order them by, so anything but a single partition could apply them out of order. A
value the log does not carry is left out of the message: a receiver would store a null.

**Shutdown abandons the current transaction.** The checkpoint moves only after a whole
transaction is delivered, so stopping part-way through repeats events and loses none. A
request in flight gets 5 seconds to finish.

**Errors end the process.** There is no reconnect loop. Starting from the checkpoint is the
one recovery path, so it is the one that gets tested.
