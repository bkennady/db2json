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
| `schema` | Table definitions from the catalog, cached by physical table ID. |
| `parser::dms_row` | Decodes one row image using a table definition. |
| `decode` | Turns a committed transaction into events. |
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
so decoding in commit order still applies definitions in the right order per table.

**Compensation records cancel changes one at a time.** `ROLLBACK TO SAVEPOINT` does not
abort the transaction. It logs a compensation record for each change undone. Dropping
transactions only on abort would emit changes that were rolled back.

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

**Definitions come from a schema history** (planned). Today `SchemaCache` asks the live
catalog, so rows logged before an `ALTER TABLE` can meet the wrong definition. A history of
layouts keyed by table and LRI (`schema.rs`, used by `decode.rs`, saved with `checkpoint.rs`)
will replace it. See TEST_PLAN 7.10–7.13.

**Large transactions go to disk whole.** Once a transaction passes the threshold, everything
it holds is written out as a segment, so memory does not grow with its row count. Undo works
newest first, so it reads back the last segment, then the one before.

**Shutdown abandons the current transaction.** The checkpoint moves only after a whole
transaction is delivered, so stopping part-way through repeats events and loses none. A
request in flight gets 5 seconds to finish.

**Errors end the process.** There is no reconnect loop. Starting from the checkpoint is the
one recovery path, so it is the one that gets tested.
