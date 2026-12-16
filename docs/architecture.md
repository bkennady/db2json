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

**Large transactions go to disk whole.** Once a transaction passes the threshold, everything
it holds is written out as a segment, so memory does not grow with its row count. Undo works
newest first, so it reads back the last segment, then the one before.

**Shutdown abandons the current transaction.** The checkpoint moves only after a whole
transaction is delivered, so stopping part-way through repeats events and loses none. A
request in flight gets 5 seconds to finish.

**Errors end the process.** There is no reconnect loop. Starting from the checkpoint is the
one recovery path, so it is the one that gets tested.
