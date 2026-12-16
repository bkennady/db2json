---
paths:
  - "**/*.rs"
  - ".db2sdk/**"
  - "docker/**"
---

# Reading the Db2 log

Sources: `.db2sdk/include/db2ApiDf.h` (search for `db2ReadLog API`) and IBM's [db2ReadLog page](https://www.ibm.com/docs/en/db2/11.5?topic=apis-db2readlog-read-log-records). The header comments are the quickest reference.

**Never write a log record layout from memory.** Take it from IBM's log record documentation or from captured bytes, and cite which. The headers describe the API structs, not the contents of each log record.

## Requirements

- The user has SYSADM or DBADM.
- A database connection is open.
- The database is recoverable: `logarchmeth1` or `logarchmeth2` is not `OFF`.
- Each captured table has `DATA CAPTURE CHANGES`. Changes to a table without it are not captured.

## Read loop

1. Call with `DB2READLOG_QUERY` to get `initialLRI`, unless resuming from a saved position.
2. Call with `DB2READLOG_READ` and `DB2READLOG_FILTER_ON`.
3. Process `logRecsWritten` records from the buffer.
4. Continue from `nextStartLRI`. Never compute the next start from the last record, because filtered records may follow it.

- `SQLU_RLOG_READ_TO_CURRENT` (2654) in the sqlca means the reader has caught up. It is not a failure: wait, then read again.
- The end position must be greater than the start. To read to the end of the log, use LRI type 1 with both parts all `FF`.
- The buffer must hold at least one whole record.

## Positions and record prefixes

- A position is a `db2LRI`: `lriType`, `part1`, `part2`, each 64 bits, 24 bytes in total. Store all three fields.
- A record does not contain its own position. The position is in the prefix before it.
- With the filter on, the prefix is `db2ReadLogFilterData`: two LRIs, `realLogRecLen` and `sqlcode`.
- With the filter off, the prefix is `db2ReadLogFilterDataOff`: two LRIs only.
- A non-zero `sqlcode` in the prefix means Db2 could not decompress that record. Handle it as an error.
- `firstReusedLRI` and `timeOfLRIReuse` show that positions were reused after a restore or rollforward. A saved position may then point at different history, so stop and report it.

## Versions

- Pass a `versionNumber` that matches the struct definitions in use.
- `finalLRI` and `piStartTime` work only with `db2Version11580` or later and a server at 11.5.8 or later. Otherwise `finalLRI` is zeros and `piStartTime` must be NULL.

## Disconnecting

Commit or roll back after the last `db2ReadLog` call and before disconnecting. Otherwise the disconnect can fail with CLI0116E (CLI) or SQL0428N (embedded SQL).

## Security

Label-based access control is not applied to log reads, so the output can contain data the source tables would hide. Treat captured bytes as sensitive, and make fixtures only from synthetic data.

## Local server

- Database `TESTDB`, user `db2inst1`, bound to `127.0.0.1` only.
- `docker/db2-init/01_enable_cdc.sh` creates `ORDERS` with capture on, then marks the container ready through `/tmp/cdc_ready`. It must stay safe to run more than once.
- Seen on 2026-12-15: Db2 12.1.6, matching the newest version constant in the headers (`db2Version12160`). The compose file uses the `latest` tag, so check with `db2level` if behavior changes.
- `LOG_DDL_STMTS` is `NO`, so don't expect DDL statement text in the log.
- IBM's C samples are in the container under `~db2inst1/sqllib/samples/c/`. `dblogconn.sqc` reads the log over a connection.

## Don't edit `.db2sdk/`

These are IBM's files. Replace them as a set when moving to a new Db2 version, then recheck the struct assertions.
