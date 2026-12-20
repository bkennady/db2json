# Db2 log format

What `parser` relies on. Sources are IBM's [Db2 log records][ibm] documentation (11.5) and
bytes captured from Db2 12.1.6. Where they disagree, the capture wins; those places are
marked **observed**. Integers are little-endian.

[ibm]: https://www.ibm.com/docs/en/db2/11.5.x?topic=apis-db2-log-records

## Buffer framing

With the filter on, each record follows a 56-byte `db2ReadLogFilterData`:

| Offset | Size | |
|---|---|---|
| 0 | 24 | Type 1 LRI: type, part1 (LFS), part2 (LSN) |
| 24 | 24 | Type 2 LRI: type, log stream, LSO |
| 48 | 4 | Record length in the log (see below) |
| 52 | 4 | sqlcode; anything but zero means Db2 could not prepare the record |

**Observed** on Db2 12.1.6 and 11.5.9 (every fixture, checked by
`replay::captures_have_one_log_stream_and_increasing_positions`): the type 2 LRI has type 2
and log stream 0 on every record, and type 1 LRIs strictly increase. The log stream field
of the log manager header (offset 38) holds unrelated values on non-compensation records
(256, 8224, 52428 …), as IBM says it is "not set" there. db2json takes a record's log
stream from the type 2 LRI, never from the header.

**Observed** on Db2 12.1.6 and 11.5.9 (`replay::the_prefix_length_is_the_logged_size_and_the_header_length_the_expanded_one`):
the length at offset 48 is the record's size in the log, so for a compressed row change it is
smaller than the length in the log manager header, which covers the expanded record that
follows. Three records in `db2-12.1` differ (89 vs 155, 138 vs 270, 107 vs 126 bytes), all
DMS row changes. The header length is the one to step by.

**pureScale (documentation only, never captured).** IBM says `db2ReadLog` merges every
member's log stream and returns records "in the order in which they took effect", and that
LSNs repeat across streams. It does not say whether TIDs are unique across members, or
whether type 1 LRIs keep increasing through the merge. db2json assumes neither: it keys
transactions by (log stream, TID), and `topology::LogOrder` stops if a type 1 LRI fails to
increase. It also assumes that all of a transaction's records, compensations included,
are in its member's stream, including those written while another member runs crash
recovery for it: if recovery wrote them to the recovering member's stream, they would land
under a different (log stream, TID) key. A capture from a cluster is needed to confirm any
of this.

pureScale is detected with `SELECT COUNT(*) FROM SYSIBMADM.DB2_CF`, which counts cluster
caching facilities. **Observed** to return 0, not an error, on Db2 12.1.6 and 11.5.9
single-member instances.

**Observed** on Db2 12.1.6 (`tests/fixtures/db2-12.1-dropped`): when a `COMPRESS YES` table is
dropped before its changes are read, its compressed row changes come back with sqlcode -204
(SQL0204N, object not found), because the dictionary went with the table. The records' log
manager header has flag `0x0400`, and the DMS header (function, table) is intact. Changes to a
table without row compression come back normally, with sqlcode 0, even after it is dropped.
If db2json has the table's definition from before the drop, it emits the readable changes, and
the compressed ones are `dictionary` gaps. If it never saw the definition, it skips both with a
warning.

**Observed** on Db2 12.1.6 (`tests/fixtures/db2-12.1-dictionary`): run `REORG ...
RESETDICTIONARY` twice on a `COMPRESS YES` table. A DMS insert compressed with the first
dictionary then comes back with sqlcode -204, and `db2ReadLog` itself succeeds. Changes
compressed with the second dictionary (the historical one) and the current one expand
normally, and so do changes made after the first REORG to rows that existed before it,
because REORG recompressed those rows. In the failing record the 56-byte prefix, the log
manager header and the DMS header (function, table, RID) are intact. The row image is still
compressed: its first byte is `0x81`, and the length at its offset 2 (`0x32`) is longer than
the 34 bytes that follow. Nothing after the DMS header can be read, so db2json reports a
`dictionary` gap for the table and moves on by the record length in the header.

## `db2ReadLog` errors

**Observed** on Db2 12.1.6 (`e2e_cdc::a_start_position_db2_cannot_read_stops_and_is_not_saved`,
`e2e_cdc::a_saved_position_whose_log_is_gone_stops_and_keeps_the_checkpoint`,
`e2e_cdc::a_database_with_circular_logging_is_refused_at_startup`):

| Start | Result |
|---|---|
| `1:1`, whose file `S0000000.LOG` is in neither the log path nor the archive | SQL2657N, tokens `S0000000.LOG 0`. Once, while another session ran `ARCHIVE LOG`, the token was `65535` instead, so the file name cannot be relied on. Db2 does not move forward to the oldest file it has |
| `0:0` or `1:0` | SQL2650N, tokens `piStartLRI db2ReadLog 4` |
| Any, on a database with `LOGARCHMETH1` and `LOGARCHMETH2` `OFF` | SQL2651N, no tokens. `DB2READLOG_QUERY` fails the same way |

The read fails before any record is returned, and the next connection reads normally. With
the CLI's default autocommit, `SQLDisconnect` after `db2ReadLog` succeeded on 12.1.6 without
a commit or rollback first. db2json rolls back anyway, as IBM asks, and warns if either call
fails (`e2e_cdc::reading_the_log_ends_with_a_clean_disconnect`).

**Observed** on Db2 12.1.6 (`e2e_cdc::records_whose_log_file_is_only_in_the_archive_are_read`):
`db2ReadLog` reads a record whose log file has left the active log path and is only in the
`LOGARCHMETH1` disk archive. Nothing else has to restore it first. A file stays in the log
path while the buffer pool holds pages changed in it, even with no transaction open, and an
inactive file is removed only at a later log switch. The test runs `FLUSH BUFFERPOOLS ALL`
and `ARCHIVE LOG` until the file is gone.

**Observed** on Db2 12.1.6: a 400,000-character `CLOB ... LOGGED NOT COMPACT` insert was
logged as records of at most 32,840 bytes (type `0x52`). The same records came back with a
64 KiB and a 1 MiB buffer. `LOG_BUFFER_BYTES` has a 64 KiB minimum.

## Log manager header

| Offset | Size | |
|---|---|---|
| 0 | 4 | Record length, header included |
| 4 | 2 | Record type |
| 6 | 2 | Flags; `0x0002` is propagatable, `0x0010` a singular transaction (see below) |
| 8 | 24 | LSN, LFS, LSO of the transaction's previous record |
| 32 | 6 | Transaction ID |
| 38 | 2 | Log stream |

The header is 40 bytes, 56 for a compensation record, and 64 for a propagatable one.

**Observed** on Db2 12.1 and 11.5: the 8 bytes at offset 56 of a propagatable compensation
record hold the **LSO** of the record it undoes, the same number as at offset 40 of that record's
filter prefix. IBM calls the field an LSN. The record named is always an earlier one of the same transaction
and table, with the same RID and the matching function (`savepoint::every_captured_undo_names_the_record_it_undoes`).
Every compensation record captured with the filter on is propagatable. An LSO says where a
record is in its stream, but db2ReadLog cannot start from one.

| Type | Meaning here |
|---|---|
| `0x84`, `0x85`, `0x86`, `0x87` | Commit |
| `0x8A` | Local pending list. **Observed:** a transaction containing DDL ends with this and has no `0x84`, so it is a commit. |
| `0x41`, `0x49` | Abort. It holds no time. |
| `0x4E` | Normal |
| `0x43` | Compensation |

IBM lists flag `0x0010` as "Singular transaction (no commit/rollback)" and says nothing more.
No capture has it: the flags seen are `0x0001`, `0x0002`, `0x0040`, `0x0200`, `0x0400` and
`0x2000`. Its changes would never be committed in `TxBuffer`, so a flagged record that
changes anything stops the parser with `ParseError::SingularTransaction`; on a record that is
ignored anyway it changes nothing. Type `0x0046` (subtransaction) is also documented without a
layout and never captured; it is ignored.

Every commit body starts with the commit time. The documentation calls it an 8-byte count
of seconds. **Observed:** the low 4 bytes are seconds since 1970, and the high 4 are a
sequence number within that second.

## Data manager records

The body starts with component (1), function (1), table space ID (2) and table ID (2).
Component 1 is DMS, for row changes. Component 4 is DOM, for whole objects.

| DMS function | | RID at | Row at |
|---|---|---|---|
| 162 / 161 | Insert / delete | 12 | 20 |
| 165 / 164 | Same, to or from an empty page (MDC) | 12 | 26 |
| 163 | Update | 12 | 20, then a second 20-byte header and the new row |
| 167 | Insert multiple | 20 | 28, repeating |
| 110, 111, 112 | Undo insert, delete, update | 12 | |
| 131, 166 | Undo for 165, 164. **Observed** on MDC tables (`savepoint::the_capture_undoes_every_kind_of_change_in_every_kind_of_table`) | 12 | |
| 168 | Undo for 167 | from 20 | |
| 102, 169, 113, 122 | Add, drop, alter column; rename | | |
| 171 | New version of the row layout; ignored | | |
| 124 | Alter table attributes | | |

Any other DMS function, in a normal or a compensation record, is a gap of kind
`unknown_record` in its table, and a warning names the function. That includes functions IBM
documents but no capture has shown in a normal record, such as 137 (update partition state)
and 211 (start of out-of-row data), and 108 and 172 in compensation records. In compensation
records, 104, 115, 119, 123 and 170 (undo add, alter and drop column, and rename) mark the table
altered. **Observed** in every capture: normal records
carry only 102, 113, 122, 124, 161–165, 169 and 171, and compensation records only 110–112, 131, 166 and 212
(`replay::every_captured_data_manager_record_is_one_we_know`). `RENAME TABLE` writes a 122
for the table (`replay::a_rename_is_logged_and_marks_the_table_altered`); the new name is not
in it, so db2json reads it from the catalog again (`e2e_cdc::sql_to_json`). **Observed:** 171 is the last record of an `ALTER` that changes how rows are laid out, after its 113 or
169. It holds the old and new version number and a descriptor for each column, and no row. Db2
11.5.9 returns it with the filter on; 12.1.6 writes it in the same places but returns it only
with the filter off (`replay::db2_11_5_shows_the_row_layout_version_that_12_1_hides`). It says nothing the record
before it did not, so it is ignored (`replay::a_row_layout_version_never_stands_alone`).
Functions 137 and 211 do appear,
but only in type `0x0055` records, which are ignored. **Observed:** compensation function 212 undoes a
211. It names the 211 in its header, and the body of each is the function and the table, with no
row: the row that owns the data is undone by a record of its own. So 212 is ignored too
(`savepoint::changes_to_lobs_stored_outside_the_row_are_undone`).

DOM functions used are 4 (drop), 11 (truncate), 12 (not logged initially) and 101 (create).
**Observed** on Db2 12.1.6: after `TRUNCATE TABLE ... IMMEDIATE` and `ROLLBACK` the table is empty. The log has
the DOM 11, then the abort, and no compensation record for the truncate
(`wal2json::a_truncate_outlives_the_rollback_of_its_transaction`). The `u32` at body offset 12 of a DOM 11 is when it
was written, in seconds since 1970; `IMPORT ... REPLACE` and `LOAD ... REPLACE` write it too. `ACTIVATE NOT LOGGED
INITIALLY WITH EMPTY TABLE` writes no DOM 11. **Observed:** `ALTER TABLE ... ACTIVATE NOT LOGGED INITIALLY` writes DOM 12 for
the table, with the table at body offset 6 like the other DOM records, and then nothing for
the rows changed in that transaction. 167 and 168 are implemented from the documentation only: no workload tried
so far made Db2 12.1 write them.

**Observed:** in function 124, the 8 bytes at offset 6 say which attributes changed and the
8 at 14 hold their new values. Bit 0 of each is `DATA CAPTURE CHANGES`. **Observed**
(`tests/fixtures/db2-12.1-alter`): `ACTIVATE VALUE COMPRESSION` changes `0x2010` to `0x2010`,
and `DEACTIVATE` changes `0x10` to 0, so bit `0x10` is value compression. `APPEND ON` changes
`0x10000` to `0x10000`. Attaching a partition sets `0x1002` on the attached object, then
`SET INTEGRITY` clears `0x2`; completing a detach clears `0x1000` on the detached one. db2json
reads only bit 0. Rows carry their own format (see [Rows](#rows)), so a change of value
compression needs nothing from the catalog
(`replay::rows_decode_across_value_compression_switched_on_and_off`).

**Observed** (`tests/fixtures/db2-12.1-alter`):

- `ALTER TABLE ... DROP COLUMN` writes a 169 for the table, among updates of Db2 bookkeeping
  rows (format 0). The `REORG` it needs writes DOM 35.
- A table dropped and created again gets the **same table ID** as the old one, and so does
  each table created after it. DOM 4 and DOM 101 mark the table altered
  (`replay::a_recreated_table_reuses_the_table_id_and_both_ddl_records_mark_it_altered`). That is
  Db2 12.1.6. In the same workloads 11.5.9 gave each recreated table a new ID, so a reader that is
  behind skips the old table's rows as a dropped table's, with a warning, instead of stopping.
- `ATTACH PARTITION` keeps the attached table's ID for the new partition. Its transaction logs
  a 124, a 137 in a `0x0055` record, a 122 and an update of a bookkeeping row, against that ID;
  `SET INTEGRITY` logs a second 124 and bookkeeping update. `DETACH PARTITION` keeps the
  partition's ID for the new table, and is two transactions: the statement's own logs only a
  137 in a `0x0055` record, and the asynchronous one that completes it logs a 124, a 137 in
  a `0x0055`, a 122 and a bookkeeping update. Either way the 122 marks the object altered
  (`replay::attaching_and_detaching_a_partition_marks_its_object_altered`,
  `e2e_cdc::a_reader_that_keeps_up_follows_recreated_tables_and_moved_partitions`).
- `INSERT ... SELECT`, also into an `APPEND ON` table, logs one 162 per row. Still no 167.

**Observed** in every capture: in a row change (161–165), the 2 bytes at body offset 6 are
flags that say why Db2 wrote the row. db2json does not read them.

| Value | Seen on | Capture |
|---|---|---|
| `0x0000` | rows the statement changed itself | all |
| `0x1000` | 161 and 163 from `ON DELETE CASCADE` and `SET NULL` | `db2-12.1-keys` |
| `0x8000` | the 161 and 162 (or 164 and 165) of a row moved to another partition or MDC cell | `db2-12.1`, `db2-12.1-keys`, `db2-11.5` |
| `0x2000` | 162 by an `AFTER INSERT` trigger | `db2-12.1-derived` |
| `0x0400` | 162 into a system-period history table | `db2-12.1-derived` |
| `0x4000` | 161 and 162 by `REFRESH TABLE` of an MQT | `db2-12.1-derived` |
| `0x0002` | 162 and 163 on a `COMPRESS YES` table, in Db2 11.5.9 only | `db2-11.5` |

These rows are ordinary changes to their table, logged in the statement's transaction, and
db2json emits them like any other (`replay::rows_a_trigger_writes_are_ordinary_changes_in_the_statements_transaction`,
`replay::system_period_history_rows_are_ordinary_inserts`,
`replay::an_mqt_refresh_is_ordinary_deletes_and_inserts`). IBM documents none of these values;
each meaning rests on one workload, so they are not put in events.

**Observed** (`tests/fixtures/db2-12.1-keys`): an update that moves a row to another range
partition is a 161 against the old partition's object and a 162 against the new one's, in the
same transaction, with no 163. A primary-key update is an ordinary 163. A delete that cascades
logs the parent's 161 first, then a 161 for each `ON DELETE CASCADE` child and a 163 for each
`ON DELETE SET NULL` child, all under the deleting transaction's TID.

**Observed:** the length field at offset 8 is the *compressed* length when row compression
is on, although the row that follows is already expanded. Use the length in the row itself.

## Definition changes

**Observed** on Db2 12.1.6 (`tests/fixtures/db2-12.1-history`, whose `unfiltered.bin` is the same
log read with the filter off), and by hand on 11.5.9 for the records marked *.

| Statement | Filtered log | `SYSCOLUMNS` key removed | `ALTER_TIME` |
|---|---|---|---|
| `CREATE TABLE` * | DOM 101 | no | set |
| `DROP TABLE` * | DOM 4 | every column | row gone |
| `ADD COLUMN` * | 102 | no | moves |
| `DROP COLUMN` | 169 | that column | moves |
| `SET DATA TYPE`, `SET`/`DROP NOT NULL` | 113 | no | moves |
| `SET DEFAULT` | 113 where the column had no default; nothing in the one case where it had | no | moves |
| **`RENAME COLUMN`** * | **nothing** | that column | moves |
| `RENAME TABLE` | 122 | every column, under the old name | **stays** |
| `REORG` | DOM 35 | no | stays |
| `ADD PRIMARY KEY` (12.1.6, by hand) | not looked at | not looked at | moves |
| `DROP PRIMARY KEY` (12.1.6, by hand) | not looked at | not looked at | **stays**; `INVALIDATE_TIME` moves and `KEYCOLUMNS` becomes 0 |
| `CREATE INDEX`, `COMMENT`, `GRANT`, `RUNSTATS` | nothing about the definition | no | stays |

- A change to a partitioned table logs its record for **each partition's** object.
- With the filter off, the prefix is 48 bytes: the two LRIs, without length and sqlcode.
- `CREATE INDEX` and `DROP INDEX` write DOM 101 and 4 too, but only in the unfiltered log, and
  with 1 instead of 0 in body byte 10.
- `REORG` changes nothing in the catalog: the columns change with the `ALTER` that makes the
  `REORG` necessary. So DOM 35 does not count as a definition change.

**Removed index key.** Component 2 (index manager), function 141, table 0.6 (`SYSIBM.SYSCOLUMNS`
on both versions). The key length is at body offset 44 and counts its own 2 bytes; the key is at
46. The index on owner, table and column has three strings, each a 2-byte length and the text in
the **database's** code page (`é` is `E9` in a Latin-1 database). Keys of the table's other two
indexes have another shape. Function 101 adds a key in the same way. The removed key is the only
sign of a column rename, and marks its exact position. IBM does not document the catalog's
index records for this use.

**Function 113.** Body offset 6 is the column's position from 0. The old descriptor is at 8 and
the new at 16, each of four 2-byte fields: type, length, flags, offset. In the flags, bit `0x1` is
nullable and bit `0x2` not nullable. Type `0x0101` is `VARCHAR`; its length is the maximum and not
how it is stored.

**Table IDs.** `SYSCAT.TABLES.TABLEID` is a `SMALLINT`, so an object ID above 32767 shows as a
negative number (minus 65536). `SYSCAT.DATAPARTITIONS.PARTITIONOBJECTID` has the real one, also for
tables that are not partitioned. Observed on 12.1.6 with 10,001 tables in one table space.

**Catalog reads.** A query that reads catalog rows changed by an open transaction waits for it to
end, although `CUR_COMMIT` is on; then it returns the new rows. `WITH UR` does not wait, and shows
the uncommitted change. The log reader returns records of open transactions.

## Changes that are not logged

Db2 can change a table without logging the rows. db2json reports each of these as a gap
(`gaps.rs`). **Observed** on Db2 12.1.6 (`tests/fixtures/db2-12.1-gaps`) and 11.5.9
(`tests/fixtures/db2-11.5-gaps`), with the same records in the same order, all with the filter on:

| What | Record | Where the table is |
|---|---|---|
| `LOAD` | Type `0x004A`, body starts `LD01`. A second `0x004A` starting `LD02` follows in a later transaction. No row records for the loaded rows | Body offset 4 |
| `ACTIVATE NOT LOGGED INITIALLY` | DOM function 12 in a normal (`0x4E`) record | Body offset 6 |
| `CREATE TABLE ... NOT LOGGED INITIALLY` | Type `0x0052`, component 1, function 128; bit `0x20` of body byte 22 is set. Rows inserted in the creating transaction are not logged, and nothing else says so | Body offset 2 |
| `DATA CAPTURE NONE` | DMS function 124, bit 0 cleared (see above) | Body offset 2 |

The `0x0052` record of every `CREATE TABLE` seen so far is the same apart from the table ID,
two bytes at offsets 6–7 that change with each table, and byte 22: `0x21` for the tables created
`NOT LOGGED INITIALLY`, `0x01` for those created without it (two of each, on both versions). A `LOAD` also writes a
DOM 12 inside a `0x0052` record; the `LD01` record already covers that load.

`LOAD`'s cursor must not read the table being loaded: that fails with SQL0668N reason 5. Use
`NONRECOVERABLE` on the test database, or the table space is left backup pending.

**Observed** on Db2 12.1.6 (ad-hoc captures, not committed; see `docs/load-resync.md`):

- `LD01` is alone in its transaction, which commits at once. The `LD02` transaction opens
  right after it, holds a DOM 12 for the table, stays open for the whole load and commits
  when the loaded rows become visible.
- `LOAD REPLACE` adds a DOM 11 (truncate) to the `LD02` transaction, before the DOM 12.
  Nothing else tells REPLACE from INSERT: the `u32` at body offset 8 counts the objects that
  follow (1 for a table, 2 with an index).
- A load that fails at once writes `LD01`, then an `LD02` transaction with no DOM 12, which
  commits. A load forced off aborts its `LD02` transaction; `LOAD ... TERMINATE` then commits
  a lone `LD02` with no `LD01` and no DOM 12. `LOAD ... RESTART` is refused with SQL3033N.
- `SET INTEGRITY ... FOR EXCEPTION` after a load deletes the violating rows with logged
  DMS 161 records carrying flag `0x40`.
- Neither record holds a timestamp, a row count or a page range.

## Rows

A row starts with a 4-byte header: type (1), reserved (1), length (2).

| Type | |
|---|---|
| `0x00`, `0x10` | A row at its home slot |
| bit `0x04` (seen as `0xC4`) | A row stored away from home because it outgrew its page |
| bit `0x02` (seen as `0x42`) | A stub at the home slot. Bytes 4–9 are the RID of the real row |

Byte 4 is the format: 1 is standard, 2 is value compression, and 0 is Db2's own bookkeeping.
Anything else is an error.

**Observed:** bit `0x40` of the format (so `0x41`) marks an extended row, one too large for
a page. It has the normal layout, with some `VARCHAR` columns moved out of the row. Those
have bit `0x8000` set on their offset, and the log record does not contain them.

**Moved rows (observed).** An update that moves a row logs an insert at the new location,
then a delete at the old one if it was already away from home, then an update of the stub.
Only that last record corresponds to the SQL statement. Deleting a moved row logs the
delete of the row, then of the stub.

### Standard format

Bytes 6–7 hold the length of the fixed section, which starts at 8. Each column has a slot
there in column order, plus a null indicator byte (0 or 1) if it is nullable. Variable-length
columns use a 4-byte slot: the offset of the data from the start of the fixed section, then
its length. An offset with bit `0x8000` set means the data is outside the row.

**Observed** in every capture: the offset of variable-length data is never inside the fixed
section. A row whose offset points there was written under another definition: in
`tests/fixtures/db2-12.1-alter` an `INT` column of a dropped table, read as the `VARCHAR`
slot of the table created in its place, has offset 1 in a 9-byte fixed section. db2json
stops on it with a schema mismatch, as it does when the slots do not add up to the fixed
section length. Neither check catches a definition whose slots line up, so they are only a second
line of defence behind the schema history.

A row written before `ADD COLUMN` has a shorter fixed section, ending after the last column
that existed. **Observed:** for such a row Db2 returns the default the column was *added*
with, while `SYSCAT.COLUMNS.DEFAULT` shows the *current* one. So db2json reports the column
as unavailable. When Db2 rewrites the row, the new image contains the value.

### Value compression

Bytes 6–7 hold the number of columns. An array of column count + 1 offsets starts at 8, and
offsets count from 8. A column's data ends where the next one starts. Bit `0x8000` on an
offset means the data is one attribute byte: `0x01` for null, `0x80` for the type's default.

### Values

| Type | Encoding |
|---|---|
| Integers, `REAL`, `DOUBLE` | Little-endian |
| `DECIMAL(p,s)` | Packed, p/2 + 1 bytes, sign in the last nibble (`B` and `D` are negative) |
| `DECFLOAT` | IEEE 754 with densely packed digits, little-endian |
| `DATE`, `TIME`, `TIMESTAMP(s)` | Packed digits without a sign; 4, 3 and 7 + ⌈s/2⌉ bytes (observed for s = 0, 1, 3, 6, 7, 9, 11, 12) |
| `BOOLEAN` | 1 byte |
| `GRAPHIC`, `VARGRAPHIC`, `DBCLOB` | UTF-16 **big-endian (observed)**; characters outside the BMP are surrogate pairs, two code units of the column's length |
| `LONG VARCHAR`, `LONG VARGRAPHIC` | **Observed:** a variable-length slot pointing at a descriptor, never the value |
| `CHAR(n CODEUNITS32)`, `GRAPHIC(n CODEUNITS32)` | **Observed:** 4 bytes reserved per character, padded with blanks |
| LOB | `0x69` and 3 more bytes, then inline data; `0x80` alone for empty; otherwise a descriptor of where it is stored |

**Observed** (`tests/fixtures/db2-12.1-alter`): a `NOT LOGGED` LOB short enough to be stored in
the row is logged with the row like any other, also without `INLINE LENGTH`; `NOT LOGGED` only
leaves the LOB storage object out of the log. A longer one is a descriptor, as for a logged LOB
stored outside the row, and db2json lists it as unavailable
(`replay::not_logged_lobs_stored_in_the_row_decode_and_others_are_flagged`).

## Catalog

**Observed:** for a column with a distinct type, `SYSCAT.COLUMNS` has 0 for `LENGTH`, `SCALE`
and `CODEPAGE`. The real values are in `SYSCAT.DATATYPES`.
