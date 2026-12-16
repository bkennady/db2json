# Test plan

Tests to write, taken from the Debezium Db2 connector's test suite
(`github.com/debezium/debezium-connector-db2`, `src/test/java/io/debezium/connector/db2/`,
shallow clone of `main` on 2026-12-15) and changed to fit this tool.

**Main difference:** Debezium does not read the log. It reads the ASN SQL Replication
change tables (`ASNCDC.IBMSNAP_REGISTER`, `CDC_*` tables) that IBM's capture
program fills in. We call `db2ReadLog` directly. So its tests about capture-table
state (`STATE = 'A'`, `IBMQREP_*VERSION`, prune control) have no equivalent here.
Its scenarios (what SQL runs, what events should come out) carry over.

Kafka-only features are left out: topic routing, CloudEvents, schema-history topic,
SMTs, signals, notifications, incremental/blocking/chunked snapshots, connector
config definitions. Snapshots are out of scope until we decide to add one.

Legend: **U** = unit test (no Db2), **I** = integration test against the local container,
**D** = from Debezium (source test named), **N** = new, not in Debezium (comes from
the delivery rules in `CLAUDE.md`), **W** = from web research on 2026-12-15 (source
key in brackets, see "Web sources" at the end). Byte offsets and type codes from
IBM pages came through a summarizing fetch: check each against the page before
coding to it. Items marked *(unconfirmed)* had no source checked.

## 1. Log positions (LSN/LRI)

| # | Test | Kind | Source |
|---|------|------|--------|
| 1.1 | Parse and format a log position; round-trip through the saved form | U | D `Db2ChangeTableTest`, `SourceInfoTest.changeLsnIsPresent` |
| 1.2 | Order positions correctly, including across log-file boundaries | U | D `Lsn` ordering in `verifyOffsets` |
| 1.3 | Null/zero position is handled explicitly (start-from-current) | U | D `Db2ConnectionIT.shouldReturnNullForNullLsn` |
| 1.4 | Keep the change position and commit position separate on every event | U | D `SourceInfoTest.changeLsnIsPresent`, `commitLsnIsPresent` |
| 1.5 | Start position older than the oldest available log gives a clear error | I | N |
| 1.6 | Event IDs and saved position use the LRI (stream ID + LSO / LFS + LSN), not the bare LSN, since LSNs can repeat across log streams | U | W [A] |
| 1.7 | `DB2READLOG_QUERY` returns initial and next-start LRI; resume uses `nextStartLRI` | I | W [A] |
| 1.8 | Start position must be on a record boundary for type-2 LRIs; a misaligned one gives a clear error | U | W [A] |
| 1.9 | Start-by-time older than any log gives SQL2650N rc 21, reported clearly (11.5.8+) | I | W [A] |

## 2. Reading the log (`db2ReadLog`)

| # | Test | Kind | Source |
|---|------|------|--------|
| 2.1 | Connect and confirm the database has `LOGARCHMETH1` set and tables have `DATA CAPTURE CHANGES` | I | D `Db2ConnectionIT.shouldEnableCdcForDatabase` |
| 2.2 | Table without `DATA CAPTURE CHANGES` gives a clear error, not silence | I | N |
| 2.3 | Read from the current end of log, then see a new insert | I | D `Db2ConnectorIT` (streaming basics) |
| 2.4 | Read across an archived log file (force `ARCHIVE LOG` mid-test) | I | N |
| 2.5 | Buffer too small for one record is reported, not truncated | U | N |
| 2.6 | Unknown record type stops with its position and type | U | N (delivery rule) |
| 2.7 | Truncated / malformed record bytes stop with an error, no panic | U (fuzz-style) | N (delivery rule) |
| 2.8 | Decode the 40-byte log manager header, and the 56/64-byte compensation headers, from captured fixtures | U | W [H] |
| 2.9 | With `DB2READLOG_FILTER_ON`, parse the `db2ReadLogFilterData` prefix (two LRIs, real length, sqlcode) on every record | U | W [A] |
| 2.10 | Non-zero sqlcode in a record's filter data stops with LRI and code; SQL0204N is permanent, others are retried | U | W [A], [J65248] |
| 2.11 | Buffer too small gives a typed SQL2650N error, never treated as end of log | I | W [505803] |
| 2.12 | `SQLU_RLOG_READ_TO_CURRENT` means poll again, not "transactions complete" | I | W [A], [PI41630] |
| 2.13 | Archived log missing (SQL1273N / SQL2657N): stop naming position and file; saved position unchanged | I | W [2657], [3286173] |
| 2.14 | Read from an old LRI after several `ARCHIVE LOG` runs succeeds *(unconfirmed that the API fetches archived logs itself)* | I | W [A] |
| 2.15 | Table without `DATA CAPTURE CHANGES` produces no records with the filter on | I | W [R] |
| 2.16 | With the filter off, an undocumented record type stops the reader instead of being guessed at | I | W [A] |
| 2.17 | Session ends with COMMIT/ROLLBACK after reading, so disconnect doesn't raise SQL0428N | I | W [A] |
| 2.18 | Database without LOGARCHMETH1/2 set is refused at startup with a clear message | I | W [A] |

## 3. Row changes

| # | Test | Kind | Source |
|---|------|------|--------|
| 3.1 | INSERT emits one create event with all columns | I | D `Db2ConnectorIT` (`INSERT INTO tablea`) |
| 3.2 | UPDATE emits before and after images | I | D `Db2ConnectorIT` |
| 3.3 | DELETE emits one delete event with the before image | I | D `deleteWithoutTombstone` |
| 3.4 | Multi-row DELETE (`DELETE FROM tableB`) emits one event per row | I | D `deleteWithoutTombstone` |
| 3.5 | Primary-key UPDATE (`SET id=100 WHERE id=1`) is reported so receivers can tell old key from new | I | D `updatePrimaryKey` |
| 3.6 | Table without a primary key still emits usable events | I | D `shouldRewriteIdentityKey` (reverse case) |
| 3.7 | `GENERATED ALWAYS AS IDENTITY` column values are captured | I | D `inventory.sql` |
| 3.8 | Changes that cascade through foreign keys are captured | I | D `inventory.sql` |
| 3.9 | TRUNCATE / `ALTER TABLE ... ACTIVATE NOT LOGGED INITIALLY WITH EMPTY TABLE` stops or is reported, never silently ignored | I | N |
| 3.10 | `LOAD` on a captured table is detected and reported | I | N |
| 3.11 | Insert (DMS 162), delete (161) and update (163) records decode from real fixtures | U | W [D] |
| 3.12 | Update whose after-image is in the preceding insert record (flags 0x02/0x04, row moved or changed length) gives one update event | I | W [D] |
| 3.13 | Update logged as delete + insert (flag 0x8000, e.g. partitioning-key change on a range-partitioned table) | I | W [D], DBZ-9007 |
| 3.14 | Update that grows a row past the page (overflow) gives one correct event | I | W DBZ-9007 |
| 3.15 | `INSERT ... SELECT` (multi-record insert, 167) gives N events | I | W [D] |
| 3.16 | First insert into a new MDC cell (insert to empty page, 165) and the matching delete (164) | I | W [D] |
| 3.17 | `LOAD INSERT` writes load start (0x004A) with no row records: stop or flag resync | I | W [H], [U] |
| 3.18 | `ACTIVATE NOT LOGGED INITIALLY` + inserts (DOM 12): stop with an error | I | W [D], [PM56338] |
| 3.19 | `TRUNCATE TABLE ... IMMEDIATE` and `IMPORT ... REPLACE` (DOM 11): explicit truncate event or stop. Truncate can't be rolled back, which needs a design decision | I | W [D], [TRUNC] |
| 3.20 | `REORG TABLE` (DOM 35) emits nothing and doesn't break later decoding | I | W [D] |
| 3.21 | Create and drop table (DOM 101 / 4) emit no row events | I | W [D] |
| 3.22 | Range partition attach/detach (update partition state, 137): stop or handle | I | W [D] |
| 3.23 | Rows changed by triggers, RI cascades, MQT refresh, temporal history and SET INTEGRITY (IUD flags) are tagged or filtered by a stated rule | I | W [D] |
| 3.24 | Partial update records carrying only changed bytes: decoder stops if one is met *(unconfirmed that 11.5 writes them)* | U | W |

## 4. Transactions

| # | Test | Kind | Source |
|---|------|------|--------|
| 4.1 | Changes are held until COMMIT, then all emitted in log order | I | D `TransactionMetadataIT.transactionMetadata` |
| 4.2 | ROLLBACK discards every change of that transaction | I | N (delivery rule) |
| 4.3 | ROLLBACK TO SAVEPOINT discards only the changes after the savepoint | I | N |
| 4.4 | Two interleaved transactions on different connections come out per commit order | I | N |
| 4.5 | One transaction touching two tables keeps both tables' changes together | I | D `TransactionMetadataIT` (tablea + tableb) |
| 4.6 | Each event carries a transaction ID and commit time | I | D `Db2ConnectionIT.shouldReturnCommitTimestampFromUow` |
| 4.7 | Missing commit time falls back with a clear rule (not silently "now") | U | D `shouldFallBackToCurrentTimestampWhenUowRowMissing` |
| 4.8 | Large transaction (e.g. 100k rows) does not exhaust memory or decides a limit clearly | I | N |
| 4.9 | Rollback writes CLRs (0x0043) with undo records (110/111/112…) and abort 0x0041; each undo cancels its buffered change | U + I | W [H], [D] |
| 4.10 | Normal commit 0x0084 and heuristic commit 0x0087 both release the transaction; heuristic abort 0x0049 discards | U | W [H], [T] |
| 4.11 | XA prepare (0x007C) then commit: changes stay buffered until the commit record | I | W [H], [T] |
| 4.12 | Local/global pending list records (0x008A / 0x0051) at commit don't cause a double emit *(unconfirmed)* | U | W [T] |
| 4.13 | Subtransaction records (0x0046) tie their changes back to the parent transaction *(unconfirmed how)* | U | W [T] |
| 4.14 | Singular-transaction flag (0x0010): changes with no commit/abort follow-up are handled by a stated rule | U | W [H] |
| 4.15 | Backout free, application info, timestamp and topology records are ignored without error | U | W [H], [T] |
| 4.16 | Interleaved transactions committed in reverse start order: events grouped per transaction, in commit order | I | W DBZ-1052 |

## 5. Restart and saved position

| # | Test | Kind | Source |
|---|------|------|--------|
| 5.1 | Stop and restart: no event lost, duplicates only with the same ID | I | D `verifyOffsets` |
| 5.2 | Restart in the middle of an open transaction: the whole transaction arrives after restart | I | D `restartInTheMiddleOfTx` |
| 5.3 | Restart right after a completed transaction: nothing replayed past it | I | D `restartInTheMiddleOfTxAfterCompletedTx` |
| 5.4 | Restart in the middle of a primary-key update | I | D `updatePrimaryKeyWithRestartInMiddle` |
| 5.5 | Saved position never passes the first record of the oldest open transaction | U + I | N (delivery rule) |
| 5.6 | Crash between delivery and save: event resent with the same ID | I | N (delivery rule) |
| 5.7 | Corrupt or missing saved position gives a clear error | U | N |
| 5.8 | Stop after a time limit / stop position returns only events in range | I | D `shouldOnlyGetRecordsWithinDuration` |
| 5.9 | Resume reads from our own saved position, never from DB-side state | I | W DBZ-2591 |
| 5.10 | Saved position whose log was pruned: clear error naming the position, no silent jump forward | I | W DBZ-9470/7765 |
| 5.11 | Reported log-retention point is min(saved position, first record of oldest open transaction) | U | W [JR62800] |

## 6. Table filters and names

| # | Test | Kind | Source |
|---|------|------|--------|
| 6.1 | Include list: only listed tables emit events | I | D `testTableIncludeList` |
| 6.2 | Exclude list: excluded tables emit nothing | I | D `testTableExcludeList` |
| 6.3 | Filter that matches no table warns at startup | I | D `testEmptySchemaWarningAfterApplyingFilters` |
| 6.4 | Case-sensitive schema and table names (`"testSchema"."tablea"`) | I | D `Db2CaseSensitiveObjectIT.testCaseSensitiveSchemaAndTable` |
| 6.5 | Table ID (schema + name) is on every event | U | D `SourceInfoTest.tableIdIsPresent` |
| 6.6 | Log records for system/catalog tables are skipped by rule, not by guessing | I | N |
| 6.7 | `RENAME TABLE` (122, no names logged): name re-read from the catalog; later events carry the new name | I | W [D] |
| 6.8 | Change a table, then DROP it before the reader catches up: clear stop or handled lookup, no panic | I | W DBZ-6485/4013 |

## 7. Schema changes

| # | Test | Kind | Source |
|---|------|------|--------|
| 7.1 | `ALTER TABLE ADD COLUMN` mid-stream: rows before and after decode with the right column list | I | D `SchemaHistoryTopicIT.snapshotSchemaChanges` |
| 7.2 | `ALTER COLUMN` type change / `DROP COLUMN` + `REORG`: decode correctly or stop | I | N |
| 7.3 | Table metadata is not re-read on every row | I | D `shouldNotAppendSchemaHistoryForEveryDataChange` |
| 7.4 | Drop and recreate a table with the same name: old and new rows decoded with their own layouts | I | N |
| 7.5 | Add/drop column records (102 / 169) and table structure version (171) refresh the descriptor | I | W [D], DBZ-4990/4878 |
| 7.6 | `ALTER COLUMN SET DATA TYPE` (113) then rows: decode with the new type | I | W [D] |
| 7.7 | ALTER on an excluded table, later included: decoding still correct | I | W DBZ-6070 |
| 7.8 | `ALTER TABLE ... DATA CAPTURE NONE` (124, propagation bit cleared): stop with an error | I | W [D] |
| 7.9 | `ALTER TABLE ... VALUE COMPRESSION` mid-stream (124 bit 0x10): rows before and after decode | I | W [D] |

## 8. Data types

One integration test per type: insert a known value, capture the real log record
as a fixture, then a unit test decodes the fixture to the known JSON value.

| # | Type(s) | Source |
|---|---------|--------|
| 8.1 | SMALLINT, INTEGER, BIGINT (incl. min/max, negative) | D `AbstractDb2DefaultValueIT.shouldHandleNumericDefaultTypes` |
| 8.2 | DECIMAL / NUMERIC: precision, scale 0, partial scale, `decimal(18,8)` zero, negative | D `Db2DefaultValueConverterTest.*`, `dt_table` |
| 8.3 | DECFLOAT, DECFLOAT(16), DECFLOAT(34), incl. NaN/Infinity | D `DatatypesFromSnapshotIT.numericTypes*` |
| 8.4 | REAL, DOUBLE, FLOAT(10) | D `shouldHandleFloatPointDefaultTypes`, `dt_table` |
| 8.5 | BOOLEAN | D `shouldHandleBooleanDefaultTypes` |
| 8.6 | CHAR (trailing pad), VARCHAR, NCHAR, NVARCHAR, non-ASCII text | D `shouldHandleCharacterDefaultTypes` |
| 8.7 | GRAPHIC / VARGRAPHIC | N |
| 8.8 | DATE, TIME, TIMESTAMP (precision 0-12), DATETIME | D `shouldHandleDateTimeDefaultTypes` |
| 8.9 | BINARY / VARBINARY / CHAR FOR BIT DATA | N |
| 8.10 | CLOB, DBCLOB, BLOB: inline vs. out-of-row; decide value vs. placeholder | D `Db2LobDatatypesIT.lobTypesCapturedInSnapshotAndPlaceholderWhileStreaming` |
| 8.11 | XML | N |
| 8.12 | NULL in every type; NOT NULL WITH DEFAULT columns | D `Db2DefaultValueConverterTest.shouldHandleNullDefaultValue` |
| 8.13 | Column added with a DEFAULT after rows existed: old rows show the default | D `Db2OfflineDefaultValueIT`, `ZZZDb2OnlineDefaultValueIT` |
| 8.14 | VALUE COMPRESSION / row compression tables | N |
| 8.15 | Source column type name carried in event metadata | D `shouldPropagateSourceTypeByDatatype` |
| 8.16 | Standard row format: null byte, variable-column offset/length, out-of-row bit 0x8000 | W [D] |
| 8.17 | VALUE COMPRESSION row format: NULL (0x01) vs compressed system default (0x80) | W [D] |
| 8.18 | Row-compressed table (`COMPRESS YES`, REORG to build dictionary): decompressed image, sqlcode 0 | W [A] |
| 8.19 | Dictionary rebuilt (`REORG ... RESETDICTIONARY`) while reader paused: old rows still decode | W [TRB], [J65248] |
| 8.20 | Dictionary rebuilt twice while paused: stop naming position and table, no guessed data | W [TRB] |
| 8.21 | Inline LOB (`INLINE LENGTH`): 0x69 header and 0x80 empty value | W [D] |
| 8.22 | Out-of-row LOB (start of out-of-row data, 211) with LOB records following, or none: value or clear stop | W [D], [R] |
| 8.23 | `NOT LOGGED` LOB column: data absent, so stop or flag, never emit a wrong value | W Debezium docs |
| 8.24 | TIMESTAMP(0), (6), (12) at years 0001 and 9999: no rounding, no null | W Debezium docs |
| 8.25 | DECFLOAT NaN, Infinity, -0, extreme exponents; DECIMAL(31,x) | W DBZ-7362 |
| 8.26 | Non-ASCII and supplementary characters in GRAPHIC/DBCLOB as UTF-8 | W Debezium docs |

## 9. Event shape and IDs

| # | Test | Kind | Source |
|---|------|------|--------|
| 9.1 | Event ID is built from the log position and is the same on resend | U | N (delivery rule) |
| 9.2 | Event carries tool version and source name | U | D `SourceInfoTest.versionIsPresent`, `connectorIsPresent`, `serverNameIsPresent` |
| 9.3 | Event carries commit timestamp | U | D `SourceInfoTest.timestampIsPresent` |
| 9.4 | JSON shape matches the agreed schema (golden file) | U | D `SourceInfoTest.schemaIsCorrect` |
| 9.5 | Column masking / truncation, if we add it | I | D `shouldConsumeEventsWithMaskedAndTruncatedColumns` (optional) |

## 10. HTTP delivery (mock sink)

| # | Test | Kind | Source |
|---|------|------|--------|
| 10.1 | 2xx: position saved after the batch, not before | I | N |
| 10.2 | 503 then 200: one delivery, correct saved position | I | N (`CLAUDE.md` example) |
| 10.3 | 429, 500, timeout, connection refused: retried with backoff | I | N |
| 10.4 | 400 / 401 / 404: stop with a clear error, position not saved | I | N |
| 10.5 | Endpoint down for a long time: no batch skipped, no unbounded memory | I | N |
| 10.6 | Logs contain no row data or credentials (assert on captured log output) | I | N |

## 11. Topologies (can't run on the single-member container)

| # | Test | Kind | Source |
|---|------|------|--------|
| 11.1 | DPF: detect and refuse to start with a clear message (later: read each partition, link by MPP ID) | I | W [A], [T] |
| 11.2 | pureScale: detect and refuse, or document that `db2ReadLog` merges member streams | I | W [A] |
| 11.3 | HADR: detect standby and refuse; position survives a takeover *(unconfirmed)* | I | W |

## Not carried over

`BlockingSnapshotIT`, `IncrementalSnapshotIT`, `Db2ChunkedSnapshotIT`, `CustomTestSnapshot`,
`shouldNotUseOffsetWhenSnapshotIsAlways`, `shouldCreateSnapshotSchemaOnlyRecovery`,
`shouldAllowForCustomSnapshot` (snapshots); `NotificationsIT`, `shouldOutputRecordsInCloudEventsFormat`,
`Db2ReselectColumnsProcessorIT`, `Db2ConnectorConfigDefTest`, `Db2ConnectorTest`,
`Db2PartitionTest` (Kafka Connect features); `shouldUpdatePruneSetTableAndControlPrune`
(ASN capture tables).

## Web sources

IBM Db2 11.5 docs (base `https://www.ibm.com/docs/en/SSEPGG_11.5.0/com.ibm.db2.luw.apdv.api.doc/doc/`):

- [R] Log records overview: https://www.ibm.com/docs/en/db2/11.5?topic=apis-db2-log-records
- [A] db2ReadLog API: https://www.ibm.com/docs/en/db2/11.5?topic=apis-db2readlog-read-log-records
- [H] Log manager header: base + `r0024864.html`
- [D] Data manager log records: base + `r0024868.html`
- [T] Transaction manager log records: base + `r0024866.html`
- [U] Utility manager log records: base + `r0024867.html` (not opened)
- [TRB] Compression dictionaries and DATA CAPTURE: https://www.ibm.com/support/knowledgecenter/SSEPGG_10.5.0/com.ibm.db2.luw.admin.trb.doc/doc/c0053598.html
- [TRUNC] TRUNCATE statement: https://www.ibm.com/docs/en/SSEPGG_11.1.0/com.ibm.db2.luw.sql.ref.doc/doc/r0053474.html

IBM support:

- [2657] https://www.ibm.com/support/pages/log-reader-program-might-stop-unexpectedly-due-sqlcode-2657-db2logread
- [3286173] https://www.ibm.com/support/pages/node/3286173
- [505803] https://www.ibm.com/support/pages/node/505803
- [JR62800] https://www.ibm.com/support/pages/apar/JR62800
- [J65248] https://www.ibm.com/support/pages/apar/JR65248
- [PM56338] https://www.ibm.com/support/pages/apar/PM56338
- [PI41630] https://www.ibm.com/support/pages/apar/PI41630 (z/OS)

Debezium: DBZ ids come from commit titles in https://github.com/debezium/debezium-connector-db2/commits/main
(the JIRA tracker could not be read, so the descriptions come from the titles alone);
type notes from https://debezium.io/documentation/reference/stable/connectors/db2.html.
