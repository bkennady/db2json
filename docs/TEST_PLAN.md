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
coding to it. Items marked *(unconfirmed)* rely on something neither a checked source nor a
capture confirms; the marker says what, when it is narrower than the whole item.

Status: **Done** has a test, **Partial** covers some of the item, **Missing** has none,
**Decide** needs a decision first because the current behaviour differs from the item, and
**N/A** does not apply. *Hand-built* means the test uses hand-made bytes because no capture
has that record yet. Test names are `module::test`; `replay::`, `cli::` and `e2e_cdc::` are files under
`tests/`; `history::` is `tests/history.rs` or the unit tests of `history.rs`. Last updated 2026-12-16.

## 1. Log positions (LSN/LRI)

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 1.1 | Parse and format a log position; round-trip through the saved form | U | D `Db2ChangeTableTest`, `SourceInfoTest.changeLsnIsPresent` | Done: `lri::parses_what_it_prints` |
| 1.2 | Order positions correctly, including across log-file boundaries | U | D `Lsn` ordering in `verifyOffsets` | Done: `lri::orders_by_part1_then_part2` |
| 1.3 | Null/zero position is handled explicitly (start-from-current) | U | D `Db2ConnectionIT.shouldReturnNullForNullLsn` | Done: `config::without_a_start_position_reading_starts_at_the_current_end_of_the_log`; an explicit `0:0` gets SQL2650N from Db2, reported with a hint and not saved (`e2e_cdc::a_start_position_db2_cannot_read_stops_and_is_not_saved`) |
| 1.4 | Keep the change position and commit position separate on every event | U | D `SourceInfoTest.changeLsnIsPresent`, `commitLsnIsPresent` | Done: `metadata.commit_lri` beside `lri`; `replay::every_event_carries_its_transactions_commit_position`, `replay::the_commit_position_orders_transactions_that_started_in_the_other_order`, `pipeline::events_sent_again_after_a_lost_checkpoint_are_identical`, `e2e_cdc::sql_to_json` |
| 1.5 | Start position older than the oldest available log gives a clear error | I | N | Done: SQL2657N names the file, the error names the LRI, and the position is not saved (`e2e_cdc::a_start_position_db2_cannot_read_stops_and_is_not_saved`) |
| 1.6 | Event IDs and saved position use the LRI (stream ID + LSO / LFS + LSN), not the bare LSN, since LSNs can repeat across log streams | U | W [A] | Partial: events use the type 1 LRI (LFS + LSN); no test across log streams |
| 1.7 | `DB2READLOG_QUERY` returns initial and next-start LRI; resume uses `nextStartLRI` | I | W [A] | Done: `START_FROM=current`/`activation` take `nextStartLRI`/`initialLRI` from the query (`e2e_cdc::sql_to_json`, `e2e_cdc::records_whose_log_file_is_only_in_the_archive_are_read`); each read starts at the previous read's `nextStartLRI`, even when Db2 filtered records after the last one returned (`pipeline::reading_resumes_where_db2_says_not_after_the_last_record`) |
| 1.8 | Start position must be on a record boundary for type-2 LRIs; a misaligned one gives a clear error | U | W [A] | Partial: db2json only accepts type 1 LRIs, so a type 2 start cannot reach `db2ReadLog` (`checkpoint` refuses type 2 in a saved position). What Db2 does with a misaligned type 1 start needs the container (I) |
| 1.9 | Start-by-time older than any log gives SQL2650N rc 21, reported clearly (11.5.8+) | I | W [A] | N/A: db2json has no start-by-time option, and passes `piStartTime` as NULL |

## 2. Reading the log (`db2ReadLog`)

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 2.1 | Connect and confirm the database has `LOGARCHMETH1` set and tables have `DATA CAPTURE CHANGES` | I | D `Db2ConnectionIT.shouldEnableCdcForDatabase` | Done: logging through 2.18; capture through 2.2. A startup query of `LOGARCHMETH1` was not added: `db2ReadLog` already refuses with SQL2651N, before any record |
| 2.2 | Table without `DATA CAPTURE CHANGES` gives a clear error, not silence | I | N | Done: startup stops listing the tables the filter lets through that have `DATA CAPTURE NONE`, outside `SYS*` unless asked for (`decode::tables_without_data_capture_that_the_filter_lets_through_are_reported`, `e2e_cdc::a_table_without_data_capture_stops_startup_unless_excluded`) |
| 2.3 | Read from the current end of log, then see a new insert | I | D `Db2ConnectorIT` (streaming basics) | Done: `e2e_cdc::sql_to_json` |
| 2.4 | Read across an archived log file (force `ARCHIVE LOG` mid-test) | I | N | Done: `e2e_cdc::sql_to_json`, while running and while stopped |
| 2.5 | Buffer too small for one record is reported, not truncated | U | N | Done: `parser::a_record_cut_off_by_the_end_of_the_buffer_is_an_error_after_the_whole_ones`; what `db2ReadLog` returns for a too-small buffer is 2.11 |
| 2.6 | Unknown record type stops with its position and type | U | N (delivery rule) | Decide: unknown record types are ignored by design; unknown row formats stop (`parser::an_unknown_row_format_is_not_mistaken_for_bookkeeping`), and so do unknown DMS functions, as `unknown_record` gaps (`parser::an_unknown_dms_function_is_a_gap_in_its_table`) |
| 2.7 | Truncated / malformed record bytes stop with an error, no panic | U (fuzz-style) | N (delivery rule) | Done: `parser::truncation_at_any_byte_is_an_error_not_a_panic` |
| 2.8 | Decode the 40-byte log manager header, and the 56/64-byte compensation headers, from captured fixtures | U | W [H] | Done: `header::the_body_starts_after_a_header_sized_by_type_and_flags`, `header::a_record_shorter_than_its_header_is_malformed`, and every replay test |
| 2.9 | With `DB2READLOG_FILTER_ON`, parse the `db2ReadLogFilterData` prefix (two LRIs, real length, sqlcode) on every record | U | W [A] | Partial: parsed on every replayed record; no dedicated test |
| 2.10 | Non-zero sqlcode in a record's filter data stops with LRI and code; SQL0204N is permanent, others are retried | U | W [A], [J65248] | Partial: row changes with an sqlcode become a `dictionary` gap (`parser`, `replay::a_row_whose_dictionary_is_gone_stops_until_allowed`); in a dropped table they are skipped (`replay::a_dropped_compressed_table_is_skipped_like_any_dropped_table`). Other records with an sqlcode stop (`parser::decompression_failure_is_reported`); no retry split |
| 2.11 | Buffer too small gives a typed SQL2650N error, never treated as end of log | I | W [505803] | Partial: config refuses a buffer under 64 KiB, and the largest record seen is 32,840 bytes (a logged CLOB, written in 32 KB pieces; see `log-format.md`). A read that returns nothing without moving or reaching the end stops instead of looping (`pipeline::a_read_that_returns_nothing_and_does_not_move_is_an_error`). What Db2 returns for a buffer smaller than a record is untested, since config cannot ask for one |
| 2.12 | `SQLU_RLOG_READ_TO_CURRENT` means poll again, not "transactions complete" | I | W [A], [PI41630] | Done: `pipeline::reaching_the_end_of_the_log_leaves_open_transactions_open`; live, the open-transaction restart in `e2e_cdc::sql_to_json` |
| 2.13 | Archived log missing (SQL1273N / SQL2657N): stop naming position and file; saved position unchanged | I | W [2657], [3286173] | Partial: SQL2657N (`e2e_cdc::a_saved_position_whose_log_is_gone_stops_and_keeps_the_checkpoint`); SQL1273N not produced |
| 2.14 | Read from an old LRI after several `ARCHIVE LOG` runs succeeds  | I | W [A] | Done: `e2e_cdc::records_whose_log_file_is_only_in_the_archive_are_read` reads a change whose file is only in the archive path. `db2ReadLog` fetches it itself |
| 2.15 | Table without `DATA CAPTURE CHANGES` produces no records with the filter on | I | W [R] | Done: `replay::turning_data_capture_off_stops_until_allowed` |
| 2.16 | With the filter off, an undocumented record type stops the reader instead of being guessed at | I | W [A] | N/A: db2json always reads with `DB2READLOG_FILTER_ON`. Unknown record types with the filter on are 2.6 |
| 2.17 | Session ends with COMMIT/ROLLBACK after reading, so disconnect doesn't raise SQL0428N | I | W [A] | Done: `Client` rolls back before disconnecting and warns if either fails (`e2e_cdc::reading_the_log_ends_with_a_clean_disconnect`). On 12.1.6 the disconnect also succeeded without the rollback, so the test cannot fail today |
| 2.18 | Database without LOGARCHMETH1/2 set is refused at startup with a clear message | I | W [A] | Done: `e2e_cdc::a_database_with_circular_logging_is_refused_at_startup`, on database `NOARCH`, which the test creates |

## 3. Row changes

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 3.1 | INSERT emits one create event with all columns | I | D `Db2ConnectorIT` (`INSERT INTO tablea`) | Done: `e2e_cdc::sql_to_json`, `replay::every_type_decodes` |
| 3.2 | UPDATE emits before and after images | I | D `Db2ConnectorIT` | Done: `e2e_cdc::sql_to_json`, `replay::value_compression` |
| 3.3 | DELETE emits one delete event with the before image | I | D `deleteWithoutTombstone` | Done: `e2e_cdc::sql_to_json` |
| 3.4 | Multi-row DELETE (`DELETE FROM tableB`) emits one event per row | I | D `deleteWithoutTombstone` | Done: `replay::rows_larger_than_a_page_flag_the_columns_stored_elsewhere` (`DELETE FROM F_EXTENDED`) |
| 3.5 | Primary-key UPDATE (`SET id=100 WHERE id=1`) is reported so receivers can tell old key from new | I | D `updatePrimaryKey` | Done: `replay::a_primary_key_update_shows_the_old_key_and_the_new` (one UPDATE with both keys) |
| 3.6 | Table without a primary key still emits usable events | I | D `shouldRewriteIdentityKey` (reverse case) | Done: fixture tables have no primary key |
| 3.7 | `GENERATED ALWAYS AS IDENTITY` column values are captured | I | D `inventory.sql` | Done: `replay::generated_identity_values_are_captured` |
| 3.8 | Changes that cascade through foreign keys are captured | I | D `inventory.sql` | Done: `replay::changes_made_by_a_cascading_delete_arrive_with_the_delete` (`ON DELETE CASCADE` and `SET NULL`) |
| 3.9 | TRUNCATE / `ALTER TABLE ... ACTIVATE NOT LOGGED INITIALLY WITH EMPTY TABLE` stops or is reported, never silently ignored | I | N | Done: TRUNCATE (`replay::columns_missing_from_an_old_row_are_flagged_not_guessed`); NOT LOGGED INITIALLY stops (`replay::not_logged_initially_stops_at_creation_and_at_activation`) |
| 3.10 | `LOAD` on a captured table is detected and reported | I | N | Done: `replay::load_stops_at_the_start_of_the_load`, `replay::db2_11_5_reports_the_same_gaps`, `cli::a_data_gap_exits_with_status_3_and_names_the_rule_that_allows_it`, `e2e_cdc::sql_to_json`; only `LOAD ... INSERT` in a fixture. REPLACE, failed, forced and terminated loads examined ad hoc (`docs/load-resync.md`), not yet in a fixture |
| 3.11 | Insert (DMS 162), delete (161) and update (163) records decode from real fixtures | U | W [D] | Done: replay tests |
| 3.12 | Update whose after-image is in the preceding insert record (flags 0x02/0x04, row moved or changed length) gives one update event | I | W [D] | Done: `replay::rows_that_move_between_pages`, `decode::a_row_that_outgrows_its_page_is_one_update` |
| 3.13 | Update logged as delete + insert (flag 0x8000, e.g. partitioning-key change on a range-partitioned table) | I | W [D], DBZ-9007 | Done: `replay::moving_a_row_to_another_range_partition_is_a_delete_and_an_insert`, `replay::mdc_update_of_the_dimension_is_a_delete_and_an_insert` |
| 3.14 | Update that grows a row past the page (overflow) gives one correct event | I | W DBZ-9007 | Done: `replay::rows_that_move_between_pages`, `replay::rows_larger_than_a_page_flag_the_columns_stored_elsewhere` |
| 3.15 | `INSERT ... SELECT` (multi-record insert, 167) gives N events | I | W [D] | Partial: hand-built bytes only (`parser::multi_insert_yields_every_row`). Db2 12.1 logs `INSERT ... SELECT` as one 162 per row, also into an `APPEND ON` table (`replay::insert_from_a_select_logs_one_insert_per_row`); no workload has made it write a 167 |
| 3.16 | First insert into a new MDC cell (insert to empty page, 165) and the matching delete (164) | I | W [D] | Done: `replay::mdc_update_of_the_dimension_is_a_delete_and_an_insert`; both undone (131, 166) in `savepoint::mdc_changes_are_undone` |
| 3.17 | `LOAD INSERT` writes load start (0x004A) with no row records: stop or flag resync | I | W [H], [U] | Done: `replay::load_stops_at_the_start_of_the_load`, `parser::a_load_record_with_an_unknown_tag_is_malformed`, `tx_buffer::a_gap_survives_being_spilled_to_disk`. Resync by SELECT explored in `docs/load-resync.md`, not built |
| 3.18 | `ACTIVATE NOT LOGGED INITIALLY` + inserts (DOM 12): stop with an error | I | W [D], [PM56338] | Done: `replay::not_logged_initially_stops_at_creation_and_at_activation`, `replay::rows_inserted_where_a_not_logged_table_was_created_are_a_gap`, `replay::db2_11_5_reports_the_same_gaps` |
| 3.19 | `TRUNCATE TABLE ... IMMEDIATE` and `IMPORT ... REPLACE` (DOM 11): explicit truncate event or stop. Truncate can't be rolled back | I | W [D], [TRUNC] | Done: `replay::columns_missing_from_an_old_row_are_flagged_not_guessed`, `e2e_cdc::sql_to_json`; one whose transaction rolls back is emitted, since Db2 does not undo it (`wal2json::a_truncate_outlives_the_rollback_of_its_transaction`). IMPORT REPLACE writes the same DOM 11 (ad-hoc capture, no test) |
| 3.20 | `REORG TABLE` (DOM 35) emits nothing and doesn't break later decoding | I | W [D] | Done: `e2e_cdc::sql_to_json` |
| 3.21 | Create and drop table (DOM 101 / 4) emit no row events | I | W [D] | Done: CREATE TABLE in every capture; DROP TABLE in `replay::a_dropped_compressed_table_is_skipped_like_any_dropped_table` |
| 3.22 | Range partition attach/detach (update partition state, 137): stop or handle | I | W [D] | Done: attach and detach are captured (`db2-12.1-alter`). Both log a 122 that marks the object altered, and their 137 comes in an ignored `0x0055` record (`replay::attaching_and_detaching_a_partition_marks_its_object_altered`); live, changes made through the partitioned table carry its name (`e2e_cdc::a_reader_that_keeps_up_follows_recreated_tables_and_moved_partitions`). Behind the log, rows from before the move have their own definition, or stop (7.10) |
| 3.23 | Rows changed by triggers, RI cascades, MQT refresh, temporal history and SET INTEGRITY (IUD flags) are tagged or filtered by a stated rule | I | W [D] | Done. Rule: they are ordinary changes in the statement's transaction, emitted untagged. Trigger, history and MQT refresh in `db2-12.1-derived` (`replay::rows_a_trigger_writes_are_ordinary_changes_in_the_statements_transaction`, `replay::system_period_history_rows_are_ordinary_inserts`, `replay::an_mqt_refresh_is_ordinary_deletes_and_inserts`); cascades in `replay` on `db2-12.1-keys`. The DMS flags that tell them apart are in `log-format.md`. SET INTEGRITY not captured |
| 3.24 | Partial update records carrying only changed bytes: decoder stops if one is met *(unconfirmed that 11.5 writes them)* | U | W | N/A for now: IBM's data manager page (checked 2026-12-15) lists no such record; 163 always carries full before and after images. Revisit if a capture shows an unknown DMS function |

## 4. Transactions

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 4.1 | Changes are held until COMMIT, then all emitted in log order | I | D `TransactionMetadataIT.transactionMetadata` | Done: `e2e_cdc::sql_to_json`, `tx_buffer::interleaved_transactions_come_out_in_commit_order` |
| 4.2 | ROLLBACK discards every change of that transaction | I | N (delivery rule) | Done: `tx_buffer::rollback_discards_everything`, `replay::savepoint_and_transaction_rollbacks_leave_no_trace` |
| 4.3 | ROLLBACK TO SAVEPOINT discards only the changes after the savepoint | I | N | Done: `tx_buffer::rollback_to_savepoint_discards_only_what_followed_it`, `replay::savepoint_and_transaction_rollbacks_leave_no_trace`; on MDC, partitioned, value- and row-compressed tables, and rows larger than a page: `savepoint`, and the `savepoint` case of `scripts/matrix.py` |
| 4.4 | Two interleaved transactions on different connections come out per commit order | I | N | Done: `replay::a_transaction_from_a_second_connection_that_commits_first_comes_first`; with 4 to 6 sessions at once: `scripts/random_workload.py` |
| 4.5 | One transaction touching two tables keeps both tables' changes together | I | D `TransactionMetadataIT` (tablea + tableb) | Done: `replay::one_transaction_across_two_tables` |
| 4.6 | Each event carries a transaction ID and commit time | I | D `Db2ConnectionIT.shouldReturnCommitTimestampFromUow` | Done: `replay::metadata_identifies_the_change` |
| 4.7 | Missing commit time falls back with a clear rule (not silently "now") | U | D `shouldFallBackToCurrentTimestampWhenUowRowMissing` | Done: `parser::a_commit_without_its_time_is_an_error` |
| 4.8 | Large transaction (e.g. 100k rows) does not exhaust memory or decides a limit clearly | I | N | Partial: `tx_buffer::spilled_rows_survive_the_round_trip`, `savepoint::a_transaction_on_disk_gives_the_same_events_as_one_in_memory` (every capture), and live with a 4 KiB threshold (`scripts/matrix.py`, `savepoint`). Live, with 128 MB of memory for a 100,000-row transaction, part of it undone, and another rolled back: `scripts/large_transaction.py`. Multi-gigabyte not tried |
| 4.9 | Rollback writes CLRs (0x0043) with undo records (110/111/112…) and abort 0x0041; each undo cancels its buffered change | U + I | W [H], [D] | Done: `replay::savepoint_and_transaction_rollbacks_leave_no_trace`, `parser::multi_insert_is_undone_in_reverse`. An undo that matches no change stops, unless it is of a change from before the start: `savepoint::any_undone_change_missing_from_the_log_is_noticed`, `savepoint::starting_anywhere_in_the_log_never_mistakes_an_undo_for_an_unmatched_one`, `savepoint::an_unmatched_undo_stops_only_for_a_table_that_is_emitted` |
| 4.10 | Normal commit 0x0084 and heuristic commit 0x0087 both release the transaction; heuristic abort 0x0049 discards | U | W [H], [T] | Done (hand-built): `tx_buffer::every_kind_of_commit_releases_the_transaction`, `tx_buffer::heuristic_abort_discards_everything` |
| 4.11 | XA prepare (0x007C) then commit: changes stay buffered until the commit record | I | W [H], [T] | Partial (hand-built): `tx_buffer::a_prepared_transaction_waits_for_its_commit`; no XA capture |
| 4.12 | Local/global pending list records (0x008A / 0x0051) at commit don't cause a double emit *(unconfirmed)* | U | W [T] | Partial (hand-built): `tx_buffer::a_pending_list_after_a_commit_does_not_emit_twice` |
| 4.13 | Subtransaction records (0x0046) tie their changes back to the parent transaction *(unconfirmed how)* | U | W [T] | Missing: IBM gives the type but no layout, and no capture has one; needs a workload that produces it |
| 4.14 | Singular-transaction flag (0x0010): changes with no commit/abort follow-up are handled by a stated rule | U | W [H] | Done (hand-built): rule is stop. `parser::a_singular_transaction_change_stops_with_its_position`, `parser::a_singular_flag_on_a_record_we_ignore_changes_nothing`; flag never captured |
| 4.15 | Backout free, application info, timestamp and topology records are ignored without error | U | W [H], [T] | Partial (hand-built): `tx_buffer::records_we_do_not_use_change_nothing` |
| 4.16 | Interleaved transactions committed in reverse start order: events grouped per transaction, in commit order | I | W DBZ-1052 | Partial: `replay::a_transaction_from_a_second_connection_that_commits_first_comes_first`; with 4 to 6 sessions at once: `scripts/random_workload.py` |

## 5. Restart and saved position

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 5.1 | Stop and restart: no event lost, duplicates only with the same ID | I | D `verifyOffsets` | Done: `e2e_cdc::sql_to_json`, `pipeline::undelivered_events_are_sent_again` |
| 5.2 | Restart in the middle of an open transaction: the whole transaction arrives after restart | I | D `restartInTheMiddleOfTx` | Done: `pipeline::restart_keeps_a_transaction_that_was_open_at_the_checkpoint`, `e2e_cdc::sql_to_json` |
| 5.3 | Restart right after a completed transaction: nothing replayed past it | I | D `restartInTheMiddleOfTxAfterCompletedTx` | Done: `pipeline::restart_keeps_a_transaction_that_was_open_at_the_checkpoint` (third run) |
| 5.4 | Restart in the middle of a primary-key update | I | D `updatePrimaryKeyWithRestartInMiddle` | Done: `replay::restart::a_restart_in_the_middle_of_a_primary_key_update_sends_all_of_it_again` runs the pipeline over `db2-12.1-derived` with a receiver that fails after the first of three key updates |
| 5.5 | Saved position never passes the first record of the oldest open transaction | U + I | N (delivery rule) | Done: `tx_buffer::resume_point_is_the_oldest_open_transaction` |
| 5.6 | Crash between delivery and save: event resent with the same ID | I | N (delivery rule) | Done: `pipeline::events_sent_again_after_a_lost_checkpoint_are_identical` |
| 5.7 | Corrupt or missing saved position gives a clear error | U | N | Done: `checkpoint::refuses_a_corrupt_or_foreign_checkpoint`, `checkpoint::a_checkpoint_from_another_version_is_refused`, `checkpoint::a_checkpoint_with_a_type_2_position_is_refused` |
| 5.8 | Stop after a time limit / stop position returns only events in range | I | D `shouldOnlyGetRecordsWithinDuration` | N/A: db2json has no stop position or time limit; it reads until stopped |
| 5.9 | Resume reads from our own saved position, never from DB-side state | I | W DBZ-2591 | Done: positions come only from `checkpoint` |
| 5.10 | Saved position whose log was pruned: clear error naming the position, no silent jump forward | I | W DBZ-9470/7765 | Done: `e2e_cdc::a_saved_position_whose_log_is_gone_stops_and_keeps_the_checkpoint` |
| 5.11 | Reported log-retention point is min(saved position, first record of oldest open transaction) | U | W [JR62800] | Partial: `tx_buffer::resume_point_is_the_oldest_open_transaction` |

## 6. Table filters and names

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 6.1 | Include list: only listed tables emit events | I | D `testTableIncludeList` | Done: `decode::filter_matches_whole_schemas_and_single_tables`, `replay::a_table_left_out_of_the_filter_emits_nothing` |
| 6.2 | Exclude list: excluded tables emit nothing | I | D `testTableExcludeList` | Done: `EXCLUDE_TABLES`; `decode::excluded_tables_are_left_out_even_when_included`, `config::exclude_tables_comes_from_a_flag_or_the_file`, `cli::excluded_tables_emit_nothing_and_their_gaps_do_not_stop_us` |
| 6.3 | Filter that matches no table warns at startup | I | D `testEmptySchemaWarningAfterApplyingFilters` | Done: `decode::patterns_that_match_no_table_are_reported`; the startup warning in `main.rs` was checked by hand against the container, with no automated test |
| 6.4 | Case-sensitive schema and table names (`"testSchema"."tablea"`) | I | D `Db2CaseSensitiveObjectIT.testCaseSensitiveSchemaAndTable` | Done: `replay::quoted_names_keep_their_case` |
| 6.5 | Table ID (schema + name) is on every event | U | D `SourceInfoTest.tableIdIsPresent` | Done: `replay::metadata_identifies_the_change` |
| 6.6 | Log records for system/catalog tables are skipped by rule, not by guessing | I | N | Done: Db2's filter returns no catalog changes, since catalog tables never have DATA CAPTURE CHANGES; no capture, DDL included, has one (`replay::no_capture_has_a_change_to_a_catalog_table`). The startup check (2.2) leaves out `SYS*` schemas unless `TABLES` names them |
| 6.7 | `RENAME TABLE` (122, no names logged): name re-read from the catalog; later events carry the new name | I | W [D] | Done: 122 marks the table altered (`replay::a_rename_is_logged_and_marks_the_table_altered`); live, an event after a rename of a cached table carries the new name (`e2e_cdc::sql_to_json`) |
| 6.8 | Change a table, then DROP it before the reader catches up: clear stop or handled lookup, no panic | I | W DBZ-6485/4013 | Done: with the definition known, the changes are emitted (`history::rows_not_read_before_the_change_are_decoded_from_the_saved_history`, `e2e_cdc::rows_keep_the_definition_they_were_written_with`); never seen, they are skipped with a warning (`pipeline::changes_to_a_table_that_no_longer_exists_are_skipped`, `pipeline::a_gap_in_a_table_that_no_longer_exists_does_not_stop_us`) |

## 7. Schema changes

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 7.1 | `ALTER TABLE ADD COLUMN` mid-stream: rows before and after decode with the right column list | I | D `SchemaHistoryTopicIT.snapshotSchemaChanges` | Done: `replay::columns_missing_from_an_old_row_are_flagged_not_guessed`, `replay::one_transaction_across_two_tables`, `e2e_cdc::sql_to_json` |
| 7.2 | `ALTER COLUMN` type change / `DROP COLUMN` + `REORG`: decode correctly or stop | I | N | Done: `history::a_reader_that_keeps_up_decodes_every_row_as_it_was_written`, `history::rows_not_read_before_the_change_are_decoded_from_the_saved_history`, and live in `e2e_cdc::sql_to_json`. With the definition lost it stops naming the table and the position of the change (`replay::a_row_from_before_a_dropped_column_stops_when_read_behind_the_log`) |
| 7.3 | Table metadata is not re-read on every row | I | D `shouldNotAppendSchemaHistoryForEveryDataChange` | Done: `pipeline::table_definitions_are_loaded_once` |
| 7.4 | Drop and recreate a table with the same name: old and new rows decoded with their own layouts, through the schema history (7.10) | I | N | Done: Db2 gives the new table the old one's table ID. `history::rows_not_read_before_the_change_are_decoded_from_the_saved_history` (`H_SAME`), `replay::a_recreated_table_reuses_the_table_id_and_both_ddl_records_mark_it_altered`, `e2e_cdc::a_reader_that_keeps_up_follows_recreated_tables_and_moved_partitions`; lost definitions stop (`replay::a_row_from_a_dropped_table_stops_instead_of_meeting_its_successor`) |
| 7.5 | Add/drop column records (102 / 169) and table structure version (171) refresh the descriptor | I | W [D], DBZ-4990/4878 | Partial: ADD COLUMN (102) and DROP COLUMN (169, `db2-12.1-alter`) captured, both mark the table altered; 171 always follows a 169 or 113 and is ignored, on 12.1 hidden by the filter and on 11.5.9 not (`replay::a_row_layout_version_never_stands_alone`, `replay::db2_11_5_shows_the_row_layout_version_that_12_1_hides`) |
| 7.6 | `ALTER COLUMN SET DATA TYPE` (113) then rows: decode with the new type. Also with db2json behind the log, so rows from before the ALTER meet the new catalog definition: decode them with the type in force at their LRI, from the schema history (7.10); until it exists, stop or flag, never decode them with the new type | I | W [D] | Done: `replay::rows_written_after_a_column_type_change_decode_with_the_new_type`, and `H_TYPE` (INT, REAL, DOUBLE) in `tests/history.rs` |
| 7.7 | ALTER on an excluded table, later included: decoding still correct. Rows logged before the ALTER and read after the table is included must be decoded with the definition from the schema history (7.10), not the new one | I | W DBZ-6070 | Done: every table is in the history, whatever the filter (`history::a_table_included_later_has_its_definitions_from_before`) |
| 7.8 | `ALTER TABLE ... DATA CAPTURE NONE` (124, propagation bit cleared): stop with an error. Reported as only logging a warning and reading on: confirm the stop holds live, that the warning appears only when `IGNORE_GAPS` allows the gap, and cover a table that already has `DATA CAPTURE NONE` at start (2.2) | I | W [D] | Partial: `replay::turning_data_capture_off_stops_until_allowed`, `parser::turning_data_capture_off_is_noticed`; startup check through 2.2; no live test of the ALTER |
| 7.9 | `ALTER TABLE ... VALUE COMPRESSION` mid-stream (124 bit 0x10): rows before and after decode, in both orders: caught up, and behind the log so old-format rows are read while the catalog already says VALUE COMPRESSION | I | W [D] | Done: `replay::rows_decode_across_value_compression_switched_on_and_off`. Each row's format byte decides and the catalog keeps no compression flag, so the order does not matter; the capture's catalog is from after `DEACTIVATE` |
| 7.10 | Schema history: keep a history of each table's layout, keyed by table and log position, built from DDL records (102, 113, 169, 171, DOM 4/101) and catalog snapshots taken when they are met. Decode each row with the layout in force at its LRI. Behind the log, `DROP COLUMN` (+ `REORG`), `SET DATA TYPE` and drop-and-recreate all decode correctly. A definition replaced before it was seen is lost: work it out from the next one if that is certain, otherwise stop naming the table and the position | I | N, D `SchemaHistoryTopicIT` | Done: `tests/history.rs` over `db2-12.1-history`, `e2e_cdc::rows_keep_the_definition_they_were_written_with`, and unit tests in `history.rs`. No test with a transaction that is open while the history is first built |
| 7.11 | A change that keeps the table's physical layout (e.g. `SET DATA TYPE` between same-width types, column rename, drop and recreate with the same shape) while behind the log decodes with the definition in force at the row's LRI, through the schema history (7.10). If that is lost, stop | I | N | Done: every table in `db2-12.1-history` keeps its row width. `RENAME COLUMN` is not in the filtered log at all, so changes are looked for in the unfiltered one (`log-format.md`, "Definition changes"). `replay` has no unfiltered log and cannot see a rename |
| 7.12 | The schema history is saved with the checkpoint, so a restart behind the log keeps the layouts it needs | I | N | Done: `history::rows_from_before_a_change_made_while_stopped_keep_their_definition`, `history::a_saved_history_is_the_same_when_resumed_and_forgets_what_is_done`, `history::a_history_that_does_not_fit_is_refused` |
| 7.13 | A start position older than the first entry in the schema history stops with an error; never fall back to the live catalog for it | U | N | Done: `history::a_checkpoint_older_than_the_history_is_refused`. With no history yet, one is built from the catalog but used for older rows only where the log shows no change since (`history::a_first_start_in_the_past_never_uses_a_later_definition`) |

## 8. Data types

One integration test per type: insert a known value, capture the real log record
as a fixture, then a unit test decodes the fixture to the known JSON value.

| # | Type(s) | Source | Status |
|---|---------|--------|---|
| 8.1 | SMALLINT, INTEGER, BIGINT (incl. min/max, negative) | D `AbstractDb2DefaultValueIT.shouldHandleNumericDefaultTypes` | Done: `replay::values_at_the_limits_of_their_types` |
| 8.2 | DECIMAL / NUMERIC: precision, scale 0, partial scale, `decimal(18,8)` zero, negative | D `Db2DefaultValueConverterTest.*`, `dt_table` | Done: `replay::values_at_the_limits_of_their_types`, `dms_row::decimals_keep_their_scale_and_sign` |
| 8.3 | DECFLOAT, DECFLOAT(16), DECFLOAT(34), incl. NaN/Infinity | D `DatatypesFromSnapshotIT.numericTypes*` | Done: `replay::signaling_and_negative_nan_are_kept`, `dms_row::decfloat_matches_db2` |
| 8.4 | REAL, DOUBLE, FLOAT(10) | D `shouldHandleFloatPointDefaultTypes`, `dt_table` | Done: `replay::every_type_decodes`, `replay::alias_and_wide_types_decode` |
| 8.5 | BOOLEAN | D `shouldHandleBooleanDefaultTypes` | Done: `replay::every_type_decodes`, `dms_row::a_boolean_is_zero_or_one` |
| 8.6 | CHAR (trailing pad), VARCHAR, NCHAR, NVARCHAR, non-ASCII text | D `shouldHandleCharacterDefaultTypes` | Done: `replay::every_type_decodes`, `replay::alias_and_wide_types_decode` |
| 8.7 | GRAPHIC / VARGRAPHIC | N | Done: `replay::every_type_decodes`, `replay::codeunits32_columns_are_padded_to_characters` |
| 8.8 | DATE, TIME, TIMESTAMP (precision 0-12), DATETIME | D `shouldHandleDateTimeDefaultTypes` | Done: `replay::every_type_decodes`, `replay::every_timestamp_precision_keeps_its_digits_at_both_ends_of_the_calendar` (precisions 0, 1, 3, 6, 7, 9, 11, 12). Db2 has no DATETIME |
| 8.9 | BINARY / VARBINARY / CHAR FOR BIT DATA | N | Done: `replay::every_type_decodes`, `replay::alias_and_wide_types_decode` |
| 8.10 | CLOB, DBCLOB, BLOB: inline vs. out-of-row; decide value vs. placeholder | D `Db2LobDatatypesIT.lobTypesCapturedInSnapshotAndPlaceholderWhileStreaming` | Done: `replay::lobs_stored_outside_the_row_are_flagged` |
| 8.11 | XML | N | Done: `replay::xml_is_flagged_not_decoded` |
| 8.12 | NULL in every type; NOT NULL WITH DEFAULT columns | D `Db2DefaultValueConverterTest.shouldHandleNullDefaultValue` | Done: `replay::every_type_decodes`, `replay::columns_filled_by_their_default_show_the_default` |
| 8.13 | Column added with a DEFAULT after rows existed: old rows show the default | D `Db2OfflineDefaultValueIT`, `ZZZDb2OnlineDefaultValueIT` | Done, by flagging: `replay::columns_missing_from_an_old_row_are_flagged_not_guessed` |
| 8.14 | VALUE COMPRESSION / row compression tables | N | Done: `replay::value_compression`, `replay::row_compression` |
| 8.15 | Source column type name carried in event metadata | D `shouldPropagateSourceTypeByDatatype` | Missing |
| 8.16 | Standard row format: null byte, variable-column offset/length, out-of-row bit 0x8000 | W [D] | Done: replay tests |
| 8.17 | VALUE COMPRESSION row format: NULL (0x01) vs compressed system default (0x80) | W [D] | Done: `replay::value_compression`, `replay::value_compression_with_more_types` |
| 8.18 | Row-compressed table (`COMPRESS YES`, REORG to build dictionary): decompressed image, sqlcode 0 | W [A] | Done: `replay::row_compression`, `replay::row_compression_with_more_types` |
| 8.19 | Dictionary rebuilt (`REORG ... RESETDICTIONARY`) while reader paused: old rows still decode | W [TRB], [J65248] | Done: `replay::rows_compressed_with_the_previous_dictionary_still_decode` |
| 8.20 | Dictionary rebuilt twice while paused: stop naming position and table, no guessed data | W [TRB] | Done: `replay::a_row_whose_dictionary_is_gone_stops_until_allowed`, `replay::a_lost_dictionary_in_a_table_we_do_not_emit_does_not_stop_us`; no live test |
| 8.21 | Inline LOB (`INLINE LENGTH`): 0x69 header and 0x80 empty value | W [D] | Done: `replay::lobs_stored_outside_the_row_are_flagged` |
| 8.22 | Out-of-row LOB (start of out-of-row data, 211) with LOB records following, or none: value or clear stop | W [D], [R] | Partial: flagged as unavailable; LOB records not followed; undoing one (212) is `savepoint::changes_to_lobs_stored_outside_the_row_are_undone` |
| 8.23 | `NOT LOGGED` LOB column: data absent, so stop or flag, never emit a wrong value | W Debezium docs | Done: a value stored in the row is logged and decodes; a longer one is flagged like any LOB stored outside the row (`replay::not_logged_lobs_stored_in_the_row_decode_and_others_are_flagged`) |
| 8.24 | TIMESTAMP(0), (6), (12) at years 0001 and 9999: no rounding, no null | W Debezium docs | Done: `replay::every_timestamp_precision_keeps_its_digits_at_both_ends_of_the_calendar`, `replay::values_at_the_limits_of_their_types` |
| 8.25 | DECFLOAT NaN, Infinity, -0, extreme exponents; DECIMAL(31,x) | W DBZ-7362 | Done: `replay::values_at_the_limits_of_their_types`, `dms_row::decfloat_keeps_the_sign_of_zero_and_infinity` |
| 8.26 | Non-ASCII and supplementary characters in GRAPHIC/DBCLOB as UTF-8 | W Debezium docs | Done: `replay::characters_outside_the_basic_plane_survive_every_text_type` (VARCHAR, NVARCHAR, GRAPHIC, VARGRAPHIC, inline DBCLOB) |

## 9. Event shape and IDs

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 9.1 | Event ID is built from the log position and is the same on resend | U | N (delivery rule) | Done: `pipeline::events_sent_again_after_a_lost_checkpoint_are_identical` |
| 9.2 | Event carries tool version and source name | U | D `SourceInfoTest.versionIsPresent`, `connectorIsPresent`, `serverNameIsPresent` | Done: `metadata.source_version`; `replay::metadata_identifies_the_change`, `event::the_json_shape_does_not_change`, `e2e_cdc::sql_to_json` |
| 9.3 | Event carries commit timestamp | U | D `SourceInfoTest.timestampIsPresent` | Done: `replay::metadata_identifies_the_change` |
| 9.4 | JSON shape matches the agreed schema (golden file) | U | D `SourceInfoTest.schemaIsCorrect` | Done: `event::the_json_shape_does_not_change` |
| 9.5 | Column masking / truncation, if we add it | I | D `shouldConsumeEventsWithMaskedAndTruncatedColumns` (optional) | N/A: no masking |

## 10. HTTP delivery (mock sink)

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 10.1 | 2xx: position saved after the batch, not before | I | N | Done: `pipeline::the_checkpoint_moves_only_after_the_sink_accepts`, `pipeline::undelivered_events_are_sent_again` |
| 10.2 | 503 then 200: one delivery, correct saved position | I | N (`CLAUDE.md` example) | Done: `http::retries_until_accepted`, `e2e_cdc::sql_to_json` |
| 10.3 | 429, 500, timeout, connection refused: retried with backoff | I | N | Done: `http::retries_until_accepted`, `http::server_errors_and_request_timeouts_are_retried`, `http::an_unreachable_receiver_is_retried_then_given_up` |
| 10.4 | 400 / 401 / 404: stop with a clear error, position not saved | I | N | Done: `http::does_not_retry_a_rejection`, `pipeline::a_failed_sink_stops_decoding` |
| 10.5 | Endpoint down for a long time: no batch skipped, no unbounded memory | I | N | Done: `pipeline::a_stalled_sink_stops_reading_instead_of_filling_memory`, `pipeline::undelivered_events_are_sent_again`; no live outage |
| 10.6 | Logs contain no row data or credentials (assert on captured log output) | I | N | Partial: credentials (`http::credentials_in_the_url_stay_out_of_errors`, `config::secrets_do_not_print`); gap warnings carry no row data (`cli::an_allowed_gap_is_logged_without_row_data`); other logs not checked |

## 11. Topologies

These need more than the single-member container: DPF runs as a multi-partition instance in
Docker (11.5); pureScale needs a real cluster.

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 11.1 | DPF: read each database partition's log and merge them in commit order, linking a transaction's parts by MPP / global transaction ID. A transaction across partitions comes out once, in order. The checkpoint holds a position per partition | I | W [A], [T] | Missing |
| 11.2 | pureScale: merge the members' log streams in LRI (LSO) order. The checkpoint restarts every member without loss. Covers a member added or stopped while reading *(unconfirmed whether TIDs repeat across members, whether type 1 LRIs keep increasing through the merge, and whether a transaction's records, including those written during member crash recovery, stay in its member's stream; see `log-format.md`)* | I | W [A] | Partial: hand-built streams only (`pipeline::purescale_restart_redelivers_nothing_and_loses_nothing`, `tx_buffer::same_tid_on_two_streams_are_separate_transactions`, `tx_buffer::commit_on_one_stream_leaves_the_other_open`, `topology::*`, `parser::the_log_stream_comes_from_the_type_2_lri`); no cluster capture; members added or stopped untested |
| 11.3 | HADR: detect standby and refuse; position survives a takeover *(unconfirmed)* | I | W | Missing |
| 11.4 | A slow or stalled partition holds back the merged output and the checkpoint; later events from other partitions never pass it. On pureScale the merge happens inside `db2ReadLog`, so this concerns DPF | U | N | Missing |
| 11.5 | Test setup: a multi-partition DPF instance in Docker for 11.1 and 11.4; pureScale (11.2) is tested on an external cluster or with *hand-built* streams | I | N | Missing |

## 12. Db2 versions and log formats

| # | Test | Kind | Source | Status |
|---|------|------|--------|---|
| 12.1 | Version matrix: each supported version (11.1, 11.5.x, 12.1.x) has a capture fixture (`tests/fixtures/db2-<ver>`) of the same workload that replays to the same events | I | N | Partial: 12.1 full workload; 11.5.9 gaps only |
| 12.2 | Record layouts that differ by version are chosen from the log's version or record flags, never guessed; each difference is recorded in `docs/log-format.md` | U | W [R] | Missing |
| 12.3 | A Db2 version or record layout never captured stops with an error naming the version, never decoded with an older version's layout | U | N | Missing |
| 12.4 | Each new Db2 fix pack or mod pack: re-capture `workload.sql`, diff a full replay against the previous release, and only then add it to the supported list in the README | I | N | Missing |
| 12.5 | Records written before an in-place Db2 upgrade, read after it, still decode | I | N | Missing |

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
