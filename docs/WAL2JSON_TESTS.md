# Tests taken from wal2json

[wal2json](https://github.com/eulerto/wal2json) does for PostgreSQL what db2json does for Db2. This
lists what its regression tests (`sql/*.sql`) check and what its bug fixes hardened it against, and
where each is tested here. Read at commit `72f6d53`
(2026-10-09). wal2json is under the BSD 3-clause licence, © Euler Taveira de Oliveira. The scenarios are
reused; the SQL was written for Db2.

PostgreSQL decodes the log inside the server and hands the plugin whole rows. db2json decodes
the log's bytes itself. So some of wal2json's bugs cannot happen here, and some scenarios that
are easy there are the hard ones here.

**Covered** was tested before this list. **Added** is new with it: `wal2json::` is
`tests/wal2json.rs`, and *matrix* is the `wal2json` case of `scripts/matrix.py`, which compares a live run
with `tests/fixtures/db2-12.1-wal2json/live.jsonl`. **N/A** says why it does not apply.
**Open** is not tested. Other prefixes are as in `TEST_PLAN.md`.

## What it found

- **A rolled-back `TRUNCATE` was lost (fixed).** PostgreSQL undoes a `TRUNCATE`; Db2 does not, and the
  table stays empty after the `ROLLBACK`. db2json dropped it with the rest of the transaction,
  so receivers kept rows that were gone (4.4).
- **A filter pattern that could never match was accepted (fixed).** `*.TABLE` was read as a schema
  named `*`. In `EXCLUDE_TABLES` that emitted the table it was meant to hold back, with
  only a warning (6.5).

## 1. Names and values that need escaping

| # | wal2json | Case | Status |
|---|---|---|---|
| 1.1 | `insert1`; 003132b | Schema, table and column names with spaces, quotes, backslashes | Added: `wal2json::names_with_quotes_spaces_and_backslashes_survive` |
| 1.2 | `insert1` | Names that differ only in case stay apart | Covered for tables: `replay::quoted_names_keep_their_case`. Added for two columns of one table: `wal2json::names_with_quotes_spaces_and_backslashes_survive` |
| 1.3 | `specialvalue`; 003132b | Quotes, `\`, `/`, `\b \f \n \r \t`, `\u207F`, `\u967F`, and `\g \k`, which are not escapes | Added: `wal2json::control_characters_and_backslashes_in_text_survive`. Also NUL, which PostgreSQL text cannot hold and Db2's can, and U+2028, U+0085 and U+FEFF |
| 1.4 | 003132b (`\x` left alone unless it is a `bytea` prefix) | Text that looks like an escape, like JSON, or like `null` stays text | Added: same test |
| 1.5 | beb9293, 2e34ba0, 8600d48 | Every line is valid JSON | Added: `wal2json::every_event_is_one_line_whatever_its_text_holds` parses each line back and compares. `serde_json` writes all of it, so there is no stray comma to get wrong |
| 1.6 | `default`; c168889 | Default values holding quotes, backslashes and tabs | Added as values: `wal2json::an_explicit_null_is_not_replaced_by_the_default`. Events carry no default *expressions*, which is where that bug was |
| 1.7 | (not in wal2json) | Characters outside the BMP, and a database that is not UTF-8 | Covered: `replay::characters_outside_the_basic_plane_survive_every_text_type`, `replay::text_from_a_latin1_database_is_converted_to_utf8` |

## 2. Types and values

| # | wal2json | Case | Status |
|---|---|---|---|
| 2.1 | `insert1` | A row of each type | Covered: `replay::every_type_decodes`, `replay::alias_and_wide_types_decode` |
| 2.2 | `specialvalue` | Infinity, -Infinity and NaN | Covered for `DECFLOAT`, as text: `replay::signaling_and_negative_nan_are_kept`, `decfloat_keeps_the_sign_of_zero_and_infinity`. N/A for `REAL` and `DOUBLE`: Db2 refuses them (SQL0420N, SQL0413N) |
| 2.3 | `numeric_data_types_as_string` | Numbers keep their digits | Covered: decimals are text with their scale (`replay::values_at_the_limits_of_their_types`). Added: `wal2json::floats_keep_every_digit_their_type_holds` (smallest and largest, and a `REAL` not shown as a widened `DOUBLE`) |
| 2.4 | `specialvalue`, `default` | `NULL`, an empty string and blanks are three values | Added: `wal2json::control_characters_and_backslashes_in_text_survive` |
| 2.5 | `bytea` | A long binary value, whole, also in an update that does not touch it | Added: `wal2json::a_long_binary_value_is_whole_in_every_image` (18,000 bytes; also empty against null) |
| 2.6 | `default` | `DEFAULT VALUES`, and an explicit `NULL` where there is a default | Covered: `replay::columns_filled_by_their_default_show_the_default`. Added: `wal2json::an_explicit_null_is_not_replaced_by_the_default` |
| 2.7 | `include_domain_data_type`; 2e34ba0, c79a225, 665173c, 6f37a2f | Domains, with quoted and schema-qualified names | Covered: `replay::distinct_types_decode_as_their_source_type`. Added: `wal2json::types_of_the_same_name_in_two_schemas_are_not_confused`. Events carry no type names |
| 2.8 | `typmod`, `type_oid` | Type names with length and scale, type numbers | N/A: events carry no types |
| 2.9 | `toast` | Large values stored outside the row: insert, an update that does not touch them, an update that does, delete | Covered for insert: `replay::lobs_stored_outside_the_row_are_flagged`. Added: `wal2json::a_lob_outside_the_row_is_flagged_by_updates_that_do_not_touch_it`, with values moving into the row and out. wal2json leaves an untouched value out; db2json shows null and names it in `unavailable_columns` |
| 2.10 | `delete4`, `update4` (`REPLICA IDENTITY FULL`) with long values | Asking for more logging | Added: `wal2json::long_fields_stay_flagged_when_their_logging_is_turned_on`. `INCLUDE LONGVAR COLUMNS` does not make `LONG VARCHAR` readable here |
| 2.11 | 9b96d3a | Rows from before a column was added | Covered: `replay::columns_missing_from_an_old_row_are_flagged_not_guessed` |

## 3. Which row changed

| # | wal2json | Case | Status |
|---|---|---|---|
| 3.1 | `update1`, `delete1`, `pk` | Update of a key, of another column, and of both | Covered for one column: `replay::a_primary_key_update_shows_the_old_key_and_the_new`. Added for composite keys: `wal2json::changes_to_a_composite_key_show_the_whole_row_before_and_after` |
| 3.2 | `update1`, `delete1` | Tables without a key | Added: `wal2json::identical_rows_without_a_key_each_get_their_own_event`. PostgreSQL leaves such changes out with a warning; Db2 logs the whole row |
| 3.3 | `update2` to `update4`, `delete2` to `delete4`; 703a769 | `REPLICA IDENTITY` nothing, index and full | N/A: `DATA CAPTURE CHANGES` always logs both images in full, which 3.1 and 3.2 check |
| 3.4 | (found here) | An update that changes nothing | Added: same test as 3.1. Db2 logs nothing, so there is no event |
| 3.5 | `pk`; 7b9017c, 8139a6d | Naming the key columns in the output | N/A: events do not say which columns are the key |
| 3.6 | `insert1` | One statement, many rows | Covered: `replay::insert_from_a_select_logs_one_insert_per_row`, `parser::multi_insert_yields_every_row` |

## 4. Transactions

| # | wal2json | Case | Status |
|---|---|---|---|
| 4.1 | `savepoint` | Nested savepoints; release; rolling back to an outer one; work afterwards | Covered for one savepoint: `replay::savepoint_and_transaction_rollbacks_leave_no_trace`. Added: `wal2json::nested_savepoints_undo_only_what_was_rolled_back`, with rows that moved to another page before the rollback |
| 4.2 | (follows from 4.1) | A statement that fails part-way, in a transaction that goes on | Added: same test. Db2 logs the rows it wrote and then undoes them |
| 4.3 | `truncate`, `default`; 055d80b | `TRUNCATE` before an insert in one transaction, and of an empty table | Added: `wal2json::a_truncate_keeps_its_place_in_its_transaction`. Db2 allows it only as the first statement of a transaction, so never after an insert |
| 4.4 | `truncate` | `TRUNCATE`, then `ROLLBACK` | Added, **bug fixed**: `wal2json::a_truncate_outlives_the_rollback_of_its_transaction`, `tx_buffer::only_the_truncates_of_a_rolled_back_transaction_last`, `replay::restart::a_restart_after_a_rolled_back_truncate_sends_it_again` |
| 4.5 | `truncate` | Several tables in one statement | N/A: Db2 truncates one table per statement, and one statement per transaction |
| 4.6 | `truncate`, `partition` | `TRUNCATE` of a partitioned table | Added: `wal2json::truncating_a_partitioned_table_names_the_table_for_each_partition`. One event per partition, as the README says |
| 4.7 | `truncate` | `TRUNCATE` of one partition | N/A: Db2 has no such statement |
| 4.8 | `include_empty_transaction` | Transactions with nothing to emit: DDL only, all tables left out, undone by a savepoint | Added: `wal2json::nested_savepoints_undo_only_what_was_rolled_back` (no event), `replay::restart::the_checkpoint_passes_transactions_that_emit_nothing` (progress is saved) |
| 4.9 | `include_empty_transaction` | The first change is left out and later ones are not | Added: `wal2json::a_truncate_of_a_table_left_out_is_left_out`. `tx_seq` starts at 0 all the same |
| 4.10 | c744ec9 | A long transaction that emits nothing must still report progress, or the server drops the connection | N/A: no server waits for db2json. The checkpoint cannot pass an open transaction (`tx_buffer::resume_point_is_the_oldest_open_transaction`) |
| 4.11 | `include_xids`, `include_lsn`, `include_timestamp`, `position`; 8600d48 | Transaction ID, positions, commit time | Covered: `replay::metadata_identifies_the_change`, `replay::every_event_carries_its_transactions_commit_position` |

## 5. Schema changes and partitions

| # | wal2json | Case | Status |
|---|---|---|---|
| 5.1 | `rename_column`; 8139a6d | A column renamed between two changes of one transaction; an old row updated afterwards | Covered: `history::a_rename_takes_effect_at_its_record_not_at_its_commit`. Added against a real Db2: *matrix*, `W_RENAME` |
| 5.2 | `rename_column` | A key column renamed | N/A: Db2 refuses to rename a column that is in any index (SQL0478N) |
| 5.3 | (follows from 5.1) | Two columns trade names, so a value under the wrong one looks right | Added: *matrix*, `W_RENAME`. `db2json replay` of a capture does not see renames, as the README says; the live reader does |
| 5.4 | `partition` | Changes routed to partitions carry the table's name | Covered: `replay::partitions_report_the_table_they_belong_to`, `replay::moving_a_row_to_another_range_partition_is_a_delete_and_an_insert` |
| 5.5 | `partition` | Nested partitions; choosing one partition by name | N/A: Db2 has one level, and partitions are not tables |

## 6. Choosing tables, and settings

| # | wal2json | Case | Status |
|---|---|---|---|
| 6.1 | `selecttable`, `filtertable`; de78d00 | Include, exclude, both, and an empty list | Covered: `decode::excluded_tables_are_left_out_even_when_included`, `cli::an_empty_tables_variable_means_every_table` |
| 6.2 | `selecttable`, `filtertable`; ba214ca | Spaces around the commas, and empty entries | Added: `wal2json::spaces_around_the_names_in_a_table_list_are_ignored` |
| 6.3 | `selecttable`; 9802260, 81e60de | Names with a space, dot, comma, quote, leading space or asterisk; one-letter schemas | Added: `decode::a_pattern_takes_everything_after_the_first_dot_literally`, `wal2json::names_that_need_quotes_in_sql_are_given_to_the_filter_as_they_are`. There is no escape character, so none can be left dangling |
| 6.4 | `selecttable` | A table in the list that does not exist | Covered: `decode::patterns_that_match_no_table_are_reported`. Added: `wal2json::a_table_that_does_not_exist_hides_nothing_else` |
| 6.5 | `selecttable` (`*.table`) | The same table in every schema | Added, **bug fixed**: not supported, and now refused instead of matching nothing (`wal2json::a_pattern_that_could_never_match_is_refused`) |
| 6.6 | ef1da1f | The filter also applies to `TRUNCATE` | Added: `wal2json::a_truncate_of_a_table_left_out_is_left_out` |
| 6.7 | 01c5c1e | No warnings about tables left out | Covered: `replay::gaps_in_tables_we_do_not_emit_do_not_stop_us`, `history::a_lost_definition_does_not_stop_us_for_a_table_we_do_not_emit` |
| 6.8 | `cmdline`; ba214ca | Unknown options and bad values are errors | Covered for the file: `config::typos_in_the_file_are_errors`. Added for flags: `wal2json::an_unknown_option_is_an_error` |
| 6.9 | fbf9505, d11b073, ea2b35a, 695696d | Leaks and crashes | N/A: these were manual memory management in C |
| 6.10 | `actions` | Choosing which operations to emit | N/A: no such setting |
| 6.11 | `message`; beb9293, 1daa0b6, 26774a4 | `pg_logical_emit_message` | N/A: Db2 has nothing like it |

Limits that follow from 6.3, none of them new:

- A schema whose name contains a dot cannot be named in a pattern, since the first dot ends the
  schema. Use a config without `TABLES` and exclude the others.
- `TABLES` and `EXCLUDE_TABLES` split at commas in the environment and in flags. A table name
  containing one can only be given in the config file's list.
- A table named `*` cannot be chosen alone: `SCHEMA.*` is the whole schema.
