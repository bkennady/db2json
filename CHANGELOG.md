# Changelog

Three things db2json writes are contracts with whatever reads them. Every change to one is
recorded here, under the release that makes it:

- **Events:** the JSON shape in `crates/db2json/src/event.rs`. Fields are only added.
- **Checkpoint:** `checkpoint.json`, which has a `version` field.
- **Schema history:** `checkpoint.schemas.json`, which has a `version` field.

Versions below 1.0 promise no stability beyond that. 1.0 will mean that the go-live checklist in
`docs/PRODUCTION_READINESS.md` has been met.

## Unreleased

- New sink, `SINK_MODE=kafka`: events in Debezium's format, with the primary key as the message key.
  Its message shape is in the README under "Kafka". The JSON of the other sinks is unchanged.
- Schema history: an epoch may have `key`, the primary key's columns, and a table `key_outdated`. The
  version stays 1. A history without them is still read, and the keys are loaded when first needed.
- `ROLLBACK TO SAVEPOINT`: each undo now cancels exactly the change its log record names. If
  db2json should have read that change and did not find it, it stops with a data gap of the new
  kind `unmatched_undo` (exit status 3). It used to carry on, and could have emitted a row that was
  rolled back. No capture from a real Db2 has shown this happen.
- `ROLLBACK TO SAVEPOINT`, or a statement that failed part-way, no longer stops db2json with an
  `unknown_record` gap when it undoes a LOB stored outside its row.
- `db2json replay` now honours `SPILL_THRESHOLD_BYTES` and `SPILL_DIR`. It used to ignore them.
- The version goes from 1.0.0 to 0.1.0: nothing had been released, and 1.0.0 promised more than
  had been shown. `metadata.source_version` in events changes with it.
- Contracts: events, checkpoint version 1 and schema history version 1, as first
  written down here.
- A `TRUNCATE` whose transaction rolled back is now emitted: Db2 does not undo it, so receivers
  kept rows that were gone. Its `commit_lri` is the rollback's position. The shape is unchanged.
- A pattern in `TABLES` or `EXCLUDE_TABLES` with a wildcard schema (`*.TABLE`) or an empty name is
  refused at startup. It used to match nothing.
- Db2 11.5.9: db2json no longer stops, with an `unknown_record` gap, after an `ALTER` that changes
  how rows are laid out.
- A DDL transaction left open no longer holds up the events of other tables. Once Db2 had
  collected statistics on its catalog, loading two or more new tables waited for it to end. On
  Db2 12.1.0 and 12.1.1 they may arrive a second or so late, because db2json has to ask twice.
- Db2 images are pinned by digest, and so is the Rust toolchain by version.
- `scripts/matrix.py` runs every workload against each supported Db2 version.
- `scripts/random_workload.py` checks the events of random transactions against what Db2 exports,
  and `scripts/large_transaction.py` those of a transaction larger than db2json's memory.
