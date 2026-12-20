# Changelog

Three things db2json writes are contracts with whatever reads them. Every change to one is
recorded here, under the release that makes it:

- **Events:** the JSON shape in `crates/db2json/src/event.rs`. Fields are only added.
- **Checkpoint:** `checkpoint.json`, which has a `version` field.
- **Schema history:** `checkpoint.schemas.json`, which has a `version` field.

Versions below 1.0 promise no stability beyond that. 1.0 will mean that the go-live checklist in
`docs/PRODUCTION_READINESS.md` has been met.

## Unreleased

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
  collected statistics on its catalog, loading two or more new tables waited for it to end.
- Db2 images are pinned by digest, and so is the Rust toolchain by version.
- `scripts/matrix.py` runs every workload against each supported Db2 version.
