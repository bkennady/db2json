# db2json

Reads the IBM Db2 transaction log and emits committed row changes as JSON.
Read `docs/architecture.md` before changing how modules fit together, and
`docs/log-format.md` before touching `parser/`.

## Commands

```sh
cargo test                                          # offline; run after every change
cargo clippy --all-targets -- -D warnings
cargo fmt --all
cargo test --test e2e_cdc -- --ignored              # Docker; run after touching client, pipeline or checkpoint
cargo test --features kafka                         # run after touching sink/kafka.rs; also clippy
cargo test --test e2e_debezium -- --ignored         # Docker; run after touching debezium.rs, sink/kafka.rs or primary keys
scripts/check-db2.sh                                # clippy with --features db2
scripts/matrix.py 12.1.6.0                          # Docker; every workload, live and replayed; one line per case
scripts/matrix.py 11.5.9.0 12.1.6.0 --e2e           # the same plus e2e_cdc, on other Db2 versions
scripts/random_workload.py 12.1.6.0                 # Docker; random SQL, events checked against Db2's own export
scripts/large_transaction.py 12.1.6.0               # Docker; 100,000 rows, with 128 MB of memory
docker compose -f docker/docker-compose.yml build db2json   # full build with --features db2
```

`cargo` without `--features db2` does not compile `client.rs` or the `live` module in
`main.rs`, so a green `cargo test` says nothing about them. Run `scripts/check-db2.sh` too.

## Rules for this project

Data loss and wrong data are the worst outcomes, worse than stopping.

- Never emit a value you are not sure of. Return an error, or list the column in
  `unavailable_columns`.
- Never move the checkpoint past an event the sink has not accepted, or past the first
  change of an open transaction.
- Do not trust IBM's documentation of the log format alone. It has been wrong. Confirm with
  captured bytes (`db2json capture`), and record what you find in `docs/log-format.md`.
- A new record type or column type needs a case in `tests/fixtures/db2-12.1/workload.sql`, a
  new capture, and an assertion in `tests/replay.rs`. Hand-built bytes are for what Db2
  cannot be made to produce.
  Put what must exist before the capture in `setup.sql`, and `!catch_up@` where the result
  depends on db2json having read what came before. `scripts/matrix.py --bless` then writes
  `live.jsonl` from db2json's own output: check each line against the SQL before keeping it.
- A change to the JSON shape, the checkpoint or the schema history goes in `CHANGELOG.md`.
- The JSON shape in `event.rs` is a public contract. Adding a field is fine. Renaming,
  removing or changing the type of one is a breaking change.
- Standard output is for events only. Log with `tracing`, which writes to standard error.
- Never log connection strings or row contents. Wrap credentials in `config::Secret`.
- Do not commit anything from IBM: headers, libraries or generated bindings.

## Agents

Always run agents on Opus or Sonnet. Set `model: "opus"` or `model: "sonnet"` on every
Agent call and on every `agent()` in a workflow script. Without it they inherit the
session's model.

## Writing Rust here

**Unsafe**
- Only in `client.rs` and `db2-sys`, plus the one `set_var` in `main.rs`.
- Each `unsafe` block wraps one call and has a `// SAFETY:` comment saying why the
  requirements hold. If you cannot check the reason, do not write it.
- `Client` must stay `!Send`. `db2ReadLog` works only on the thread that connected.

**Errors**
- `thiserror` enums where a caller matches on the variant (`ParseError`, `RowError`,
  `SinkError`). `anyhow` with `.context(...)` everywhere else.
- No `unwrap`, `expect` or panicking index on anything derived from input. `expect` is for
  what cannot happen, and its message says why. Tests may `unwrap`.
- Messages say what failed and, if the user can act, what to do. Lowercase, no full stop.

**Parsing**
- Read bytes through `parser::cursor`, which checks bounds. Do not index log buffers.
- Integers are little-endian, except that `GRAPHIC` text is UTF-16 big-endian.
- Borrow from the buffer while parsing. Copy only when storing.

**Types**
- Make wrong states unrepresentable: enums over flags, newtypes (`Lri`, `Tid`, `Rid`) over
  bare integers.
- Match exhaustively on our own enums, without a `_` arm, so a new variant is a compile
  error. A `_` arm is right for codes that come from Db2.
- `as` only where it cannot lose information or where wrapping is the point. Otherwise
  `from` or `try_from`.

**Async**
- Db2 calls block, so they never run on a runtime worker.
- Channels are bounded. Backpressure is what limits memory.
- Anything that waits or retries must also watch for shutdown.

**Style**
- `cargo fmt` and clippy decide. Do not add `#[allow]` without a reason beside it.
- Comments explain why, or describe bytes. Do not restate the code.
- Add a dependency only if it saves real work, with default features off when they are not
  needed.
- Test names state the behaviour: `rollback_discards_everything`.
