---
paths:
  - "**/*.rs"
  - "**/Cargo.toml"
  - "**/clippy.toml"
---

# Rust rules

Adapted from Bun's [CLAUDE.md](https://github.com/oven-sh/bun/blob/main/CLAUDE.md), [src/CLAUDE.md](https://github.com/oven-sh/bun/blob/main/src/CLAUDE.md) and [REVIEW.md](https://github.com/oven-sh/bun/blob/main/REVIEW.md), and Microsoft's [Rust FFI guidelines](https://microsoft.github.io/rust-guidelines/guidelines/ffi/). Bun's house rules (its allocator, its `std::fs` replacements) are left out on purpose.

## Errors

- Return an error for anything that input, Db2, the network or the OS can trigger. Use `.unwrap()` and `.expect()` only for invariants you can prove, and in tests.
- `db2json` has one `Error` enum, built with `thiserror`. Propagate with `?` and keep the original error as the source.
- Never discard a `Result` or ignore a Db2 return code. Check both the API return code and `sqlca.sqlcode`.
- Error messages name the resource, the rejected value and what to do next.

## Unsafe and FFI

- `unsafe` lives in `db2-sys` and in one thin wrapper module in `db2json`. Everything else is safe Rust.
- The wrapper only translates between C and Rust types. Decoding and delivery logic never go there.
- Every `unsafe` block has a `// SAFETY:` comment saying why each requirement holds. An inaccurate one is a bug.
- Every `#[repr(C)]` struct has compile-time size and offset assertions, checked against what a C compiler reports for the header.
- Zero-initialize C structs before filling them in.
- Each C resource has one owner that releases it in `Drop`. Create that owner before the next call that can fail.
- A pointer passed to C must outlive the call. Don't take one from a temporary or from a `Vec` that may grow.

## Bytes from the log

Treat every length, count and offset in a log record as hostile, even though Db2 wrote it.

- Check that the whole record fits in the buffer before reading its fields.
- Use `checked_add`, `checked_mul` and `slice::get`. Widen integers before multiplying. No `as` casts that can truncate.
- Never cast the buffer to a struct reference, because records may not be aligned. Copy the bytes out and use `from_ne_bytes`, or an explicit byte order where IBM's documentation specifies one.
- `debug_assert!` disappears in release builds, so it is not input validation.

## Threads

- `db2ReadLog` blocks and works on the current database connection. Connect, read and disconnect on one dedicated thread.
- Never call Db2 from an async executor thread.
- Hand other threads owned data, not slices of the read buffer.
- Use a bounded channel between reading and delivery, so a slow endpoint slows reading instead of filling memory.

## Tests

- Every behavior change ships with a test. Confirm the test fails without the change.
- Decoder tests use bytes captured from a real Db2 log, saved as fixtures with the SQL that produced them. Never invent fixture bytes for a record type you haven't seen.
- Also test damaged input: truncated records, zero lengths and lengths past the end of the buffer.
- Assert the specific error variant, not just `is_err()`.
- Don't use sleeps to wait for something. Wait for the event, or poll with a deadline.
- Local test receivers bind to port 0. Tests never use the public internet.
- Tests that need the Db2 container are `#[ignore]`d with a reason, and run with `cargo test -- --ignored`.
- Never weaken, skip or delete a failing test without saying so.

## Style

- Follow the patterns in neighboring files.
- Comment only what the code can't say: a Db2 quirk, an ownership rule, a link to the IBM page. Don't narrate the change.
- If a workaround needs a paragraph to justify it, fix the code instead.
- Every `#[allow(...)]` carries a reason.
- Ask before adding a dependency, and say what it replaces.
