# Papercuts

Small frictions: stale docs, broken commands, footguns. One line each, newest at top, starting with the date (YYYY-MM-DD). Real bugs don't belong here.

- 2026-12-15: `cargo` is not on the host. Tests run with `docker run --rm --network host -v "$PWD":/src -w /src -e CARGO_TARGET_DIR=/src/target/docker rust:1 cargo test`; without `--network host` the container cannot resolve crates.io. `docker compose run` cannot mount paths under /tmp (Docker Desktop file sharing), so copy capture output out with `docker cp`.
