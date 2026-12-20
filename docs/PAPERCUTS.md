# Papercuts

Small frictions: stale docs, broken commands, footguns. One line each, newest at top, starting with the date (YYYY-MM-DD). Real bugs don't belong here.

- 2026-12-19: Docker's default stop timeout can be set below its usual 10 seconds (Docker Desktop here uses 1). db2json then exits with 137 now and then, because disconnecting from Db2 takes about a second. Pass `docker stop --time 30`.
- 2026-12-15: `cargo` may not be on the PATH of a non-login shell: `export PATH=$HOME/.cargo/bin:$PATH`. `docker compose run` cannot mount paths under /tmp (Docker Desktop file sharing), so copy capture output out with `docker cp`.
