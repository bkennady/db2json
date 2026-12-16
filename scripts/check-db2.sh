#!/bin/bash
# Runs clippy on the code behind `--features db2`. Needs libclang and gcc.
set -euo pipefail

cd "$(dirname "$0")/.."
[ -d .db2sdk/include ] || scripts/fetch-db2-sdk.sh

export DB2_HOME=$PWD/.db2sdk
# libclang without the clang package lacks stddef.h; gcc's will do.
export BINDGEN_EXTRA_CLANG_ARGS="-I$(gcc -print-file-name=include)"
exec cargo clippy --workspace --all-targets --features db2json/db2 -- -D warnings
