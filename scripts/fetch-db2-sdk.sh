#!/bin/bash
# Copies the Db2 headers out of the Db2 container image into .db2sdk/ (git-ignored),
# so that code behind `--features db2` can be type-checked outside Docker. Linking
# and running still need the Docker image.
set -euo pipefail

cd "$(dirname "$0")/.."
image=${DB2_IMAGE:-icr.io/db2_community/db2:12.1.6.0@sha256:394fc08a7cf6be388e1740a26983fc01325a61718f85f307b14074d2d4ebb938}

container=$(docker create --platform linux/amd64 "$image")
trap 'docker rm "$container" >/dev/null' EXIT
rm -rf .db2sdk
mkdir .db2sdk
docker cp "$container:/opt/ibm/db2/V12.1/include" .db2sdk/
