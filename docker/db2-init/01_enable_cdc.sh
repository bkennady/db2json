#!/bin/bash
# Run by the Db2 image (as root) from /var/custom once the instance is up.
# Idempotent: the image re-runs it whenever the container is recreated.
set -uo pipefail

# Each `su -c` ends with a builtin. Db2's command line finds its connection by the parent
# process, and bash 4.4, in the 11.5 images, replaces itself with the last command.
su - db2inst1 -c '
  db2 connect to TESTDB || exit 1
  db2 "CREATE TABLE ORDERS (
      ORDER_ID INT NOT NULL PRIMARY KEY,
      STATUS   VARCHAR(32),
      AMOUNT   DECIMAL(10,2)
  ) DATA CAPTURE CHANGES"
  db2 connect reset
  exit
'
# The table already existing is fine; whether it exists now is what matters.
su - db2inst1 -c 'db2 connect to TESTDB >/dev/null && db2 "SELECT COUNT(*) FROM ORDERS"; exit' \
  && touch /tmp/cdc_ready
