#!/usr/bin/env python3
"""Runs transactions much larger than the memory db2json is given, and checks the events.

    scripts/large_transaction.py 12.1.6.0
    scripts/large_transaction.py 12.1.6.0 --rows 1000000 --memory 128m
    scripts/large_transaction.py 12.1.6.0 --no-spill     must fail: shows the limit is real

Three transactions on one table, read by a db2json that Docker kills if it goes over
--memory. The first is committed after a large part was undone with a savepoint. The second,
as large, is rolled back, and the third is a small one that must not get lost behind it. The
table built from the events must then be what Db2 exports.
"""

import argparse
import os
import re
import shutil
import sys
import time

import matrix
import random_workload as workload
from matrix import ROOT, Db2, Failed, report, run
from random_workload import HEX_TEXT, RUN, Copy, Reader

OUT = ROOT / "target/large"
MIB = 1 << 20


class Large:
    """Stands in for random_workload.Table."""

    name = "L_LARGE"
    order = ["ID", "V", "N"]
    columns = {
        "ID": workload.KEY_COLUMNS["ID"],
        "V": ("VARCHAR(500)", None, HEX_TEXT, workload.only(str)),
        "N": workload.COLUMNS["I"],
    }

    def may_be_unavailable(self, _):
        return False


def numbers(first, last):
    return f"WITH G (N) AS (VALUES {first} UNION ALL SELECT N + 1 FROM G WHERE N < {last})"


def transactions(rows):
    half = rows // 2
    text = "REPEAT(CHAR(MOD(N, 10)), 40)"  # CHAR pads to 11, so 440 bytes
    insert = lambda first, last: f"INSERT INTO L_LARGE {numbers(first, last)} SELECT N, {text}, 0 FROM G"
    return [
        insert(1, rows),
        "SAVEPOINT SP ON ROLLBACK RETAIN CURSORS",
        f"UPDATE L_LARGE SET N = -1, V = 'gone' WHERE ID <= {half}",
        insert(rows + 1, rows + half),
        "DELETE FROM L_LARGE WHERE MOD(ID, 3) = 0",
        "ROLLBACK TO SAVEPOINT SP",
        "UPDATE L_LARGE SET N = 1 WHERE MOD(ID, 10) = 0",
        "COMMIT",
        "UPDATE L_LARGE SET N = -1, V = 'gone'",
        "ROLLBACK",
        "DELETE FROM L_LARGE WHERE ID = 1",
        "COMMIT",
    ]


def measure(db2, args):
    out = OUT / db2.version
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    run("docker", "exec", db2.name, "sh", "-c", f"rm -rf {RUN}; mkdir -p {RUN}/live {RUN}/state; chmod -R 777 {RUN}")
    db2.shell(matrix.CLEAN.format(db="TESTDB"))
    db2.shell(
        "db2 connect to TESTDB >/dev/null || exit 1\n"
        # Room in the log for everything one transaction writes, and to undo it.
        "db2 update db cfg for TESTDB using LOGSECOND 240 immediate || exit 1\n"
        f'db2 "CREATE TABLE {workload.MARKS} (ID BIGINT NOT NULL) DATA CAPTURE CHANGES" || exit 1\n'
        'db2 "CREATE TABLE L_LARGE (ID INT NOT NULL, V VARCHAR(500), N INT) DATA CAPTURE CHANGES"'
    )
    table = Large()
    env = {
        "SINK_MODE": "stdout",
        "START_FROM": "current",
        "TABLES": "DB2INST1.*",
        "CHECKPOINT_PATH": f"{RUN}/state/checkpoint.json",
        "SPILL_THRESHOLD_BYTES": str(1 << 40 if args.no_spill else MIB),
    }
    # With as much swap as memory, Docker allows no swap.
    reader = Reader(db2, env, "--memory", args.memory, "--memory-swap", args.memory)
    try:
        reader.start()
        reader.wait("start", f"grep -q 'reading the log' {RUN}/live/001.log")
        workload.statements(f"{RUN}/large.sql", db2, transactions(args.rows))
        began = time.monotonic()
        done = db2.shell(
            f"db2 connect to TESTDB >/dev/null; db2 -td@ +c -svf {RUN}/large.sql; rc=$?; "
            "db2 terminate >/dev/null; [ $rc -lt 4 ]",
            check=False,
        )
        (out / "workload.log").write_text(done.stdout)
        if done.returncode:
            raise Failed("the workload: " + "\n".join(re.findall(r"^(?:SQL|DB2)\d+N.*", done.stdout, re.M)))
        wrote = time.monotonic() - began
        reader.catch_up(600)
        read = time.monotonic() - began
        reader.stop("stop")
        workload.export(db2, [table], out / "after")
    finally:
        if reader.container:
            run("docker", "rm", "--force", reader.container, check=False)
        run("docker", "cp", f"{db2.name}:{RUN}/live", out, check=False)

    copy = Copy([table], {table.name: {}})
    with open(out / "live/001.ndjson") as lines:
        for line in lines:
            for event in workload.events_in(line):
                copy.apply(event)
    copy.check_against(workload.exported([table], out / "after"))
    events = len(copy.seen)
    if events != args.rows + args.rows // 10 + 1 or copy.counts["transactions"] != 2:
        raise Failed(f"{events} events in {copy.counts['transactions']} transactions")
    print(
        f"  {events} events with {args.memory} of memory; Db2 took {wrote:.0f}s, db2json caught up after {read:.0f}s",
        flush=True,
    )


def main():
    versions = matrix.versions()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("version", choices=versions, metavar="version", help=", ".join(versions))
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--memory", default="128m", help="limit for db2json's container")
    parser.add_argument("--no-spill", action="store_true", help="keep everything in memory, to see it fail")
    parser.add_argument("--keep", action="store_true", help="leave the container for the next run")
    args = parser.parse_args()
    os.chdir(ROOT)

    if not report("-", "build", matrix.build):
        return 1
    db2 = Db2(args.version, versions[args.version])
    db2.name = f"db2json-large-{args.version}"
    try:
        passed = report(args.version, "start", db2.start) and report(args.version, "large", lambda: measure(db2, args))
    finally:
        if not args.keep:
            db2.remove()
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
