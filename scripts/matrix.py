#!/usr/bin/env python3
"""Runs every fixture's workload against real Db2 versions and checks the events.

    scripts/matrix.py 11.5.9.0            one version
    scripts/matrix.py --all --prune       each version in docker/db2-versions.txt, two at a time
    scripts/matrix.py 12.1.6.0 --case alter --keep
    scripts/matrix.py 11.5.9.0 --e2e      then run tests/e2e_cdc.rs on the same Db2
    scripts/matrix.py 11.5.9.0 --e2e-only only that, on a new Db2

Each version gets its own throwaway container; nothing of the development stack is
touched. For each case, db2json reads the log twice:

  replay  `capture`, then `replay`, must give what replaying the checked-in fixture
          gives, including where it stops and why. tests/replay.rs checks those
          fixtures by hand, so they are the reference.
  live    db2json running during the workload must write the fixture's live.jsonl.
          The workloads say `!catch_up@` where the result depends on db2json having
          read what came before.

Prints one line per case. Logs, captures and full diffs go to target/matrix/.
Exits with 1 if anything failed.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FIXTURES = ROOT / "tests/fixtures"
OUT = ROOT / "target/matrix"
REPLAY = ROOT / "target/debug/db2json"
READER = "db2json:matrix"
REPO = "icr.io/db2_community/db2"
PASSWORD = "Password123!"  # of a container without published ports
ALL_GAPS = "load,not_logged,capture_disabled,dictionary,unknown_record,unmatched_undo"
MARKS = "MATRIX_MARK"
# Filled in by Db2 from the clock.
CLOCK_COLUMNS = {"SYS_START", "SYS_END", "TX_START"}


@dataclass(frozen=True)
class Case:
    name: str
    fixture: str
    database: str = "TESTDB"
    live: bool = True
    live_gaps: str = ""
    # Bytes a transaction may hold in memory during the live run; empty for the default.
    spill_threshold: str = ""
    # Dropped and created again. 12.1 gives the new table the old one's ID, so replay stops
    # at the old rows; 11.5 gives it another, so replay skips them as a dropped table's.
    # Their own replays are therefore not compared on 11.5. The live runs are.
    recreated: tuple = ()


CASES = [
    Case("base", "db2-12.1", live_gaps="capture_disabled:DB2INST1.F_CAPTURE"),
    Case("keys", "db2-12.1-keys"),
    Case("derived", "db2-12.1-derived"),
    Case("alter", "db2-12.1-alter", recreated=("DB2INST1.A_RECREATE", "DB2INST1.A_SAMESHAPE")),
    Case("history", "db2-12.1-history", recreated=("DB2INST1.H_SAME",)),
    Case("wal2json", "db2-12.1-wal2json"),
    Case("types", "db2-12.1-types"),
    Case("savepoint", "db2-12.1-savepoint", spill_threshold="4096"),
    Case("gaps", "db2-12.1-gaps", live_gaps=ALL_GAPS),
    # These two are about reading behind the log, which the capture does.
    Case("dictionary", "db2-12.1-dictionary", live=False),
    Case("dropped", "db2-12.1-dropped", live=False),
    Case("latin1", "db2-12.1-latin1", database="LATIN1"),
]

# Called by the workloads as `!catch_up@`. Waits until the live db2json has
# written out a row inserted now, through a connection of its own.
CATCH_UP = r"""#!/bin/bash
[ -n "$MATRIX_LIVE" ] || exit 0
mark=$(date +%s%N)
db2 connect to "$MATRIX_DB" >/dev/null && db2 "INSERT INTO MATRIX_MARK VALUES ($mark)" >/dev/null
db2 terminate >/dev/null
for _ in $(seq 600); do
  grep -q "\"ID\":$mark" "$MATRIX_LIVE" && exit 0
  sleep 0.1
done
echo "db2json did not catch up" >> "$MATRIX_LIVE.failed"
"""

LATIN1 = """db2 list database directory | grep -q 'Database name *= LATIN1$' && exit 0
mkdir -p /database/logs/latin1 &&
db2 create database LATIN1 on /database/data using codeset ISO8859-1 territory US &&
db2 update db cfg for LATIN1 using LOGARCHMETH1 DISK:/database/logs/latin1/ &&
db2 backup database LATIN1 to /dev/null"""

# Clears what an earlier run left in a kept container. A drop can fail until the
# table that depends on it is gone, so it goes over the list twice.
CLEAN = r"""# Db2 would otherwise shut the database down after each connection.
db2 activate database {db} >/dev/null
db2 connect to {db} >/dev/null || exit 1
for _ in 1 2; do
  db2 -x "SELECT 'DROP TABLE \"' || REPLACE(RTRIM(TABSCHEMA), '\"', '\"\"') || '\".\"' \
    || REPLACE(TABNAME, '\"', '\"\"') || '\"' FROM SYSCAT.TABLES \
    WHERE TABSCHEMA NOT LIKE 'SYS%' AND TYPE IN ('T', 'S')" > /tmp/drop.sql
  grep -q '^DROP' /tmp/drop.sql || break
  db2 -f /tmp/drop.sql >/dev/null
done
db2 -x "SELECT 'DROP TYPE \"' || RTRIM(TYPESCHEMA) || '\".\"' || TYPENAME || '\"' \
  FROM SYSCAT.DATATYPES WHERE TYPESCHEMA NOT LIKE 'SYS%'" > /tmp/drop.sql
grep -q '^DROP' /tmp/drop.sql && db2 -f /tmp/drop.sql >/dev/null
db2 "DROP TABLESPACE TS32K" >/dev/null; db2 "DROP BUFFERPOOL BP32K" >/dev/null
db2 "CREATE TABLE MATRIX_MARK (ID BIGINT NOT NULL) DATA CAPTURE CHANGES" || exit 1
db2 connect reset >/dev/null"""


class Failed(Exception):
    pass


def run(*args, stdin=None, check=True, env=None):
    """Runs a command quietly; its output is shown only if it fails."""
    done = subprocess.run(
        [str(a) for a in args],
        input=stdin,
        capture_output=True,
        text=True,
        env={**os.environ, **(env or {})},
    )
    if check and done.returncode:
        tail = "\n".join((done.stdout + done.stderr).strip().splitlines()[-15:])
        raise Failed(f"{' '.join(map(str, args[:4]))} ... exited {done.returncode}:\n{tail}")
    return done


class Db2:
    """A throwaway Db2 container, with a volume at /matrix shared with db2json."""

    def __init__(self, version, digest):
        self.version = version
        self.image = f"{REPO}@{digest}"
        self.name = f"db2json-matrix-{version}"

    @property
    def network(self):
        return self.name

    @property
    def volume(self):
        """Options that give another container the same /matrix."""
        return ("-v", f"{self.name}:/matrix")

    def start(self):
        state = run("docker", "inspect", "-f", "{{.State.Running}}", self.name, check=False)
        if state.stdout.strip() == "true":
            return
        self.remove()
        run("docker", "network", "create", self.name)
        run(
            *("docker", "run", "--detach", "--name", self.name, "--network", self.name),
            *("--platform", "linux/amd64", "--privileged"),
            *("-e", "LICENSE=accept", "-e", f"DB2INST1_PASSWORD={PASSWORD}"),
            *("-e", "DBNAME=TESTDB", "-e", "ARCHIVE_LOGS=true", "-e", "AUTOCONFIG=false"),
            *("-v", f"{self.name}:/matrix"),
            self.image,
        )
        deadline = time.monotonic() + 900
        while "Setup has completed" not in run("docker", "logs", self.name).stdout:
            if time.monotonic() > deadline:
                raise Failed("Db2 was not ready within 15 minutes")
            time.sleep(3)
        self.add_tools()

    def add_tools(self):
        run("docker", "exec", self.name, "sh", "-c", "mkdir -p /matrix/bin; chmod 777 /matrix")
        self.put("/matrix/bin/catch_up", CATCH_UP)

    def remove_containers(self):
        readers = run("docker", "ps", "-aq", "--filter", f"network={self.network}").stdout.split()
        run("docker", "rm", "--force", "--volumes", self.name, *readers, check=False)

    def remove(self):
        self.remove_containers()
        run("docker", "volume", "rm", self.name, check=False)
        run("docker", "network", "rm", self.name, check=False)

    def put(self, path, text):
        script = f"cat > {path} && chmod 755 {path}"
        run("docker", "exec", "-i", self.name, "sh", "-c", script, stdin=text)

    def read(self, path):
        return run("docker", "exec", self.name, "cat", path, check=False).stdout

    def shell(self, script, **options):
        """Runs a script as the instance owner."""
        self.put("/tmp/matrix.sh", script)
        command = ("su", "-", "db2inst1", "-c", "bash /tmp/matrix.sh")
        return run("docker", "exec", self.name, *command, **options)

    def sql(self, database, path, log, live=""):
        self.put("/tmp/matrix.sql", path.read_text())
        # -s stops at the first error. Exit statuses below 4 are only warnings.
        done = self.shell(
            # The files are UTF-8, whatever the instance owner's locale is.
            f"export DB2CODEPAGE=1208 PATH=/matrix/bin:$PATH MATRIX_DB={database} "
            f"MATRIX_LIVE={live}\n"
            f"db2 connect to {database} >/dev/null || exit 8\n"
            "db2 -td@ -svf /tmp/matrix.sql; rc=$?\n"
            # A last one, so that the live output is complete.
            "db2 commit >/dev/null; db2 terminate >/dev/null; catch_up\n"
            "[ $rc -lt 4 ]",
            check=False,
        )
        log.write_text(done.stdout + done.stderr)
        if done.returncode:
            errors = re.findall(r"^(?:SQL|DB2)\d+N.*", done.stdout, re.M)
            raise Failed(f"{path.name}: {errors[-1] if errors else 'failed'} ({show(log)})")

    def reader(self, case, script, env, *options):
        """Starts db2json's image on the same network."""
        dsn = (
            f"DATABASE={case.database};HOSTNAME={self.name};PORT=50000;PROTOCOL=TCPIP;"
            f"UID=db2inst1;PWD={PASSWORD};"
        )
        env = {"DB2_DSN": dsn, "NO_COLOR": "1", **env}
        return run(
            *("docker", "run", *options, "--network", self.network, *self.volume),
            *(arg for key, value in env.items() for arg in ("-e", f"{key}={value}")),
            *("--entrypoint", "sh", READER, "-c", script),
        )


class ComposeDb2(Db2):
    """The Db2 of docker/docker-compose.yml, in a project of its own. tests/e2e_cdc.rs can
    only use that one, so with --e2e the workloads run on it too, and Db2 is set up once."""

    COMPOSE = ("docker", "compose", "-f", ROOT / "docker/docker-compose.yml")

    def __init__(self, version, digest, index):
        super().__init__(version, digest)
        self.project = f"db2json-e2e-{version.replace('.', '-')}"
        self.name = f"{self.project}-db2-1"
        self.env = {
            "COMPOSE_PROJECT_NAME": self.project,
            "DB2_IMAGE": self.image,
            "DB2_PORT": str(50100 + index),
            "SINK_PORT": str(9190 + index),
        }

    @property
    def network(self):
        return f"{self.project}_default"

    @property
    def volume(self):
        # A volume of its own would have to be in docker-compose.yml: if the container
        # differed from what that says, the tests would replace it.
        source = f"type=volume,src={self.project}_db2_data,dst=/matrix"
        return ("--mount", f"{source},volume-subpath=matrix")

    def compose(self, *args, **options):
        return run(*self.COMPOSE, *args, env=self.env, **options)

    def start(self):
        state = run("docker", "inspect", "-f", "{{.State.Running}}", self.name, check=False)
        if state.stdout.strip() != "true":
            self.remove()
        self.compose("up", "--detach", "--wait", "--wait-timeout", "900", "db2")
        link = "mkdir -p /database/matrix && ln -sfn /database/matrix /matrix"
        run("docker", "exec", self.name, "sh", "-c", link)
        self.add_tools()

    def remove(self):
        self.remove_containers()
        self.compose("down", "--volumes", check=False)

    def reset(self):
        """Leaves TESTDB as docker/db2-init made it, whatever the workloads did."""
        self.shell(CLEAN.format(db="TESTDB"))
        self.shell(
            "db2 deactivate database LATIN1 >/dev/null\n"
            f'db2 connect to TESTDB >/dev/null && db2 "DROP TABLE {MARKS}"; rc=$?\n'
            "db2 connect reset >/dev/null; exit $rc"
        )
        run("docker", "exec", self.name, "/var/custom/01_enable_cdc.sh")


def show(path):
    return path.relative_to(ROOT)


def normalize(ndjson):
    """Events without what differs between runs: log positions, commit times, the
    database's name, and transaction IDs, which are numbered in order instead."""
    lines, transactions = [], {}
    # Not splitlines(), which also splits at characters JSON allows inside a string.
    for line in filter(None, ndjson.split("\n")):
        event = json.loads(line)
        meta = event["metadata"]
        if meta["table"] == MARKS:
            continue
        for row in (event["before"], event["after"]):
            for column in CLOCK_COLUMNS & set(row or {}):
                if row[column] and not row[column].startswith("9999"):
                    row[column] = "<clock>"
        transaction = transactions.setdefault(meta["tx_id"], len(transactions) + 1)
        lines.append(
            [
                transaction,
                meta["tx_seq"],
                f"{meta['schema']}.{meta['table']}",
                meta["operation"],
                event["before"],
                event["after"],
                meta.get("unavailable_columns", []),
            ]
        )
    return [json.dumps(line, ensure_ascii=False) for line in lines]


def replay(directory, tables, ignore=""):
    env = {
        "TABLES": ",".join(tables),
        "EXCLUDE_TABLES": f"DB2INST1.{MARKS}",
        "IGNORE_GAPS": ignore,
        "NO_COLOR": "1",
    }
    done = run(REPLAY, "replay", directory, env=env, check=False)
    lines = normalize(done.stdout)
    if done.returncode:
        error = [line for line in done.stderr.splitlines() if "ERROR" in line]
        reason = error[-1].split("ERROR", 1)[1] if error else done.stderr[-300:]
        # Positions and table IDs differ between runs.
        lines.append(f"exit {done.returncode}: " + re.sub(r"\d+", "N", reason.strip()))
    return lines


def replay_all(directory, tables, apart=()):
    """Everything at once, for the order; then each table, because the first stops
    the rest from being read, except those in `apart`."""
    lines = ["all:", *replay(directory, tables), "all, gaps ignored:"]
    lines += replay(directory, tables, ALL_GAPS)
    for table in tables:
        if table in apart:
            continue
        lines += [f"{table}:", *replay(directory, [table])]
    return lines


def compare(expected, actual, directory, what):
    """None, or a description of the first difference. Both sides are kept."""
    paths = directory / f"{what}.expected", directory / f"{what}.actual"
    for path, lines in zip(paths, (expected, actual)):
        path.write_text("".join(line + "\n" for line in lines))
    if expected == actual:
        return None
    for i in range(max(len(expected), len(actual))):
        sides = [s[i] if i < len(s) else "(nothing)" for s in (expected, actual)]
        if sides[0] != sides[1]:
            break
    return (
        f"{what} differs at line {i + 1}; diff {show(paths[0])} {show(paths[1])}\n"
        f"    expected {sides[0][:300]}\n    actual   {sides[1][:300]}"
    )


def run_case(db2, case, bless):
    out = OUT / db2.version / case.name
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    fixture = FIXTURES / case.fixture

    if case.database == "LATIN1":
        db2.shell(LATIN1)
    db2.shell(CLEAN.format(db=case.database))
    if (fixture / "setup.sql").exists():
        db2.sql(case.database, fixture / "setup.sql", out / "setup.log")

    # db2json starts at the end of the log and logs where that is. The capture
    # later starts there too. Without a live run it stops again at once.
    run("docker", "exec", db2.name, "sh", "-c", "rm -rf /matrix/run; mkdir -m 777 /matrix/run")
    live, live_log = "/matrix/run/live.ndjson", "/matrix/run/live.log"
    reader = db2.reader(
        case,
        f"umask 0; exec db2json > {live} 2> {live_log}",
        {
            "SINK_MODE": "stdout",
            "START_FROM": "current",
            "CHECKPOINT_PATH": "/tmp/checkpoint.json",
            "IGNORE_GAPS": case.live_gaps,
            **({"SPILL_THRESHOLD_BYTES": case.spill_threshold} if case.spill_threshold else {}),
        },
        "--detach",
    ).stdout.strip()
    # Docker's default grace period can be configured, and shorter than db2json needs.
    stop = ("docker", "stop", "--time", "30", reader)
    try:
        start, deadline = None, time.monotonic() + 120
        while not start:
            start = re.search(r"reading the log .*from=(\S+)", db2.read(live_log))
            running = run("docker", "inspect", "-f", "{{.State.Running}}", reader).stdout.strip()
            if not start and (running != "true" or time.monotonic() > deadline):
                raise Failed("db2json did not start:\n" + db2.read(live_log)[-1500:])
            time.sleep(0.2)
        start = start.group(1)
        if not case.live:
            run(*stop)
        path = live if case.live else ""
        db2.sql(case.database, fixture / "workload.sql", out / "workload.log", path)
        if case.live:
            run(*stop)
        status = run("docker", "inspect", "-f", "{{.State.ExitCode}}", reader).stdout.strip()
    finally:
        (out / "live.log").write_text(db2.read(live_log))
        run("docker", "rm", "--force", reader, check=False)

    db2.reader(
        case,
        "umask 0; db2json capture /matrix/run/capture --unfiltered 2> /matrix/run/capture.log",
        {"START_FROM": start},
        "--rm",
    )
    run("docker", "cp", f"{db2.name}:/matrix/run/capture", out / "capture")

    if bless and not (fixture / "log.bin").exists():
        for name in ("log.bin", "catalog.json"):
            shutil.copy(out / "capture" / name, fixture / name)
    catalog = json.loads((fixture / "catalog.json").read_text())
    tables = {f"{t['schema']}.{t['name']}" for t in catalog["tables"]}
    # One fixture also holds changes the development stack made meanwhile.
    tables = sorted(tables - {"DB2INST1.ORDERS"})
    apart = case.recreated if db2.version.startswith("11.5") else ()
    failures = [
        compare(
            replay_all(fixture, tables, apart),
            replay_all(out / "capture", tables, apart),
            out,
            "replay",
        )
    ]
    if case.live:
        actual = normalize(db2.read(live))
        if status != "0":
            actual.append(f"exit {status}")
        if db2.read(live + ".failed"):
            actual.append("did not catch up")
        golden = fixture / "live.jsonl"
        if bless:
            golden.write_text("".join(line + "\n" for line in actual))
        expected = golden.read_text().split("\n")[:-1] if golden.exists() else []
        failures.append(compare(expected, actual, out, "live"))
    failures = [f for f in failures if f]
    if failures:
        raise Failed("\n  ".join(failures))


def e2e(db2):
    """tests/e2e_cdc.rs against this version."""
    log = OUT / db2.version / "e2e.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    db2.reset()
    command = ("cargo", "test", "--locked", "--test", "e2e_cdc", "--", "--ignored")
    done = run(*command, env=db2.env, check=False)
    log.write_text(done.stdout + done.stderr)
    if done.returncode:
        # The service's own log goes with the stack, and often holds the reason.
        logs = db2.compose("logs", "--no-color", "db2json", check=False)
        (log.parent / "e2e-db2json.log").write_text(logs.stdout)
        failed = re.findall(r"^test (\S+) \.\.\. FAILED", done.stdout, re.M)
        raise Failed(f"{', '.join(failed) or 'did not run'} ({show(log)})")


def report(version, name, work):
    start = time.monotonic()
    try:
        work()
        result, detail = "ok", ""
    except Failed as e:
        result, detail = "FAILED", f"\n  {e}"
    print(f"{version} {name:<10} {result} ({time.monotonic() - start:.0f}s){detail}", flush=True)
    return result == "ok"


def build():
    run("cargo", "build", "--locked", "--quiet")
    run(
        *("docker", "build", "--quiet", "--platform", "linux/amd64", "--tag", READER),
        *("--file", ROOT / "docker/Dockerfile.db2json", ROOT),
    )


def run_version(version, digest, index, args):
    e2e_too = args.e2e or args.e2e_only
    db2 = ComposeDb2(version, digest, index) if e2e_too else Db2(version, digest)
    had_image = not run("docker", "image", "inspect", db2.image, check=False).returncode

    def start():
        run("docker", "pull", "--quiet", "--platform", "linux/amd64", db2.image)
        db2.start()

    passed = True
    try:
        if not report(version, "start", start):
            return False
        for case in () if args.e2e_only else CASES:
            if not args.case or case.name in args.case:
                passed &= report(version, case.name, lambda: run_case(db2, case, args.bless))
        if e2e_too:
            passed &= report(version, "e2e", lambda: e2e(db2))
        return passed
    finally:
        if not args.keep:
            db2.remove()
        if args.prune and not had_image:
            run("docker", "image", "rm", db2.image, check=False)


def versions():
    """Each version that can be tested, with its image's digest."""
    lines = (ROOT / "docker/db2-versions.txt").read_text().splitlines()
    return dict(line.split() for line in lines if line and not line.startswith("#"))


def main():
    known = versions()
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("versions", nargs="*", help=", ".join(known))
    parser.add_argument("--all", action="store_true", help="every version")
    parser.add_argument("--case", action="append", choices=[c.name for c in CASES])
    parser.add_argument(
        "--jobs", type=int, default=2, help="versions at a time; each takes 1 GB of memory"
    )
    tests = parser.add_mutually_exclusive_group()
    tests.add_argument("--e2e", action="store_true", help="then run tests/e2e_cdc.rs")
    tests.add_argument("--e2e-only", action="store_true", help="run only tests/e2e_cdc.rs")
    parser.add_argument("--keep", action="store_true", help="leave the container for the next run")
    parser.add_argument(
        "--prune", action="store_true", help="delete each image this run had to download"
    )
    parser.add_argument(
        "--bless",
        action="store_true",
        help="rewrite live.jsonl, and save the capture of a new fixture; check both by hand",
    )
    args = parser.parse_args()
    chosen = list(known) if args.all else args.versions
    if not chosen or set(chosen) - set(known):
        parser.error(f"name a version, or --all: {', '.join(known)}")
    os.chdir(ROOT)

    # The end-to-end tests build what they need.
    if not args.e2e_only and not report("-", "build", build):
        return 1
    with ThreadPoolExecutor(args.jobs) as pool:
        results = pool.map(lambda v: run_version(v, known[v], list(known).index(v), args), chosen)
    return 0 if all(list(results)) else 1


if __name__ == "__main__":
    sys.exit(main())
