#!/usr/bin/env python3
"""Runs random transactions against a real Db2 and checks db2json's events against Db2.

    scripts/random_workload.py 12.1.6.0                 one run, with a seed it prints
    scripts/random_workload.py 12.1.6.0 --seed 7 --keep
    scripts/random_workload.py 12.1.6.0 --runs 5 --sessions 6

Unlike scripts/matrix.py, whose expected events come from db2json and were checked by
hand, nothing here relies on db2json being right. There is a table for every way Db2
stores rows, each with every column type. Several sessions change them at once, with
savepoints, rollbacks, statements that fail part-way and rows that outgrow their page,
while db2json is killed and restarted. Then:

  - Each UPDATE and DELETE must show the row as the events before it left it.
  - After the last event, each table built from the events must be what Db2 exports.
  - An event sent again after a restart must be the same as before.
  - Replaying a capture of the same log must pass the same checks.

The seed decides the SQL, not how the sessions interleave. So what reproduces a failure is
the capture, which `db2json replay` reads. It is kept in target/random/ with the rest.
"""

import argparse
import csv
import json
import os
import random
import re
import shutil
import struct
import sys
import threading
import time
from collections import Counter
from decimal import Decimal

import matrix
from matrix import ROOT, Case, Db2, Failed, report, run

OUT = ROOT / "target/random"
RUN = "/matrix/random"
MARKS = "RANDOM_MARK"
CASE = Case("random", "")
# Key space of one session. Sessions stay out of each other's rows, or they would mostly
# wait for each other.
SPAN = 100_000
KEYS = 200
# Errors the workload is meant to provoke: a duplicate key, a deadlock, and a savepoint
# that went with the transaction a deadlock rolled back.
EXPECTED_ERRORS = {"SQL0803N", "SQL0911N", "SQL0880N"}
# In place of a value that db2json says the log does not hold.
UNAVAILABLE = type("Unavailable", (), {"__repr__": lambda self: "<unavailable>"})()

TABLES = {
    "R_PLAIN": "",
    "R_VALUECOMP": "VALUE COMPRESSION",
    "R_ROWCOMP": "COMPRESS YES",
    "R_BOTHCOMP": "VALUE COMPRESSION COMPRESS YES",
    "R_MDC": "ORGANIZE BY DIMENSIONS (R)",
    "R_ITC": "ORGANIZE BY INSERT TIME",
    "R_PART": "PARTITION BY RANGE (R) (STARTING 0 ENDING 29 EVERY 10)",
    "R_PARTMDC": "COMPRESS YES PARTITION BY RANGE (R) (STARTING 0 ENDING 29 EVERY 15) "
    "ORGANIZE BY DIMENSIONS (R)",
    "R_EXTENDED": "",
}
TEXT = ["", " ", "a", "text", "trailing  ", "it's", 'quo"te', "back\\slash", "comma, semi;", "é", "naïve", "日本", "{}"]
EMOJI = ["😀", "a😀b"]


def quote(text):
    return "'" + text.replace("'", "''") + "'"


def text_up_to(size, unit):
    """A value that fits `size` units, where `unit` counts a string's units."""

    def value(rng):
        choices = [t for t in TEXT + EMOJI if unit(t) <= size]
        return quote(rng.choice(choices) if rng.random() < 0.7 else "x" * size)

    return value


def utf8(text):
    return len(text.encode())


def utf16(text):
    return len(text.encode("utf-16-le")) // 2


def integer(bits):
    low, high = -(2 ** (bits - 1)), 2 ** (bits - 1) - 1
    return lambda rng: str(rng.choice([low + 1, high, 0, -1, rng.randint(-99, 99), rng.randint(low + 1, high)]))


def decimal(precision, scale):
    def value(rng):
        digits = rng.choice([0, 1, 10**precision - 1, rng.randrange(10**precision)])
        text = f"{digits:0{scale + 1}}"
        return rng.choice(["", "-"]) + (f"{text[:-scale]}.{text[-scale:]}" if scale else text)

    return value


def decfloat(digits):
    def value(rng):
        number = rng.choice(["0", "1.50", "-9.87E-40", "1E+30", str(rng.randrange(10**digits)), "NaN", "Infinity"])
        return f"DECFLOAT('{number}', {digits})"

    return value


def double(rng):
    return rng.choice(["0E0", "1.1E0", "-2.25E0", "1.7976931348623157E+308", f"{rng.uniform(-1e9, 1e9)!r}E0"])


def real(rng):
    return rng.choice(["0E0", "0.1E0", "-3.5E0", "3.4028234E+38", f"{rng.uniform(-1e3, 1e3):.4f}E0"])


def binary(size, fixed=False):
    def value(rng):
        length = size if fixed else rng.choice([0, 1, size])
        return "BX'" + "".join(f"{rng.randrange(256):02X}" for _ in range(length)) + "'"

    return value


def date(rng):
    return rng.choice(["'0001-01-01'", "'9999-12-31'", "'2000-02-29'", f"'{rng.randint(1900, 2100)}-{rng.randint(1, 12):02}-{rng.randint(1, 28):02}'"])


def clock(rng):
    return rng.choice(["'00:00:00'", "'24:00:00'", f"'{rng.randrange(24):02}:{rng.randrange(60):02}:{rng.randrange(60):02}'"])


def timestamp(digits):
    def value(rng):
        fraction = "".join(str(rng.randrange(10)) for _ in range(digits))
        day = date(rng).strip("'")
        return f"'{day}-{rng.randrange(24):02}.{rng.randrange(60):02}.{rng.randrange(60):02}{'.' if digits else ''}{fraction}'"

    return value


def growing(size, most):
    """Mostly short, at times long enough to push the row out of its page. Some long
    values compress and some do not."""

    def value(rng):
        if rng.random() < 0.6:
            return quote(rng.choice(TEXT + EMOJI + ["repeated text value"]))
        length = rng.randint(size // 4, most)
        if rng.random() < 0.5:
            return f"REPEAT('{rng.choice('abcxyz')}', {length})"
        return quote("".join(rng.choice("0123456789abcdefghijklmnopqrstuvwxyz") for _ in range(length)))

    return value


def lob(cast, inline, literal):
    def value(rng):
        kind = rng.random()
        if kind < 0.2:
            return f"{cast}({literal('')})"
        if kind < 0.7:
            return f"{cast}({literal('ab' * rng.randint(1, inline // 8))})"
        return f"REPEAT({cast}({literal('ab')}), {rng.randint(inline, 3000)})"

    return value


# How Db2 itself shows a value: an expression without commas, quotes or line breaks, and
# what reads it. And what reads db2json's JSON. Both give the same Python value.
def plain(read):
    return "VARCHAR({})", read


HEX_TEXT = ("HEX({})", lambda s: bytes.fromhex(s).decode("utf-8"))
HEX_GRAPHIC = ("HEX({})", lambda s: bytes.fromhex(s).decode("utf-16-be"))
HEX_BYTES = ("HEX({})", lambda s: s.lower())


def digits_of(text):
    return re.sub(r"\D", "", text)


def number(text):
    value = Decimal(text)
    # Equal numbers can differ in their exponent, which DECFLOAT keeps.
    return str(value) if not value.is_finite() else value.as_tuple()


def scaled(text):
    """A DECIMAL, which has no negative zero."""
    sign, digits, exponent = Decimal(text).as_tuple()
    return (sign if any(digits) else 0, digits, exponent)


def only(*kinds):
    """Passes a JSON value on, if it has the right type."""

    def read(value):
        if type(value) not in kinds:
            raise Failed(f"{value!r} is {type(value).__name__}, not {kinds[0].__name__}")
        return value

    return read


def floating(value):
    return float(only(float, int)(value))


# name: SQL type, value generator, (SQL expression, reader of it), reader of JSON
COLUMNS = {
    "SI": ("SMALLINT", integer(16), plain(int), only(int)),
    "I": ("INTEGER", integer(32), plain(int), only(int)),
    "BI": ("BIGINT", integer(64), plain(int), only(int)),
    "RE": ("REAL", real, ("HEX({})", lambda s: struct.unpack("<f", bytes.fromhex(s))[0]), lambda v: struct.unpack("<f", struct.pack("<f", floating(v)))[0]),
    "DO": ("DOUBLE", double, ("HEX({})", lambda s: struct.unpack("<d", bytes.fromhex(s))[0]), floating),
    "DC": ("DECIMAL(15,4)", decimal(15, 4), plain(scaled), lambda v: scaled(only(str)(v))),
    "D31": ("DECIMAL(31,0)", decimal(31, 0), plain(scaled), lambda v: scaled(only(str)(v))),
    "DF": ("DECFLOAT(16)", decfloat(16), plain(number), lambda v: number(only(str)(v))),
    "DF34": ("DECFLOAT(34)", decfloat(34), plain(number), lambda v: number(only(str)(v))),
    "CH": ("CHAR(6)", text_up_to(6, utf8), HEX_TEXT, only(str)),
    "VC": ("VARCHAR(20)", text_up_to(20, utf8), HEX_TEXT, only(str)),
    "CB": ("CHAR(3) FOR BIT DATA", lambda rng: f"X'{rng.randrange(2**24):06X}'", HEX_BYTES, only(str)),
    "DT": ("DATE", date, ("CHAR({}, ISO)", digits_of), digits_of),
    "TM": ("TIME", clock, ("CHAR({}, JIS)", digits_of), digits_of),
    "TS": ("TIMESTAMP", timestamp(6), ("VARCHAR({})", digits_of), digits_of),
    "TS0": ("TIMESTAMP(0)", timestamp(0), ("VARCHAR({})", digits_of), digits_of),
    "TS12": ("TIMESTAMP(12)", timestamp(12), ("VARCHAR({})", digits_of), digits_of),
    "BO": ("BOOLEAN", lambda rng: rng.choice(["TRUE", "FALSE"]), plain(lambda s: {"TRUE": True, "FALSE": False}[s.upper()]), only(bool)),
    "BN": ("BINARY(4)", binary(4, fixed=True), HEX_BYTES, only(str)),
    "VB": ("VARBINARY(10)", binary(10), HEX_BYTES, only(str)),
    "GR": ("GRAPHIC(4)", text_up_to(4, utf16), HEX_GRAPHIC, only(str)),
    "VG": ("VARGRAPHIC(10)", text_up_to(10, utf16), HEX_GRAPHIC, only(str)),
    "CL": ("CLOB(8K) INLINE LENGTH 120", lob("CLOB", 110, quote), ("HEX(CAST({} AS VARCHAR(8000)))", HEX_TEXT[1]), only(str)),
    "BL": ("BLOB(8K) INLINE LENGTH 120", lob("BLOB", 110, quote), ("HEX(CAST({} AS VARBINARY(8000)))", HEX_BYTES[1]), only(str)),
}
KEY_COLUMNS = {
    "ID": ("INTEGER", None, plain(int), only(int)),
    "R": ("INTEGER", lambda rng: str(rng.randrange(30)), plain(int), only(int)),
}
GROWING = {"V": ("VARCHAR(2400)", growing(2400, 2400), HEX_TEXT, only(str))}
# More than a page between them, so Db2 stores some of them elsewhere.
EXTENDED = {f"E{n}": ("VARCHAR(3000)", growing(3000, 3000), HEX_TEXT, only(str)) for n in range(1, 4)}


class Table:
    def __init__(self, name, rng):
        self.name = name
        self.columns = {**COLUMNS, **(EXTENDED if name == "R_EXTENDED" else GROWING), **KEY_COLUMNS}
        # The order decides each column's offset, and whether it is nullable its layout.
        self.order = rng.sample(sorted(self.columns), len(self.columns))
        self.nullable = {c for c in self.order if c not in KEY_COLUMNS and rng.random() < 0.8}

    def create(self):
        columns = ", ".join(
            f"{c} {self.columns[c][0]}" + ("" if c in self.nullable else " NOT NULL" + ("" if c == "ID" else " WITH DEFAULT"))
            for c in self.order
        )
        return f"CREATE TABLE {self.name} ({columns}) IN USERSPACE1 {TABLES[self.name]} DATA CAPTURE CHANGES"

    def value(self, column, rng):
        if column in self.nullable and rng.random() < 0.15:
            return "NULL"
        return self.columns[column][1](rng)

    def may_be_unavailable(self, column):
        return column in ("CL", "BL") or column in EXTENDED


class Session:
    """The SQL of one session."""

    def __init__(self, number, tables, transactions, seed):
        self.rng = random.Random(f"{seed}-{number}")
        self.first = (number + 1) * SPAN
        self.tables = tables
        self.sql = []
        for _ in range(transactions):
            self.transaction()

    def key(self):
        return self.first + self.rng.randrange(KEYS)

    def transaction(self):
        rng, savepoints = self.rng, []
        for _ in range(rng.choice([1, 1, 2, 3, 5, 8, 12])):
            step = rng.random()
            if step < 0.12 and len(savepoints) < 3:
                savepoints.append(f"SP{len(savepoints)}")
                self.sql.append(f"SAVEPOINT {savepoints[-1]} ON ROLLBACK RETAIN CURSORS")
            elif step < 0.24 and savepoints:
                # Also ends the savepoints set after it.
                del savepoints[rng.randrange(len(savepoints)) + 1 :]
                self.sql.append(f"ROLLBACK TO SAVEPOINT {savepoints[-1]}")
            else:
                self.change(rng.choice(self.tables))
        self.sql.append("ROLLBACK" if rng.random() < 0.2 else "COMMIT")

    def change(self, table):
        rng, name, key = self.rng, table.name, self.key()
        where = f"ID = {key}" if rng.random() < 0.8 else f"ID BETWEEN {key} AND {key + rng.randint(1, 25)}"
        # Not into the next session's keys.
        where += f" AND ID < {self.first + SPAN}"
        kind = rng.random()
        if kind < 0.45:
            # A key already there fails the statement, after the rows before it.
            keys = [self.key() for _ in range(rng.choice([1, 1, 2, 4]))]
            rows = ", ".join("(" + ", ".join(str(k) if c == "ID" else table.value(c, rng) for c in table.order) + ")" for k in keys)
            self.sql.append(f"INSERT INTO {name} ({', '.join(table.order)}) VALUES {rows}")
        elif kind < 0.75:
            others = [c for c in table.order if c != "ID"]
            columns = rng.sample(others, rng.choice([1, 1, 2, 5, len(others)]))
            changes = ", ".join(f"{c} = {table.value(c, rng)}" for c in columns)
            self.sql.append(f"UPDATE {name} SET {changes} WHERE {where}")
        elif kind < 0.82:
            self.sql.append(f"UPDATE {name} SET ID = {self.key()}, R = {rng.randrange(30)} WHERE ID = {key}")
        else:
            self.sql.append(f"DELETE FROM {name} WHERE {where}")


class Copy:
    """The tables as the events say they are."""

    def __init__(self, tables, rows):
        self.tables = {t.name: t for t in tables}
        self.rows = {name: dict(rows[name]) for name in self.tables}
        self.seen = {}
        self.transaction = None
        self.last_commit = (0, 0)
        self.counts = Counter()
        self.values = Counter()

    def read(self, table, row, unavailable):
        if list(row) != table.order:
            raise Failed(f"{table.name}: columns {list(row)}")
        out = {}
        for column, value in row.items():
            if value is None and column in unavailable:
                if not table.may_be_unavailable(column):
                    raise Failed(f"{table.name}.{column} is marked unavailable")
                out[column] = UNAVAILABLE
            else:
                out[column] = None if value is None else table.columns[column][3](value)
        return out

    def apply(self, event):
        meta = event["metadata"]
        if meta["table"] == MARKS:
            return
        commit = (meta["commit_lri"]["part1"], meta["commit_lri"]["part2"])
        where = (commit, meta["tx_seq"])
        if where in self.seen:
            if self.seen[where] != event:
                raise Failed(f"sent again after a restart, but different: {event}")
            self.counts["sent again"] += 1
            return
        self.seen[where] = event
        if commit != self.last_commit:
            if commit < self.last_commit or meta["tx_seq"] != 0:
                raise Failed(f"{where} follows {self.last_commit}")
            self.counts["transactions"] += 1
        elif self.transaction != (meta["tx_id"], meta["tx_seq"] - 1):
            raise Failed(f"{meta['tx_id']} {meta['tx_seq']} follows {self.transaction}")
        self.last_commit, self.transaction = commit, (meta["tx_id"], meta["tx_seq"])

        table = self.tables[meta["table"]]
        rows, operation = self.rows[table.name], meta["operation"]
        unavailable = meta.get("unavailable_columns", [])
        before, after = (event[side] and self.read(table, event[side], unavailable) for side in ("before", "after"))
        if (before is None, after is None) != {"INSERT": (True, False), "UPDATE": (False, False), "DELETE": (False, True)}[operation]:
            raise Failed(f"{operation} with the wrong images: {event}")
        if before:
            known = rows.pop(before["ID"], None)
            if known is None:
                raise Failed(f"{table.name}: {operation} of row {before['ID']}, which is not there, at {meta['lri']}")
            self.compare(table, before, known, f"{operation} at {meta['lri']}, before")
        if after:
            if after["ID"] in rows:
                raise Failed(f"{table.name}: {operation} gives row {after['ID']} twice, at {meta['lri']}")
            rows[after["ID"]] = after
        self.counts[f"{table.name} {operation}"] += 1

    def compare(self, table, events, other, what):
        for column in table.order:
            a, b = events[column], other[column]
            if a is UNAVAILABLE or b is UNAVAILABLE:
                self.values["not in the log"] += 1
            elif a != b:
                raise Failed(f"{table.name} row {events['ID']}, {what}: {column} is {str(a)[:200]!r}, not {str(b)[:200]!r}")
            else:
                self.values["compared"] += 1

    def check_against(self, exported):
        for name, table in self.tables.items():
            events, db2 = self.rows[name], exported[name]
            if events.keys() != db2.keys():
                raise Failed(
                    f"{name}: rows {sorted(events.keys() - db2.keys())[:5]} are only in the events, "
                    f"{sorted(db2.keys() - events.keys())[:5]} only in Db2"
                )
            for key, row in events.items():
                self.compare(table, row, db2[key], "compared with Db2")


def statements(path, db2, sql):
    db2.put(path, "".join(f"{s}@\n" for s in sql))


def export(db2, tables, out):
    """Every row of every table, as Db2 writes them, read without db2json's help."""
    sql = []
    for table in tables:
        # The sign tells an empty value from a missing one.
        columns = ", ".join("'=' || " + table.columns[c][2][0].format(c) for c in table.order)
        sql.append(f"EXPORT TO {RUN}/{table.name}.del OF DEL MODIFIED BY NOCHARDEL SELECT {columns} FROM {table.name}")
    statements(f"{RUN}/export.sql", db2, sql)
    done = db2.shell(f"db2 connect to TESTDB >/dev/null && db2 -td@ -svf {RUN}/export.sql", check=False)
    if done.returncode > 2:
        raise Failed("export: " + done.stdout[-800:])
    out.mkdir()
    for table in tables:
        (out / f"{table.name}.del").write_text(db2.read(f"{RUN}/{table.name}.del"))


def exported(tables, directory):
    rows = {}
    for table in tables:
        rows[table.name] = {}
        for line in csv.reader((directory / f"{table.name}.del").read_text().splitlines()):
            if len(line) != len(table.order):
                raise Failed(f"export of {table.name}: {len(line)} fields")
            row = {c: table.columns[c][2][1](v[1:]) if v else None for c, v in zip(table.order, line)}
            rows[table.name][row["ID"]] = row
    return rows


class Reader:
    """db2json, writing to a new file each time it is started."""

    def __init__(self, db2, env, *options):
        self.db2, self.env, self.options = db2, env, options
        self.number, self.container = 0, None

    def start(self):
        self.number += 1
        path = f"{RUN}/live/{self.number:03}"
        self.container = self.db2.reader(
            CASE, f"umask 0; exec db2json > {path}.ndjson 2> {path}.log", self.env, "--detach", *self.options
        ).stdout.strip()

    def stop(self, how):
        """`how` is stop, which lets it finish, or kill, which does not."""
        arguments = ("--time", "30") if how == "stop" else ()
        run("docker", how, *arguments, self.container, check=False)
        status = run("docker", "inspect", "-f", "{{.State.ExitCode}}", self.container).stdout.strip()
        run("docker", "rm", "--force", self.container, check=False)
        self.container = None
        # 137 is what a kill gives.
        if status not in ("0", "137" if how == "kill" else "0"):
            raise Failed(f"db2json exited with {status}:\n{self.log()[-1500:]}")

    def log(self):
        return self.db2.read(f"{RUN}/live/{self.number:03}.log")

    def wait(self, what, script, seconds=120):
        deadline = time.monotonic() + seconds
        while run("docker", "exec", self.db2.name, "sh", "-c", script, check=False).returncode:
            running = run("docker", "inspect", "-f", "{{.State.Running}}", self.container).stdout.strip()
            if running != "true" or time.monotonic() > deadline:
                raise Failed(f"db2json did not {what}:\n{self.log()[-1500:]}")
            time.sleep(0.2)

    def catch_up(self, seconds=120):
        mark = time.time_ns()
        self.db2.shell(f'db2 connect to TESTDB >/dev/null && db2 "INSERT INTO {MARKS} VALUES ({mark})"')
        self.wait("catch up", f'grep -qs \'"ID":{mark}\' {RUN}/live/*.ndjson', seconds)


def events_in(text):
    lines = text.split("\n")
    # A kill can cut the last line short. It is sent again in full.
    return [json.loads(line) for line in lines[:-1] if line]


def check(tables, out, texts):
    copy = Copy(tables, exported(tables, out / "before"))
    for text in texts:
        for event in events_in(text):
            copy.apply(event)
    copy.check_against(exported(tables, out / "after"))
    return copy


def run_seed(db2, seed, options):
    out = OUT / db2.version / str(seed)
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    rng = random.Random(seed)
    tables = [Table(name, rng) for name in TABLES]
    # Small enough to matter for some runs.
    spill, batch = rng.choice([0, 3000, 50_000]), rng.choice([1, 7, 500])

    db2.shell(matrix.CLEAN.format(db="TESTDB"))
    # The sessions' files are written by root and the export by the instance owner.
    run("docker", "exec", db2.name, "sh", "-c", f"rm -rf {RUN}; mkdir -p {RUN}/live {RUN}/state; chmod -R 777 {RUN}")
    setup = [f"CREATE TABLE {MARKS} (ID BIGINT NOT NULL) DATA CAPTURE CHANGES"]
    for table in tables:
        setup += [table.create()]
        # Rows from before db2json starts, also for the compression dictionary.
        keys = ", ".join(
            f"({(s + 1) * SPAN + n}, {n % 30})" for s in range(options.sessions) for n in range(KEYS // 5)
        )
        text = "E1" if table.name == "R_EXTENDED" else "V"
        setup += [
            f"INSERT INTO {table.name} (ID, R, {text}, CH) SELECT ID, R, 'repeated text value ' || ID, 'same' FROM (VALUES {keys}) AS K (ID, R)",
            f"CALL SYSPROC.ADMIN_CMD('REORG TABLE {table.name}" + (" RESETDICTIONARY')" if "COMPRESS YES" in TABLES[table.name] else "')"),
            # After the rows, so that the REORG does not sort by it.
            f"CREATE UNIQUE INDEX {table.name}_ID ON {table.name} (ID)" + (" NOT PARTITIONED" if "PARTITION" in TABLES[table.name] else ""),
            # Without this Db2 scans tables this small, and waits for other sessions' rows.
            f"ALTER TABLE {table.name} VOLATILE CARDINALITY",
        ]
    statements(f"{RUN}/setup.sql", db2, setup)
    done = db2.shell(f"export DB2CODEPAGE=1208; db2 connect to TESTDB >/dev/null && db2 -td@ -svf {RUN}/setup.sql", check=False)
    (out / "setup.log").write_text(done.stdout)
    if done.returncode > 3:
        raise Failed("setup: " + "\n".join(re.findall(r"^(?:SQL|DB2)\d+N.*", done.stdout, re.M)[-2:]))
    export(db2, tables, out / "before")

    reader = Reader(db2, {
        "SINK_MODE": "stdout",
        "START_FROM": "current",
        "TABLES": "DB2INST1.*",
        "CHECKPOINT_PATH": f"{RUN}/state/checkpoint.json",
        "SPILL_THRESHOLD_BYTES": str(spill),
        "BATCH_SIZE": str(batch),
        "LOG_BUFFER_BYTES": "65536",
    })
    restarts, start, workload = Counter(), None, None
    try:
        reader.start()
        reader.wait("start", f"grep -q 'reading the log' {RUN}/live/001.log")
        start = re.search(r"reading the log .*from=(\S+)", reader.log()).group(1)
        # Without a checkpoint, a restart would begin at the end of the log again.
        reader.catch_up()
        reader.wait("save a checkpoint", f"test -s {RUN}/state/checkpoint.json")

        scripts = []
        for number in range(options.sessions):
            session = Session(number, tables, options.transactions, seed)
            path = f"{RUN}/session{number}"
            statements(f"{path}.sql", db2, session.sql)
            scripts.append(f"bash -c 'db2 connect to TESTDB >/dev/null; db2 -td@ +c -vf {path}.sql > {path}.log; db2 terminate >/dev/null' &")
        workload = threading.Thread(
            target=db2.shell,
            args=("export DB2CODEPAGE=1208\n" + "\n".join(scripts) + "\nwait",),
            kwargs={"check": False},
        )
        began = time.monotonic()
        workload.start()
        while workload.is_alive():
            workload.join(rng.uniform(1, 6))
            if workload.is_alive():
                how = rng.choice(["kill", "kill", "stop"])
                reader.stop(how)
                restarts[how] += 1
                reader.start()
        took = time.monotonic() - began
        reader.catch_up()
        reader.stop("stop")
        export(db2, tables, out / "after")
    finally:
        if reader.container:
            run("docker", "rm", "--force", reader.container, check=False)
        # Whatever went wrong, the log so far shows it.
        if workload:
            workload.join()
        if start:
            db2.reader(CASE, f"umask 0; db2json capture {RUN}/capture --unfiltered 2> {RUN}/capture.log", {"START_FROM": start}, "--rm")
        run("docker", "cp", f"{db2.name}:{RUN}/.", out, check=False)

    summary = verify(out, tables)
    print(
        f"  seed {seed}: {summary}; {took:.0f}s, {restarts['kill']} kills, {restarts['stop']} restarts; "
        f"spill {spill}, batch {batch}",
        flush=True,
    )


def verify(out, tables):
    """Checks what a run left in `out`, without Db2. Returns a summary."""
    errors = Counter()
    for log in out.glob("session*.log"):
        errors.update(re.findall(r"^(?:SQL|DB2)\d+N", log.read_text(errors="replace"), re.M))
    # What comes before each error that is an SQL statement's.
    errors.pop("DB21034E", None)
    if set(errors) - EXPECTED_ERRORS:
        raise Failed(f"the workload itself is wrong: {dict(errors)} ({matrix.show(out)}/session*.log)")

    copy = check(tables, out, [p.read_text() for p in sorted((out / "live").glob("*.ndjson"))])
    for spill in ("0", "67108864"):
        replayed = run(matrix.REPLAY, "replay", out / "capture", env={"SPILL_THRESHOLD_BYTES": spill, "NO_COLOR": "1"}, check=False)
        if replayed.returncode:
            raise Failed("replay: " + replayed.stderr[-800:])
        if check(tables, out, [replayed.stdout]).seen != copy.seen:
            raise Failed("replay gives other events than the live run")

    for name in TABLES:
        for operation in ("INSERT", "UPDATE", "DELETE"):
            if not copy.counts[f"{name} {operation}"]:
                raise Failed(f"no {operation} in {name}: too few transactions to prove anything")
    return (
        f"{len(copy.seen)} events in {copy.counts['transactions']} transactions, "
        f"{copy.counts['sent again']} sent again, {copy.values['compared']} values compared, "
        f"{copy.values['not in the log']} not in the log, errors {dict(errors)}"
    )


def main():
    versions = matrix.versions()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("version", choices=versions, metavar="version", help=", ".join(versions))
    parser.add_argument("--seed", type=int, help="of the first run; each further run adds one")
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--sessions", type=int, default=4)
    parser.add_argument("--transactions", type=int, default=400, help="in each session")
    parser.add_argument(
        "--recheck", action="store_true", help="only check again what a run with --seed left, without Db2"
    )
    parser.add_argument("--keep", action="store_true", help="leave the container for the next run")
    args = parser.parse_args()
    os.chdir(ROOT)
    seed = random.randrange(10**6) if args.seed is None else args.seed

    if args.recheck:
        rng = random.Random(seed)
        work = lambda: print(" ", verify(OUT / args.version / str(seed), [Table(name, rng) for name in TABLES]))
        return 0 if report(args.version, f"seed {seed}", work) else 1

    if not report("-", "build", matrix.build):
        return 1
    db2, passed = Db2(args.version, versions[args.version]), True
    db2.name = f"db2json-random-{args.version}"  # not the one scripts/matrix.py removes
    try:
        if not report(args.version, "start", db2.start):
            return 1
        for s in range(seed, seed + args.runs):
            passed &= report(args.version, f"seed {s}", lambda: run_seed(db2, s, args))
    finally:
        if not args.keep:
            db2.remove()
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
