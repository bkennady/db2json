# Db2 log format

What `parser` relies on. Sources are IBM's [Db2 log records][ibm] documentation (11.5) and
bytes captured from Db2 12.1.6. Where they disagree, the capture wins; those places are
marked **observed**. Integers are little-endian.

[ibm]: https://www.ibm.com/docs/en/db2/11.5.x?topic=apis-db2-log-records

## Buffer framing

With the filter on, each record follows a 56-byte `db2ReadLogFilterData`:

| Offset | Size | |
|---|---|---|
| 0 | 24 | Type 1 LRI: type, part1 (LFS), part2 (LSN) |
| 24 | 24 | Type 2 LRI: type, log stream, LSO |
| 48 | 4 | Record length in the log |
| 52 | 4 | sqlcode; anything but zero means a compressed row could not be expanded |

## Log manager header

| Offset | Size | |
|---|---|---|
| 0 | 4 | Record length, header included |
| 4 | 2 | Record type |
| 6 | 2 | Flags; `0x0002` is propagatable |
| 8 | 24 | LSN, LFS, LSO of the transaction's previous record |
| 32 | 6 | Transaction ID |
| 38 | 2 | Log stream |

The header is 40 bytes, 56 for a compensation record, and 64 for a propagatable one.

| Type | Meaning here |
|---|---|
| `0x84`, `0x85`, `0x86`, `0x87` | Commit |
| `0x8A` | Local pending list. **Observed:** a transaction containing DDL ends with this and has no `0x84`, so it is a commit. |
| `0x41`, `0x49` | Abort |
| `0x4E` | Normal |
| `0x43` | Compensation |

Every commit body starts with the commit time. The documentation calls it an 8-byte count
of seconds. **Observed:** the low 4 bytes are seconds since 1970, and the high 4 are a
sequence number within that second.

## Data manager records

The body starts with component (1), function (1), table space ID (2) and table ID (2).
Component 1 is DMS, for row changes. Component 4 is DOM, for whole objects.

| DMS function | | RID at | Row at |
|---|---|---|---|
| 162 / 161 | Insert / delete | 12 | 20 |
| 165 / 164 | Same, to or from an empty page (MDC) | 12 | 26 |
| 163 | Update | 12 | 20, then a second 20-byte header and the new row |
| 167 | Insert multiple | 20 | 28, repeating |
| 110, 111, 112 | Undo insert, delete, update | 12 | |
| 131, 166, 168 | Undo for 165, 164, 167 | 12 (168: from 20) | |
| 102, 169, 113, 122 | Add, drop, alter column; rename | | |
| 124 | Alter table attributes | | |

DOM functions used are 4 (drop), 11 (truncate), 12 (not logged initially), 35 (reorg) and
101 (create). 167 and 168 are implemented from the documentation only: no workload tried
so far made Db2 12.1 write them.

**Observed:** in function 124, the 8 bytes at offset 6 say which attributes changed and the
8 at 14 hold their new values. Bit 0 of each is `DATA CAPTURE CHANGES`.

**Observed:** the length field at offset 8 is the *compressed* length when row compression
is on, although the row that follows is already expanded. Use the length in the row itself.

## Rows

A row starts with a 4-byte header: type (1), reserved (1), length (2).

| Type | |
|---|---|
| `0x00`, `0x10` | A row at its home slot |
| bit `0x04` (seen as `0xC4`) | A row stored away from home because it outgrew its page |
| bit `0x02` (seen as `0x42`) | A stub at the home slot. Bytes 4–9 are the RID of the real row |

Byte 4 is the format: 1 is standard, 2 is value compression, and 0 is Db2's own bookkeeping.
Anything else is an error.

**Observed:** bit `0x40` of the format (so `0x41`) marks an extended row, one too large for
a page. It has the normal layout, with some `VARCHAR` columns moved out of the row. Those
have bit `0x8000` set on their offset, and the log record does not contain them.

**Moved rows (observed).** An update that moves a row logs an insert at the new location,
then a delete at the old one if it was already away from home, then an update of the stub.
Only that last record corresponds to the SQL statement. Deleting a moved row logs the
delete of the row, then of the stub.

### Standard format

Bytes 6–7 hold the length of the fixed section, which starts at 8. Each column has a slot
there in column order, plus a null indicator byte (0 or 1) if it is nullable. Variable-length
columns use a 4-byte slot: the offset of the data from the start of the fixed section, then
its length. An offset with bit `0x8000` set means the data is outside the row.

A row written before `ADD COLUMN` has a shorter fixed section, ending after the last column
that existed. **Observed:** for such a row Db2 returns the default the column was *added*
with, while `SYSCAT.COLUMNS.DEFAULT` shows the *current* one. So db2json reports the column
as unavailable. When Db2 rewrites the row, the new image contains the value.

### Value compression

Bytes 6–7 hold the number of columns. An array of column count + 1 offsets starts at 8, and
offsets count from 8. A column's data ends where the next one starts. Bit `0x8000` on an
offset means the data is one attribute byte: `0x01` for null, `0x80` for the type's default.

### Values

| Type | Encoding |
|---|---|
| Integers, `REAL`, `DOUBLE` | Little-endian |
| `DECIMAL(p,s)` | Packed, p/2 + 1 bytes, sign in the last nibble (`B` and `D` are negative) |
| `DECFLOAT` | IEEE 754 with densely packed digits, little-endian |
| `DATE`, `TIME`, `TIMESTAMP(s)` | Packed digits without a sign; 4, 3 and 7 + ⌈s/2⌉ bytes |
| `BOOLEAN` | 1 byte |
| `GRAPHIC`, `VARGRAPHIC`, `DBCLOB` | UTF-16 **big-endian (observed)** |
| `LONG VARCHAR`, `LONG VARGRAPHIC` | **Observed:** a variable-length slot pointing at a descriptor, never the value |
| `CHAR(n CODEUNITS32)`, `GRAPHIC(n CODEUNITS32)` | **Observed:** 4 bytes reserved per character, padded with blanks |
| LOB | `0x69` and 3 more bytes, then inline data; `0x80` alone for empty; otherwise a descriptor of where it is stored |

## Catalog

**Observed:** for a column with a distinct type, `SYSCAT.COLUMNS` has 0 for `LENGTH`, `SCALE`
and `CODEPAGE`. The real values are in `SYSCAT.DATATYPES`.
