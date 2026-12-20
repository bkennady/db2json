-- Produces log.bin: the cases wal2json's regression tests and bug fixes cover that the
-- other workloads here did not. docs/WAL2JSON_TESTS.md says which is which, and
-- tests/wal2json.rs checks the events. The SQL is written for Db2, not copied.
-- Statements end with @ and autocommit is on until it is switched off below.

-- insert1: names that need escaping in SQL, in JSON, or in both.
CREATE TABLE "w2j ""schema"."t "" with 'quotes'" ("id" INT NOT NULL PRIMARY KEY, "col spaces" INT, "col""quotes" INT, "back\slash" INT, "dot.ted" INT, "ID" INT, "naïve😀" INT) DATA CAPTURE CHANGES@
INSERT INTO "w2j ""schema"."t "" with 'quotes'" VALUES (1, 2, 3, 4, 5, 6, 7)@

-- specialvalue: characters JSON must escape, and ones it must leave alone.
CREATE TABLE W_TEXT (ID INT NOT NULL, V VARCHAR(100)) DATA CAPTURE CHANGES@
INSERT INTO W_TEXT VALUES (1, U&'valid: '' " \\ / \0008 \000C \000A \000D \0009 \207F \967F invalid: \\g \\k end')@
INSERT INTO W_TEXT VALUES (2, 'nul:' || X'00' || ':' || U&'\0001\001F\007F\0085\2028\2029\FEFF')@
INSERT INTO W_TEXT VALUES (3, 'null'), (4, NULL), (5, ''), (6, '  blanks  '), (7, '{"a": [1, "x"]}'), (8, '\x41 \u0041')@

-- default: a value left out, one given as NULL, and one set back.
CREATE TABLE W_DEFAULT (ID INT NOT NULL, V VARCHAR(40) WITH DEFAULT 'a "quoted" default\	''tab''', N INT WITH DEFAULT 6) DATA CAPTURE CHANGES@
INSERT INTO W_DEFAULT (ID) VALUES (1)@
INSERT INTO W_DEFAULT VALUES (2, NULL, NULL)@
UPDATE W_DEFAULT SET V = DEFAULT, N = DEFAULT WHERE ID = 2@

-- insert1, numeric_data_types_as_string: numbers at the edge of what each type holds.
CREATE TABLE W_FLOAT (ID INT NOT NULL, R REAL, D DOUBLE) DATA CAPTURE CHANGES@
INSERT INTO W_FLOAT VALUES (1, 876.563452345, 1.23), (2, 3.4028234663852886E+38, 1.7976931348623157E+308), (3, 1.1754943508222875E-38, 2.2250738585072014E-308), (4, 16777216, 9007199254740993), (5, 0.1, 0.1)@

-- update1, update4, delete1, pk: composite keys, and rows with no key to tell them apart.
CREATE TABLE W_KEYS (A INT NOT NULL, B INT NOT NULL, V VARCHAR(10), PRIMARY KEY (A, B)) DATA CAPTURE CHANGES@
INSERT INTO W_KEYS VALUES (1, 1, 'x'), (1, 2, 'y')@
UPDATE W_KEYS SET B = 3 WHERE A = 1 AND B = 2@
UPDATE W_KEYS SET A = -A, V = 'both' WHERE B = 1@
UPDATE W_KEYS SET V = V WHERE B = 3@
DELETE FROM W_KEYS WHERE A = -1@
CREATE TABLE W_NOKEY (V VARCHAR(10), N INT) DATA CAPTURE CHANGES@
INSERT INTO W_NOKEY VALUES ('same', NULL), ('same', NULL)@
UPDATE W_NOKEY SET N = 1@
DELETE FROM W_NOKEY@

-- toast: values stored outside the row, when the statement does not touch them.
CREATE TABLE W_LOB (ID INT NOT NULL, C CLOB(1M) INLINE LENGTH 200, N INT) DATA CAPTURE CHANGES@
INSERT INTO W_LOB VALUES (1, REPEAT(CLOB('q'), 5000), 1), (2, 'inline', 1)@
UPDATE W_LOB SET N = 2@
UPDATE W_LOB SET C = 'now inline' WHERE ID = 1@
UPDATE W_LOB SET C = REPEAT(CLOB('r'), 5000) WHERE ID = 2@
DELETE FROM W_LOB@
-- The nearest thing Db2 has to REPLICA IDENTITY FULL for long fields.
CREATE TABLE W_LONGVAR (ID INT NOT NULL, LV LONG VARCHAR, N INT)@
ALTER TABLE W_LONGVAR DATA CAPTURE CHANGES INCLUDE LONGVAR COLUMNS@
INSERT INTO W_LONGVAR VALUES (1, 'long value', 1)@
UPDATE W_LONGVAR SET N = 2@
DELETE FROM W_LONGVAR@

-- bytea: a long binary value that stays in the row.
CREATE TABLE W_BYTES (ID INT NOT NULL, B VARBINARY(20000), N INT) IN TS32K DATA CAPTURE CHANGES@
INSERT INTO W_BYTES VALUES (1, CAST(REPEAT(BX'00225CFF', 4500) AS VARBINARY(20000)), 1), (2, BX'', 1), (3, NULL, 1)@
UPDATE W_BYTES SET N = 2 WHERE ID = 1@
DELETE FROM W_BYTES WHERE ID = 1@

-- include_domain_data_type: types of one name in two schemas, one needing quotes.
CREATE DISTINCT TYPE W_SAME AS VARCHAR(10)@
CREATE DISTINCT TYPE "int".W_SAME AS INTEGER@
CREATE TABLE W_TYPES (ID INT NOT NULL, A W_SAME, B "int".W_SAME) DATA CAPTURE CHANGES@
INSERT INTO W_TYPES VALUES (1, W_SAME('text'), "int".W_SAME(42))@

-- truncate: of an empty table, of a partitioned one, and followed by an insert.
CREATE TABLE W_TRUNC (ID INT NOT NULL) DATA CAPTURE CHANGES@
TRUNCATE TABLE W_TRUNC IMMEDIATE@
CREATE TABLE W_TRUNC_PART (ID INT NOT NULL) PARTITION BY RANGE (ID) (STARTING 0 ENDING 10 EVERY 5) DATA CAPTURE CHANGES@
INSERT INTO W_TRUNC_PART VALUES (1), (7)@
TRUNCATE TABLE W_TRUNC_PART IMMEDIATE@
CREATE TABLE W_TRUNC_RB (ID INT NOT NULL) DATA CAPTURE CHANGES@
INSERT INTO W_TRUNC_RB VALUES (1), (2)@
CREATE TABLE W_RENAME (A INT NOT NULL, B INT NOT NULL, V INT) DATA CAPTURE CHANGES@
INSERT INTO W_RENAME VALUES (1, 10, 100)@
CREATE TABLE W_SP (ID INT NOT NULL PRIMARY KEY, V VARCHAR(3500)) DATA CAPTURE CHANGES@
CREATE TABLE W_OTHER (ID INT NOT NULL) DATA CAPTURE CHANGES@
!catch_up@

UPDATE COMMAND OPTIONS USING C OFF@
COMMIT@
TRUNCATE TABLE W_TRUNC IMMEDIATE@
INSERT INTO W_TRUNC VALUES (1)@
INSERT INTO W_OTHER VALUES (1)@
COMMIT@
-- PostgreSQL undoes a TRUNCATE. Db2 does not: W_TRUNC_RB is empty after this, though the
-- insert that followed the truncate is undone like any other.
TRUNCATE TABLE W_TRUNC_RB IMMEDIATE@
INSERT INTO W_TRUNC_RB VALUES (3)@
ROLLBACK@
INSERT INTO W_TRUNC_RB VALUES (4)@
COMMIT@

-- rename_column: a column renamed between changes of one transaction (Db2 refuses to
-- rename one that is in an index, SQL0478N, so never a key), then two
-- columns that trade names, which leaves a layout nothing but the names tells apart.
INSERT INTO W_RENAME VALUES (2, 20, 200)@
ALTER TABLE W_RENAME RENAME COLUMN A TO G@
INSERT INTO W_RENAME VALUES (3, 30, 300)@
UPDATE W_RENAME SET V = 101 WHERE G = 1@
COMMIT@
!catch_up@
ALTER TABLE W_RENAME RENAME COLUMN G TO T@
ALTER TABLE W_RENAME RENAME COLUMN B TO G@
ALTER TABLE W_RENAME RENAME COLUMN T TO B@
INSERT INTO W_RENAME (B, G, V) VALUES (4, 40, 400)@
COMMIT@

-- savepoint: nested, one released, one rolled back to with another inside it.
INSERT INTO W_SP VALUES (1, 'marie')@
SAVEPOINT SP1 ON ROLLBACK RETAIN CURSORS@
INSERT INTO W_SP VALUES (2, 'ernesto')@
SAVEPOINT SP2 ON ROLLBACK RETAIN CURSORS@
INSERT INTO W_SP VALUES (3, 'peter')@
SAVEPOINT SP3 ON ROLLBACK RETAIN CURSORS@
INSERT INTO W_SP VALUES (4, 'albert')@
ROLLBACK TO SAVEPOINT SP2@
RELEASE SAVEPOINT SP1@
INSERT INTO W_SP VALUES (5, 'francisco')@
COMMIT@
-- Rows that move to another page and back again when the savepoint is undone.
INSERT INTO W_SP VALUES (10, REPEAT('x', 1500)), (11, REPEAT('y', 1500))@
COMMIT@
UPDATE W_SP SET V = 'kept' WHERE ID = 5@
SAVEPOINT SP4 ON ROLLBACK RETAIN CURSORS@
UPDATE W_SP SET V = REPEAT('z', 3400) WHERE ID = 1@
UPDATE W_SP SET V = REPEAT('w', 3000) WHERE ID = 1@
DELETE FROM W_SP WHERE ID = 2@
ROLLBACK TO SAVEPOINT SP4@
UPDATE W_SP SET V = 'after' WHERE ID = 1@
COMMIT@
-- include_empty_transaction: nothing left to commit.
SAVEPOINT SP5 ON ROLLBACK RETAIN CURSORS@
INSERT INTO W_SP VALUES (20, 'gone')@
ROLLBACK TO SAVEPOINT SP5@
COMMIT@
-- One row changed again and again, and gone by the commit.
INSERT INTO W_SP VALUES (30, 'a')@
UPDATE W_SP SET V = 'b' WHERE ID = 30@
UPDATE W_SP SET V = 'c', ID = 31 WHERE ID = 30@
DELETE FROM W_SP WHERE ID = 31@
COMMIT@
-- A statement that fails on its third row, in a transaction that goes on. Db2 undoes
-- the two rows before it, with no savepoint in sight.
INSERT INTO W_SP VALUES (40, 'before')@
BEGIN
  DECLARE CONTINUE HANDLER FOR SQLSTATE '23505' BEGIN END;
  INSERT INTO W_SP VALUES (41, 'gone'), (42, 'gone'), (40, 'duplicate');
END@
INSERT INTO W_SP VALUES (43, 'after')@
COMMIT@
