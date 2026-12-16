-- Produces log.bin: a row-compressed table whose dictionary is rebuilt twice while
-- the reader is behind. Captured on Db2 12.1 after every statement had run.
-- Before the capture starts, create this (it is not captured):
--   CREATE TABLE R_CMP (ID INT NOT NULL, A VARCHAR(100), B CHAR(40)) COMPRESS YES DATA CAPTURE CHANGES
--     then insert 3000 rows of 'dictionary rebuild text ' || CHAR(I) with B set to
--     'constant padding for the dictionary', and REORG TABLE R_CMP RESETDICTIONARY.
-- Statements end with ; and run in one session with autocommit off.
-- Row 100001 is compressed with the first dictionary, which Db2 no longer has by the
-- time of the capture: its insert comes back with sqlcode -204.
INSERT INTO R_CMP VALUES (100001, 'dictionary rebuild text one', 'constant padding for the dictionary');
COMMIT;
CALL SYSPROC.ADMIN_CMD('REORG TABLE R_CMP RESETDICTIONARY');
-- Compressed with the second dictionary, which Db2 keeps as the historical one.
-- REORG recompressed row 100001, so the update's before image is readable.
INSERT INTO R_CMP VALUES (100002, 'dictionary rebuild text two', 'constant padding for the dictionary');
UPDATE R_CMP SET A = 'dictionary rebuild text one updated' WHERE ID = 100001;
COMMIT;
CALL SYSPROC.ADMIN_CMD('REORG TABLE R_CMP RESETDICTIONARY');
INSERT INTO R_CMP VALUES (100003, 'dictionary rebuild text three', 'constant padding for the dictionary');
COMMIT;
