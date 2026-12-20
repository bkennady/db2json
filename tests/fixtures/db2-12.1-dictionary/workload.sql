-- Produces log.bin: a row-compressed table whose dictionary is rebuilt twice while
-- the reader is behind. Captured on Db2 12.1 after every statement had run.
-- setup.sql runs before the capture starts.
-- Statements end with @ and run in one session with autocommit off.
UPDATE COMMAND OPTIONS USING C OFF@
-- Row 100001 is compressed with the first dictionary, which Db2 no longer has by the
-- time of the capture: its insert comes back with sqlcode -204.
INSERT INTO R_CMP VALUES (100001, 'dictionary rebuild text one', 'constant padding for the dictionary')@
COMMIT@
CALL SYSPROC.ADMIN_CMD('REORG TABLE R_CMP RESETDICTIONARY')@
-- Compressed with the second dictionary, which Db2 keeps as the historical one.
-- REORG recompressed row 100001, so the update's before image is readable.
INSERT INTO R_CMP VALUES (100002, 'dictionary rebuild text two', 'constant padding for the dictionary')@
UPDATE R_CMP SET A = 'dictionary rebuild text one updated' WHERE ID = 100001@
COMMIT@
CALL SYSPROC.ADMIN_CMD('REORG TABLE R_CMP RESETDICTIONARY')@
INSERT INTO R_CMP VALUES (100003, 'dictionary rebuild text three', 'constant padding for the dictionary')@
COMMIT@
