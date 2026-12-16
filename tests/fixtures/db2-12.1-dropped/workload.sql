-- Produces log.bin: changes to tables that are dropped before they are read.
-- Before the capture starts, run this (it is not captured):
--   CREATE TABLE D_COMP (ID INT NOT NULL, A VARCHAR(100)) COMPRESS YES DATA CAPTURE CHANGES
--   then insert 5000 similar rows and REORG TABLE D_COMP RESETDICTIONARY.
-- Statements end with @ and autocommit is on.
CREATE TABLE D_PLAIN (ID INT NOT NULL) DATA CAPTURE CHANGES@
CREATE TABLE D_KEPT (ID INT NOT NULL) DATA CAPTURE CHANGES@
INSERT INTO D_PLAIN VALUES (1)@
INSERT INTO D_COMP VALUES (9001, 'repeated text value for compression 1')@
UPDATE D_COMP SET A = 'repeated text value for compression 2' WHERE ID = 9001@
INSERT INTO D_KEPT VALUES (1)@
DROP TABLE D_PLAIN@
DROP TABLE D_COMP@
INSERT INTO D_KEPT VALUES (2)@
