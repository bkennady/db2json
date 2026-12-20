-- Produces log.bin: changes to tables that are dropped before they are read.
-- setup.sql runs before the capture starts.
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
