-- Produces log.bin from a database created with CODESET ISO8859-1 TERRITORY US, so
-- character data in the log is ISO-8859-1, not UTF-8. GRAPHIC types need a Unicode or
-- double-byte database and are not here. Statements end with @ and autocommit is on.
CREATE TABLE L_TEXT (ID INT NOT NULL, CH CHAR(5), VC VARCHAR(20), CL CLOB(1K) INLINE LENGTH 100, FB VARCHAR(4) FOR BIT DATA) DATA CAPTURE CHANGES@
INSERT INTO L_TEXT VALUES (1,'äé','ÿ£©½','clob ñ',X'E4FF')@
INSERT INTO L_TEXT (ID) VALUES (2)@
UPDATE L_TEXT SET VC='Ü' WHERE ID=1@
