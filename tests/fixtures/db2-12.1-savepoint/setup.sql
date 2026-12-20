-- Runs before the capture starts. Statements end with @ and autocommit is on.
-- The REORG gives the table a compression dictionary, so its rows are logged compressed.
CREATE TABLE S_ROWCOMP (ID INT NOT NULL, A VARCHAR(3500), B CHAR(40), D DECIMAL(9,2)) COMPRESS YES DATA CAPTURE CHANGES@
INSERT INTO S_ROWCOMP WITH G (N) AS (VALUES 1 UNION ALL SELECT N + 1 FROM G WHERE N < 5000) SELECT N, 'repeated text value for compression ' || N, 'another padded constant', 12.34 FROM G@
CALL SYSPROC.ADMIN_CMD('REORG TABLE S_ROWCOMP RESETDICTIONARY')@
