-- Runs before the capture starts. Statements end with @ and autocommit is on.
CREATE TABLE R_CMP (ID INT NOT NULL, A VARCHAR(100), B CHAR(40)) COMPRESS YES DATA CAPTURE CHANGES@
INSERT INTO R_CMP WITH G (N) AS (VALUES 1 UNION ALL SELECT N + 1 FROM G WHERE N < 3000) SELECT N, 'dictionary rebuild text ' || N, 'constant padding for the dictionary' FROM G@
CALL SYSPROC.ADMIN_CMD('REORG TABLE R_CMP RESETDICTIONARY')@
