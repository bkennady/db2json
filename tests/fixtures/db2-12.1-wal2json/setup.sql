-- Runs before the capture starts. Statements end with @ and autocommit is on.
CREATE BUFFERPOOL BP32K PAGESIZE 32K@
CREATE TABLESPACE TS32K PAGESIZE 32K BUFFERPOOL BP32K@
