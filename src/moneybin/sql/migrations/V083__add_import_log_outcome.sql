-- DuckDB's ADD COLUMN cannot carry a CHECK, so an upgraded database holds the plain column; ImportLogRepo validates the value on write.
ALTER TABLE app.import_log ADD COLUMN IF NOT EXISTS outcome VARCHAR;

-- A PDF closed as complete could be transactions or seeded table rows, and status cannot tell which, so PDF rows stay NULL rather than guess.
UPDATE app.import_log
SET outcome = CASE
    WHEN status IN ('complete', 'partial', 'reverted') AND source_type <> 'pdf' THEN 'imported'
    WHEN status = 'failed' THEN 'needs_help'
    ELSE NULL
END
WHERE outcome IS NULL;
