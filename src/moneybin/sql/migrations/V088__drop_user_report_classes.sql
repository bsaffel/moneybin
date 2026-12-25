-- A saved report's query now runs against views that already hide account numbers,
-- so it needs no stored class map, approved downgrades or drift key.
ALTER TABLE app.user_reports DROP COLUMN IF EXISTS classes;
ALTER TABLE app.user_reports DROP COLUMN IF EXISTS class_downgrades;
ALTER TABLE app.user_reports DROP COLUMN IF EXISTS class_fingerprint;
