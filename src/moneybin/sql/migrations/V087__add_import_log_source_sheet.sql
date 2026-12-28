-- Old Excel batches stay NULL: which sheet they read was never recorded.
ALTER TABLE app.import_log ADD COLUMN IF NOT EXISTS source_sheet VARCHAR;
