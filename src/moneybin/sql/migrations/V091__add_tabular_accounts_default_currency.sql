-- Existing rows stay NULL: the home currency at their import was never recorded.
ALTER TABLE raw.tabular_accounts ADD COLUMN IF NOT EXISTS default_currency VARCHAR;
