/* Audit log of every tabular file import. Each import batch gets a UUID that is
   stamped on every raw row it produces, enabling import history, reverting, and
   diagnostics. */
CREATE TABLE IF NOT EXISTS app.import_log (
    import_id VARCHAR PRIMARY KEY,              -- UUID generated at the start of each import batch
    source_file VARCHAR NOT NULL,               -- Absolute path to the imported file
    source_type VARCHAR NOT NULL,               -- File format: csv, tsv, excel, parquet, feather, pipe, pdf
    source_origin VARCHAR NOT NULL,             -- Format/institution that produced this data
    format_name VARCHAR,                        -- Name of the matched or saved format (NULL if no format matched)
    format_source VARCHAR,                      -- How the format was resolved: "built-in", "saved", "detected", "override"
    account_names JSON NOT NULL,                -- List of account names affected by this import
    status VARCHAR NOT NULL DEFAULT 'importing' CHECK (status IN ('importing', 'complete', 'partial', 'failed', 'reverted')), -- Lifecycle: importing → complete | partial | failed | reverted. gsheet drift events close as 'failed' here; the drift distinction lives on app.gsheet_connections.status
    rows_total INTEGER,                         -- Total rows in source file (before filtering)
    rows_imported INTEGER,                      -- Rows successfully written to raw tables
    rows_rejected INTEGER DEFAULT 0,            -- Rows that failed validation (with reasons in rejection_details)
    rows_skipped_trailing INTEGER DEFAULT 0,    -- Trailing junk rows removed by skip patterns
    rejection_details JSON,                     -- Per-rejected-row: [{row_number, reason}]
    detection_confidence VARCHAR,               -- Confidence tier of the column mapping: high, medium, low (NULL if format matched)
    number_format VARCHAR,                      -- Detected number convention: us, european, swiss_french, zero_decimal
    date_format VARCHAR,                        -- Date format string used for parsing
    sign_convention VARCHAR,                    -- Sign convention applied: negative_is_expense, negative_is_income, split_debit_credit, sign_from_type
    balance_validated BOOLEAN,                  -- Whether running balance validation passed (NULL if no balance column)
    started_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- When the import batch began
    completed_at TIMESTAMPTZ,                     -- When the import batch finished (NULL if still running or failed)
    reverted_at TIMESTAMPTZ,                      -- When the import was reverted (NULL if not reverted)
    -- Appended last so a fresh install and a V046-upgraded database agree on ordinal position.
    file_sha256 VARCHAR,                        -- SHA-256 over the source file bytes; identifies the same document across renames and moves. NULL for batches imported before this column existed
    -- Appended last for the same reason; V083 adds it to an upgraded database without the CHECK, which DuckDB's ADD COLUMN cannot carry.
    outcome VARCHAR CHECK (outcome IN ('imported', 'needs_decision', 'needs_help', 'kept_as_tables', 'unsupported')), -- What the import produced: imported (transactions loaded), needs_decision (waiting on the user), needs_help (stopped short; an AI assistant or the user must act), kept_as_tables (document stored as raw table rows, no transactions), unsupported (nothing MoneyBin can read). rows_imported counts transactions for imported and table rows for kept_as_tables. NULL while importing, and for batches that closed before this column existed
    source_sheet VARCHAR                        -- Worksheet an Excel import read; one workbook can be imported once per sheet. NULL for other files, for legacy .xls read on its default sheet, and for batches imported before this column existed
);
