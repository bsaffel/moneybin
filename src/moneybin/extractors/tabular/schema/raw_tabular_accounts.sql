/* Accounts discovered during tabular file imports. For single-account files, one
   record is created from the --new-account flag. For multi-account files (Tiller,
   Mint), one record per unique account found in the data. Account numbers are stored
   here (not per-transaction) and masked at the application layer for display. */
CREATE TABLE IF NOT EXISTS raw.tabular_accounts (
    source_account_key VARCHAR NOT NULL,                -- Source-native account key, NEVER a canonical MoneyBin account id; app.account_links maps it to the canonical id
    account_name VARCHAR NOT NULL,              -- Human-readable account label provided by user or extracted from multi-account file
    account_label VARCHAR,                      -- Display-safe form of account_name for core.dim_accounts.account_name: trailing last-four token dropped, embedded account numbers masked. NULL when no human authored a name and the importer synthesized one from the filename
    account_number VARCHAR,                     -- Full account number if available in source; stored encrypted at rest, masked at application layer for all output
    account_number_masked VARCHAR,              -- Last 4 digits for display (e.g. "...4521"); derived from account_number or extracted directly if source only provides masked
    account_type VARCHAR,                       -- Account type if known (e.g. checking, savings, credit, brokerage, investment)
    institution_name VARCHAR,                   -- Financial institution name from format metadata, source file content, or user input
    currency VARCHAR,                           -- Currency the source states for this account (ISO 4217 code); NULL when it states none or several
    source_file VARCHAR NOT NULL,               -- Source path or locator supplied to the extractor; not necessarily absolute
    source_type VARCHAR NOT NULL,               -- Import pathway that produced this record: csv, tsv, excel, parquet, feather, pipe, pdf
    source_origin VARCHAR NOT NULL,             -- Institution/connection/format that produced this data; matches the format name for tabular imports
    import_id VARCHAR NOT NULL,                 -- UUID linking this row to its import batch in app.import_log; enables import reverting and history
    extracted_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- Timestamp when the extraction pipeline processed this record
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,    -- Timestamp when this record was written to the raw table
    default_currency VARCHAR,                   -- The profile's home currency when this row was first written; the account takes it only while no source states a currency
    PRIMARY KEY (source_account_key, source_file)
);
