/* Imported financial transactions from tabular file sources (CSV, TSV, Excel,
   Parquet, Feather). Each row represents a single transaction as extracted from the
   source file with minimal transformation — amounts are sign-normalized but all
   original values are preserved for audit. */
CREATE TABLE IF NOT EXISTS raw.tabular_transactions (
    transaction_id VARCHAR NOT NULL,            -- Deterministic identifier: source_account_key:source_transaction_id when available, else source-prefixed SHA-256 of date|amount|description|source_account_key; only repeated identical content adds an occurrence suffix
    source_account_key VARCHAR NOT NULL,                -- Source-system account identifier; for multi-account files extracted from per-row account column, for single-account files provided or generated
    transaction_date DATE NOT NULL,             -- Primary transaction date parsed from source using detected or specified date format
    post_date DATE,                             -- Settlement or posting date when distinct from transaction date; NULL if source provides only one date
    amount DECIMAL(18, 2) NOT NULL,             -- Normalized amount: negative = expense, positive = income regardless of source sign convention
    original_amount VARCHAR,                    -- Raw amount string exactly as it appeared in the source file before sign normalization and parsing
    original_date_str VARCHAR,                  -- Raw date string exactly as it appeared in the source file before format parsing
    description VARCHAR,                        -- Primary transaction description, payee, or merchant name from source
    memo VARCHAR,                               -- Supplementary transaction details, extended description, or notes from source
    category VARCHAR,                           -- Source-provided transaction category if present; preserved as-is for migration bootstrap, not MoneyBin categorization
    subcategory VARCHAR,                        -- Source-provided transaction subcategory if present; preserved as-is
    transaction_type VARCHAR,                   -- Source-provided transaction type (e.g. Sale, Return, Payment, Dividend, Fee, Transfer)
    status VARCHAR,                             -- Source-provided transaction status (e.g. Cleared, Pending, Posted, Reconciled)
    check_number VARCHAR,                       -- Check or cheque number for check-based transactions
    source_transaction_id VARCHAR,              -- Institution-assigned unique transaction identifier if present; strongest dedup signal for same-source re-imports
    reference_number VARCHAR,                   -- Institution-assigned reference, confirmation, or receipt number; not guaranteed unique across transactions
    balance DECIMAL(18, 2),                     -- Running account balance after this transaction if provided by source
    currency VARCHAR,                           -- ISO 4217 currency code if present in source (e.g. USD, EUR); captured now, multi-currency processing deferred
    member_name VARCHAR,                        -- Account holder, cardholder, or member name if present in source
    source_file VARCHAR NOT NULL,               -- Source path or locator supplied to the extractor; not necessarily absolute
    source_type VARCHAR NOT NULL,               -- Import pathway that produced this record: csv, tsv, excel, parquet, feather, pipe, pdf
    source_origin VARCHAR NOT NULL,             -- Institution/connection/format that produced this data (e.g. "chase_credit", "tiller", Plaid item_id); scopes Tier 2b dedup
    import_id VARCHAR NOT NULL,                 -- UUID linking this row to its import batch in app.import_log; enables import reverting and history
    row_number INTEGER,                         -- 1-based row/line number in the source file for import diagnostics; never contributes to transaction identity
    extracted_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- Timestamp when the extraction pipeline processed this record
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,    -- Timestamp when this record was written to the raw table
    deleted_from_source_at TIMESTAMPTZ,                  -- For live tabular sources (gsheet): timestamp when this row was observed absent from the source on the most recent pull. NULL means the row is currently present in source (or the source is non-live like a one-shot CSV import).
    to_amount DECIMAL(18, 2),                   -- Received-leg amount for a source-provided single-row currency conversion; NULL when absent
    to_currency VARCHAR,                        -- Received-leg currency for a source-provided single-row currency conversion; NULL when absent
    PRIMARY KEY (transaction_id, source_account_key, source_file)
);
