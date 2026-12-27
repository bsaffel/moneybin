/* The opening and closing balances a PDF statement prints, one row per printed
   balance. Written only when the statement's rows load and reconcile. */
CREATE TABLE IF NOT EXISTS raw.pdf_balances (
    source_account_key VARCHAR NOT NULL, -- Source-native account key; matches raw.tabular_accounts for the same statement
    source_type VARCHAR NOT NULL,        -- Always 'pdf'
    source_origin VARCHAR NOT NULL,      -- Account-link namespace of the statement
    balance_date DATE NOT NULL,          -- Closing: the period end. Opening: the day before the period start
    balance DECIMAL(18, 2) NOT NULL,     -- Negative when owed, by the statement's sign convention
    balance_kind VARCHAR NOT NULL,       -- 'opening' or 'closing'
    currency_code VARCHAR,               -- ISO 4217 code the statement prints; NULL when it prints none
    source_file VARCHAR NOT NULL,        -- Path of the imported PDF
    import_id VARCHAR NOT NULL,          -- Import that wrote this row (FK to app.import_log; reversibility)
    extracted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, -- When the balance was read from the file
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,    -- When the row landed here; does not change on re-import
    PRIMARY KEY (source_account_key, balance_date, balance_kind, source_file)
);
