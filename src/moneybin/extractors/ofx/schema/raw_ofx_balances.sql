/* Account balance snapshots from OFX/QFX files; one record per account per statement period per source file */
CREATE TABLE IF NOT EXISTS raw.ofx_balances (
    source_account_key VARCHAR, -- Account this balance snapshot belongs to; foreign key to raw.ofx_accounts; part of primary key
    statement_start_date TIMESTAMPTZ, -- Start of the statement period covered by this OFX file
    statement_end_date TIMESTAMPTZ, -- End of the statement period covered by this OFX file; part of primary key
    statement_start_source_date DATE, -- Calendar date stated by DTSTART before UTC normalization
    statement_end_source_date DATE, -- Calendar date stated by DTEND before UTC normalization
    ledger_balance DECIMAL(18, 2), -- OFX LEDGERBAL: settled balance including pending items
    ledger_balance_date TIMESTAMPTZ, -- OFX DTASOF for the ledger balance snapshot
    ledger_balance_source_date DATE, -- Calendar date stated by LEDGERBAL DTASOF before UTC normalization
    available_balance DECIMAL(18, 2), -- OFX AVAILBAL: funds available for withdrawal; NULL when not provided
    source_file VARCHAR, -- Path to the OFX/QFX file this record was loaded from; part of primary key
    extracted_at TIMESTAMPTZ, -- Timestamp when the OFX file was parsed
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- Timestamp when this record was inserted into the database
    import_id VARCHAR, -- UUID of the import batch this row belongs to; NULL for rows imported before V003
    source_type VARCHAR DEFAULT 'ofx', -- Format taxonomy marker; always 'ofx' for OFX/QFX/QBO files
    source_origin VARCHAR, -- Institution slug resolved at import time; scopes source_native against slug collisions (matches app.account_links.source_origin for the staging JOIN)
    currency_code VARCHAR, -- OFX CURDEF, verbatim (e.g. USD); NULL if the source statement lacked one
    PRIMARY KEY (source_account_key, statement_end_date, source_file)
);
