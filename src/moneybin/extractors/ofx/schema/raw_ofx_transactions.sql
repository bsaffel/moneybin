/* Transaction records extracted from OFX/QFX files; one record per transaction per account per source file */
CREATE TABLE IF NOT EXISTS raw.ofx_transactions (
    source_transaction_id VARCHAR, -- OFX FITID element; institution-assigned unique transaction identifier
    source_account_key VARCHAR, -- Account this transaction belongs to; foreign key to raw.ofx_accounts; part of primary key
    transaction_type VARCHAR, -- OFX TRNTYPE element, e.g. DEBIT, CREDIT, CHECK, INT, DIV
    date_posted TIMESTAMPTZ, -- UTC instant represented by OFX DTPOSTED
    date_posted_source_date DATE, -- Calendar date stated by DTPOSTED before UTC normalization; maps to transaction_date in core
    amount DECIMAL(18, 2), -- OFX TRNAMT element; negative = expense, positive = income
    payee VARCHAR, -- OFX NAME element (payee/merchant); mapped to description in core
    memo VARCHAR, -- OFX MEMO element; supplemental transaction notes from the institution
    check_number VARCHAR, -- OFX CHECKNUM element; check number for paper checks; NULL for electronic transactions
    source_file VARCHAR, -- Path to the OFX/QFX file this record was loaded from; part of primary key
    extracted_at TIMESTAMPTZ, -- Timestamp when the OFX file was parsed
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- Timestamp when this record was inserted into the database
    import_id VARCHAR, -- UUID of the import batch this row belongs to; NULL for rows imported before V003
    source_type VARCHAR DEFAULT 'ofx', -- Format taxonomy marker; always 'ofx' for OFX/QFX/QBO files
    source_origin VARCHAR, -- Institution slug derived from <FI><ORG> or filename heuristic; NULL for legacy rows
    currency_code VARCHAR, -- OFX CURDEF, verbatim (e.g. USD); NULL if the source statement lacked one
    fitid_repaired BOOLEAN DEFAULT FALSE, -- TRUE when the extractor rewrote source_transaction_id to break a FITID collision; the only proof staging may use to retire the id this row superseded
    to_amount DECIMAL(18, 2), -- Received-leg amount for a source-provided single-row currency conversion; NULL when absent
    to_currency VARCHAR, -- Received-leg currency for a source-provided single-row currency conversion; NULL when absent
    PRIMARY KEY (source_transaction_id, source_account_key, source_file)
);
