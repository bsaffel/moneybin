/* Account details extracted from OFX/QFX files; one record per account per source file per extraction timestamp */
CREATE TABLE IF NOT EXISTS raw.ofx_accounts (
    source_account_key VARCHAR, -- Unique account identifier from OFX <ACCTID> element; part of primary key
    routing_number VARCHAR, -- ABA bank routing number from OFX <BANKID> element; NULL when not present in file
    account_type VARCHAR, -- Account classification from OFX <ACCTTYPE>, e.g. CHECKING, SAVINGS, CREDITLINE; CREDITCARD or INVESTMENT when the statement is a <CCSTMTRS>/<INVSTMTRS> (neither container carries <ACCTTYPE>). Source vocabulary -- prep normalizes it via seeds.account_type_map
    institution_org VARCHAR, -- Financial institution name from OFX <ORG> element; mapped to institution_name in core
    institution_fid VARCHAR, -- Financial institution identifier from OFX <FID> element; used in OFX routing
    source_file VARCHAR, -- Path to the OFX/QFX file this record was loaded from; part of primary key
    extracted_at TIMESTAMPTZ, -- Timestamp when the OFX file was parsed; part of primary key to allow re-extraction
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP, -- Timestamp when this record was inserted into the database
    import_id VARCHAR, -- UUID of the import batch this row belongs to; NULL for rows imported before V003
    source_type VARCHAR DEFAULT 'ofx', -- Format taxonomy marker; always 'ofx' for OFX/QFX/QBO files
    source_origin VARCHAR, -- Institution slug resolved at import time; scopes source_native against slug collisions (matches app.account_links.source_origin for the staging JOIN)
    PRIMARY KEY (source_account_key, source_file, extracted_at)
);
