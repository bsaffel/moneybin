/* Bank accounts connected via Plaid; one record per account per institution */
CREATE TABLE IF NOT EXISTS raw.plaid_accounts (
    source_account_key VARCHAR NOT NULL,        -- Plaid account_id; globally unique per Plaid, but reissued when the item is relinked
    persistent_account_id VARCHAR,      -- Plaid persistent_account_id; survives relink, so it is the cross-connection identity ref. NULL where the institution does not supply one
    account_type VARCHAR,               -- depository, credit, loan, investment, other
    account_subtype VARCHAR,            -- checking, savings, credit card, etc.
    institution_name VARCHAR,           -- Human-readable name from Plaid
    name VARCHAR,                       -- Account name as the institution reports it; distinguishes sibling accounts that share one official_name
    official_name VARCHAR,              -- Official account name from the institution
    mask VARCHAR,                       -- Last 4 digits of the account number
    source_file VARCHAR NOT NULL,       -- Logical identifier: sync_{job_id} (last sync to touch this row)
    source_type VARCHAR NOT NULL DEFAULT 'plaid',
    source_origin VARCHAR NOT NULL,     -- provider_item_id; scopes dedup to the institution connection
    extracted_at TIMESTAMPTZ,             -- From metadata.synced_at
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    apy DECIMAL(18, 8),                 -- Annual percentage yield in percentage points
    holder_category VARCHAR,            -- Provider classification of the account holder
    PRIMARY KEY (source_account_key, source_origin)
);
