/* Every name an account has had. The current row is the account's account_name; former
   rows keep resolving to the same account and are never given to another one.
   Written only through AccountNamesRepo, which computes the handle and keeps exactly one
   current row per account (DuckDB has no partial unique index). See docs/specs/account-names.md. */
CREATE TABLE IF NOT EXISTS app.account_names (
    handle       VARCHAR NOT NULL PRIMARY KEY, -- Typeable form of account_name, computed by account_handle(); unique across current and former names
    account_id   VARCHAR NOT NULL,             -- Canonical account the name belongs to; foreign key to core.dim_accounts.account_id
    account_name VARCHAR NOT NULL,             -- The name as shown, 1-80 characters; free text once a person has set it
    is_current   BOOLEAN NOT NULL,             -- TRUE for the one name the account shows now; FALSE for a former name
    created_at   TIMESTAMPTZ NOT NULL,         -- When the account first took this name
    replaced_at  TIMESTAMPTZ,                  -- When the name stopped being current; NULL while current
    updated_at   TIMESTAMPTZ NOT NULL          -- Last change to this row; folded into core.dim_accounts.updated_at
);
