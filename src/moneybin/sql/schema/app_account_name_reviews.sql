/* One row per account whose name MoneyBin had to make up or change, so the user can be
   asked about it once. Never blocks the account. Written only through
   AccountNameReviewsRepo. See docs/specs/account-names.md. */
CREATE TABLE IF NOT EXISTS app.account_name_reviews (
    account_id VARCHAR NOT NULL PRIMARY KEY, -- Canonical account whose name is in question
    status     VARCHAR NOT NULL              -- pending, kept, renamed, merged
        CHECK (status IN ('pending', 'kept', 'renamed', 'merged')),
    opened_at  TIMESTAMPTZ NOT NULL,         -- When MoneyBin wrote the name it is unsure of
    decided_at TIMESTAMPTZ,                  -- When the question was settled; NULL while pending
    decided_by VARCHAR                       -- Audit actor that settled it; NULL while pending
);
