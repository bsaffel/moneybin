/* Canonical accounts dimension; deduplicated accounts from all sources, with
   user-controlled settings (archive, include_in_net_worth, Plaid-parity metadata)
   and the account's current name joined in as the single resolved source of truth.
   Per .claude/rules/database.md, no consumer joins app.account_settings directly.
   A view over the materialized prep.int_accounts__merged: the merge and the
   settings materialized models read live there, and the display-only settings
   are joined here so an edit to them, or a rename, shows on the next read
   (docs/specs/materialization-freshness-contract.md).
   Query examples for the LLM: see src/moneybin/services/schema_catalog.py (EXAMPLES dict). */
MODEL (
  name core.dim_accounts,
  kind VIEW,
  grain account_id
);

SELECT
  b.account_id, /* Canonical account identifier; opaque and stable across imports; foreign key in fct_transactions */
  COALESCE(n.account_name, 'Unnamed account') AS account_name, /* The account's one name, from app.account_names; changes only when a person changes it. 'Unnamed account' marks an account that has not been named yet, which the end of the next refresh fixes */
  n.handle, /* Typeable form of account_name (Joint Checking -> joint-checking); NULL only while the account has no name */
  COALESCE(s.official_name, b.official_name) AS official_name, /* Institution's formal account name: user override (app.account_settings) else Plaid official_name */
  b.account_type, /* Effective canonical type after user override */
  b.account_type_override, /* User override; NULL uses source evidence */
  b.source_account_type, /* Selected source evidence before override */
  COALESCE(s.account_subtype, b.account_subtype) AS account_subtype, /* Plaid-style subtype (checking, savings, credit card, mortgage, ...): user override else Plaid subtype */
  s.holder_category, /* 'personal' / 'business' / 'joint' */
  b.institution_slug, /* Canonical institution slug used to match accounts across sources; institution_name is for display only and does not slugify back to this */
  b.institution_fid, /* OFX financial institution identifier; NULL for tabular/plaid sources */
  b.routing_number, /* ABA bank routing number; merged first-non-null by source strength then recency; NULL when no source provided it */
  b.institution_name, /* Human-readable name of the financial institution */
  COALESCE(s.last_four, b.last_four_derived) AS last_four, /* Last 4 of account number: user-set app.account_settings.last_four, else derived per source (OFX source_account_key digits, Plaid mask, tabular account_number/masked). Never the full number. */
  b.source_type, /* Origin of the winning record after the cross-source merge: ofx, csv, tsv, excel, plaid, etc. */
  b.source_file, /* Path to the source file from which the winning record was loaded */
  b.investment_source_type, /* The source type whose investment rows feed this account's ledger (manual or plaid); NULL means every source. Read by core.fct_investment_transactions; see docs/specs/investment-source-choice.md */
  b.currency_code, /* ISO 4217 currency this account is denominated in: user override (app.account_settings) else the currency its own source reported (OFX CURDEF, Plaid iso_currency_code, tabular currency column), else the home currency recorded when a file import first wrote the account. NULL means genuinely unknown and stays that way — every monetary grain COALESCEs onto this column, so a literal default here would relabel the whole ledger and make the unknown-currency segment unreachable (multi-currency.md Requirements 3 and 8). system doctor's currency_integrity check surfaces NULLs for the user to resolve with `accounts set --currency`. */
  s.credit_limit, /* User-asserted credit limit on credit cards / lines */
  b.archived, /* Hides account from default list and from reports.net_worth */
  b.include_in_net_worth, /* Whether this account contributes to reports.net_worth */
  b.archived_at, /* The date the account stopped being part of the position; NULL while active. Lets a stock-measure report exclude the account only for dates after this one, instead of retroactively */
  b.extracted_at, /* Latest time the data was parsed from a contributing source */
  b.loaded_at, /* Latest time a contributing record was written to the raw table */
  b.investment_source_type_changed_at, /* When investment_source_type last changed, including a clear and an undo; folded into the investment ledger's and dim_holdings' updated_at so rows that re-enter the ledger do not rewind it */
  b.archived_changed_at, /* When archived last changed, including an undo; folded into updated_at here and on the account's core.fct_transactions rows, whose is_categorizable it moves */
  GREATEST(b.updated_at, s.updated_at, n.updated_at) AS updated_at /* Latest of all per-row input timestamps contributing to this row's current values. Folds prep.int_accounts__merged.updated_at, which carries every setting change time (investment source, archive, currency, cost-basis method), because an undo restores the settings row's own updated_at from the old image and advances only the change time. Does not advance on idempotent SQLMesh re-applies. See docs/specs/core-updated-at-convention.md. */
FROM prep.int_accounts__merged AS b
LEFT JOIN app.account_settings AS s
  ON b.account_id = s.account_id
LEFT JOIN app.account_names AS n
  ON b.account_id = n.account_id AND n.is_current
