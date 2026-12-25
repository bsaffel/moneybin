/* One row per canonical transaction, keyed by transaction_id. Account/category/
   merchant joins are many-to-one; notes, tags, and splits aggregate before joining
   to preserve header cardinality. Amount is additive within one currency; use
   fct_transaction_lines for split-category totals and never sum both grains.
   Canonical transactions fact view; reads from the deduplicated merged layer
   with categorization and merchant joins; negative amount = expense, positive = income.
   Curation columns (notes/tags/splits + counts) join from app.* per Architectural
   Pattern 1: app.* writes are flat-relational; consumers read DuckDB nested types.
   Query examples for the LLM: see src/moneybin/services/schema_catalog.py (EXAMPLES dict). */
MODEL (
  name core.fct_transactions,
  kind VIEW,
  grain transaction_id
);

WITH notes_agg AS (
  SELECT
    transaction_id,
    ARRAY_AGG(
      {'note_id': note_id, 'text': text, 'author': author, 'created_at': created_at} ORDER BY created_at
    ) AS notes,
    COUNT(*) AS note_count,
    MAX(created_at) AS notes_latest
  FROM app.transaction_notes
  GROUP BY
    transaction_id
), tags_agg AS (
  SELECT
    transaction_id,
    ARRAY_AGG(tag ORDER BY tag) AS tags,
    COUNT(*) AS tag_count,
    MAX(applied_at) AS tags_latest
  FROM app.transaction_tags
  GROUP BY
    transaction_id
), splits_agg AS (
  SELECT
    s.transaction_id,
    ARRAY_AGG(
      {'split_id': s.split_id, 'amount': s.amount, 'category': COALESCE(sdc.category, s.category), 'subcategory': COALESCE(sdc.subcategory, s.subcategory), 'note': s.note} ORDER BY s.ord, s.split_id
    ) AS splits,
    COUNT(*) AS split_count,
    MAX(s.created_at) AS splits_latest
  FROM app.transaction_splits AS s
  LEFT JOIN core.dim_categories AS sdc
    ON s.category_id = sdc.category_id
  GROUP BY
    s.transaction_id
), enriched AS (
  SELECT
    t.transaction_id,
    t.account_id,
    t.transaction_date,
    t.authorized_date,
    t.amount,
    ABS(t.amount) AS amount_absolute,
    CASE WHEN t.amount < 0 THEN 'expense' WHEN t.amount > 0 THEN 'income' ELSE 'zero' END AS transaction_direction,
    t.description,
    t.original_description,
    COALESCE(m.canonical_name, t.merchant_name) AS merchant_name,
    m.merchant_id,
    t.memo,
    COALESCE(dc.category, c.category) AS category,
    COALESCE(dc.subcategory, c.subcategory) AS subcategory,
    c.categorized_by,
    t.payment_channel,
    t.transaction_type,
    t.check_number,
    t.is_pending,
    t.pending_transaction_id,
    t.location_address,
    t.location_city,
    t.location_region,
    t.location_postal_code,
    t.location_country,
    t.location_latitude,
    t.location_longitude,
    COALESCE(t.currency_code, a.currency_code) AS currency_code,
    CASE WHEN t.currency_code IS NULL THEN account_base.updated_at END AS inherited_currency_latest, /* Not dim_accounts' own updated_at, which also moves when the account is renamed. */
    a.archived_changed_at, /* Moves is_categorizable for every row of the account, so every row folds it into updated_at. */
    CASE
      WHEN EXISTS(
        SELECT
          1
        FROM app.account_links AS links
        WHERE
          links.account_id = t.account_id
          AND links.source_type = 'simplefin'
          AND links.ref_kind = 'source_native'
          AND links.status = 'accepted'
      )
      THEN GREATEST(account_base.account_type_changed_at, account_base.account_subtype_changed_at)
    END AS classification_latest, /* Retained links survive SimpleFIN eligibility holds and a change of canonical source in mixed groups. */
    t.canonical_source_type AS source_type,
    t.source_count,
    t.match_confidence,
    t.source_extracted_at,
    COALESCE(bt_debit.transfer_id, bt_credit.transfer_id) AS transfer_pair_id,
    (
      NOT bt_debit.transfer_id IS NULL OR NOT bt_credit.transfer_id IS NULL
    ) AS is_transfer, /* `NOT x IS NULL` is sqlmesh-format's canonical form; do not rewrite to `IS NOT NULL`. */
    (
      NOT a.account_id IS NULL AND NOT a.archived
    ) AS account_resolved_unarchived, /* Internal to is_categorizable; not projected. Tests a.account_id because a.archived is NULL for an unresolved account. */
    t.loaded_at,
    c.categorized_at,
    n.notes,
    n.note_count,
    n.notes_latest,
    tg.tags,
    tg.tag_count,
    tg.tags_latest,
    s.splits,
    s.split_count,
    s.splits_latest,
    COALESCE(s.split_count, 0) > 0 AS has_splits
  FROM prep.int_transactions__merged AS t
  LEFT JOIN app.transaction_categories AS c
    ON t.transaction_id = c.transaction_id
  LEFT JOIN core.dim_categories AS dc
    ON c.category_id = dc.category_id
  LEFT JOIN core.dim_merchants AS m
    ON c.merchant_id = m.merchant_id
  LEFT JOIN core.bridge_transfers AS bt_debit
    ON t.transaction_id = bt_debit.debit_transaction_id
  LEFT JOIN core.bridge_transfers AS bt_credit
    ON t.transaction_id = bt_credit.credit_transaction_id
  LEFT JOIN prep.int_accounts__merged AS account_base
    ON t.account_id = account_base.account_id
  LEFT JOIN core.dim_accounts AS a
    ON t.account_id = a.account_id
  LEFT JOIN notes_agg AS n
    ON t.transaction_id = n.transaction_id
  LEFT JOIN tags_agg AS tg
    ON t.transaction_id = tg.transaction_id
  LEFT JOIN splits_agg AS s
    ON t.transaction_id = s.transaction_id
)
SELECT
  transaction_id, /* Gold key: deterministic SHA-256 hash, unique per real-world transaction */
  account_id, /* Foreign key to core.dim_accounts */
  merchant_id, /* Foreign key to core.dim_merchants.merchant_id; NULL when no canonical merchant has been resolved for this transaction. Reports should GROUP/PARTITION on this FK; merchant_name is for display. */
  pending_transaction_id, /* ID of the pending transaction this record resolved */
  transfer_pair_id, /* FK to core.bridge_transfers.transfer_id; NULL if not a transfer */
  description, /* Payee or merchant description from highest-priority source */
  original_description, /* Raw, unmodified bank-statement description from the source (Plaid original_description); NULL when the source has no separate raw form. Distinct from description (cleaned) and memo (supplementary). */
  merchant_name, /* Normalized merchant name from core.dim_merchants; falls back to source value */
  memo, /* Additional notes from highest-priority source */
  category, /* Spending category resolved via category_id FK to core.dim_categories; falls back to app.transaction_categories.category snapshot for orphaned rows. Only a MoneyBin categorization reaches it: category text a source supplied (a CSV column, a Plaid PFC code) never does, and becomes a category only through a mapping in app.category_source_map. An uncategorized row is NULL, which is what the queue filter (is_categorizable AND category IS NULL) selects on. The source's own text stays in prep.int_transactions__merged (category, plaid_category) */
  subcategory, /* Spending subcategory resolved via FK; same fallback as category */
  categorized_by, /* How the category was assigned: rule, ai, user, or NULL if uncategorized */
  payment_channel, /* Payment channel (online, in store, other) */
  transaction_type, /* Source-specific transaction type code */
  check_number, /* Check number for check transactions; NULL otherwise */
  location_address, /* Merchant street address */
  location_city, /* Merchant city */
  location_region, /* Merchant state or region */
  location_postal_code, /* Merchant postal code */
  location_country, /* Merchant country code */
  source_type, /* Canonical source type: highest-priority source in the merge group */
  STRFTIME(transaction_date, '%Y-%m') AS transaction_year_month, /* YYYY-MM for period grouping */
  STRFTIME(transaction_date, '%Y') || '-Q' || QUARTER(transaction_date) AS transaction_year_quarter, /* YYYY-QN for period grouping */
  transaction_direction, /* Derived from amount sign: expense, income, or zero */
  currency_code, /* ISO 4217 currency code; the transaction's own captured currency, else inherited from core.dim_accounts.currency_code */
  amount, /* Transaction amount; negative = expense, positive = income */
  amount_absolute, /* Absolute value of amount; avoids sign handling in aggregations */
  location_latitude, /* Merchant latitude coordinate */
  location_longitude, /* Merchant longitude coordinate */
  source_count, /* Number of contributing source rows (1 for unmatched, 2+ for merged) */
  match_confidence, /* Match confidence score; NULL for unmatched records */
  DATE_PART('year', transaction_date) AS transaction_year, /* Calendar year */
  DATE_PART('month', transaction_date) AS transaction_month, /* Calendar month (1-12) */
  DATE_PART('day', transaction_date) AS transaction_day, /* Calendar day (1-31) */
  DATE_PART('dayofweek', transaction_date) AS transaction_day_of_week, /* Day of week: 0 = Sunday */
  notes, /* LIST(STRUCT(note_id, text, author, created_at)); chronological. NULL when no notes — use note_count > 0, not len(notes) > 0 */
  note_count, /* INTEGER count of notes; NULL when no notes exist for the transaction */
  tags, /* LIST(VARCHAR); sorted; 'namespace:value' or bare 'value'. NULL when no tags — filter via 'x' = ANY(tags) or tag_count > 0 */
  tag_count, /* INTEGER count of tags; NULL when no tags exist */
  splits, /* LIST(STRUCT(split_id, amount, category, subcategory, note)); ordered by ord. NULL when no splits */
  split_count, /* INTEGER count of splits; NULL when no splits exist */
  is_pending, /* True if any contributing source row is pending */
  is_transfer, /* TRUE if this transaction is part of a confirmed transfer pair */
  NOT is_transfer AND account_resolved_unarchived AS is_categorizable, /* TRUE when categorization works on this row: not a confirmed transfer leg, and its account resolved in core.dim_accounts and is not archived. Never NULL. A row needs a category when is_categorizable AND category IS NULL; the categorization service reads this column for its categorization queue, pending count and coverage */
  has_splits, /* BOOLEAN; TRUE when the transaction has one or more splits in app.transaction_splits */
  transaction_date, /* Date the transaction posted or settled; earliest across sources for merged records */
  authorized_date, /* Date the transaction was authorized; from highest-priority source */
  source_extracted_at, /* When the data was parsed from the source file */
  loaded_at, /* When this record was last written */
  GREATEST(
    loaded_at,
    COALESCE(categorized_at, loaded_at),
    COALESCE(notes_latest, loaded_at),
    COALESCE(tags_latest, loaded_at),
    COALESCE(splits_latest, loaded_at),
    COALESCE(inherited_currency_latest, loaded_at),
    COALESCE(archived_changed_at, loaded_at),
    COALESCE(classification_latest, loaded_at)
  ) AS updated_at /* Latest of all per-row input timestamps contributing to this row's current values. Advances on user edits to notes, tags, splits, categorization, an Account Currency inherited by a transaction without its own Currency, or archiving or restoring the account, which moves is_categorizable. Does not advance on idempotent SQLMesh re-applies. NULL-safe: DuckDB's GREATEST returns NULL if any arg is NULL, so optional inputs from LEFT JOINs are COALESCEd to loaded_at — without this, every uncategorized transaction had updated_at=NULL and incremental sync `WHERE updated_at > :last_sync` silently missed them. See docs/specs/core-updated-at-convention.md. */
FROM enriched
