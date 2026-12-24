MODEL (
  name prep.stg_manual__transactions,
  kind VIEW
);

/* category and subcategory are nulled out when blank for the reason
   stg_plaid__accounts states for its own free-text columns: '' passes a NULL
   check while rendering as a malformed label. Here the NULL check that matters
   is the one `categories mappings pending` applies before offering a term: a
   category of spaces would be offered as a term nobody can read.

   The regex matches stg_tabular__transactions, which carries the full note on
   why these two columns do not use the bare TRIM their siblings do: they are
   the only staging columns that have to agree with a Python-side
   str.strip() (services._validators.validate_category_text).

   The cascade below matches it too: a blanked category takes its subcategory
   with it, because a subcategory is a child of a category and no lone
   subcategory can resolve to a category_id. That model's header carries the
   full reasoning. One way only — a blank subcategory under a real category
   nulls just itself.

   A manual entry stores the canonical account_id directly and has no link of
   its own, so the other staging models' inner join would drop every row. It is
   kept when the id is one MoneyBin issued, under any link status: a merge or
   undo does not turn an issued id into a source-native key.

   db reissue-account-ids replaces an id without touching this raw row, and
   leaves a link from the old id to the new one. That link is reversed when the
   account was already merged away, so its status is not a filter here.

   A merge moves the absorbed account's links and cannot move a row that has
   none, so the entry follows the accepted merge decisions to the account that
   survives. Undoing the merge takes its decision out of the walk, which puts the
   entry back. source_account_key stays the stored id, so the transaction_id does
   not change. int_manual__investment_identity walks the same decisions, but
   withholds a row it cannot settle; this one keeps the last account reached. */
WITH RECURSIVE aliases AS (
  SELECT
    account_id,
    source_type,
    source_origin,
    ref_value
  FROM app.account_links
  WHERE
    ref_kind = 'source_native' AND source_type = 'manual'
  QUALIFY
    ROW_NUMBER() OVER (
      PARTITION BY source_type, source_origin, ref_value
      ORDER BY status = 'accepted' DESC, decided_at DESC, link_id
    ) = 1
), merges AS (
  SELECT
    provisional_account_id AS absorbed_id,
    MIN(candidate_account_id) AS survivor_id
  FROM app.account_link_decisions
  WHERE
    status = 'accepted' AND reversed_at IS NULL
  GROUP BY
    provisional_account_id
  HAVING
    COUNT(DISTINCT candidate_account_id) = 1
), walk AS (
  SELECT
    absorbed_id,
    survivor_id,
    [absorbed_id, survivor_id] AS path
  FROM merges
  UNION ALL
  SELECT
    w.absorbed_id,
    m.survivor_id,
    LIST_APPEND(w.path, m.survivor_id)
  FROM walk AS w
  JOIN merges AS m
    ON m.absorbed_id = w.survivor_id
  WHERE
    NOT ARRAY_CONTAINS(w.path, m.survivor_id)
), survivors AS (
  SELECT
    absorbed_id,
    ARG_MAX(survivor_id, LENGTH(path)) AS account_id
  FROM walk
  GROUP BY
    absorbed_id
), cleaned AS (
  SELECT
    account_id,
    source_transaction_id,
    source_type,
    source_origin,
    import_id,
    transaction_date,
    amount,
    description,
    merchant_name,
    memo,
    NULLIF(
      REGEXP_REPLACE(category, '^[\p{Z}\s\x0B\x1C-\x1F\x85]+|[\p{Z}\s\x0B\x1C-\x1F\x85]+$', '', 'g'),
      ''
    ) AS category,
    NULLIF(
      REGEXP_REPLACE(subcategory, '^[\p{Z}\s\x0B\x1C-\x1F\x85]+|[\p{Z}\s\x0B\x1C-\x1F\x85]+$', '', 'g'),
      ''
    ) AS subcategory,
    payment_channel,
    transaction_type,
    check_number,
    currency_code,
    to_currency,
    to_amount,
    created_at,
    created_by
  FROM raw.manual_transactions
)
SELECT
  COALESCE(survivors.account_id, links.account_id, t.account_id) AS account_id,
  t.account_id AS source_account_key,
  t.source_transaction_id,
  t.source_type,
  t.source_origin,
  t.import_id,
  t.transaction_date::DATE AS transaction_date,
  t.amount::DECIMAL(18, 2) AS amount,
  t.description,
  t.merchant_name,
  t.memo,
  t.category,
  CASE WHEN t.category IS NULL THEN NULL ELSE t.subcategory END AS subcategory, /* a blanked category takes its subcategory with it; see the header */
  t.payment_channel,
  t.transaction_type,
  t.check_number,
  t.currency_code,
  t.to_currency,
  t.to_amount::DECIMAL(18, 2) AS to_amount,
  t.created_at,
  t.created_by
FROM cleaned AS t
LEFT JOIN aliases AS links
  ON links.source_type = t.source_type
  AND links.source_origin = t.source_origin
  AND links.ref_value = t.account_id
LEFT JOIN survivors
  ON survivors.absorbed_id = COALESCE(links.account_id, t.account_id)
WHERE
  NOT links.account_id IS NULL
  OR EXISTS(
    SELECT
      1
    FROM app.account_links AS issued
    WHERE
      issued.account_id = t.account_id
  )
