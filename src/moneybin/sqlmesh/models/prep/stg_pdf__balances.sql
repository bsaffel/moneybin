/* One balance per account and date from PDF statements. Two statements can print
   one date (a month's closing is the next month's opening), and one statement can
   be stored from two paths: closing wins over opening, then the latest load. */
MODEL (
  name prep.stg_pdf__balances,
  kind VIEW
);

SELECT
  links.account_id,
  b.import_id,
  b.source_account_key,
  b.balance_kind,
  b.source_file,
  b.source_type,
  b.source_origin,
  b.currency_code,
  b.balance,
  b.balance_date,
  b.extracted_at,
  b.loaded_at
FROM raw.pdf_balances AS b
JOIN app.account_links AS links
  ON @accepted_account_link(links, b.source_type, b.source_origin, b.source_account_key)
/* core.fct_balances_daily reads a NULL balance as zero. */
WHERE
  NOT b.balance IS NULL
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY links.account_id, b.balance_date
    ORDER BY b.balance_kind = 'closing' DESC, b.loaded_at DESC, b.source_file
  ) = 1
