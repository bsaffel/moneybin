MODEL (
  name prep.stg_ofx__balances,
  kind VIEW
);

SELECT
  links.account_id,
  b.account_id AS source_account_key,
  b.statement_start_source_date AS statement_start_date,
  b.statement_end_source_date AS statement_end_date,
  b.ledger_balance,
  b.ledger_balance_source_date AS ledger_balance_date,
  b.available_balance,
  b.currency_code,
  b.source_file,
  b.extracted_at,
  b.loaded_at,
  b.import_id,
  b.source_type,
  b.source_origin
FROM raw.ofx_balances AS b
JOIN app.account_links AS links
  ON @accepted_account_link(links, b.source_type, b.source_origin, b.account_id)
