MODEL (
  name prep.stg_plaid__balances,
  kind VIEW
);

SELECT
  links.account_id,
  b.account_id AS source_account_key,
  b.balance_date,
  b.current_balance,
  b.available_balance,
  b.balance_limit,
  b.margin_loan_amount,
  b.iso_currency_code,
  b.unofficial_currency_code,
  b.source_file,
  b.source_type,
  b.source_origin,
  b.last_updated_datetime,
  b.extracted_at,
  b.loaded_at
FROM raw.plaid_balances AS b
JOIN app.account_links AS links
  ON @accepted_account_link(links, b.source_type, b.source_origin, b.account_id)
