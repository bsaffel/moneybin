/* What the brokers' NEWEST holdings snapshots say about each position: the
   broker's claim, never MoneyBin's ledger. core.dim_holdings sums open lots, so
   it has no row for a security the broker lists at zero shares, and it cannot
   tell vested from unvested shares. This view carries both.

   Aggregated to (account, security) for the same reason core.dim_holdings
   aggregates its provider_reported_* columns: a security merge can bind two
   provider ids in one account onto one canonical id. A security no accepted link
   resolves has no row; `system doctor` reports it from staging.

   Vesting: Plaid leaves vested_quantity NULL for ordinary shares, so when some
   rows of a position state vesting and others do not, a silent row counts as
   fully vested. vested_quantity is NULL only when no row states it. */
MODEL (
  name core.dim_holdings_broker_positions,
  kind VIEW,
  grain (account_id, security_id)
);

WITH newest_rows AS (
  SELECT
    h.account_id,
    h.security_id,
    h.currency_code,
    h.quantity,
    h.institution_value,
    h.vested_quantity,
    h.vested_value,
    NOT h.vested_quantity IS NULL OR NOT h.vested_value IS NULL AS states_vesting,
    h.extracted_at
  FROM prep.stg_plaid__investment_holdings AS h
  JOIN prep.stg_plaid__investment_holdings_snapshots AS ns
    ON ns.source_file = h.source_file
    AND ns.source_origin = h.source_origin
    AND ns.is_newest
  WHERE
    NOT h.security_id IS NULL
), vesting_resolved AS (
  SELECT
    account_id,
    security_id,
    currency_code,
    quantity,
    institution_value,
    CASE WHEN states_vesting THEN vested_quantity ELSE quantity END AS vested_quantity,
    CASE WHEN states_vesting THEN vested_value ELSE institution_value END AS vested_value,
    states_vesting,
    extracted_at
  FROM newest_rows
), totals AS (
  /* A SUM skips NULLs, so each total is published only when every row states its
     figure: a skipped row would turn an unknown count into a confident zero. */
  SELECT
    account_id,
    security_id,
    CASE
      WHEN COUNT(currency_code) = COUNT(*) AND COUNT(DISTINCT currency_code) = 1
      THEN MAX(currency_code)
    END AS currency_code,
    CASE WHEN COUNT(quantity) = COUNT(*) THEN SUM(quantity) END AS quantity,
    CASE WHEN COUNT(institution_value) = COUNT(*) THEN SUM(institution_value) END AS institution_value,
    CASE
      WHEN COUNT(*) FILTER(WHERE
        states_vesting) > 0 AND COUNT(vested_quantity) = COUNT(*)
      THEN SUM(vested_quantity)
    END AS vested_quantity,
    CASE
      WHEN COUNT(*) FILTER(WHERE
        states_vesting) > 0 AND COUNT(vested_value) = COUNT(*)
      THEN SUM(vested_value)
    END AS vested_value,
    MIN(extracted_at) AS as_of
  FROM vesting_resolved
  GROUP BY
    account_id,
    security_id
)
SELECT
  account_id, /* FK to core.dim_accounts (grain) */
  security_id, /* FK to core.dim_securities (grain) */
  currency_code, /* Unit of the two value columns; NULL when the broker's rows disagree or one states none, and both values are then NULL */
  quantity::DECIMAL(28, 10) AS provider_reported_quantity, /* Shares the broker reports, vested or not; NULL when any contributing row states none */
  CASE WHEN NOT currency_code IS NULL THEN institution_value END::DECIMAL(18, 2) AS provider_reported_value, /* Value the broker reports for those shares */
  vested_quantity::DECIMAL(28, 10) AS vested_quantity, /* Shares already vested; NULL when the broker does not state vesting for the position */
  CASE WHEN NOT currency_code IS NULL THEN vested_value END::DECIMAL(18, 2) AS vested_value, /* Value of the vested shares; NULL when the broker does not state vesting */
  as_of AS provider_reported_as_of /* Oldest snapshot behind the row (MIN): a position spanning connections is only as fresh as its stalest one */
FROM totals
