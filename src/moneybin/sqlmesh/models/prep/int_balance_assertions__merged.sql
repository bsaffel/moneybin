MODEL (
  name prep.int_balance_assertions__merged,
  kind VIEW
);

/* app.balance_assertions under the account that survives each merge. Grain: one
   row per (account_id, assertion_date). When merged accounts both have a balance
   for a date, the survivor's own is used, then the nearest merge, then the
   latest edit. The others stay stored and are counted in superseded_count. */
SELECT
  COALESCE(survivors.account_id, ba.account_id) AS account_id, /* The account the balance now belongs to */
  ba.account_id AS stored_account_id, /* The account it was entered for */
  ba.assertion_date, /* User-asserted balance date */
  ba.balance, /* User-entered balance for this date */
  ba.notes, /* User-entered note */
  ba.created_at, /* When it was first entered */
  ba.updated_at, /* When it was last edited */
  COUNT(*) OVER (PARTITION BY COALESCE(survivors.account_id, ba.account_id), ba.assertion_date) - 1 AS superseded_count /* Balances for the same date that this one is used over */
FROM app.balance_assertions AS ba
LEFT JOIN prep.int_accounts__survivors AS survivors
  ON survivors.absorbed_id = ba.account_id
QUALIFY
  ROW_NUMBER() OVER (
    PARTITION BY COALESCE(survivors.account_id, ba.account_id), ba.assertion_date
    ORDER BY COALESCE(survivors.merge_count, 0), ba.updated_at DESC, ba.account_id
  ) = 1
