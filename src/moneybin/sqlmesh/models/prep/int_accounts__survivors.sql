MODEL (
  name prep.int_accounts__survivors,
  kind VIEW
);

/* One row per account merged into another: the account that now stands for it.
   User-entered rows that store an account_id have no link for a merge to move,
   so their readers follow the accepted merge decisions here instead. The stored
   rows never change, so undoing a merge puts them back by itself.

   An account with two different survivors is left where it is, and a loop ends
   at the last account reached. int_manual__investment_identity walks the same
   decisions, but withholds a row it cannot settle; its SQL also runs outside
   SQLMesh, so it cannot read this view. */
WITH RECURSIVE merges AS (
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
)
SELECT
  absorbed_id, /* The account that was merged away */
  ARG_MAX(survivor_id, LENGTH(path)) AS account_id, /* The account that survives */
  MAX(LENGTH(path)) - 1 AS merge_count /* Merges between the two; 1 is a direct merge */
FROM walk
GROUP BY
  absorbed_id
