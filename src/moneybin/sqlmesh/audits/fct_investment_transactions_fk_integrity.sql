AUDIT (
  name fct_investment_transactions_fk_integrity,
  standalone TRUE
);

/* Returns orphaned investment_transaction_ids — any investment transaction
   whose account_id has no matching row in dim_accounts. The banking ledger's
   fct_transactions_fk_integrity holds the same contract; this is its
   investment twin.

   Staging withholds an event whose account has no accepted link (the
   withheld_accounts doctor check reports those), so an orphan here means a
   linked or manually recorded event whose account has no dim_accounts row:
   invisible to every surface that joins through the dim. First column is the violation entity ID
   (required by DoctorService convention — see doctor_service.py). */
SELECT
  t.investment_transaction_id
FROM core.fct_investment_transactions AS t
LEFT JOIN core.dim_accounts AS a
  ON t.account_id = a.account_id
WHERE
  a.account_id IS NULL
ORDER BY
  t.investment_transaction_id
