# Feature: Repeated Source Row Dedup

## Status

`draft` (M1B, MB-147). The approach is proposed, not yet approved.

## Goal

Importing the same PDF statement twice must count each transaction once, for
statements already stored twice as well as for new imports.

## Background

- [`matching-same-record-dedup.md`](matching-same-record-dedup.md) owns the
  matching pipeline this spec changes.
- [`document-account-binding.md`](document-account-binding.md) (draft) changes
  what the identity inputs contain. This spec does not depend on it.
- [ADR-015](../decisions/015-transaction-identity-content-derived.md) keeps
  `transaction_id` content-derived.

### Cause

A PDF row carries two identities:

| Value | Derived from | On a second download |
|---|---|---|
| `source_transaction_id` | period, date, amounts, description, canonical account | unchanged |
| `source_account_key` | the file's bytes (`pdf_doc_<digest>`) | changes |

Three steps each miss the repeat:

1. `prep.stg_tabular__transactions` removes duplicates per
   `(transaction_id, source key)`. The keys differ, so both copies pass.
2. The matcher joins on `a.identity < b.identity`, where identity is
   `(source_type, source_origin, source_transaction_id)`. The two are equal, so
   the pair is never a candidate.
3. `prep.int_transactions__matched` hashes `source_account_key` into the core
   `transaction_id`, giving the two copies different ids.

An `--account-id` pin avoids this only when the key it borrows, the account's
oldest, is the key the first copy was stored under.

### Reproduced

With a synthetic two-transaction statement, imported through the real
transforms:

| Second import of the regenerated file | Core rows | Total |
|---|---|---|
| none (baseline) | 2 | 100.00 |
| unpinned, bound to the same account at the prompt | 4 | 200.00 |
| pinned, account's oldest key is the first copy's | 2 | 100.00 |
| pinned, account has an older key | 4 | 200.00 |

A CSV re-exported with one added row, under a new filename, did not double. A
CSV row id includes its source key, so the ids differ and the matcher pairs the
rows.

## Requirements

1. Rows that share `(source_type, source_origin, source_transaction_id,
   account_id)` in `prep.int_transactions__unioned` resolve to one
   `core.fct_transactions` row.
2. That row's `transaction_id` is the one the earliest-loaded copy had, so a
   repeat import does not change an existing id.
3. Statements already stored twice are corrected at the next refresh, with no
   migration and no change to `raw`.
4. Notes, tags, splits and categories on the id that disappears move to the
   surviving id in that same refresh.
5. Two identical rows inside one statement stay two transactions. Their
   occurrence index already gives them different ids.
6. Reverting either import leaves the transaction in core, with its curation.
7. `moneybin doctor` counts these repeats as explained, and still fails on any
   other unexplained loss of rows.

## Data Model

No table, column or migration. `source_count` becomes 2 for a repeated row,
which matches its documented meaning.

## Implementation Plan

### Files to Modify

- `src/moneybin/sqlmesh/models/prep/int_transactions__matched.sql`: for a row in
  no match group, hash the `source_account_key` of the earliest-loaded row with
  the same source identity instead of the row's own.
- `src/moneybin/orchestration/refresh.py`: forward re-keyed ids after the
  transform. Forwarding runs only in the match step today, which reads the
  previous build of the view. In the prototype a note stayed on the retired id
  until a second refresh.
- `src/moneybin/services/doctor_service.py`: add repeated identities outside a
  match group to `dedup_absorbed`. Without this, `dedup_reconciliation` reports
  every repeat as a leak.

### Key Decisions

1. **Merge in the matched layer, not in staging.** Both give the right totals.
   Staging would drop the second row, and the alias derivation reads its
   candidates from the rows that remain, so curation on the dropped id would be
   stranded.
2. **Keep raw as imported.** Rewriting stored keys would rotate ids and would
   not stop the next unpinned import from adding a new key.
3. **Do not key a statement by its printed details.** That would repair nothing
   already stored, and cannot identify a statement that prints no account
   number or period.

### Accepted cost

When a statement prints no period, two different statements that each list the
same date, amount and description on one account share a source id. They would
merge into one transaction.

## CLI Interface

No change.

## MCP Interface

No change.

## Testing Strategy

Through the real transforms, with synthetic statements:

- Each row of the table above, asserting core row count, total and ids.
- A statement already stored twice, with a note on each copy: one refresh leaves
  one row carrying both notes.
- Revert of the first import, then of the second.
- Two identical purchases inside one statement stay two rows.
- A repeat where one copy is also matched to an OFX row.
- `doctor` passes after a repeat, and fails on a deliberately dropped row.

## Dependencies

None.

## Out of Scope

- `source_origin` taking the account name when no format matches. It stays with
  `document-account-binding.md` R8, because changing it rotates ids.
- Account numbers visible in `source_origin` or source transaction ids. This
  spec adds no column and exposes no new value.
- Import's account-name option, which the
  [account names](account-names.md) work is replacing.
