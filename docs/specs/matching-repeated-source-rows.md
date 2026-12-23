# Feature: Repeated Source Row Dedup

## Status

`implemented` (M1B, MB-147)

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

1. PDF rows that share `(source_type, source_origin, source_transaction_id,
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
7. Each merge is an ordinary `app.match_decisions` row, one per transaction
   however many copies exist.

## Data Model

No table, column or migration. Both sides of the decision name the same source
id. `source_count` becomes the number of copies, which matches its documented
meaning.

## Implementation Plan

### Files to Modify

- `src/moneybin/matching/scoring.py`: Tier 2b also pairs PDF rows whose source
  identity is equal and whose `source_account_key` differs, whatever file each
  came from.
- `src/moneybin/matching/assignment.py`: keep one edge from a node to itself
  when both rows share an origin and no active decision already records it.
  Every other edge inside a connected component is still dropped as redundant.

`prep.int_transactions__matched`, alias forwarding and `moneybin doctor` need no
change: they already fold, forward and count by match decision.

### Key Decisions

1. **Extend the matcher instead of adding a rule to the matched view.** A second
   rule would merge rows with no recorded decision. It would also need changes
   to doctor and to when ids are forwarded, both of which the matcher gives for
   free.
2. **Keep raw as imported.** Rewriting stored keys would rotate ids and would
   not stop the next unpinned import from adding a new key.
3. **Do not key a statement by its printed details.** That would repair nothing
   already stored, and cannot identify a statement that prints no account
   number or period.

4. **PDF only.** A PDF row's id hashes its content, so equal ids are one
   transaction. An institution can reuse a native id for a different
   transaction, and the matched view folds every row under an id, so extending
   the rule to those sources could hide a real transaction.

### Accepted cost

When a statement prints no period, two different statements that each list the
same date, amount and description on one account share a source id. They would
merge into one transaction. The merge is visible in the match history.

Undoing one of these merges does not last: the next refresh matches the pair
again. Every automatic dedup match behaves this way, because the matcher skips
only `rejected` pairs. Until that refresh, notes and other curation stay on the
surviving copy. This spec does not change that.

The first refresh of a new profile skips matching, because the views it reads do
not exist yet. Copies imported before it are merged by the second refresh. That
also applies to every other dedup match.

If the two imports read opposite sign conventions, their amounts differ and
they are not paired.

## CLI Interface

No change.

## MCP Interface

No change.

## Testing Strategy

- `tests/integration/test_reimported_pdf_statement.py`, through the real
  transforms: a statement already stored twice, with a note on each copy, is
  corrected in one refresh, passes `dedup_reconciliation`, and survives
  reverting the first import; a pin that borrows an older key counts once.
- `tests/moneybin/matching/test_engine.py`: further copies share one decision;
  identical purchases in one statement stay separate; a repeat still matches an
  OFX row.
- `tests/moneybin/matching/test_scoring.py`: blank descriptions agree; the same
  path does not hide a repeat; a native id reused under another key is not a
  repeat.

## Dependencies

None.

## Out of Scope

- `source_origin` taking the account name when no format matches. It stays with
  `document-account-binding.md` R8, because changing it rotates ids.
- Account numbers visible in `source_origin` or source transaction ids. This
  spec adds no column and exposes no new value.
- Import's account-name option, which the
  [account names](account-names.md) work is replacing.
