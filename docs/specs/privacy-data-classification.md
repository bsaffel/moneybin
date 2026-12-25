# Feature: Privacy Data Classification

## Status
implemented (PR 2 — middleware; PR 3 — consent ledger; PR 4 — SQL lineage)

## Goal
Establish a typed, source-of-truth registry that maps every column in
`core.*` and `app.*` to a `DataClass` (and via that, a privacy `Tier`).
The registry is the foundation that later PRs build redaction
middleware, consent gates, and SQL lineage on top of. Surface the
classification in DuckDB's catalog (comment sigil) and enforce
completeness in CI.

## Background
- `privacy-and-ai-trust.md` — framework spec describing tiers, consent,
  and the redaction engine (revision pending parallel MCP rename work).
- `privacy-data-protection.md` — implemented: encryption at rest, log content rules.
- `architecture-shared-primitives.md` — names the `core.*` / `app.*`
  layer split this spec classifies.
- `.claude/rules/identifiers.md` — distinguishes content-hash and
  truncated-UUID record IDs (`RECORD_ID`) from source-provided
  account-bound IDs (`ACCOUNT_IDENTIFIER`).
- `.claude/rules/security.md` — sqlglot identifier-quoting requirement
  used by the comment sync.

## Requirements
1. A `DataClass` StrEnum defines every privacy class MoneyBin
   recognizes. Adding a new class is a one-line change.
2. Each `DataClass` member maps to exactly one `Tier`
   (LOW=1, MEDIUM=2, HIGH=3, CRITICAL=4). Tier ordering supports
   `max(tier)` aggregation in future PRs. The framework spec defines
   the four tiers semantically; this spec introduces the numeric
   ordering for downstream aggregation.
3. A `CLASSIFICATION` dict keyed by `(schema, table) -> {column:
   DataClass}` covers every column in `core.*` and `app.*` that exists
   at startup.
4. A `sync_classification_comments(db)` function writes
   `[class: <name>]` as a suffix on the existing comment for every
   classified column. Re-running is idempotent (zero
   `COMMENT ON COLUMN` statements executed when the catalog already
   matches the registry). If a column's entry is removed from
   `CLASSIFICATION`, the next sync strips its sigil and leaves the
   original human comment intact.
5. The sync runs after `init_schemas` (for app/raw DDL comments) and
   after `sqlmesh_context()` (for SQLMesh-managed core comments).
6. A pytest test enumerates `duckdb_columns()` and fails if any
   `core.*` / `app.*` column has no entry in `CLASSIFICATION`. The
   failure message names every missing column.
7. A reverse test fails if `CLASSIFICATION` contains an entry for a
   column or table that no longer exists.

## Data Model
No new tables. The registry lives in Python; the catalog change is a
suffix on existing `COMMENT ON COLUMN` strings.

## Classification Audit

The columns below were reviewed individually because their name or
origin made the classification non-obvious — every `_id`-suffixed
column in `core.*` and `app.*` is listed, plus any other column whose
class required judgment beyond the priority rules. The justification
column records the reasoning so a future contributor can argue with it
from context. The full registry lives in
`src/moneybin/privacy/taxonomy.py`; this table only covers the entries
that required a call.

The audit was initially conducted by static enumeration of
`src/moneybin/sqlmesh/models/core/` and `src/moneybin/sql/schema/app_*.sql`. CI now
enforces the live catalog contract through
`tests/moneybin/test_privacy/test_classification_registry_coverage.py`,
which opens an encrypted temporary database with a test secret store and
compares `duckdb_columns()` against `CLASSIFICATION` in both directions.

### `_id`-suffixed columns

> **Correction (2026-07-18).** Every `account_id` row below was originally
> audited `ACCOUNT_IDENTIFIER` (masked). Canonical account identity
> ([`account-identity-resolution.md`](account-identity-resolution.md)
> Decisions 1 and 6) later reclassified `account_id` to `RECORD_ID`: it is a
> deliberately opaque, minted `uuid4[:12]` surrogate, never the upstream
> institution's account number, so passing it through unmasked is correct.
> The PII that used to live in `account_id` now lives in
> `app.account_links.ref_value` (masked per `ref_kind`). Rows below are
> corrected to match the live registry in `src/moneybin/privacy/taxonomy.py`.

| (schema, table) | column | class | justification |
|---|---|---|---|
| (app, account_settings) | account_id | RECORD_ID | opaque minted surrogate (not the account number); PK that ties user settings to a canonical `dim_accounts.account_id`. |
| (app, audit_log) | audit_id | RECORD_ID | internal full UUID4 hex per `.claude/rules/identifiers.md`; not externally meaningful. |
| (app, audit_log) | parent_audit_id | RECORD_ID | self-FK to `audit_id`; same class as the target. |
| (app, audit_log) | target_id | RECORD_ID | references arbitrary internal IDs (transaction, rule, merchant); all are RECORD_ID-class in their home tables. |
| (app, balance_assertions) | account_id | RECORD_ID | opaque minted surrogate; same value as `dim_accounts.account_id`. |
| (app, budgets) | budget_id | RECORD_ID | 12-char truncated UUID4 per identifiers.md; app-created entity with no natural key. |
| (app, budgets) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write); same class as the referenced column when held by a mutation table. |
| (app, categorization_rules) | account_id | RECORD_ID | opaque minted surrogate restricting the rule to one canonical account. |
| (app, categorization_rules) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write). |
| (app, categorization_rules) | rule_id | RECORD_ID | 12-char truncated UUID4; app-created entity. |
| (app, category_overrides) | category_id | CATEGORY | matches `seeds.categories.category_id` which is a semantic slug (e.g. `INC-SAL`); rule 9 classifies semantic-slug category IDs as CATEGORY. |
| (app, imports) | import_id | RECORD_ID | FK to `app.import_log.import_id`, a content-hash internal identifier. |
| (app, import_previews) | import_id | RECORD_ID | Resulting `app.import_log.import_id`; same class as the referenced import row. |
| (app, import_previews) | preview_id | RECORD_ID | Opaque 12-char UUID4 handle for one expiring preview. |
| (app, match_decisions) | account_id | RECORD_ID | opaque minted surrogate. |
| (app, match_decisions) | account_id_b | RECORD_ID | second account in a transfer pair; same class as account_id. |
| (app, match_decisions) | match_id | RECORD_ID | internal UUID PK for the decision row. |
| (app, match_decisions) | source_transaction_id_a | ACCOUNT_IDENTIFIER | usually a transaction-level external ID (FITID, Plaid transaction_id, content hash), but a CSV row with its own id is stored as `<source account key>:<transaction id>`, and that key can be the account number. The partial mask keeps the end of the transaction id. The same applies to `source_transaction_id` in `prep.int_transactions__*` and to `from_`/`to_source_transaction_id` in `core.bridge_currency_conversions` and `reports.realized_fx`. |
| (app, match_decisions) | source_transaction_id_b | RECORD_ID | same as `_a`. |
| (app, proposed_rules) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write). |
| (app, proposed_rules) | proposed_rule_id | RECORD_ID | 12-char truncated UUID4 per identifiers.md. |
| (app, proposed_rules) | sample_txn_ids | RECORD_ID | LIST of internal transaction IDs; transaction-bound, not account-bound. |
| (app, rule_deactivations) | deactivation_id | RECORD_ID | 12-char truncated UUID4. |
| (app, rule_deactivations) | new_category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write) — converged category at deactivation. |
| (app, rule_deactivations) | rule_id | RECORD_ID | soft reference to `categorization_rules.rule_id`. |
| (app, transaction_categories) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write). |
| (app, transaction_categories) | merchant_id | RECORD_ID | 12-char truncated UUID4 from `app.user_merchants`. |
| (app, transaction_categories) | rule_id | RECORD_ID | optional FK to `categorization_rules.rule_id`. |
| (app, transaction_categories) | transaction_id | RECORD_ID | content-hash gold key per identifiers.md; transaction-bound. |
| (app, transaction_notes) | note_id | RECORD_ID | 12-char truncated UUID4. |
| (app, transaction_notes) | transaction_id | RECORD_ID | content-hash gold key. |
| (app, transaction_splits) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write). |
| (app, transaction_splits) | split_id | RECORD_ID | 12-char truncated UUID4. |
| (app, transaction_splits) | transaction_id | RECORD_ID | content-hash gold key. |
| (app, transaction_tags) | transaction_id | RECORD_ID | content-hash gold key. |
| (app, user_categories) | category_id | RECORD_ID | 12-char UUID hex assigned at creation; rule 9 says UUID4 `category_id` → RECORD_ID (distinct from the slug variant in `seeds.categories`). |
| (app, user_merchants) | category_id | RECORD_ID | FK to `core.dim_categories.category_id` (V014 dual-write); merchant default category. |
| (app, user_merchants) | merchant_id | RECORD_ID | 12-char UUID hex from `uuid.uuid4().hex[:12]`. |
| (core, bridge_transfers) | credit_transaction_id | RECORD_ID | FK to `fct_transactions.transaction_id`; transaction-bound. |
| (core, bridge_transfers) | debit_transaction_id | RECORD_ID | FK to `fct_transactions.transaction_id`; transaction-bound. |
| (core, bridge_transfers) | transfer_id | RECORD_ID | UUID; also FK to `app.match_decisions.match_id`. |
| (core, dim_accounts) | account_id | RECORD_ID | opaque minted `uuid4[:12]` surrogate, not the upstream institution's account number. |
| (core, dim_categories) | category_id | CATEGORY | UNIONs seed (semantic slug) and `user_categories` (UUID4) rows; classified as CATEGORY because the view's role is categorical reference regardless of the underlying generator and the dominant population is slug-keyed seeds. |
| (core, dim_merchants) | merchant_id | RECORD_ID | UUID hex per identifiers.md; thin view over `app.user_merchants`. |
| (core, fct_balances) | account_id | RECORD_ID | opaque minted surrogate; same class as `dim_accounts.account_id`. |
| (core, fct_balances_daily) | account_id | RECORD_ID | FK to `dim_accounts.account_id`; same class as the referenced column. |
| (core, fct_transaction_lines) | account_id | RECORD_ID | FK to `dim_accounts.account_id`; same class as the referenced column. |
| (core, fct_transaction_lines) | line_id | RECORD_ID | `'whole'` sentinel or `split_id` (truncated UUID4); never account-bound. |
| (core, fct_transaction_lines) | transaction_id | RECORD_ID | FK to `fct_transactions.transaction_id`. |
| (core, fct_transaction_lines) | transfer_pair_id | RECORD_ID | FK to `bridge_transfers.transfer_id`. |
| (core, fct_transactions) | account_id | RECORD_ID | opaque minted surrogate; same value as `dim_accounts.account_id` — "one concept, one column name" — same class everywhere. |
| (core, fct_transactions) | pending_transaction_id | RECORD_ID | source-provided ID of the pending transaction this row resolved; transaction-bound, not account-bound. |
| (core, fct_transactions) | transaction_id | RECORD_ID | content-hash gold key per identifiers.md. |
| (core, fct_transactions) | transfer_pair_id | RECORD_ID | FK to `bridge_transfers.transfer_id`. |

### Other judgment calls

| (schema, table) | column | class | justification |
|---|---|---|---|
| (app, account_link_decisions) | match_signals | COMPOSITE_IDENTIFIER | JSON weak-signal payload that may embed account digits (`institution_last4`). ACCOUNT_IDENTIFIER's partial mask would publish the tail of the *serialized JSON text* — whichever key sorts last — not the tail of a real value; COMPOSITE_IDENTIFIER masks WHOLE instead (issue #451). |
| (app, account_names) | account_name | USER_NOTE | user-supplied free-text label; treat as user input rather than institution-supplied metadata. Same on `core.dim_accounts`. |
| (app, account_settings) | archived, include_in_net_worth | TXN_TYPE | account-level state flags; no `BOOLEAN_FLAG` class exists, TXN_TYPE is the closest LOW-tier categorical bucket. Same applies to the mirror columns on `core.dim_accounts`. |
| (app, account_settings) | archived_at | TXN_DATE | the date the account stopped being part of the position — a user-authored decision date about the account's lifecycle, not "when was this recorded" pipeline observability. Same rationale as `trade_date`/`balance_date` (see `dim_holdings.price_date`'s entry below, which draws the opposite distinction for a *market* date). Same on `core.dim_accounts`. |
| (app, account_settings) | holder_category | TXN_TYPE | `'personal' / 'business' / 'joint'` — low-cardinality categorical classifier. Same on `core.dim_accounts`. |
| (app, account_settings) | last_four | INSTITUTION_ACCOUNT_NUMBER | last four digits of the account number; protecting the visible portion of the account number under the account-number class is the conservative read. Same on `core.dim_accounts`. |
| (app, account_settings) | official_name | INSTITUTION | mirrors Plaid `official_name` (e.g. "Adv Plus Banking") — institution-side branding for the account, not a number; not actionable as an account-lookup key. |
| (app, audit_log) | before_value, after_value | COMPOSITE_IDENTIFIER | JSON snapshots of mutated rows, including `account_links.ref_value`; `sql_query` sees JSON text, so it masks them whole. Audit surfaces mask per column instead and declare what survives as TXN_AMOUNT (see `privacy-data-protection.md` → Audit Log Output). |
| (app, audit_log) | context_json | DESCRIPTION | freeform JSON for AI-call provenance and operational extras; treated as MEDIUM free-text. |
| (app, audit_log) | target_schema | RECORD_ID | catalog identifier (`'app'`, `'core'`), not a transaction type. |
| (app, audit_log) | target_table | RECORD_ID | catalog identifier (e.g., `'fct_transactions'`), not a transaction type. |
| (app, balance_assertions) | notes | USER_NOTE | optional free-text note attached to a balance assertion. |
| (app, budgets) | monthly_amount | TXN_AMOUNT | budget target dollar amount; not a transaction per se but matches the same HIGH-tier monetary sensitivity. |
| (app, categorization_rules) | merchant_pattern | MERCHANT_NAME | pattern matched against transaction description; reveals which merchants the user tracks. Same on `proposed_rules` and `user_merchants.raw_pattern`. |
| (app, categorization_rules) | name | USER_NOTE | human-readable rule label; user-authored free text. |
| (app, export_destinations) | name, managed_tab_prefix | USER_NOTE | user-authored labels can reveal the export's purpose; mask them by default. |
| (app, export_destinations) | destination_id, local_path, spreadsheet_id | RECORD_ID | opaque generated ID and storage/provider references; local paths follow `import_previews.file_path`. |
| (app, import_log) | account_names | COMPOSITE_IDENTIFIER | JSON array of account names/numbers the batch touched (MB-255 moved this table `raw` → `app`, where an undeclared column fails closed to UNRESOLVED and whole-masks — this makes the prior `raw`-floor override an explicit declaration). A DuckDB JSON column reaches the redaction transform as `str`, so ACCOUNT_IDENTIFIER's partial `"****" + value[-4:]` mask would publish the tail of the *serialized array*, not of any value inside it — same reasoning as `account_link_decisions.match_signals` above. |
| (app, import_log) | rejection_details | DESCRIPTION | JSON `[{row_number, reason}]`; `reason` quotes a cell of a tabular file the person imported (`transforms.py`). Free text, outside the guarantee. PDF imports never write it. |
| (app, imports) | labels | USER_NOTE | LIST of user-applied slug labels; user-authored, treat as USER_NOTE for parity with `transaction_tags.tag`. |
| (app, import_previews) | file_path | RECORD_ID | Local source provenance, matching the existing `source_file` classification; never exposed as account identity. |
| (app, import_previews) | snapshot_json | COMPOSITE_IDENTIFIER | Complete preview payload nests source account keys beside sample amounts and descriptions. `sql_query` sees JSON as text and cannot mask inside it, so it masks whole. Confirmation reads the stored value directly and is unaffected. |
| (app, match_decisions) | match_reason | USER_NOTE | human-readable explanation; may contain merchant or description hints. |
| (app, metrics) | * | AGGREGATE / TXN_TYPE / TIMESTAMP_OBSERVABILITY | operational telemetry — Prometheus snapshots; numeric/label fields are AGGREGATE, type discriminator is TXN_TYPE, recorded_at is observability. |
| (app, tabular_formats) | field_mapping, header_signature, skip_trailing_patterns | DESCRIPTION | JSON parse-configuration text; not transaction descriptions but free-text-shaped — MEDIUM tier is conservative. |
| (app, pdf_formats) | layout_fingerprint, extraction_recipe | PDF_STATEMENT_TEXT | Fingerprint `headers` are raw table cells and a recipe's `start_anchor` is a verbatim statement line, so they follow the PDF consent rule (`pdf-disclosure-consent.md`). `sql_query` returns `*****` to an AI app without a remembered PDF consent and the stored value with one; `moneybin sql query` returns it. A value that also draws on another CRITICAL column stays masked. Saved reports, audit images and redacted exports always mask. |
| (app, pdf_formats) | field_mapping | DESCRIPTION | maps destination fields to extracted field names; no statement text. |
| (app, transaction_notes) | text | USER_NOTE | by definition the user's free-form note. |
| (app, transaction_splits) | amount | TXN_AMOUNT | per-split signed amount; rule 3 (`*_amount` on transaction tables). |
| (app, transaction_splits) | note | USER_NOTE | optional per-split free-text note. |
| (app, transaction_tags) | tag | USER_NOTE | user-authored slug; treated as USER_NOTE rather than CATEGORY since tags are not the canonical taxonomy. |
| (app, versions) | component | TXN_TYPE | categorical identifier (`'moneybin'`, `'sqlmesh'`); low-cardinality bookkeeping label. |
| (app, versions) | version | AGGREGATE | configuration value, not a record identifier; unified with `schema_migrations.version`. |
| (app, versions) | previous_version | AGGREGATE | same reasoning as `version`. |
| (core, dim_accounts) | institution_fid | INSTITUTION | OFX financial-institution identifier; identifies the institution, not the account. |
| (core, dim_accounts) | source_file | RECORD_ID | path of the source file; internal provenance, not an external identifier. |
| (core, dim_categories) | description | CATEGORY | category metadata (definition text); travels with the category, not with user transactions. |
| (core, dim_categories) | class | TXN_TYPE | accounting class (`income`/`expense`/`transfer`/`debt`); low-cardinality categorical bucket, same rationale as other TXN_TYPE state flags. Same on `app.user_categories`. |
| (core, dim_holdings) | market_value | BALANCE | quantity × a resolved close — a held "stock" figure disclosing what the position is worth, the same character as `cost_basis`/`average_cost` above it, not a single flow like a transaction amount. Same class, same tier as the cost-basis columns it sits beside. |
| (core, dim_holdings) | unrealized_gain | BALANCE | `market_value` less `cost_basis`; derivable from two BALANCE columns, so it can be no less sensitive than either. Signed, but the sign carries no class weight — realized gain/loss on `fct_realized_gains` is BALANCE for the same reason. |
| (core, dim_holdings) | price_date | TIMESTAMP_OBSERVABILITY | the date of the public close used to value the position — the same value as `fct_security_prices.price_date` (audited above), carried onto the position. It names when a *market* closed, not when the user did anything, so it takes that column's LOW-tier treatment rather than TXN_DATE. |
| (core, dim_holdings) | price_source | TXN_TYPE | which provider supplied the close (`plaid`, …) — a low-cardinality routing tag, identical in kind to `fct_security_prices.source_type` and the other `source_type` discriminators classified TXN_TYPE elsewhere. Reveals nothing about the position itself. |
| (core, dim_holdings) | days_since_observed | TIMESTAMP_OBSERVABILITY | `CURRENT_DATE - price_date`. `CURRENT_DATE` is public, so this is bijective with `price_date` and cannot carry more information than it — masking one while publishing the other would be theatre. Inherits `price_date`'s class (the `PendingTxnRow.age_days` precedent). |
| (core, dim_holdings) | valuation_status | TXN_TYPE | a four-value enum (`valued` / `carried_forward` / `unpriced` / `withheld`) describing the *pricing* of the row, not the user's holding. Same closed-vocabulary discriminator shape as `term` and `cost_basis_method`. |
| (core, fct_investment_transactions), (core, fct_investment_lots), (core, fct_realized_gains), (core, dim_holdings), (core, fct_currency_lots), (core, fct_realized_fx_gains) | reconciliation_status | TXN_TYPE | a two-value enum (`reconciled` / `unreconciled`) saying whether the row's account carries an investment ledger from more than one source. It describes the provenance of the figure, not the figure itself, and is a pure function of `source_type` values the ledger already publishes at TXN_TYPE. Same closed-vocabulary discriminator shape as `valuation_status`. |
| (core, fct_security_prices) | close | AGGREGATE | a market close is public reference data — same security, same date, same price for every user — not a personal fact like `fct_investment_transactions.price` (what the user actually paid). No existing numeric LOW-tier class fits a bare public price value; AGGREGATE is the closest fit, same as other non-sensitive computed numerics (`confidence_score`, `priority`). |
| (core, fct_security_prices) | price_date | TIMESTAMP_OBSERVABILITY | which calendar date a public close applies to, not a personal event date like `trade_date`/`balance_date` (TXN_DATE, MEDIUM) — it reveals nothing about the user's behavior on its own, so it gets the same LOW-tier treatment as other "when was this recorded" columns. |
| (core, fct_transactions) | check_number | DESCRIPTION | a check number identifies a payment instrument, not an account; parked at MEDIUM until PR 2 introduces `PAYMENT_INSTRUMENT` (CRITICAL). Knowingly underclassified — check numbers are not account numbers. |
| (core, fct_transactions) | location_* (address, city, region, postal_code, country, latitude, longitude) | MERCHANT_NAME | merchant geographic detail; classified under MERCHANT_NAME because they describe the merchant the user transacted with, and inherit the same MEDIUM sensitivity. |
| (core, fct_transactions) | memo | DESCRIPTION | additional source-provided notes on the transaction; rule 6 (free-text on transaction tables). |
| (core, fct_transactions) | splits | TXN_AMOUNT | LIST of split STRUCTs; contains per-split `amount` (HIGH-tier). Classify by the highest-sensitivity component. |
| (core, fct_transactions) | notes, tags | USER_NOTE | nested LIST aggregations of `app.transaction_notes` / `transaction_tags`; carry user-authored content. |

### Follow-ups for PR 2

The audit surfaced several class-shape gaps that PR 1 punts on. None
affect privacy correctness (tiers are conservative), but the class
names are misleading enough that PR 2's redaction logic should
introduce new members before locking in formatting behavior:

- **`BOOLEAN_FLAG`** (LOW) — for `is_active`, `is_pending`, `archived`,
  `is_observed`, `is_default`, `include_in_net_worth`, `success`,
  `multi_account`. Currently routed to `TXN_TYPE`.
- **`STATE_ENUM`** (LOW) — for `status`, `match_status`, `match_tier`,
  `metric_type`, `reason`, `action` (audit log). Currently `TXN_TYPE`.
- **`ACTOR` / `PROVENANCE`** (LOW) — for `actor`, `author`, `*_by`
  columns across `audit_log`, `transaction_notes`, `transaction_tags`,
  `match_decisions`, `proposed_rules`, `categorization_rules`,
  `imports`, `transaction_categories`, `fct_transactions`,
  `transaction_splits`, `user_merchants`, `dim_merchants`. These are
  principal identifiers and may be free-text emails or agent names;
  they need distinct redaction from generic transaction-type enums.
  Currently `TXN_TYPE`.
- **`JSON_SNAPSHOT`** (HIGH) — for `audit_log.before_value` /
  `after_value` (mixed-content blobs). The column is currently
  `COMPOSITE_IDENTIFIER`; audit surfaces mask per column.
- **`PAYMENT_INSTRUMENT`** (CRITICAL) — for `check_number`. Currently
  parked at `DESCRIPTION` (MEDIUM) — a knowing underclassification
  pending the new class. Check numbers aren't account numbers, so
  `INSTITUTION_ACCOUNT_NUMBER` was rejected.
- **`LOCATION`** (MEDIUM or HIGH) — for `fct_transactions.location_*`
  (especially `location_latitude`/`location_longitude`). Currently
  `MERCHANT_NAME` (tier is right; semantic is off — geolocation
  reveals movement patterns).

## Implementation Plan

The step-by-step task breakdown is tracked separately (ephemeral). The
durable design decisions that flow out of this work and into later PRs:

### Key Decisions

- **Sigil format.** Append ` [class: <DataClass value>]` as a suffix on
  the existing DuckDB column comment. The class value is the lowercase
  snake-case form of the enum member name (e.g., `account_identifier`,
  `record_id`). A trailing-anchor regex strips the sigil before
  reapplication so re-syncing never duplicates the marker.
- **Sync ordering.** Classification sync runs *after* both existing
  comment-writing paths: `schema._apply_comments` (per-startup DDL
  comments for `app.*` and `raw.*`) and SQLMesh's `register_comments`
  (per-run comments for `core.*` models). Human descriptions are the
  prefix; the class sigil is the suffix.
- **Suffix, not replace.** The sync never rewrites the human
  description — it strips any prior sigil and appends the current one.
  Removing a column's entry from the registry restores the original
  comment on the next sync.
- **Source of truth is Python, not the catalog.** The DuckDB sigil is a
  mirror for `DESCRIBE` / DBeaver convenience. Downstream privacy
  controls (redaction, consent gates, lineage) read `CLASSIFICATION`
  directly. The catalog is observable, not authoritative.

## Testing Strategy
- Completeness test: registry covers every live column.
- Reverse test: every registry entry corresponds to a live column.
- Idempotency test: second sync run produces zero updates.
- Description-preservation test: human comment stays as the prefix; sigil
  is the suffix; stripping the registry entry restores the original.

## Dependencies
None new. Uses existing `Database`, `duckdb_columns()`, sqlglot, pytest.

## Implemented middleware (PR 2)

The runtime mechanism that turns the registry into enforcement:

- **Introspection** (`src/moneybin/privacy/introspection.py`): walks the
  `ResponseEnvelope[T]` return type of every `@mcp_tool` (and the typed
  payload of every CLI `--output json`), collects every
  `Annotated[..., DataClass.X]` field-level marker, and derives the
  effective sensitivity as `max(c.tier for c in classes)`. LRU-cached by
  payload type, so per-call cost is a dict lookup once the cache warms.
- **Redaction** (`src/moneybin/privacy/redaction.py`): per-class
  transforms applied to the typed payload before serialization. PR 2
  masks `CRITICAL`-tier values (account number → `****<last4>`, routing
  number → `*****`); HIGH/MEDIUM/LOW tiers pass through unchanged. The
  signature accepts a `consent: ConsentSet | None` argument; in PR 2
  `consent` is always `None`, in PR 3 it carries the active grants.
- **Privacy log** (`src/moneybin/privacy/log.py`):
  `<profile>/privacy.log.jsonl` records one event per MCP tool call, per
  CLI read in either output format, and per other CLI `--output json`
  invocation. Daily file rotation, `0o600` perms
  on the file itself, fail-soft on disk errors (logged at WARN, never
  raised). Event schema: `{ts, actor, action, sensitivity,
  classes_returned, row_count}`.
- **Decorator integration**: `@mcp_tool` no longer accepts a
  `sensitivity=` kwarg. Sensitivity is derived at registration time from
  the return-type annotation; a missing or unparameterized
  `ResponseEnvelope` raises `PrivacyContractError` at import. The
  wrapper applies `redact_typed` and writes the privacy event before
  returning the envelope. `unclassified=True` is the documented opt-out
  for tools whose payload shape is decided by the caller's input
  (currently `sql_query`, `sql_schema`; PR 4 replaces with sqlglot
  lineage).
- **Envelope generic refactor**: `ResponseEnvelope` is now
  `Generic[T]`. Tools declare `-> ResponseEnvelope[PayloadType]` where
  `PayloadType` is a typed dataclass / Pydantic model / TypedDict whose
  fields carry `Annotated[..., DataClass.X]` markers. Bare-dict tools
  fail registration (privacy contract is import-time enforced).
- **CLI `render_or_json` parity**: the same log writer runs in the CLI,
  for text as well as `--output json`, because an AI host reads either.
  Local CLI output is not redacted. The event log records the originating
  command as `cli.<command>`, derived from the click command path; the
  `cli_actor="<command>"` parameter overrides that where a shipped actor
  string predates the derivation. `handle_cli_errors` writes the same row
  for a JSON-mode failure, under the same name; a text-mode failure
  returns no data and writes none.
- **Cross-layer drift test**
  (`tests/moneybin/test_privacy/test_annotated_registry_sync.py`):
  parametrized over every dataclass under
  `moneybin.privacy.payloads.*`; asserts each field whose name matches a
  registry column uses that column's `DataClass`. Catches Phase-5
  classification mistakes before they ship.
- **Profile dir hardening**: profile directories are now created with
  `0o700` (was `0o755`), matching the privacy log file's `0o600` mode.

## PR 3 — Consent ledger

Shipped alongside PR 2 middleware as a separate PR. Adds:

- **`app.ai_consent_grants` table** — columns `grant_id, feature_category,
  backend, consent_mode, granted_at, revoked_at, grant_prompt`;
  `consent_mode ∈ {persistent, one-time}`. Created by schema DDL on fresh
  installs; V022 migration adds the table to existing databases. Revoked
  grants are retained with `revoked_at` set, never hard-deleted.
- **`ConsentRepo`** — all mutations to `app.ai_consent_grants` route through
  this repository, which pairs a `app.audit_log` row in the same DuckDB
  transaction (Invariant 10). Raw `INSERT/UPDATE/DELETE` against
  `ai_consent_grants` outside `ConsentRepo` / `AuditService` is a lint error.
- **`ConsentService`** — `grant_consent`, `revoke_consent`, `revoke_all`,
  `status`, `list_grants`; emits `privacy.log` consent events (metadata
  only — never the grant prompt or financial data).
- **Classification audit entry for `grant_prompt`**: classified
  `DataClass.DESCRIPTION` (MEDIUM). Rationale: the column contains
  fixed system prose — the consent prompt text the user saw. The taxonomy
  has no non-sensitive-text class; DESCRIPTION is the conservative choice.
  The field is intentionally **omitted from `privacy(view="status")` and
  `privacy(view="log")` read payloads** so those projections remain LOW-tier — `grant_prompt` lives only
  in the database for audit traceability, not on the wire.

### What is unchanged by PR 3

`redact_typed`, the `ConsentSet` enrichment path, the `@mcp_tool` decorator,
and all per-class HIGH/MEDIUM transforms are **unchanged**. The enforcement
gate came later, for AI apps connected over a network
([`remote-consent-gate.md`](remote-consent-gate.md)). The
verified-local detection and CRITICAL-unmask path remain deferred.

## Out of Scope
- `Annotated[..., DataClass.X]` propagation on service return types (PR 2).
- Redaction engine (`redact_typed`, `redact_records`) (PR 2 / PR 4).
- `privacy.log` JSONL writer (PR 2).
- The ad-hoc SQL surface (shipped; see "SQL surface" below).
- Presidio integration for unstructured-text scrubbing (deferred).
- MCP elicitation fallback when consent is missing (deferred).
- Per-tool consent granularity (schema supports, UX deferred).
- `ConsentSet` enrichment on the redaction path (deferred — enforcement gate).
- Per-class HIGH/MEDIUM transforms beyond always-on CRITICAL masking (deferred).

## SQL surface

`sql_query` and `moneybin sql query` run read-only SQL the caller writes. They
hide CRITICAL values **before the query runs**, not in its answer: the query
runs against in-memory DuckDB views (`src/moneybin/privacy/masked_views.py`) in
which every declared column is already masked. No spelling of a query can return,
filter on or test a value it never sees, so nothing has to work out which output
column came from which input.

```mermaid
flowchart LR
  Q[Query] --> P[Parse, check the statement and schemas]
  P --> V[Build a masked view for each table it names]
  V --> R[Run with the in-memory catalog current]
  R --> D[Drop the views, restore the catalog]
```

| Column | Reads as |
|---|---|
| Account number or identifier | Stand-in with its last four: `****5678~a3b54a21` |
| Routing number, composite, unresolved, or undeclared in `core`/`app`/`reports` | Stand-in without digits: `*****~a3b54a21` |
| `last_four`, `mask` | Its digits, `5678` |
| PDF layout text before PDF consent | Stand-in without digits |
| Everything else | As stored |

The suffix is the start of a SHA-256 of a random per-process salt and the value.
It keeps two accounts that share a last four apart, so `GROUP BY`, `DISTINCT` and
joins between hidden columns answer correctly. The salt is never returned, so a
caller cannot compute the suffix of a guess. A value of four characters or fewer
shows no tail.

**Rules the views depend on**

- A name that includes the database (`moneybin.raw.ofx_accounts`) would bind to
  the real table, so it is refused with `sql_schema_not_allowed`. So are the
  functions that read a table named in a string.
- Views are built only for the tables a query names: 2 to 6 ms on the demo
  profile, against about 300 ms for all of them. A table with no view fails to
  bind; it never falls back to the real one.
- A deployed column with no declared class is masked whole and logged as a
  `WARNING`.

**What a query cannot do any more**

- A filter on a full number matches nothing. `accounts(view="resolve",
  query="<number>")` and `moneybin accounts resolve <number>` find the account
  instead, without returning the number.
- A hidden column joined to one that is stored in the clear matches nothing, such
  as `core.bridge_currency_conversions.from_source_transaction_id` against
  `raw.plaid_transactions.transaction_id`. The response's `actions` say that the
  query read stand-ins.
- A cast or JSON lookup on a hidden column fails; the error names the column.

**Accepted limit: account search confirms a number it is given**

Finding an account by its number says whether that number is on file, so a caller
that already sees the last four could work through the missing digits one search
at a time. Nothing limits the rate. This is accepted, because searching for a
number the caller already holds is what the feature is for, and each search
tests one number and never returns one. The guarantee is that MoneyBin does not
send a stored number, not that a guess cannot be checked.

### Tier and classes

A result's tier and `classes_returned` describe every column the query **read**,
filters and join conditions included, because a filter can answer a question about
a value it never prints. The remote consent gate uses the same set
([`remote-consent-gate.md`](remote-consent-gate.md)). A query that reads no column,
such as `SELECT COUNT(*)`, is `AGGREGATE` (LOW).

### What the masking protects against

A CRITICAL value never reaches the caller through `sql_query`, by accident or by a
query built to infer it one condition at a time (MB-392 closed the reconstruction
limit MB-177 had documented). What remains visible is deliberate: the last four,
the length of a stand-in, and whether two hidden values are equal. A number typed
into a note, a description or a connected sheet is not a declared column and is
returned as stored.

- HIGH/MEDIUM/LOW columns (amounts, descriptions, dates, categories) pass through
  in the clear, as the typed tools return them.
- Two consent gates cover `sql_query`: PDF content (`pdf-disclosure-consent.md`),
  and Medium or High data for an AI app connected over a network
  (`remote-consent-gate.md`).
- There are no degraded responses: a gated query is answered or refused.

`core.*` and `app.*` classes come from `CLASSIFICATION`, `reports.*` from each
report's declared `@report` map, and `raw.*`/`prep.*` from `INTERNAL_CRITICAL` over
an `INTERNAL` (as stored) fallback.

## Report column lineage

`src/moneybin/privacy/sql_lineage.py` resolves each output column of a query to a
`DataClass`. It classifies the columns of saved reports and backs the CI check of
built-in reports' declared classes. `sql_query` used it to mask answers until
MB-392 and now takes only its schema snapshot and the set of columns read;
`moneybin sql query` also asks it which result columns are money, to format them. In this
section, "masks" and "returns" describe a saved report's columns.

### Approach

`src/moneybin/privacy/sql_lineage.py` implements the resolution pipeline:

1. **Parse** — `parse_cached(sql)` normalizes whitespace and parses the query under the DuckDB dialect via sqlglot. The LRU-cached parsed expression is reused for repeated identical queries.
2. **Schema snapshot** — `get_current_schema_snapshot(db)` queries `duckdb_columns()` for every column in the five schemas `sql_query` admits — `core`, `app`, `reports`, `raw`, `prep` — and wraps them in a sqlglot `MappingSchema`. The list must stay identical to `ALLOWED_QUERY_SCHEMAS`: a schema admitted at the gate but missing here resolves no columns and floors at `AGGREGATE` (LOW, passthrough) instead of failing closed. The snapshot is cached keyed on both `MAX(version)` from `app.schema_migrations` and the ordered column list, so it also rebuilds when a `raw.gsheet_<alias>` or `raw.pdf_<alias>` view is minted at connect time — those bump no migration version.
3. **Star expansion and qualification** — `expand_star(tree, snapshot)` calls sqlglot's `qualify()` optimizer to resolve `SELECT *` / `t.*` into explicit column lists and annotate every `Column` node with its source table and schema.
4. **Output-class resolution** — `resolve_output_classes(tree, snapshot)` iterates the `SELECT` projection and maps each output column to a `DataClass`:

| Projection form | Resolved class |
|---|---|
| Direct column or alias | Source column's registered class |
| `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)` | `AGGREGATE` (LOW) — counts destroy individual values |
| `SUM`, `AVG`, `STDDEV`, `VARIANCE` over `col` | Source column's class — numerically derived from individuals |
| `MIN`, `MAX`, `FIRST`, `LAST`, `ANY_VALUE` over `col` | Source column's class — surfaces an individual value |
| `col IS NULL` / `col IS NOT NULL` inside a condition slot — the `FILTER (WHERE …)` predicate, a `CASE`/`IF` branch condition, or a simple-`CASE` operand — where `col` resolves to a **base catalog column** and no `PIVOT` / `UNPIVOT` is in its scope | `AGGREGATE` (LOW) — one bit per row, capped except on an outer join's optional side (see "Null tests inside a condition" below) |
| Multi-column expression (`CONCAT`, `+`, `\|\|`) | `max(tier)` over all referenced columns; highest-tier class |
| Literal-only (`'hi'`, `1`) | `AGGREGATE` (LOW) |
| `COLUMNS('regex')`, `COLUMNS(lambda c: …)` | Conservative fallback — sqlglot models the argument, never the columns DuckDB expands it to |
| `*` that survived `qualify()` (a `PIVOT` / `UNPIVOT` / `SUMMARIZE` source) | Conservative fallback — the output columns are computed at execution time and are not in the catalog |
| Any column read through a `PIVOT` / `UNPIVOT` source, or through a column-list alias (`AS d(a, b)`) | Conservative fallback — a generated or positionally renamed column can answer to a catalog name while holding another value (see "A qualifier resolves against the catalog only where a catalog table binds it") |
| Whole-row pseudo-column (`SELECT dim_accounts FROM core.dim_accounts`), `UNNEST` of one | Conservative fallback — the projection names no column but returns all of them |
| Unresolvable | Conservative fallback (see below) |

A projection is classified LOW **only when we positively established what it
is.** "Contains no column reference" is not that proof: it is equally true of a
literal and of an expression we could not decompose, and the last three rows
above are the second kind.

5. **Query tier** — `derive_query_tier(output_classes)` takes the max `Tier` across all output columns.

### Null tests inside a condition

`COUNT(col)` has collapsed to `AGGREGATE` since this classifier shipped, so `SELECT COUNT(*) - COUNT(last_four) FROM core.dim_accounts` already returns the number of NULL last-fours unmasked. Two other spellings of that same number did not: `SUM(CASE WHEN last_four IS NULL THEN 1 ELSE 0 END)` and `COUNT(*) FILTER (WHERE last_four IS NULL)` traced to a CRITICAL column and came back `*****` (MB-102). Two guards together close that gap: `_only_null_tested` (the occurrence sits as the operand of an `IS NULL` / `IS NOT NULL` test inside a `_CONDITION_SLOTS` slot) **and** `_capped_null_test` (that occurrence resolves to a catalog column with a known class). Both are required, and the second is not a formality — see "The cap is a claim about base columns" below.

The exemption is nullity, **not** "any condition", and the difference is a cap rather than a preference. `IS NULL` has one answer per row per base column whose NULLness is its own, so N projections of it return N copies of one bit. A comparison does not: each literal asks about a different piece of the value, and a `CASE` branch may return the literal it just matched —

```sql
CASE WHEN substr(routing_number,1,1)='0' THEN '0'
     WHEN substr(routing_number,1,1)='1' THEN '1' … END
```

— so ten branches recover one character and nine concatenated projections recover the whole number from one query. `MAX('0') FILTER (WHERE substr(routing_number,1,1)='0')` does it without a `CASE`, and `CASE substr(routing_number,1,1) WHEN '0' THEN '0' …` through the operand slot. A rule keyed on position alone returned a real routing number at LOW; it was caught in pre-push review and never shipped.

#### The cap is not absolute: outer joins

An outer join null-extends its optional side. A column read from that side is a genuine catalog column, but its NULLness reports the `ON` predicate — which the author writes — rather than anything about the column:

```sql
SELECT COUNT(*) FILTER (WHERE j.routing_number IS NULL) AS n
FROM core.dim_accounts a
LEFT JOIN core.dim_accounts j
       ON j.account_id = a.account_id
      AND substr(a.routing_number, 1, 1) = '0'
```

Ninety such arms recover a routing number in one query, at LOW.

This is written down rather than closed, and the reason is that it is **not specific to this rule**. The counting-aggregate collapse has it identically: `COUNT(j.account_id)` over the same joins yields the same ninety bits, with no `IS NULL` anywhere, and has done since long before MB-102. `COUNT(col)` counts non-NULLs, which is the same one bit per row in a different spelling. Closing it for the newer spelling alone would leave two behaviours for one question — the failure mode `design-principles.md` names as the largest source of rot.

What MB-102 changed is which spellings reach it, not whether it is reachable. Both spellings are deliberate reconstruction in a report its own author saves (MB-179, closed 2026-09-18). `sql_query` is no longer exposed to it: its queries never see the value.

#### The cap is a claim about base columns

"One answer per row per column" is true of a *column*. An alias is a name for an arbitrary expression, and the author chooses the expression, so the same sentence is false of an alias:

```sql
WITH t AS (SELECT NULLIF(substr(routing_number,1,1),'0') AS d FROM core.dim_accounts)
SELECT SUM(CASE WHEN d IS NULL THEN 1 ELSE 0 END) AS n FROM t
```

`d IS NULL` is spelled as nullity and means `substr(routing_number,1,1) = '0'`. The cap becomes one bit per *literal the author chose* rather than one per column, and ninety such projections recover a routing number from a single query — the same reconstruction, one indirection away. A second pre-push review round caught this; the position test alone cannot see it.

So an occurrence is exempt only when it resolves, at that point, to a catalog column carrying a known class. Four failures are treated alike, because each leaves the identity unestablished rather than establishing a safe one: it resolves inside a CTE or derived-table scope; its scope draws from a `PIVOT` / `UNPIVOT` source (see below); `_column_key` cannot name it (an unresolvable reference must keep reaching the conservative fallback, not be quietly dropped — a `routing_number` alias past `_MAX_SCOPE_DEPTH` answered `AGGREGATE` while the same projection without the null test answered `UNRESOLVED`); or the key resolves with no class, which is a coverage gap.

This is deliberately conservative in one honest case: `WITH t AS (SELECT routing_number AS d …)` really is a base column and its null test really is capped, but proving that means classifying the CTE's own projection first. It masks instead — which is what it did before this rule existed, so nothing regresses.

#### A pivot generates the name as well as the value

A `PIVOT` / `UNPIVOT` source's output columns are computed by DuckDB at execution time, so the catalog cannot say what one holds — only what its name *would* mean if the name were the catalog's. `UNPIVOT` lets the author name the generated value column and choose every arm feeding it:

```sql
SELECT COUNT(*) FILTER (WHERE last_four IS NULL) AS c
FROM core.dim_accounts
UNPIVOT INCLUDE NULLS (
    last_four FOR arm IN (
        last_four, NULLIF(substr(routing_number,1,1),'0') AS d0, … AS d9))
GROUP BY arm ORDER BY arm
```

Listing the real `last_four` among the arms is what frees the bare name: the pivot consumes that column, so DuckDB stops disambiguating the collision to `last_four_1` and the generated column answers to `last_four`. It then resolves against the catalog, its scope is no CTE, and every check above passes — while each row's value is whichever arm the author wrote. Ten arms recover a digit and nine groups a routing number. This is the alias exploit with a pivot for the indirection; a third review round caught it, and it returned a real routing digit at LOW before the fix.

Deciding case by case would mean re-deriving each pivot output's provenance through the pivot's field list. Every wrong answer there is a value leak and every wrong answer the other way is an over-mask, so a pivot anywhere in the occurrence's scope declines the exemption — including the honest `IN (last_four, account_id)` form, whose count really is one bit per row. The conservative-fallback section below already takes this position for the `Star` a pivot source stops `qualify()` from expanding; this is the same reasoning reaching the one name that survives expansion.

Three further properties bound what shipped:

- **Per occurrence, not per column name.** `MAX(routing_number) FILTER (WHERE routing_number IS NOT NULL)` still masks — the aggregate's occurrence returns the value whatever the predicate does with its own.
- **The column's own parent, not the enclosing condition.** `COALESCE(routing_number, '') IS NULL` is a nullity test on an expression over the column, and the sibling argument can carry the value, so that occurrence stays classified.
- **A condition slot must lie between.** A bare `SELECT last_four IS NULL` keeps its class: the `Is` node *is* the projection, so nothing separates the test from the output. That is a deliberately conservative edge, not a claim that the bit differs.

The opaque-node veto still outranks this rule, as it does the counting aggregate: `COLUMNS(…)` inside a condition takes the conservative fallback, because it distributes into sibling projections lineage never named.

### A qualifier resolves against the catalog only where a catalog table binds it

A column such as `dim_accounts.account_id` takes a catalog class only when the `FROM` that binds `dim_accounts` binds it to a real catalog table. Anything else that binds the name shadows the same-named table, as SQL itself does: a CTE, a subquery, `VALUES`, `UNNEST`, `LATERAL`, a table function, a table reference to a CTE (`FROM c AS dim_accounts`), and any `PIVOT` / `UNPIVOT`. A pivot never lends its source table's classes, because DuckDB generates its output columns and the author names them: `UNPIVOT (account_id FOR n IN (routing_number, account_id))` produces an `account_id` column holding the routing number. A column-list alias does not lend them either: `core.dim_accounts AS d(account_id, account_type, routing_number)` renames by position, so `d.account_type` holds the routing number.

The binding scope is the nearest one whose `FROM` reads the name. It is found by walking outward from the column, so a correlated subquery is judged by the `FROM` it actually reads, not by a CTE of the same name that is merely visible. The catalog key comes from that binder itself, not from a query-wide alias map, so an alias reused in another scope cannot substitute its table. Every shape above returned a CRITICAL value at tier LOW before the rule was stated this way, from an enumerated list of shadowing syntaxes that each new form slipped past. The paths without a scope tree — placeholder classes and projection provenance — apply the same rule across the whole query: a name passes only when every binder of it is a catalog table. A missed binding syntax therefore over-masks instead of leaking.

The cost is that a column read through a pivot or a column-list alias always takes the conservative fallback, even where the rename or pivot happens to leave its value unchanged. Columns read from an ordinary table next to a pivot still resolve.

One non-catalog source resolves on its own evidence. A `VALUES` column that holds a literal in every row holds only what the query's author typed, so it is `AGGREGATE` (LOW) even beside a catalog table: `v.n` in `FROM core.dim_accounts a, (VALUES (7)) AS v(n)`. The test is per position and allows only literals, signed or cast. A single row holding a column, subquery, function or placeholder there, or a repeated column name, keeps the conservative fallback.

An output name that lineage sees more than once takes the combined class of every occurrence. `*` over a `NATURAL`, `SEMI` or `ANTI` join expands to both sides' column where DuckDB returns only one, so neither side may answer for the name alone.

### Conservative fallback

When `resolve_output_classes` cannot resolve a projection (unresolvable alias, correlated subquery residual, opaque construct, or column absent from the snapshot), it takes the higher of two floors:

1. **Max tier over input columns** — every column reachable via `collect_input_columns`, across every scope in the query. Precise where the query names its columns.
2. **Max tier over tables in scope** — every column of every classified table the query reads, whether or not the query names it. This covers the projections that name no column at all (the whole-row pseudo-column, `COLUMNS(…)`, `PIVOT`/`UNPIVOT`/`SUMMARIZE`), where floor 1 legitimately finds nothing and would otherwise say `AGGREGATE` (LOW).

Floor 2 applies only when it *raises* the tier — floor 1 names a class the query actually referenced, so it wins any tie. When floor 2 does win at CRITICAL it reports `UNRESOLVED` rather than a specific CRITICAL class: it established a tier bound, not a column identity, and the CRITICAL transforms are not interchangeable (`ACCOUNT_IDENTIFIER` masks *partially*, which on an unidentified value would publish its last four characters).

If the query reads no classified table at all — a projection over a `VALUES` list, whose values are the caller's own literals rather than database data — the fallback is `AGGREGATE` (LOW). This means the resolver over-redacts rather than leaks.

A second fail-closed path sits below lineage entirely, in `reports/_framework/derive.py`: result columns are matched to classes **by name**, and a DuckDB result column absent from the lineage output means lineage never resolved it, so it takes `UNRESOLVED` too. It must not fall back to the max class *present* — the classes that happened to resolve cannot bound the classes that did not, and `COLUMNS`/`PIVOT`/`UNPIVOT`/`SUMMARIZE` each emit many runtime columns from a single projection.

A `WARNING` log line records every fallback so operators can identify queries the resolver doesn't fully handle.

### Schema snapshot caching

The snapshot cache key is the migration version integer from `SELECT MAX(version) FROM app.schema_migrations`. The cache is an LRU with capacity 4 (covers profiles with distinct schema generations in the same process). After a migration the version increments, the next call rebuilds the snapshot from `information_schema.columns`, and the new snapshot replaces the prior one for that version.

### `redact_records` — shared masking bottleneck

`src/moneybin/privacy/redaction.py` exports `redact_records(records, output_classes, consent=None)` as the counterpart to `redact_typed` for report rows. Both share `_TRANSFORMS`:

- `redact_typed` walks `Annotated[T, DataClass.X]` field metadata on typed payloads.
- `redact_records` accepts an explicit `{column_name: DataClass}` map from the lineage resolver and applies `_TRANSFORMS` to each row's values by column name.

Because both functions share the same `_TRANSFORMS` table, a change to how CRITICAL columns are masked (e.g., adding a HIGH/MEDIUM transform) automatically applies to both the typed surface and reports.

### `reports.*` classification via the report framework

`reports.*` views were previously out of scope here — neither registered in `CLASSIFICATION` nor reachable through `sql_query`. The report auto-generation framework now classifies the **report surface** without changing either: `src/moneybin/reports/_framework/classify.py` derives each view's `{column: DataClass}` map by running the *same* `resolve_output_classes` lineage on the view's defining SQL body (which reads `core.*`/`app.*`), caches it per `(view, schema version)`, then masks via the shared `redact_records` path. This is the "Option C" design — classify at the report-framework boundary by derivation, not by registering `reports.*` columns into `CLASSIFICATION`.

One boundary holds unchanged: the hand-authored `CLASSIFICATION` registry still declares `core.*`/`app.*` base truth and gains no `reports.*` rows. `sql_query`'s allowed schemas have since moved twice — PR #330 admitted `reports.*`, and M2O.2 admitted `raw.*`/`prep.*` — and `column_class` reads the declared `@report` map for `reports.*` columns when it does.

### `sql_query` per-call classification mode

The `@mcp_tool` decorator gained a `dynamic_classification=True` mode (replacing the retired `unclassified=True` flag) for tools whose output column classification varies per call. In this mode:

- The decorator does **not** stamp a static sensitivity value on the envelope — it trusts the tool's per-call `summary.sensitivity`.
- The decorator does **not** run `redact_typed` (`sql_query` runs on masked views; reports already applied `redact_records`).
- The privacy log event reads `env.classes_returned` and `env.summary.sensitivity` from the per-call envelope instead of the static closure values.

Both `sql_query` and `sql_schema` use `dynamic_classification=True`. `sql_schema` returns only schema metadata (no financial data) and sets `sensitivity="low"` / `classes_returned=["aggregate"]`.

## Performance validation (PR 2)

Privacy middleware adds typed redaction where applicable and a privacy-audit
write on protected egress. The acceptance gate compares the same operation
within one populated-persona run: a raw callback versus that callback through
the production `@mcp_tool` decorator. The report and registered accounts flows
call their actual routes on both paths; raw samples temporarily replace only
terminal redaction and the audit writer with test-local no-ops. Parameter
redaction, limit selection, profile currency lookup, conversion, truncation,
dynamic classification, payload construction, and envelope assembly remain
enabled on both paths. Matching scoped patches keep their setup cost controlled
and restore the production callables even if the call fails; the preflight
checks the protected response and its audit event. The gate caps
protected-egress overhead at ≤50 ms p50 and ≤200 ms p95 per flow, and ≤20%
across the sums of the five per-flow p50 values. The aggregate is not an
end-to-end wall-clock measure. The tail cap moved from p99 to p95 on
2026-10-14: with 30 iterations, p99 is the single slowest sample, and five
measured runs showed its delta changing sign for the same flow (−84 to +84 ms);
p99 is still measured and logged.

The serial fixture disables SQLMesh's anonymized analytics dispatcher before it
builds the persona. That dispatcher retries external telemetry delivery, which
is outside MoneyBin's privacy egress and would otherwise perturb local p99
samples.

Static raw samples enter a reused event loop and run their synchronous callback
via `asyncio.to_thread`, matching the protected decorator's worker boundary.
The loop and executor lifecycle sit outside timed samples, as FastMCP normally
supplies the loop in production.

### Persona

| Property | Value |
|---|---|
| Fixture | `family.yaml` |
| Accounts | 4 |
| Transactions (generated) | ~2700 over 3 years |
| Total DB size after seeding | ~8.1 MB |

Generated via `moneybin synthetic generate family --seed 8229 --years 3`.

The plan's original target of 5000+ transactions was relaxed to ~2700
after enumerating the available persona library — `family.yaml` is the
largest existing fixture and growing it was out of scope for this PR.
The historical baseline remains as provenance for the original PR 2
measurement. It is no longer the gate comparator: later exact-count work made
its transaction operation non-equivalent to the original baseline.

### Measured flows

Each raw and protected flow runs ≥30 iterations to produce stable percentiles.
The historical artifact remains at
`tests/scenarios/fixtures/perf_baseline_pre_privacy.json`; the same-run
protected-egress assertion is at `tests/scenarios/test_privacy_middleware_perf.py`.
The shipped `reports` route is dynamic; maximum critical sensitivity is declared
by its decorator, and its report-derived result supplies the per-call tier.

| Tool / command | Service method | Tier | Shape |
|---|---|---|---|
| `transactions` | `TransactionService.get(limit=100)` | high (static) | ~100-row list |
| `reports(report_id="core:spending_trend")` | Actual report route with terminal row redaction and audit bypassed only in the test raw path, vs the unchanged protected route | high | transaction-amount aggregates |
| `accounts(view="list", limit=100)` | Registered `accounts_coarse` route; raw bypasses only `build_classified_envelope` terminal redaction and audit | dynamic, up to critical | ~4-row list (critical fields masked) |
| Budget status (test-only synthetic egress) | `BudgetService.status()` under `@mcp_tool`; setup creates one active `Housing & Utilities` budget through `BudgetService.set_budget()` | high | aggregate + nonempty per-budget rows; no public route is added |
| `reports(report_id="core:net_worth_currencies")` | Actual report route with terminal row redaction and audit bypassed only in the test raw path, vs the unchanged protected route | high | balance time-series |

The gate proves each protected callback produces the expected redacted result
and writes privacy-audit events before timing it. Concrete numbers are
recorded by the serial populated-persona run. Run `make test-perf` locally or
manually dispatch the **Privacy performance** GitHub Actions workflow. The
wall-clock budgets are excluded from pull-request and push CI because shared
runner contention can exceed the thresholds independently of a code change.
The on-demand benchmark retains all budget, redaction, and audit assertions.
