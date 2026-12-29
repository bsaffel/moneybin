<!-- Last reviewed: 2026-12-26 -->
# Data Model

This page covers each user-facing table's grain, its key columns, and what they mean. For analysis, consumers (CLI, MCP, your own SQL) read `core.*`, `reports.*`, and `app.*`. For inspection, `raw.*` and `prep.*` are readable through the agent-safe SQL paths. For the pipeline that fills the tables, see [`docs/guides/data-pipeline.md`](../guides/data-pipeline.md).

Start from what you need:

- **Pick a report view**: [Which view should I use?](#which-view-should-i-use)
- **Copy a query**: [Common joins](#common-joins) and [Canonical queries](#canonical-queries).
- **Avoid a wrong total**: [Cross-cutting conventions](#cross-cutting-conventions) and [Anti-patterns](#anti-patterns).
- **Look up a table**: [`core.*`](#core--canonical-analytical-tables), [`reports.*`](#reports--curated-presentation-views), [`app.*`](#app--user-state-surface), [`meta.*`](#meta--provenance-and-lineage), and [`seeds.*`](#seeds--reference-data).

Run a query from the CLI with `moneybin sql query`:

```bash
moneybin sql query "SELECT balance_date, net_worth FROM reports.net_worth ORDER BY balance_date DESC LIMIT 1"
```

[SQL access](../guides/sql-access.md) covers the other query paths and external clients.

Schema is stable but not yet frozen. See [`docs/architecture.md`](../architecture.md) for the pre-v1 evolution posture.

Each table here is verified against its source, and file names match table names, so per-table file links are omitted:

- `core.*`, `reports.*`, `meta.*`, `seeds.*`: the SQLMesh model in [`src/moneybin/sqlmesh/models/`](../../src/moneybin/sqlmesh/models/).
- `app.*`, `raw.*`: the DDL in [`src/moneybin/sql/schema/`](../../src/moneybin/sql/schema/).

## Schema layers

| Schema | Purpose | Materialization | Read? | Write? |
|---|---|---|---|---|
| `raw` | Source-specific tables, preserved as imported. Loaders write here. | Tables | Inspection only | Loaders only |
| `prep` | Light staging — type casts, renames, the matched/merged intermediate. | Views, except the materialized `int_accounts__merged` and `int_transactions__merged` | Inspection only | SQLMesh only |
| `core` | Canonical analytical tables — `fct_*`, `dim_*`, `bridge_*`. | Views and tables | Yes | **Blocked** |
| `app` | User state — categorizations, notes, tags, splits, budgets, settings. | Tables | Yes | Via services / MCP write tools |
| `meta` | Cross-source provenance + lineage. | Views | **Refused** | SQLMesh / system |
| `seeds` | Reference data shipped with MoneyBin — six registries: categories, provider-category map, account types, exchange MICs, institutions, price sources. | CSV-backed tables | **Refused** | SQLMesh |
| `reports` | Curated presentation views, one per CLI/MCP report. | Views | Yes | **Blocked** |

"Read?" answers for the agent-safe SQL surface: the `sql_query` MCP tool and `moneybin sql query`. Those admit `core`, `app`, `reports`, `raw`, and `prep`. They refuse `meta` and `seeds` by `DESCRIBE` as by `SELECT`.

`raw` and `prep` are an inspection exception, not a widening of the analysis contract. Their shapes change without notice. They carry 70 column declarations, with every other value returned as stored. A declaration is what masks a column, so undeclared values come back unmasked. See [how `raw` and `prep` are masked](../guides/sql-access.md#how-raw-and-prep-are-masked).

`moneybin db shell` and `moneybin db query` are raw operator access with no privacy middleware. They read every schema and mask nothing.

Mutations use service-backed MCP or CLI write paths for `app.*` and loader-only `raw.*`. The general MCP SQL surface is read-only.

## Cross-cutting conventions

Four rules change query results. In `core.fct_transactions`, a negative amount is an expense. Most analytics queries should filter out pending rows. Amounts in different currencies never sum. Money is `DECIMAL(18,2)`.

These conventions apply across every table below. Read them once; the per-table notes assume them.

### Sign conventions across surfaces

The signed amount lives on `core.fct_transactions.amount`: **negative = expense, positive = income**. `core.fct_transactions.amount_absolute` is provided to skip sign handling in aggregations.

`reports.*` views are *not* sign-uniform. They preserve, invert, or take the absolute value depending on what the report is for. The defaults you will hit:

| View / column | Sign of money column |
|---|---|
| `reports.cash_flow.inflow` | Positive (sum of positive `amount`). |
| `reports.cash_flow.outflow` | **Negative** (sum of negative `amount`, preserved). |
| `reports.cash_flow.net` | Signed (`inflow + outflow`). |
| `reports.spending_trend.total_spend` | **Positive** (`SUM(ABS(amount))`). |
| `reports.merchant_activity.total_spend` | **Positive** (absolute outflow). |
| `reports.merchant_activity.total_outflow` | **Negative** (preserved). |
| `reports.large_transactions.amount` | Signed (preserved from source). |
| `reports.realized_fx.gain_loss` | Signed; positive is a gain. |
| `reports.net_worth.total_liabilities` | **Negative** (preserved). |

If you sum `outflow` from `cash_flow` and `total_spend` from `spending_trend` in the same query, one is negative and the other is positive. Don't.

### Currency handling

Never sum amounts across currencies. Group by `currency_code`, or filter to one.

The `currency_code` columns on `core.fct_transactions`, `core.fct_investment_transactions`, and `core.dim_accounts` are ISO 4217 strings. Each takes the first value available:

| Column | First | Then | Else |
|---|---|---|---|
| `core.fct_transactions.currency_code` | The transaction's own captured currency (from OFX `CURDEF` or Plaid) | Its account's `currency_code` | `NULL` |
| `core.fct_investment_transactions.currency_code` | The event's own currency (typed at `investments add`, or reported by Plaid) | Its account's `currency_code` | `NULL` |
| `core.dim_accounts.currency_code` | The user's `accounts set --currency` override | The currency the account's own source reported (OFX `CURDEF`, Plaid `iso_currency_code`, the tabular `currency` column), then the home currency at the time of a file or Google Sheets import | `NULL` |

There is no `'USD'` fallback. An account with none of these is unknown, and `moneybin system doctor` reports it rather than guessing.

#### Currency in `reports.*`

Every `reports.*` view that sums money per currency carries a `currency_code` column and groups by it. A mixed-currency profile gets one sub-total per currency rather than one combined number.

A `NULL` currency is its own segment. It is never resolved to the home currency, because that guess is one nothing downstream could flag. All unknown-currency rows share that one segment and are summed together, since nothing distinguishes two unknowns. `moneybin system doctor` fails on any of them, and `accounts set --currency` is the fix.

Three views need separate handling:

- **`reports.net_worth_currencies`** is one row per `(currency_code, balance_date)`. A consumer that re-aggregates it must keep `currency_code` in its own `GROUP BY`, or it re-blends what the view separated.
- **`reports.net_worth`** is the exception among the net-worth rungs. It is already collapsed to one home-currency total per `balance_date`, with no `currency_code` column at all.
- **`reports.balance_drift`** projects `currency_code` without grouping by it. Asserted and computed balances belong to the same account, so the comparison is single-currency by construction.

#### Home currency and display conversion

Five reports convert to the home currency, four stay segmented by `currency_code`, and one is mixed-unit by design.

`moneybin profile set home_currency <ISO 4217>` records which currency a profile treats as home. Reports price into it by default, and `--display-currency` overrides it per call. Conversion is presentation-only: nothing writes a converted amount, and every `core.*` column keeps its original.

| Behavior | Reports | Why |
|---|---|---|
| Converts | `core:net_worth`, `core:net_worth_currencies`, `core:net_worth_accounts`, `core:large_transactions`, `core:balance_drift` | Each row carries one amount and one date to price it on. |
| Stays segmented by `currency_code` | `core:cash_flow`, `core:spending_trend`, `core:recurring_subscriptions`, `core:merchant_activity` | Each aggregates per `currency_code`, so pricing a row would leave several rows sharing one grain key. |
| Mixed-unit by design | `core:realized_fx` | Display conversion does not re-price the audited row. |

A `core:<name>` value is a report id, not a table in the `core` schema. Pass it to `reports(report_id=...)`. `summary` below is part of the response, beside the rows.

- The four segmented reports say why in `summary.degraded_reason`.
- In `core:realized_fx`, `disposed_amount` remains in `currency_code`. Proceeds, basis, fees, and gain/loss remain in `home_currency`.
- One row that cannot be priced segments a converting report's whole result rather than converting part of it. `summary.display_currency` then names the currency the rows are already in.

### Pending and posted

Most analytics queries should add `WHERE is_pending = FALSE`. `core.fct_transactions.is_pending = TRUE` whenever any contributing source row is still flagged pending. When the source posts, the next refresh flips it to `FALSE`.

`transaction_id` is stable across that transition. The content-hash inputs (date, amount, account) don't change on post, and Plaid's `transaction_id` is `plaid_<provider_transaction_id>`.

### Dates and timezones

- **Date columns** (`transaction_date`, `authorized_date`, `balance_date`, `assertion_date`, `txn_date`) — institution-local calendar dates; no timezone conversion.
- **Timestamp columns** (`extracted_at`, `loaded_at`, `created_at`, `updated_at`, `applied_at`, `categorized_at`) — UTC. Plaid writes `Datetime(time_zone="UTC")`; OFX and tabular loaders write naive timestamps treated as UTC.
- **Calendar parts** (`transaction_year`, `transaction_month`, `transaction_day`, `transaction_day_of_week`) — derived from `transaction_date` (institution-local). Day-of-week: `0 = Sunday`.

### Money types

Money columns are `DECIMAL(18,2)`, never `FLOAT`. The values are **major units** (dollars, euros), not minor units (cents). Every money column in `reports.*` inherits `DECIMAL(18,2)` from the underlying `core` source.

| Value | Type |
|---|---|
| Money in SQL | `DECIMAL(18,2)` |
| Money in Polars | `pl.Decimal(18, 2)` |
| Money in Python | `decimal.Decimal` |
| Investment quantities and unit prices (share counts, cost basis per share, security closes) | `DECIMAL(28,10)`; see [Investments](#investments) below |
| Exchange rates in `raw.exchange_rates` and `app.exchange_rate_overrides` | `DECIMAL(18,8)` |

An exchange rate is a ratio, not an amount, so it never rounds to cents.

### Merchant normalization (`merchant_normalized`)

`merchant_normalized` in `reports.*` is just `core.fct_transactions.merchant_name`, with NULL bucketed as the literal `'(unknown)'` in `merchant_activity` and `recurring_subscriptions`. `merchant_name` itself is `COALESCE(core.dim_merchants.canonical_name, <source description>)`. There is no algorithmic string normalization (no lowercasing, no whitespace collapse, no POS-prefix stripping). The "normalization" is whatever curation (user, AI, rule, or Plaid bootstrap) recorded into `app.user_merchants.canonical_name`; uncurated transactions surface their raw source description.

### Identifier conventions

Identifiers across the model use source IDs where available, deterministic content hashes when not, and truncated UUID4 hex for opaque keys. Full rule and rationale: [`.claude/rules/identifiers.md`](../../.claude/rules/identifiers.md).

### `reports.*` refresh cadence

`reports.*` are SQLMesh views (`kind VIEW`), not materialized tables. They reflect the current state of `core.*` at read time. Materialized `core.*` models rebuild on `moneybin refresh` and after any write whose value they read. An edit through a MoneyBin command is therefore visible on the next read.

## `core.*` — canonical analytical tables

### `core.fct_transactions`

The canonical transaction fact. Grain: one row per `transaction_id` (gold key — a deterministic SHA-256 hash unique per real-world transaction).

This is a `VIEW` over the materialized `prep.int_transactions__merged` joined to category, merchant, transfer, and curation overlays. The fact already aggregates per-transaction `notes`, `tags`, and `splits` as nested `LIST(STRUCT(...))` columns — consumers should not query `app.transaction_notes` etc. directly.

| Column | Type | Description |
|---|---|---|
| `transaction_id` | VARCHAR | Gold key. Deterministic, stable across re-imports. |
| `account_id` | VARCHAR | FK → `core.dim_accounts.account_id`. |
| `transaction_date` | DATE | Posted/settled date; earliest across sources for merged records. |
| `authorized_date` | DATE | Authorization date from highest-priority source. NULL when not provided. |
| `amount` | DECIMAL(18,2) | Signed: **negative = expense, positive = income**. |
| `amount_absolute` | DECIMAL(18,2) | `ABS(amount)`; avoids sign handling in aggregations. |
| `transaction_direction` | VARCHAR | `'expense'` \| `'income'` \| `'zero'` (derived from sign). |
| `description` | VARCHAR | Payee or merchant description from highest-priority source. |
| `original_description` | VARCHAR | Raw, unmodified bank-statement description (Plaid `original_description`); NULL when the source has no separate raw form. Distinct from `description` (cleaned) and `memo` (supplementary). |
| `merchant_name` | VARCHAR | `COALESCE(core.dim_merchants.canonical_name, source value)`. Display only. |
| `merchant_id` | VARCHAR | FK → `core.dim_merchants.merchant_id`. NULL when no canonical merchant has been resolved. GROUP/PARTITION on this, not `merchant_name` ([identifiers.md](../../.claude/rules/identifiers.md) Guard 1). |
| `memo` | VARCHAR | Additional notes from highest-priority source. |
| `category` | VARCHAR | Fallback order: `category_id` → `core.dim_categories.category`; else `app.transaction_categories.category` snapshot; else NULL. Source text never reaches it. |
| `subcategory` | VARCHAR | Same fallback chain. |
| `categorized_by` | VARCHAR | `'rule'` \| `'ai'` \| `'user'` \| NULL. |
| `payment_channel` | VARCHAR | `online` / `in store` / `other`. |
| `transaction_type` | VARCHAR | Source-specific type code. |
| `check_number` | VARCHAR | NULL for non-check transactions. |
| `is_pending` | BOOLEAN | See the "Pending and posted" callout above. |
| `pending_transaction_id` | VARCHAR | ID of the pending row this record resolved. |
| `location_address` / `_city` / `_region` / `_postal_code` / `_country` | VARCHAR | Merchant address parts; NULL when not provided. |
| `location_latitude` / `_longitude` | DOUBLE | Merchant coordinates; NULL when not provided. |
| `currency_code` | VARCHAR | ISO 4217. |
| `source_type` | VARCHAR | Winning record's source: `ofx`, `csv`, `tsv`, `excel`, `plaid`, `manual`, ... |
| `source_count` | INTEGER | Contributing source rows (1 for unmatched, 2+ for merged). |
| `match_confidence` | DECIMAL | NULL for unmatched; `0.0`–`1.0` for matched. |
| `source_extracted_at`, `loaded_at` | TIMESTAMP | Source-parse / DB-write times (UTC). |
| `updated_at` | TIMESTAMP | `GREATEST(loaded_at, categorized_at, notes_latest, tags_latest, splits_latest)`. Does not advance on idempotent SQLMesh re-applies. |
| `is_transfer` | BOOLEAN | TRUE if part of a confirmed transfer pair. |
| `transfer_pair_id` | VARCHAR | FK → `core.bridge_transfers.transfer_id`. NULL if not a transfer. |
| `is_categorizable` | BOOLEAN | TRUE when categorization works on the row. Never NULL. See the column note. |
| `transaction_year`, `transaction_month`, `transaction_day`, `transaction_day_of_week` | INTEGER | Calendar parts. Day-of-week: 0 = Sunday. |
| `transaction_year_month`, `transaction_year_quarter` | VARCHAR | `YYYY-MM` / `YYYY-QN` period-grouping keys. |
| `notes` | LIST(STRUCT) | `(note_id, text, author, created_at)`; chronological. NULL when no notes — filter via `note_count > 0`. |
| `note_count`, `tag_count` | INTEGER | NULL when no notes / tags. |
| `tags` | LIST(VARCHAR) | Sorted; `'namespace:value'` or bare `'value'`. NULL when no tags — filter via `'x' = ANY(tags)` or `tag_count > 0`. |
| `splits` | LIST(STRUCT) | `(split_id, amount, category, subcategory, note)`; ordered by `ord`. NULL when no splits. |
| `split_count`, `has_splits` | INTEGER / BOOLEAN | NULL / FALSE when no splits. |

Column note:

- **`is_categorizable`** is TRUE when the row is not a confirmed transfer leg, and its account resolved in `core.dim_accounts` and is not archived. A transaction needs a category when `is_categorizable AND category IS NULL`.

Logical grain key: `transaction_id` (declared via the `MODEL ... grain transaction_id` annotation; not a physical PK constraint since the table is a view).

### `core.dim_accounts`

Canonical accounts dimension. Grain: one row per `account_id`. No consumer joins `app.account_settings` directly.

This is a `VIEW` over the materialized `prep.int_accounts__merged`, which holds the cross-source merge and the settings materialized models read. The view joins the display-only `app.account_settings` fields, so a rename shows on the next read.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | Stable across imports; FK target for `fct_transactions.account_id`. |
| `routing_number` | VARCHAR | ABA routing number; NULL when not provided. |
| `account_type` | VARCHAR | Canonical classification, normalized across all sources via `seeds.account_type_map`: `depository`, `credit`, `loan`, `investment`, `other`. `NULL` when the source spelling is unrecognized. |
| `institution_name` | VARCHAR | Human-readable institution. See the column note for the OFX lookup. |
| `institution_slug` | VARCHAR | Canonical institution slug, the value account matching compares. Match on this, not `institution_name`. See the column note. |
| `institution_fid` | VARCHAR | OFX FID; NULL for tabular sources. |
| `source_type`, `source_file` | VARCHAR | Source of the winning record after dedup; source file path. |
| `extracted_at`, `loaded_at`, `updated_at` | TIMESTAMP | Source-parse / DB-write times (UTC). `updated_at = GREATEST(loaded_at, account_settings.updated_at, account_names.updated_at)`. |
| `account_name` | VARCHAR | The account's one name, unique across accounts and changed only by a person. See the column note. |
| `handle` | VARCHAR | Typeable form of `account_name` (`Joint Checking` → `joint-checking`), computed from it. NULL only while the account has no name. |
| `official_name` | VARCHAR | User-set or Plaid-supplied formal name. |
| `last_four` | VARCHAR | User-set or Plaid mask. |
| `account_subtype` | VARCHAR | Plaid-style subtype (`checking`, `savings`, `credit card`, `mortgage`, ...). User override, else the provider's own subtype, else derived from the source spelling by `seeds.account_type_map`. |
| `holder_category` | VARCHAR | `personal` / `business` / `joint`. |
| `currency_code` | VARCHAR | ISO-4217. User override, else the source-reported currency, else `NULL`; there is no `'USD'` default. See the column note. |
| `credit_limit` | DECIMAL(18,2) | User-asserted; drives utilization metrics. |
| `archived` | BOOLEAN | Hides from default lists. Its effect on net worth depends on `archived_at`; see the column note. |
| `include_in_net_worth` | BOOLEAN | Independent toggle, not forced by archiving. |
| `archived_at` | DATE | The date the account stopped being part of the position. NULL while active. |

Column notes:

- **`institution_name`**: for OFX, resolved from `<FI><FID>` via `seeds.institutions`, falling back to the raw `<ORG>` for an unregistered FID. `<ORG>` is a routing code (Chase publishes `B1`), not a name.
- **`institution_slug`** resolves from `seeds.institutions` for every source:
    - OFX resolves by exact `<FID>`.
    - Tabular and Plaid normalize their institution text (case and punctuation stripped) against both the registry's `slug` and its `account_name`.
    - When the institution is unregistered, it falls back to the source's own text.
    - Slugifying a display name does not reproduce a curated slug (`U.S. Bank` → `u-s-bank`, not `us_bank`). A consumer that matches on `institution_name` therefore drops candidates.
- **`account_name`** is stored in `app.account_names` when the account is created:
    - The first name is the one given at import, else the source's own label with account numbers removed, else a suggestion from institution and subtype.
    - `Unnamed account` marks an account that has not been named yet. The next refresh names it.
- **`currency_code`**: the source-reported currency is the one the account's own source reported. `NULL` means nobody stated one. See "Currency handling" above.
- **`archived`** affects the three net-worth reports by date:
    - With an `archived_at` date, the account is excluded only for dates after it. Balances on or before it still count.
    - With `archived_at` NULL, the account is excluded on every date, because the predicate has no date to scope to.

Logical grain key: `account_id`.

#### How account columns merge across sources

When sources disagree, structured bank fields favor the stronger source and descriptive fields favor the most recent one. Each column is merged across the group on its own, not taken wholesale from one winning row. The per-field merge stops a later, weaker source's `NULL` from clobbering a value a stronger source already supplied.

To form the groups, the three staging views union into one set, then group on the canonical id from `app.account_links`. A source record with no accepted link is left out until it is linked. `moneybin system doctor` reports it with the command that restores it.

The precedence for each kind of column:

- **Structured bank fields** (`routing_number`, `institution_fid`, `last_four`, and the displayed `source_type` / `source_file`): first non-null by source strength, then recency.
    - The expression is `ARG_MIN` over `(source_rank, -EPOCH_US(extracted_at))`, with `ofx` = 0, `plaid` = 1, everything else 2.
- **`institution_slug`**: resolved-first, then recency. A slug `seeds.institutions` resolved outranks raw text however recently the raw text arrived.
    - Ranking by recency alone would let one unregistered spelling in a later spreadsheet overwrite the canonical slug.
    - The account would then stop matching itself on the next import.
- **Descriptive fields** (`institution_name`, `account_type`, `official_name`, `account_label`, `account_subtype`, and the source-reported currency): first non-null by recency, `ARG_MAX` over `extracted_at`.
- **`extracted_at` / `loaded_at`**: `MAX` over the group, which keeps `updated_at` monotone.

### `core.dim_merchants`

Resolved merchant dimension. Grain: one row per `merchant_id`. `VIEW` over `app.user_merchants` joined to `core.dim_categories`. MoneyBin does not ship a curated merchant catalog — every merchant is user-created or system-created on the user's behalf.

| Column | Type | Description |
|---|---|---|
| `merchant_id` | VARCHAR | 12-char UUID hex (`uuid.uuid4().hex[:12]`). |
| `raw_pattern` | VARCHAR | Match pattern; NULL for exemplar-only merchants (`match_type='oneOf'`). |
| `match_type` | VARCHAR | `contains` \| `exact` \| `regex` \| `oneOf`. |
| `canonical_name` | VARCHAR | Display name. |
| `category_id` | VARCHAR | FK → `core.dim_categories.category_id`; NULL for merchants without a default. |
| `category`, `subcategory` | VARCHAR | Resolved via FK with `app.user_merchants` fallback for orphaned rows. |
| `created_by` | VARCHAR | `user` \| `ai` \| `rule` \| `plaid` \| `migration`. |
| `exemplars` | VARCHAR[] | Exact match values for `oneOf` lookup. |
| `created_at`, `updated_at` | TIMESTAMP | UTC. |

Logical grain key: `merchant_id`.

### `core.dim_categories`

Resolved category dimension. Unifies `seeds.categories` (17 primary, ~95 subcategories, based on Plaid PFC v2) with `app.user_categories`, applying `app.category_overrides`. `UNION` (not `UNION ALL`) collapses accidental ID collisions.

| Column | Type | Description |
|---|---|---|
| `category_id` | VARCHAR | Seed-supplied semantic ID or 12-char UUID hex for user categories. |
| `category` | VARCHAR | Top-level name. |
| `subcategory` | VARCHAR | NULL for top-level-only entries. |
| `description` | VARCHAR | Human-readable description. |
| `class` | VARCHAR | Accounting class: `income` \| `expense` \| `transfer` \| `debt`. Derived from the `category_id` prefix. |
| `is_default` | BOOLEAN | TRUE for seeded, FALSE for user-created. |
| `is_active` | BOOLEAN | FALSE if user has soft-deleted a default via `app.category_overrides`. |
| `created_at`, `updated_at` | TIMESTAMP | NULL for seed rows (query `meta.model_freshness` for seed freshness); set for user-created (UTC). |

Logical grain key: `category_id`.

### `core.bridge_category_source_map`

Resolved provider-code → canonical-category bridge. Grain: one row per `(source_type, source_origin, source_category_code, source_subcategory_code)`. `VIEW` that unions the `seeds.category_source_map` defaults with `app.category_source_map` user overrides. A user row for a given key always wins over the seed default.

Use this reverse-lookup key to turn an aggregator's category code (e.g. Plaid PFC) or an imported row's own category text into a MoneyBin `category_id`. A new aggregator needs no schema change.

| Column | Type | Description |
|---|---|---|
| `source_type` | VARCHAR | The row's own `source_type`: `plaid` for provider rows; `csv`, `tsv`, `excel`, `parquet`, `feather`, `pdf`, or `manual` for imported mappings. |
| `source_origin` | VARCHAR | The row's own `source_origin` for an imported mapping (e.g. `chase_credit`). `''` on a provider row means provider-wide. |
| `source_category_code` | VARCHAR | The provider's category code (e.g. `FOOD_AND_DRINK_COFFEE`) or an imported row's own category text. |
| `source_subcategory_code` | VARCHAR | Second half of the source key. `''` is the sentinel for "no subcategory" (DuckDB primary keys reject NULL). |
| `code_level` | VARCHAR | `detailed` \| `primary`. Detailed wins over primary on reverse lookup. |
| `category_id` | VARCHAR | FK → `core.dim_categories.category_id`. Exactly one per code (canonical-by-PK). NULL on a user row marks the term as ignored: it is known and categorizes nothing. |
| `source_taxonomy_version` | VARCHAR | Provider taxonomy version the mapping was derived against (drift marker; not part of the key). |
| `is_default` | BOOLEAN | TRUE for seed rows, FALSE for user overrides from `app.category_source_map`. |

For a two-tier reverse lookup, match a transaction's detailed and primary codes and let detailed win:

- **Query**: `WHERE source_category_code IN (detailed, primary) ORDER BY source_category_code = detailed DESC LIMIT 1`.
- **Rank on the code itself**, not on `code_level`, which is a label the writer supplies.
- **A winning row with a NULL `category_id`** means the code is ignored. Do not fall back to the other row.

### `core.bridge_merchant_entities`

The source system's own merchant-entity reference for a gold transaction. Grain: one row per `transaction_id`. `VIEW` over `prep.int_transactions__merged`, filtered to rows that carry an entity id. Sources that issue none (OFX, tabular, manual) are absent, so consumers LEFT JOIN.

| Column | Type | Description |
|---|---|---|
| `transaction_id` | VARCHAR | FK → `core.fct_transactions.transaction_id`. |
| `merchant_entity_id` | VARCHAR | The source system's stable merchant id. Opaque — never an account number. |
| `merchant_entity_source_type` | VARCHAR | `source_type` of the merge member that issued the id, NOT the merge-winner `fct_transactions.source_type`. See the column note. |
| `source_merchant_name` | VARCHAR | Merchant name as the source stated it. Distinct from `fct_transactions.merchant_name`, which has already been replaced by the resolved canonical name. |

Column note:

- **`merchant_entity_source_type`** differs from `fct_transactions.source_type` whenever an entity-bearing row deduped against a higher-priority source.

`(merchant_entity_source_type, merchant_entity_id)` is the pair `app.merchant_links` binds to a canonical `core.dim_merchants` row. Key on the pair, never on the id alone: two sources may mint the same id string for different merchants.

### `core.bridge_transfers`

Confirmed transfer pairs linking two `fct_transactions` rows. Grain: one row per `transfer_id`. `FULL` model, restated whenever a match decision changes.

Rows derive from `app.match_decisions` where `match_type = 'transfer'`, `match_status = 'accepted'`, and `reversed_at IS NULL`. A later-reversed match drops out even though its `match_status` still reads `'accepted'`.

| Column | Type | Description |
|---|---|---|
| `transfer_id` | VARCHAR | UUID; also FK to `app.match_decisions.match_id`. |
| `debit_transaction_id` | VARCHAR | Outgoing side (negative amount). FK → `core.fct_transactions.transaction_id`. |
| `credit_transaction_id` | VARCHAR | Incoming side (positive amount). FK → `core.fct_transactions.transaction_id`. |
| `date_offset_days` | INTEGER | Days between the two post dates (0 = same day). |
| `amount` | DECIMAL(18,2) | Absolute transfer amount. |

To walk from a `fct_transactions` row to its counterparty, join on `transfer_pair_id = transfer_id`, then pick the opposite side's `transaction_id`. See the "Common joins" section below.

### `core.fct_transaction_lines`

Split-expanded grain. One row per unsplit transaction; N rows per split transaction. `VIEW` over `core.fct_transactions` with `UNNEST(splits)`. Grain: `(transaction_id, line_id)`.

| Column | Type | Description |
|---|---|---|
| `transaction_id` | VARCHAR | FK → `core.fct_transactions.transaction_id`. |
| `line_id` | VARCHAR | `'whole'` for unsplit, `split_id` for split children. |
| `line_amount` | DECIMAL(18,2) | Per-line amount; equals `parent.amount` for unsplit. |
| `line_category`, `line_subcategory` | VARCHAR | Per-line; falls through to parent for unsplit. |
| `line_note` | VARCHAR | NULL on unsplit rows; per-split note when present. |
| `line_kind` | VARCHAR | `'whole'` \| `'split'`. |
| `currency_code` | VARCHAR | ISO 4217, inherited from the parent fact row. `GROUP BY` it whenever you sum `line_amount`. See the column note. |
| `account_id`, `transaction_date`, `merchant_name`, `description`, `is_pending`, `is_transfer`, `transfer_pair_id`, `source_type`, `source_count`, `transaction_year`, `transaction_month`, `transaction_year_month`, `transaction_year_quarter` | various | Carried from the parent fact row. |

Column note:

- **`currency_code`** is shared by every line of a transaction. NULL means the currency is genuinely unknown.

Logical grain key: `(transaction_id, line_id)`.

**Don't double-count.** Pick one grain per query. If you sum from `fct_transactions`, do not also sum from `fct_transaction_lines` — the lines view sums to the same totals (whole or split). Mixing both produces 2× the answer.

### `core.fct_balances`

Observation-grain balance view: OFX, PDF, Plaid, SimpleFIN, tabular running and user-asserted balances, unioned. `VIEW`.

A PDF statement contributes its printed opening and closing balances, one per account and date. On a shared date, a closing balance wins over an opening one.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | Source-system account identifier. |
| `balance_date` | DATE | Date the balance was observed (institution-local). |
| `balance` | DECIMAL(18,2) | Observed balance. **Liabilities negative**. See the column note. |
| `source_type` | VARCHAR | `ofx` \| `pdf` \| `tabular` \| `assertion` \| `plaid` \| `simplefin`. |
| `source_ref` | VARCHAR | File path (ofx/pdf/tabular/simplefin), `'user'` for assertions, or the Plaid item id. |
| `updated_at` | TIMESTAMP | Underlying observation's `loaded_at` / `created_at` (UTC). |
| `currency_code` | VARCHAR | ISO 4217; the observation's own captured currency, else inherited from `core.dim_accounts.currency_code`. |

Column note:

- **`balance`** sign depends on the source:
    - OFX and tabular sources arrive pre-signed from the institution.
    - PDF balances are signed by the statement's sign convention, so an amount owed is negative.
    - Plaid's `current_balance` (always reported positive) is negated at ingest for `credit` / `loan` account types.
    - A Plaid row whose account type can't be resolved is dropped rather than defaulted positive.

### `core.fct_balances_daily`

Per-account daily balance spine. Grain: one row per `(account_id, balance_date)`. `FULL` Python model.

Each account's rows start at its first observation, or, for an account with no observation, its first evidence of holding value. They run to the newest evidence date in the profile.

**Observed days** use the most authoritative source. Per-day precedence is `user assertion > {ofx, plaid, simplefin} > pdf > tabular`. `ofx`, `plaid` and `simplefin` tie, and the tie is broken by freshest `updated_at`, then `source_type` ascending.

**Gaps** are filled by carrying the last balance forward, adjusted by intervening transactions from `core.fct_transactions`.

**Accounts with no balance observation** that hold value (a transaction, a trade, or a broker-reported position) get rows with `balance` NULL. Count those rows before trusting a `SUM(balance)`, which skips them silently. `in_net_worth` says whether a row counts toward net worth on its date.

#### Transactions in another currency

Only transactions denominated in the **currency being carried** adjust the balance. A transaction in any other currency is left out rather than added as though the units matched.

This spine converts nothing. Exchange rates live in `raw.exchange_rates`, and conversion runs at the report layer, after `core` is built. No rate reaches this model.

The excluded movement is not lost. It appears in the next observation's `reconciliation_delta`, and therefore as drift in `reports.balance_drift`. `moneybin system doctor` warns whenever a profile holds more than one currency and names this consequence.

#### Columns of `core.fct_balances_daily`

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | FK → `core.dim_accounts.account_id`. |
| `balance_date` | DATE | Calendar date (institution-local). |
| `balance` | DECIMAL(18,2) | End-of-day balance. NULL when the account holds value but has no balance observation; `SUM()` skips those rows silently. |
| `is_observed` | BOOLEAN | TRUE if an authoritative observation exists for this date. |
| `in_net_worth` | BOOLEAN | TRUE when this account counts toward net worth on this date. See the column note. |
| `observation_source` | VARCHAR | Winning observation's source (`ofx`, `pdf`, `tabular`, `assertion`, `plaid`, `simplefin`); NULL when interpolated or the account has no balance observation. |
| `reconciliation_delta` | DECIMAL(18,2) | `observed_balance − transaction_derived_balance`. Positive when the observed balance exceeds what transactions alone would predict; negative when below. See the column note for NULL. |
| `currency_code` | VARCHAR | ISO 4217; carried forward from the winning observation (or its interpolated predecessor) on each day; `core.dim_accounts.currency_code` when the account has no balance observation. |

Column notes:

- **`in_net_worth`** is TRUE when the account is included in net worth, and not archived or archived on or after this date.
    - It is recomputed from the account's settings on every rebuild, and rebuilt whenever an archive or net-worth setting changes.
- **`reconciliation_delta`** is NULL in four cases:
    - On interpolated days.
    - On the first observation.
    - When the account has no balance observation.
    - Whenever the observed currency differs from the one carried into that day. The prior balance is then in another unit, and this model converts nothing, so no comparison is defined.

Logical grain key: `(account_id, balance_date)`.

### Investments

The next eight tables, `core.dim_securities` through `core.fct_security_prices`, are the investment model.

`core.fct_investment_transactions` is the only authored/ingested investment surface. Lots, holdings, and realized gains all derive from it ([Invariant 8](../specs/architecture-shared-primitives.md#architecture-invariants): never write to a derived table directly). Sign convention mirrors `fct_transactions.amount`: negative = cash out, positive = cash in.

### `core.dim_securities`

Canonical securities dimension. Grain: one row per `security_id`. `VIEW` over `app.securities`: a catalog view, not a curated seed list (same pattern as `core.dim_merchants`). MoneyBin ships no security catalog; every security is user- or provider-created.

| Column | Type | Description |
|---|---|---|
| `security_id` | VARCHAR | Stable surrogate (truncated UUID4, 12 hex); never derived from ticker. |
| `name` | VARCHAR | Display name. |
| `security_type` | VARCHAR | `equity` \| `etf` \| `mutual_fund` \| `bond` \| `crypto` \| `cash` \| `other`. `cash` covers money-market/sweep positions. |
| `ticker` | VARCHAR | Display/lookup ticker; not unique (tickers get reused) — carry `security_id` for joins/aggregation ([identifiers.md](../../.claude/rules/identifiers.md) Guard 1). |
| `exchange` | VARCHAR | Listing exchange; disambiguates duplicate tickers. |
| `cusip` | VARCHAR | Licensed identifier. User-entered, or passed through from a provider that sends one. See the column note. |
| `isin` | VARCHAR | International identifier. |
| `figi` | VARCHAR | OpenFIGI mapping. |
| `coingecko_id` | VARCHAR | Crypto price-lookup slug. |
| `is_cash_equivalent` | BOOLEAN | Treat-like-cash flag (money-market/sweep); NULL = unknown. |
| `currency_code` | VARCHAR | Denominating currency. Stored amounts are never converted; `--display-currency` prices them at read time and leaves this column alone. |

Column note:

- **`cusip`**: Plaid has gated CUSIP behind a license since 2024-03, so Plaid-sourced rows are NULL in practice.

`created_by`, `created_at`, `updated_at`, and the per-security `cost_basis_method` override live on `app.securities` but are not projected through this view.

Logical grain key: `security_id`.

### `core.dim_holdings`

Current positions: the sum of open lots per `(account_id, security_id)` — a "now" snapshot with no date dimension, rebuilt on every run. `VIEW`. Grain: `(account_id, security_id)`.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | FK → `core.dim_accounts` (grain). |
| `security_id` | VARCHAR | FK → `core.dim_securities` (grain). |
| `quantity` | DECIMAL(28,10) | Total open units (`Σ remaining_quantity` across open lots). |
| `cost_basis` | DECIMAL(18,2) | Total open basis (`Σ cost_basis_remaining`). This, not `cost_basis_total`, is the meaningful figure. See the column note. |
| `average_cost` | DECIMAL(28,10) | `cost_basis / quantity`; NULL when `quantity` is 0. |
| `reconciliation_status` | VARCHAR | `reconciled` \| `unreconciled`, inherited from the position's open lots. Independent of `valuation_status`; see the column note. |
| `currency_code` | VARCHAR | Denominating currency for the position. |
| `market_value` | DECIMAL(18,2) | `quantity × resolved close`. **NULL, never zero**, when unpriced or withheld (see `valuation_status`). |
| `unrealized_gain` | DECIMAL(18,2) | `market_value − cost_basis`. NULL whenever `market_value` is NULL, and also when any contributing open lot has `basis_incomplete`. |
| `price_date` | DATE | Date of the close used (may be earlier than today). NULL exactly when `market_value` is NULL. |
| `price_source` | VARCHAR | `source_type` that supplied the close (see `core.fct_security_prices`). NULL exactly when `price_date` is NULL. |
| `days_since_observed` | INTEGER | `CURRENT_DATE − price_date`. NULL exactly when `price_date` is NULL. |
| `valuation_status` | VARCHAR | `valued` \| `carried_forward` \| `unpriced` \| `withheld`. See [Valuation status](#valuation-status) below. |
| `provider_reported_quantity` | DECIMAL(28,10) | **NON-AUTHORITATIVE.** The broker's claimed open units from its newest holdings snapshot. NULL when that snapshot doesn't report this position. |
| `provider_reported_cost_basis` | DECIMAL(18,2) | NON-AUTHORITATIVE broker claim; same NULL rule. |
| `provider_reported_value` | DECIMAL(18,2) | NON-AUTHORITATIVE broker claim; MoneyBin's own `market_value` is never derived from this. |
| `provider_reported_as_of` | TIMESTAMP | Oldest `extracted_at` among the snapshots summed into the three columns above (MIN, not MAX). See the column note. |
| `updated_at` | TIMESTAMP | Latest contributing input; see the column note. Does not advance on idempotent SQLMesh re-applies. |

Column notes:

- **`cost_basis`**: under average cost, the pooled remaining basis can exceed a single lot's own total.
- **`reconciliation_status`**: an `unreconciled` position still publishes `market_value` and the other figures, double-counted. A position can be both `withheld` and `unreconciled`.
- **`market_value`**: a zero would be indistinguishable from a worthless position. It would silently understate any aggregate that sums it.
- **`unrealized_gain`** is NULL on an otherwise-valued row with a `basis_incomplete` lot. An unknown-basis `transfer_in` stores a placeholder 0.00 that would overstate the gain.
- **`provider_reported_quantity`** is a reconciliation reference only, never blended into `quantity`.
- **`provider_reported_as_of`**: a position spanning multiple broker connections is only as fresh as its stalest contributor.
- **`updated_at`** is the latest of the position's open-lot timestamps, the resolved close's freshness, and (for a broker-reported position) the newest snapshot receipt time.

Logical grain key: `(account_id, security_id)`.

#### Valuation status

`valuation_status` says whether `market_value` can be trusted:

| Status | Meaning |
|---|---|
| `valued` | Priced as of today. |
| `carried_forward` | Priced, but the close predates today. |
| `unpriced` | No usable close resolved. |
| `withheld` | The figure cannot be trusted. |

A position is `withheld` for one of two reasons:

- **A known-wrong share count**, from a broker snapshot contradiction, an unrecorded split, or a fresh snapshot that dropped a position the ledger still carries.
- **Open lots that disagree on currency.** These include one lot with a known currency beside one with none. No single close is left to value the combined quantity against.

A `withheld` row publishes **no** pricing at all, even if a fresh close did resolve. `market_value`, `unrealized_gain`, `price_date`, `price_source`, and `days_since_observed` are all NULL. The close itself is not lost: it stays queryable in `core.fct_security_prices`.

An account whose ledger arrives from two sources at once is not a valuation status. See `reconciliation_status`.

### `core.dim_holdings_broker_reported`

Whether the broker reports any position in an account: each Plaid item's newest holdings snapshot, reduced to one row per account. For one row per security, use [`core.dim_holdings_broker_positions`](#coredim_holdings_broker_positions). This is the broker's claim, not MoneyBin's ledger. `VIEW`. Grain: `account_id`.

It closes a gap `core.dim_holdings` cannot. `dim_holdings` sums open lots, so it has no row for a broker-reported position with no matching lot. Examples are an unbound security, a declined bootstrap, and a snapshot that landed before its transactions.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | FK → `core.dim_accounts` (grain). |
| `has_position` | BOOLEAN | `TRUE`: a newest snapshot reports a nonzero quantity or value. `FALSE`: definitively none. `NULL`: inconclusive. See the column note. |
| `as_of` | DATE | Date of the stalest receipt behind `has_position` (MIN across contributing items — a newer item's receipt says nothing about an older item's own silence). |

Column note:

- **`has_position`** has two outcomes besides `TRUE`:
    - `FALSE`: every investment-typed item pulled and reported only definitive zeros, or no rows at all.
    - `NULL`: pulled, nothing nonzero, but inconclusive. Two conditions cause it:
        - A snapshot has any row NULL on both figures, including one mixing zero and NULL rows.
        - Investment-typed items disagree (one a definitive zero, another inconclusive).

The view reads only `quantity` and `institution_value`. `cost_basis` is a reconciliation reference and never evidence of a position.

A relinked account (several `source_origin`s) reduces in a fixed order: `TRUE`, then absent (no row at all), then `FALSE`, then `NULL`. One confirmed position always outranks a sibling item's silence, zero, or absence.

### `core.dim_holdings_broker_positions`

How many shares the broker reports for each security in an account, and what
they are worth. It reads the brokers' newest holdings snapshots: the broker's
claim, not MoneyBin's ledger. For one row per account, use
[`core.dim_holdings_broker_reported`](#coredim_holdings_broker_reported).

It carries two facts `core.dim_holdings`
cannot: a security the broker lists at zero shares, and how many of the reported
shares have vested. `investments holdings` reads it for its company-stock
warnings ([`investments-employer-equity.md`](../specs/investments-employer-equity.md)).
`VIEW`. Grain: `(account_id, security_id)`; a security no accepted link resolves
has no row.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | FK → `core.dim_accounts` (grain). |
| `security_id` | VARCHAR | FK → `core.dim_securities` (grain). |
| `currency_code` | VARCHAR | Unit of the two value columns. NULL when the broker's rows disagree or one states none; both values are then NULL. |
| `provider_reported_quantity` | DECIMAL(28,10) | Shares the broker reports, vested or not. NULL when any contributing row states none, so an unknown count never reads as zero. |
| `provider_reported_value` | DECIMAL(18,2) | Value the broker reports for those shares. |
| `vested_quantity` | DECIMAL(28,10) | Shares already vested. NULL when the broker does not state vesting for the position. |
| `vested_value` | DECIMAL(18,2) | Value of the vested shares; same NULL rule. |
| `provider_reported_as_of` | TIMESTAMPTZ | Oldest snapshot behind the row (MIN). |

### `core.fct_investment_transactions`

The canonical investment-transaction ledger. Grain: one row per `investment_transaction_id`. `FULL` model (materialized table, not a view, unlike `fct_transactions`).

It unions manual entry, Plaid transactions, and the Plaid opening-lot bootstrap. The bootstrap is a reconstruction of pre-import-window lots. It carries the non-user-authorable `subtype = 'opening_bootstrap'`, so it's always distinguishable from a real transfer.

| Column | Type | Description |
|---|---|---|
| `investment_transaction_id` | VARCHAR | Canonical ID (source-provided or content hash). |
| `account_id` | VARCHAR | FK → `core.dim_accounts`. |
| `security_id` | VARCHAR | FK → `core.dim_securities`. NULL for cash-only events (deposit, withdrawal, account fee, cash interest) and for a synced security with no accepted binding. |
| `trade_date` | DATE | Trade date; drives holding-period (short/long-term) classification. |
| `settlement_date` | DATE | Settlement date; informational. |
| `original_acquisition_date` | DATE | `transfer_in` only: original acquisition date (the opened lot uses `COALESCE(this, trade_date)`). |
| `type` | VARCHAR | Closed taxonomy, fourteen values. See [Investment transaction types](#investment-transaction-types) below. |
| `subtype` | VARCHAR | Per-type refinement (tax character, reinvest funding source); nullable. `'opening_bootstrap'` marks a reconstructed pre-window lot. |
| `event_group_id` | VARCHAR | Links legs of one decomposed economic event (e.g. a reinvest pair); nullable. |
| `quantity` | DECIMAL(28,10) | Signed units: positive = acquire, negative = dispose, NULL for cash-only events. |
| `price` | DECIMAL(28,10) | Per-unit price; NULL for non-priced events. |
| `amount` | DECIMAL(18,2) | Signed cash effect: negative = out (buy), positive = in (sell/dividend). Every branch arrives in this convention already — never re-flip a provider's sign downstream. |
| `fees` | DECIMAL(18,2) | Fee/commission component, folded into cost basis. |
| `reconciliation_status` | VARCHAR | `reconciled` \| `unreconciled`. Account-scoped and never authored. See [Reconciliation status](#reconciliation-status) below. |
| `currency_code` | VARCHAR | Denominating currency; no FX in v1. The event's own captured currency, else its account's `currency_code`, else `NULL`. See the column note. |
| `provider_type`, `provider_subtype` | VARCHAR | Provider's original type/subtype strings (e.g. Plaid's), preserved verbatim for audit. NULL for manual and bootstrap rows. See the column note. |
| `source_type` | VARCHAR | Origin tag: `manual` \| `plaid`. |
| `source_origin` | VARCHAR | Institution/connection scope. |
| `description` | VARCHAR | Free-text description. |
| `updated_at` | TIMESTAMP | The row's own staging `created_at`, advanced by later account changes. Can fall backwards. See the column note. |

Column notes:

- **`currency_code`** uses the same resolution as `fct_transactions`. There is no `'USD'` fallback.
- **`provider_type`, `provider_subtype`** are never a ledger input. `type` is the closed taxonomy.
- **`updated_at`** starts from the row's own staging `created_at`:
    - It is advanced by the account's `investment_source_type` change time and, on an `unreconciled` row, by the account's newest ledger row.
    - It does not advance on idempotent SQLMesh re-applies.
    - It can fall backwards when a second source's rows are deleted (`import_revert`, a disconnect purge). See [`core-updated-at-convention.md`](../specs/core-updated-at-convention.md).

Logical grain key: `investment_transaction_id`.

#### Investment transaction types

The fourteen types divide by whether they affect tax lots:

- **Lot-affecting**: `buy`, `sell`, `transfer_in`, `transfer_out`, `reinvest`, `split`, `return_of_capital`.
- **Cash-only** (`quantity` NULL): `dividend`, `interest`, `capital_gain_distribution`, `deposit`, `withdrawal`, `fee`, `other`.

#### Reconciliation status

An account is `unreconciled` when its ledger carries more than one `source_type`. The test runs after the `investment_source_type` filter, with `opening_bootstrap` rows excluded. The status applies to every row of that account.

The account's events then exist twice, and every derived figure double-counts. To fix it, choose a source with `accounts set --investment-source-type`. The account becomes `reconciled` on the next refresh.

Lots, realized gains, holdings, currency lots and FX gains inherit the status.

### `core.fct_investment_lots`

Tax lots derived from `core.fct_investment_transactions`. Each acquisition opens a lot. Each disposal consumes open lots per the resolved cost-basis method (`fifo` | `hifo` | `specific` | `average`). Grain: one row per `lot_id`. `FULL` Python model, rebuilt in full on every run by the pure cost-basis engine (`moneybin.investments.cost_basis`).

| Column | Type | Description |
|---|---|---|
| `lot_id` | VARCHAR | Content hash of `(account_id, security_id, acquisition_date, opening transaction id)`; prefix `lot_`. |
| `account_id` | VARCHAR | FK → `core.dim_accounts`. |
| `security_id` | VARCHAR | FK → `core.dim_securities`. |
| `acquisition_date` | DATE | Trade date of the opening event; drives short/long-term classification. |
| `acquisition_type` | VARCHAR | `buy` \| `reinvest` \| `transfer_in`. |
| `original_quantity` | DECIMAL(28,10) | Units when the lot opened. |
| `remaining_quantity` | DECIMAL(28,10) | Open units after disposals consumed (0 when fully closed). |
| `cost_basis_total` | DECIMAL(18,2) | Total basis of `original_quantity`, including fees. |
| `cost_basis_remaining` | DECIMAL(18,2) | Basis attributable to `remaining_quantity`. |
| `cost_basis_method` | VARCHAR | Resolved method that governed this lot's consumption. |
| `reconciliation_status` | VARCHAR | `reconciled` \| `unreconciled`, inherited from the account's ledger rows (see `core.fct_investment_transactions`). Figures publish either way; an `unreconciled` row double-counts until one source is chosen. |
| `currency_code` | VARCHAR | Denominating currency. |
| `is_open` | BOOLEAN | `remaining_quantity > 0`. |
| `source_transaction_id` | VARCHAR | FK → the opening `core.fct_investment_transactions` row. |
| `basis_incomplete` | BOOLEAN | TRUE when the lot opened with no supplied basis (e.g. an ACATS-style `transfer_in` with unknown cost basis) — `cost_basis_total`/`cost_basis_remaining` are 0.00, not a real zero. |
| `updated_at` | TIMESTAMP | Latest of the position's ledger-row timestamps (max over the `(account_id, security_id)` group). Does not advance on idempotent SQLMesh re-applies. |

Logical grain key: `lot_id`.

### `core.fct_realized_gains`

Realized gains at the 1099-B grain: one row per `(disposal transaction, consumed lot)` pair. Grain: one row per `realized_gain_id`. `FULL` Python model, sharing the cost-basis engine and inputs with `core.fct_investment_lots`.

| Column | Type | Description |
|---|---|---|
| `realized_gain_id` | VARCHAR | Content hash of `(disposal_txn_id, lot_id)`. |
| `account_id` | VARCHAR | FK → `core.dim_accounts`. |
| `security_id` | VARCHAR | FK → `core.dim_securities`. |
| `disposal_txn_id` | VARCHAR | FK → the disposing `core.fct_investment_transactions` row. |
| `lot_id` | VARCHAR | FK → the consumed `core.fct_investment_lots` row. |
| `quantity` | DECIMAL(28,10) | Units drawn from this lot for this disposal. |
| `acquisition_date` | DATE | Lot acquisition date (holding-period start). |
| `disposal_date` | DATE | Disposal trade date (holding-period end). |
| `proceeds` | DECIMAL(18,2) | Sale proceeds attributable to this quantity, net of fees. |
| `cost_basis` | DECIMAL(18,2) | Cost basis attributable to this quantity (method-dependent). |
| `gain_loss` | DECIMAL(18,2) | `proceeds − cost_basis`; signed, negative is a loss. |
| `term` | VARCHAR | `short` (held ≤ 1 year) \| `long` (held > 1 year). |
| `cost_basis_method` | VARCHAR | Method that produced this basis. |
| `basis_incomplete` | BOOLEAN | TRUE when part of this disposal matched no tracked lot (a zero-basis slice). |
| `reconciliation_status` | VARCHAR | `reconciled` \| `unreconciled`, inherited from the account's ledger rows (see `core.fct_investment_transactions`). Figures publish either way; an `unreconciled` row double-counts until one source is chosen. |
| `currency_code` | VARCHAR | Denominating currency. |
| `updated_at` | TIMESTAMP | Latest of the position's ledger-row timestamps. Does not advance on idempotent SQLMesh re-applies. |

Logical grain key: `realized_gain_id`.

### `core.fct_security_prices`

The resolved price series: one close per `(security_id, price_date, quote_currency)`, with the winning source carried as provenance. Grain: `(security_id, price_date, quote_currency)`. `FULL` model.

Only `price_basis = 'raw'` observations are eligible. An adjusted series states a price relative to corporate actions known when fetched, so it stops being correctly adjusted after the next split. Adjusted observations stay visible in `prep.stg_security_prices` but are excluded here rather than silently valued.

| Column | Type | Description |
|---|---|---|
| `security_id` | VARCHAR | FK → `core.dim_securities` (grain). |
| `price_date` | DATE | The date this close applies to (grain). |
| `quote_currency` | VARCHAR | ISO 4217 the close is expressed in (grain); this model converts nothing. |
| `close` | DECIMAL(28,10) | The winning close for one unit, in `quote_currency`; always > 0. |
| `source_type` | VARCHAR | Which source supplied the winning close. See [Price sources](#price-sources) below. |
| `price_basis` | VARCHAR | Always `'raw'` here. |
| `updated_at` | TIMESTAMP | When the winning observation was served by its provider (the source's own `extracted_at`). |

`core.dim_holdings` looks up the most recent close at or before today per `(security_id, quote_currency)`. The lookup is as-of, not equality, so weekends/holidays/outages don't blank a position.

#### Price sources

When several sources have a close, rank decides first, then freshness. Five sources are registered in `seeds.price_source_map`. In precedence order:

1. `override`: your own mark, `moneybin investments prices set`.
2. `plaid`: the close carried on a broker snapshot.
3. `tiingo`: equities, ETFs, mutual funds, bonds.
4. `coingecko`: crypto.
5. `trade_implied`: derived from an executed trade in `core.fct_investment_transactions`.

The registry is a closed set for providers. A provider observation whose `source_type` is absent from it is dropped in `prep.stg_security_prices` rather than ranked. See `src/moneybin/sqlmesh/models/core/fct_security_prices.sql`. For the registry's columns, see [Price-source registry columns](#price-source-registry-columns).

## `reports.*` — curated presentation views

Read a `reports.*` view when its grain matches your question, and `core.*` when you need another grain or filter. All `reports.*` are `VIEW` kind. Consumers (CLI `moneybin reports …`, MCP `reports(report_id=...)`) read these directly.

### Which view should I use?

| Question | View | Notes |
|---|---|---|
| What did I spend, by category, over time? | `reports.spending_trend` | Time-series with MoM / YoY / trailing-3mo windows. Outflow-only, positive values (`SUM(ABS(amount))`). |
| Where did I spend, by merchant? | `reports.merchant_activity` | Lifetime per-merchant aggregates. Top-N is `ORDER BY total_spend DESC LIMIT N`. |
| Income vs. spend by account × category, by month? | `reports.cash_flow` | Signed `inflow` / `outflow` / `net`. Outflow stays negative. |
| What's my net worth? | `reports.net_worth` | Day-grain home-currency total. `reports.net_worth_currencies` (currency × day) and `reports.net_worth_accounts` (account × day) answer the same question at finer grain. |
| Which transactions are unusually large? | `reports.large_transactions` | Modified z-scores against account and category baselines + `is_top_100`. |
| Which subscriptions am I paying for? | `reports.recurring_subscriptions` | Heuristic candidates with confidence scores; does not auto-classify. |
| Are my balances drifting from reality? | `reports.balance_drift` | Per-assertion deltas vs computed balance; query it directly; `moneybin system doctor` does not read it. |
| What gain or loss did a currency conversion realize? | `reports.realized_fx` | One row per consumed Currency lot; unmatched inventory remains visible as an incomplete placeholder. |

What's not categorized yet is `core.fct_transactions` filtered `WHERE is_categorizable AND category IS NULL`. `moneybin transactions categorize pending` and MCP `reviews(kind="categorization", status="pending")` use the same filter.

`cash_flow`, `spending_trend`, and `merchant_activity` overlap (e.g., "spend by category last month"). Pick the one whose **grain** matches the question. Each is also split by `currency_code`:

- `cash_flow` for `(month, account, category)`.
- `spending_trend` for `(month, category)` with windowed comparisons.
- `merchant_activity` for lifetime-per-merchant.

### `reports.net_worth`

Cross-account daily net-worth rollup, converted to the profile's home currency. Grain: one row per `balance_date`. Excludes an account where `include_in_net_worth = FALSE`, or where `archived = TRUE` for any date after its `archived_at`.

| Column | Type | Description |
|---|---|---|
| `home_currency_code` | VARCHAR | `app.profile_settings.home_currency`; NULL until the user chooses one, and then every measure below is NULL. |
| `balance_date` | DATE | Calendar date. |
| `account_count` | INTEGER | Accounts with a known balance contributing on this date, across every currency. |
| `carried_forward_count` | INTEGER | How many of them are carried forward rather than observed. |
| `currency_count` | INTEGER | Distinct currencies held on this date; the unknown-currency segment counts as one. |
| `unpriced_currency_count` | INTEGER | How many of them had no rate on this date; 0 means every currency is priced. See the column note. |
| `unanchored_account_count` | INTEGER | Accounts in net worth that hold value (a transaction, a trade, or a broker-reported position) but have no balance observation; 0 means none. |
| `total_assets` | DECIMAL(18,2) | Sum of positive balances converted to `home_currency_code`; NULL when `unpriced_currency_count > 0` or `unanchored_account_count > 0`. |
| `total_liabilities` | DECIMAL(18,2) | Sum of negative balances converted to `home_currency_code`, kept negative; NULL when `unpriced_currency_count > 0` or `unanchored_account_count > 0`. |
| `net_worth` | DECIMAL(18,2) | `total_assets + total_liabilities`; NULL when `unpriced_currency_count > 0` or `unanchored_account_count > 0`. |

Column note:

- **`unpriced_currency_count`**: the totals are complete only when `unanchored_account_count` is 0 too.

### `reports.net_worth_currencies`

Net worth per currency per day, in that currency and converted to home. Grain: one row per `(currency_code, balance_date)`. Same account eligibility as `reports.net_worth`. A consumer that re-aggregates it must keep `currency_code` in its own `GROUP BY` or it re-blends what the view separated.

| Column | Type | Description |
|---|---|---|
| `currency_code` | VARCHAR | Grain. NULL is the unknown-currency segment. |
| `home_currency_code` | VARCHAR | `app.profile_settings.home_currency`. |
| `rate_source` | VARCHAR | `override` / `provider` / `identity` behind the rate that converted this `currency_code` to `home_currency_code`; NULL when unpriced on this date. See the column note. |
| `balance_date` | DATE | Grain. |
| `rate_published_date` | DATE | The day the `currency_code`→`home_currency_code` rate was published; a `display_currency` conversion's rates are reported in the response's `applied_rates`, not here. |
| `account_count` | INTEGER | Accounts with a known balance contributing on this date in this currency. |
| `carried_forward_count` | INTEGER | How many of them are carried forward, not observed. |
| `total_assets` | DECIMAL(18,2) | Sum of positive balances, in `currency_code`. |
| `total_liabilities` | DECIMAL(18,2) | Sum of negative balances, kept negative, in `currency_code`. |
| `net_worth` | DECIMAL(18,2) | This currency's segment, in its own unit. |
| `total_assets_home` | DECIMAL(18,2) | Assets converted at `rate_source`'s rate; NULL when unpriced on this date. |
| `total_liabilities_home` | DECIMAL(18,2) | Liabilities converted at that rate; NULL when unpriced on this date. |
| `net_worth_home` | DECIMAL(18,2) | Headline: `total_assets_home + total_liabilities_home`, not a converted `net_worth`. NULL when unpriced. See the column note. |

Column notes:

- **`rate_source`** covers the home conversion only. A `display_currency` conversion's rates are reported in the response's `applied_rates`, not here.
- **`net_worth_home`**: rounding each side independently keeps a row's own columns from disagreeing by a cent.

### `reports.net_worth_accounts`

Net worth per included account per day, in its own currency and converted to home. Grain: one row per `(account_id, balance_date)`.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | Grain. Foreign key to `core.dim_accounts`. |
| `account_name` | VARCHAR | Resolved `dim_accounts.account_name`. |
| `currency_code` | VARCHAR | The account's own denomination; NULL is the unknown segment and is never priced. |
| `home_currency_code` | VARCHAR | `app.profile_settings.home_currency`. |
| `account_type` | VARCHAR | `depository` / `credit` / `loan` / `investment` / `other`. |
| `is_observed` | BOOLEAN | `FALSE` means the balance is carried forward from an earlier observation, or the account has none. See the column note. |
| `observation_source` | VARCHAR | `ofx` / `pdf` / `tabular` / `assertion` / `plaid` / `simplefin`; NULL when interpolated or when the account has no balance observation. |
| `rate_source` | VARCHAR | `override` / `provider` / `identity` behind the rate that converted the account's `currency_code` to `home_currency_code`; NULL when unpriced. See the column note. |
| `balance_date` | DATE | Grain. |
| `rate_published_date` | DATE | The day the `currency_code`→`home_currency_code` rate was published; a `display_currency` conversion's rates are reported in the response's `applied_rates`, not here. |
| `days_since_observed` | INTEGER | 0 on an observed day; NULL when the account has no balance observation. |
| `reconciliation_delta` | DECIMAL(18,2) | Observed minus transaction-derived; NULL on interpolated days and when the account has no balance observation. |
| `account_balance` | DECIMAL(18,2) | In `currency_code`; NULL when the account holds value but has no balance observation. |
| `account_balance_home` | DECIMAL(18,2) | In `home_currency_code`; NULL when the pair is unpriced or the account has no balance observation. |

Column notes:

- **`is_observed`**: `FALSE` with `account_balance` NULL means the account holds value but has no balance observation at all.
- **`rate_source`** covers the home conversion only. A `display_currency` conversion's rates are reported in the response's `applied_rates`, not here.

An eligible account with no balance observation at all still gets a row here. The row is synthesized with `account_balance` and every other balance-derived column NULL and `is_observed = FALSE`. An unanchored account is therefore visible per-account rather than only as a count on `reports.net_worth`.

### `reports.cash_flow`

Monthly inflow/outflow/net per account × category. Grain: one row per `(year_month, account_id, category, currency_code)`. Excludes transfers (`is_transfer = FALSE`) and archived accounts.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | Joinable to `core.dim_accounts.account_id`. |
| `account_name` | VARCHAR | Resolved `dim_accounts.account_name`. |
| `category` | VARCHAR | NULL for uncategorized. |
| `currency_code` | VARCHAR | ISO 4217; NULL is the unknown-currency segment. |
| `year_month` | VARCHAR | `'YYYY-MM'`. |
| `txn_count` | INTEGER | Non-transfer transactions in this cell. |
| `inflow` | DECIMAL(18,2) | Sum of positive amounts. |
| `outflow` | DECIMAL(18,2) | Sum of negative amounts; **kept negative**. |
| `net` | DECIMAL(18,2) | `inflow + outflow`. |

### `reports.spending_trend`

Monthly spending per category with MoM, YoY, and trailing-3mo windows. Grain: one row per `(year_month, category, currency_code)`. Outflow-only — restricts to `amount < 0 AND NOT is_transfer AND NOT archived`.

| Column | Type | Description |
|---|---|---|
| `category` | VARCHAR | Grouping key; NULL for uncategorized. |
| `currency_code` | VARCHAR | ISO 4217; NULL is the unknown-currency segment. |
| `year_month` | VARCHAR | `'YYYY-MM'`. |
| `txn_count` | INTEGER | Outflow count. |
| `total_spend` | DECIMAL(18,2) | `SUM(ABS(amount))`; **positive**. |
| `prev_month_spend` | DECIMAL(18,2) | Spend in the previous month, same category. |
| `mom_delta` | DECIMAL(18,2) | `total_spend − prev_month_spend`. |
| `mom_pct` | DECIMAL | `mom_delta / prev_month_spend`; NULL when prev = 0. |
| `prev_year_spend` | DECIMAL(18,2) | Same calendar month one year prior. |
| `yoy_delta` | DECIMAL(18,2) | `total_spend − prev_year_spend`. |
| `yoy_pct` | DECIMAL | `yoy_delta / prev_year_spend`; NULL when prev_year = 0. |
| `trailing_3mo_avg` | DECIMAL(18,2) | Rolling 3-month average ending this month. |

### `reports.recurring_subscriptions`

Heuristic detection of likely-recurring outflows. Grain: one row per `(account_id, merchant_id, amount_bucket, currency_code)` cluster with ≥3 occurrences. Default window: last 18 months. Surfaces candidates with a confidence score; does not auto-classify.

`account_id` and `amount_bucket` are not output columns, so one merchant can have several rows.

| Column | Type | Description |
|---|---|---|
| `merchant_normalized` | VARCHAR | `'(unknown)'` for NULL merchants. |
| `currency_code` | VARCHAR | ISO 4217; NULL is the unknown-currency segment. |
| `cadence` | VARCHAR | `weekly` \| `biweekly` \| `monthly` \| `quarterly` \| `yearly` \| `irregular`. |
| `status` | VARCHAR | `'active'` if `last_seen` within `max(60 days, 2× cadence)`, else `'inactive'`. |
| `first_seen`, `last_seen` | DATE | Earliest / most recent charge. |
| `interval_days_avg`, `interval_days_stddev` | DECIMAL | Inter-arrival statistics. |
| `confidence` | DECIMAL | `0.0`–`1.0`; saturates at `1.0` with ≥6 occurrences and zero variance. |
| `occurrence_count` | INTEGER | Charges in the last 18 months. |
| `avg_amount`, `annualized_cost` | DECIMAL(18,2) | Mean absolute charge; estimated yearly cost. |

### `reports.merchant_activity`

Per-merchant lifetime aggregations. Grain: one row per `(merchant_id, merchant_normalized, currency_code)`. NULL merchants bucketed as `'(unknown)'`. Excludes transfers and archived accounts. Subsumes "top merchants" — top-N is `ORDER BY total_spend DESC LIMIT N`.

| Column | Type | Description |
|---|---|---|
| `merchant_normalized` | VARCHAR | `'(unknown)'` for NULL merchants. |
| `currency_code` | VARCHAR | ISO 4217; NULL is the unknown-currency segment. |
| `top_category` | VARCHAR | Modal category; NULL if all uncategorized. |
| `first_seen`, `last_seen` | DATE | Date range. |
| `txn_count`, `active_months`, `account_count` | INTEGER | Counts (transactions / distinct year-months / distinct accounts). |
| `total_inflow` | DECIMAL(18,2) | Lifetime sum of positive amounts. |
| `total_outflow` | DECIMAL(18,2) | Lifetime sum of negative amounts; **kept negative**. |
| `avg_amount`, `median_amount` | DECIMAL(18,2) | Signed mean / median. |
| `total_spend` | DECIMAL(18,2) | Lifetime absolute outflow; **positive**. |

### `reports.large_transactions`

All non-transfer transactions with z-scores against account and category baselines. Grain: one row per non-transfer transaction. Uses median + MAD (more outlier-robust than mean + stddev). Consumers filter by their own definition of "large" — top-N, `|z| > 2.5`, etc.

| Column | Type | Description |
|---|---|---|
| `transaction_id` | VARCHAR | Joinable to `core.fct_transactions.transaction_id`. |
| `account_id` | VARCHAR | Owning account. |
| `merchant_id` | VARCHAR | FK → `core.dim_merchants.merchant_id`. NULL when no canonical merchant was resolved. |
| `account_name` | VARCHAR | Resolved display name. |
| `merchant_normalized` | VARCHAR | Resolved merchant; NULL when not curated. |
| `description` | VARCHAR | Source description. |
| `category` | VARCHAR | Spending category; NULL if uncategorized. |
| `currency_code` | VARCHAR | ISO 4217 the amount is denominated in; NULL is the unknown-currency segment, never resolved to the home currency. |
| `txn_date` | DATE | Transaction date. |
| `amount_zscore_account` | DECIMAL | Modified z-score relative to account median + MAD. NULL when MAD = 0. |
| `amount_zscore_category` | DECIMAL | Modified z-score relative to category median + MAD; NULL when category has fewer than 5 transactions or MAD = 0. |
| `is_top_100` | BOOLEAN | TRUE if in the top 100 by `ABS(amount)` among transactions sharing this `currency_code`. |
| `amount` | DECIMAL(18,2) | Signed (source sign preserved). |

### `reports.balance_drift`

Per-`(account, assertion_date)` reconciliation deltas: asserted vs computed balance. Grain: one row per balance assertion. Query it directly; `moneybin system doctor` does not read it.

| Column | Type | Description |
|---|---|---|
| `account_id` | VARCHAR | Joinable to `core.dim_accounts.account_id`. |
| `account_name` | VARCHAR | Resolved display name. |
| `currency_code` | VARCHAR | ISO 4217 the account is denominated in; projected, not grouped by. |
| `status` | VARCHAR | `clean` \| `warning` \| `drift` \| `no-data` \| `currency-mismatch` \| `investment-ledger`. See [Drift status](#drift-status) below. |
| `assertion_date` | DATE | User-asserted balance date. |
| `days_since_assertion` | INTEGER | `CURRENT_DATE − assertion_date`. |
| `asserted_balance` | DECIMAL(18,2) | User-entered value. |
| `computed_balance` | DECIMAL(18,2) | Interpolated daily balance, or observed balance minus its reconciliation adjustment. See the column note for NULL. |
| `drift_abs` | DECIMAL(18,2) | For default sort. |
| `drift_pct` | DECIMAL | `drift / asserted_balance`; NULL when asserted is zero. |
| `drift` | DECIMAL(18,2) | `asserted_balance − computed_balance`. |

Column note:

- **`computed_balance`** is NULL in three cases:
    - The daily row is missing or is the first observation.
    - The currencies mismatch.
    - The account has investment ledger events. Their buys, sells, and dividends never reach `core.fct_transactions`, and the assertion counts positions at a market value nothing reconstructs for a past date.

#### Drift status

| Status | Meaning |
|---|---|
| `clean` | `drift_abs` < $1. |
| `warning` | `drift_abs` at least $1 and < $10. |
| `drift` | `drift_abs` ≥ $10. |
| `no-data` | The computed balance is NULL. |
| `currency-mismatch` | The account's currency and the observation's disagree. |
| `investment-ledger` | The account has investment ledger events, so no transaction-derived balance compares to the assertion. |

`investment-ledger` wins over `currency-mismatch` when both hold.

### `reports.realized_fx`

Realized foreign-exchange accounting at the disposal and consumed-Currency-lot
grain. A disposal consuming multiple lots produces one row per lot. Left joins
retain incomplete rows even when their lot or conversion lineage is missing.

A Currency lot is one acquisition of currency held in an account. It carries its
home-currency cost basis until that currency is disposed. The
[reports guide](../guides/reports.md#realized-fx) shows the report in use.

| Column | Type | Description |
|---|---|---|
| `realized_fx_gain_id`, `conversion_id`, `currency_lot_id`, `account_id` | VARCHAR | Grain and join keys for the realized row. |
| `transfer_pair_id`, `from_transaction_id`, `to_transaction_id` | VARCHAR | Accepted disposal-conversion lineage. |
| `from_source_transaction_id`, `to_source_transaction_id` | VARCHAR | Native references supplying the disposal legs. |
| `source_conversion_id`, `source_investment_transaction_id`, `source_transfer_id` | VARCHAR | Acquisition and intervening-transfer lineage for the consumed lot. |
| `account_name` | VARCHAR | Resolved account display name. |
| `currency_code`, `home_currency` | VARCHAR | Disposed Currency and the Home currency used for accounting amounts. |
| `from_currency`, `to_currency` | VARCHAR | Actual disposal-conversion leg currencies. |
| `source_shape`, `acquisition_type`, `cost_basis_method` | VARCHAR | Conversion shape, lot origin, and basis method. |
| `valuation_source_type`, `executed_rate`, `valuation_rate`, `valuation_rate_date` | VARCHAR / DECIMAL(18,8) / DATE | Actual or stored valuation provenance. |
| `from_source_type`, `from_source_origin`, `to_source_type`, `to_source_origin` | VARCHAR | Source lineage for each conversion leg. |
| `coverage_status`, `coverage_reason` | VARCHAR | `complete` or `incomplete`, plus the closed reason when incomplete. |
| `acquisition_date`, `disposal_date`, `updated_at` | DATE / TIMESTAMP | Lot holding period and latest contributing input. |
| `disposed_amount` | DECIMAL(18,2) | Positive magnitude in `currency_code`. |
| `proceeds`, `cost_basis`, `fee_amount` | DECIMAL(18,2) | Positive magnitudes in `home_currency`. |
| `gain_loss` | DECIMAL(18,2) | Home-currency proceeds less basis; positive is a gain. |

## Common joins

The three patterns below cover the vast majority of consumer queries.

### Transaction enriched with account + resolved category

```sql
SELECT
  t.transaction_id,
  t.transaction_date,
  t.amount,
  t.currency_code,
  t.description,
  t.merchant_name,
  a.account_name,
  t.category,                  -- already resolved on the fact
  t.subcategory
FROM core.fct_transactions AS t
INNER JOIN core.dim_accounts AS a
  ON t.account_id = a.account_id
WHERE NOT a.archived
  AND NOT t.is_transfer
  AND t.is_pending = FALSE;
```

The query returns one row per transaction, so its amounts are safe to sum within a `currency_code`. It leaves out archived accounts, transfers, and pending rows. A split transaction appears once, under its parent category; for split categories use `core.fct_transaction_lines`.

Never join `core.dim_categories` on `category`. Its grain is `category_id`, so several subcategories share one `category` value, and each transaction repeats once per match. To add `description` or `class`:

1. Left join `app.transaction_categories` on `transaction_id`.
2. Left join `core.dim_categories` on that table's `category_id`.

These joins add no rows. Both columns are NULL when a transaction has no `category_id`.

### Transfer pair lookup

Given a `transaction_id`, find its counterparty:

```sql
SELECT
  t.transaction_id   AS my_side,
  CASE WHEN t.amount < 0 THEN b.credit_transaction_id
                          ELSE b.debit_transaction_id
  END                AS counterparty_id,
  b.date_offset_days,
  b.amount           AS transfer_amount
FROM core.fct_transactions AS t
INNER JOIN core.bridge_transfers AS b
  ON t.transfer_pair_id = b.transfer_id
WHERE t.transaction_id = ?;
```

Replace `?` with the transaction id in single quotes. The CLI query commands bind no parameters.

Convention: `debit_transaction_id` is the outgoing (negative) side, `credit_transaction_id` is the incoming (positive) side.

### Tag-namespace filter

`tags` is `LIST(VARCHAR)` with strings shaped `'namespace:value'` or bare `'value'`. To filter for a namespace:

```sql
SELECT *
FROM core.fct_transactions
WHERE tag_count > 0
  AND EXISTS (
    SELECT 1
    FROM UNNEST(tags) AS u(tag)
    WHERE u.tag LIKE 'project:%'
  );
```

For an exact tag, `'project:side-hustle' = ANY(tags)` is faster.

## Canonical queries

Ready-made queries for monthly spending, a net-worth snapshot, and a split check, plus steps for top merchants in a date window. Any analytics consumer will recreate these patterns. Verified against the schemas above.

### Monthly spending by category, last 12 months, excluding transfers

```sql
SELECT
  year_month,
  category,
  total_spend                  -- positive (SUM(ABS(amount)))
FROM reports.spending_trend
WHERE year_month >= STRFTIME(CURRENT_DATE - INTERVAL '12' MONTHS, '%Y-%m')
ORDER BY year_month, total_spend DESC;
```

`spending_trend` already filters `amount < 0 AND NOT is_transfer AND NOT archived`. Don't re-derive from `fct_transactions` unless you need a non-monthly grain.

The view has one row per month, category, and currency. On a mixed-currency profile, add `currency_code` to the `SELECT` list.

### Net-worth snapshot

```sql
SELECT balance_date, net_worth, total_assets, total_liabilities
FROM reports.net_worth
ORDER BY balance_date DESC
LIMIT 1;
```

Use `reports.net_worth` for the snapshot; `reports.net_worth_accounts` for per-account detail. Reach down to `core.fct_balances_daily` only when you want a filter other than its `in_net_worth` column, for example to include archived accounts. Count its NULL `balance` rows before trusting a sum.

### Splits-sum invariant

Splits should sum to the parent amount. The invariant isn't enforced in SQL; use this assertion query to find violations:

```sql
SELECT
  t.transaction_id,
  t.amount               AS parent_amount,
  SUM(l.line_amount)     AS lines_sum,
  t.amount - SUM(l.line_amount) AS variance
FROM core.fct_transactions AS t
INNER JOIN core.fct_transaction_lines AS l
  USING (transaction_id)
WHERE t.has_splits
GROUP BY t.transaction_id, t.amount
HAVING t.amount <> SUM(l.line_amount);
```

### Top merchants in a date window

For a bounded window (last 90 days, current year, etc.), query `core.fct_transactions` directly. `reports.merchant_activity` is lifetime-only.

1. Join `core.dim_accounts AS a` on `account_id`.
2. Apply the same filters `merchant_activity` applies: `amount < 0 AND NOT is_transfer AND NOT a.archived`.
3. Bucket NULL `merchant_name` to `'(unknown)'`.
4. Group by `merchant_name` and `currency_code`.
5. Rank with `ORDER BY SUM(ABS(amount)) DESC LIMIT N`.

## Anti-patterns

Each of these gives a wrong total or an unreliable result. The common causes are double-counted transfers or splits, blended currencies, and mixed signs.

- **Don't `SUM(amount) FROM core.fct_transactions` without filtering `is_transfer = FALSE`.** Transfers appear as a debit on one account and credit on another. They cancel in aggregate over the whole table, but they double-count within any account-level slice.
- **Don't aggregate both `core.fct_transactions.amount` and `core.fct_transaction_lines.line_amount` in the same query.** Pick one grain. The lines view sums to the same totals as the fact (whole = parent.amount, split lines sum to parent.amount); joining both yields 2×.
- **Don't analyze from `prep.*` or `raw.*`.** Answer questions from `core.*`.
    - The agent-safe SQL paths read both, but for inspection only.
    - Column shapes change without notice, and no catalog comments are emitted.
    - Few columns there are declared, so most values come back unmasked.
    - Reach for `prep.*` / `raw.*` only when `core.*` cannot say what an importer actually produced.
- **Don't `SUM(amount)` across mixed currencies.** Group by `currency_code`, or filter to one.
    - The `reports.*` views already group by `currency_code`.
    - A query of your own over `core.fct_transactions`, `core.fct_transaction_lines`, or `core.fct_balances` does not.
    - Nothing converts, so adding dollars to euros yields a number in no currency.
- **Don't drop `currency_code` when you re-aggregate a `reports.*` view.** Every money-summing view is one row per grain **per currency**.
    - A `GROUP BY` that omits it silently re-blends the currencies the view separated.
- **Don't mix sign conventions.** If you join `cash_flow.outflow` (negative) and `spending_trend.total_spend` (positive) in the same expression, the math is wrong. Pick one view per question.
- **Don't query `app.transaction_notes` / `app.transaction_tags` / `app.transaction_splits` directly when you need them per-transaction.** They're already aggregated as nested `LIST(STRUCT(...))` columns on `core.fct_transactions`. Direct queries miss the resolved shape and bypass the audit-emitting service layer for writes.

## `app.*` — user-state surface

Tables here capture state that cannot be re-derived from raw sources: categorization choices, notes, tags, splits, budgets, account settings. **Writes happen through services / MCP tools, not raw SQL.**

Each row carries `updated_at` (and usually a `created_by` / `actor` field) so the audit log can be reconstructed.

The table is partial. The DDL in [`src/moneybin/sql/schema/`](../../src/moneybin/sql/schema/) defines every `app.*` table, including the link, import-log, and profile-settings tables named elsewhere on this page.

| Table | Grain | Purpose |
|---|---|---|
| `app.account_settings` | One row per `account_id` | User-controlled account fields (`official_name`, `archived`, `include_in_net_worth`, etc.). Surfaced via `core.dim_accounts`. |
| `app.account_names` | One row per `handle` | Every name an account has or had, and the one current name. Surfaced via `core.dim_accounts`. See the table note. |
| `app.account_name_reviews` | One row per `account_id` | Accounts whose name MoneyBin suggested or had to change, and whether a person has settled it. |
| `app.balance_assertions` | One row per `(account_id, assertion_date)` | User-entered balance anchors. Feeds `core.fct_balances` and `reports.balance_drift`. |
| `app.transaction_categories` | One row per `transaction_id` | Category assignments. Carries `category_id`, `categorized_by` (`rule` / `ai` / `user`), `confidence`, `merchant_id`, `rule_id`. |
| `app.transaction_notes` | One row per `note_id` | Free-form notes. Joined into `core.fct_transactions.notes`. Max 2000 chars (service-enforced). |
| `app.transaction_tags` | One row per `(transaction_id, tag)` | Slug-flavored tags (`^[a-z0-9_-]+(:[a-z0-9_-]+)?$`). Joined into `core.fct_transactions.tags`. |
| `app.transaction_splits` | One row per `split_id` | Split children. Sum should equal `parent.amount` (not SQL-enforced — see the assertion query). Joined into `core.fct_transactions.splits`. |
| `app.categorization_rules` | One row per `rule_id` | Pattern-based auto-categorization rules. |
| `app.proposed_rules` | One row per `proposed_rule_id` | Auto-rule proposals staged for review. |
| `app.user_merchants` | One row per `merchant_id` | Mutable merchant entries. Surfaced via `core.dim_merchants`. |
| `app.user_categories` | One row per `category_id` | User-created categories. Combined with seeds via `core.dim_categories`. |
| `app.category_overrides` | One row per `category_id` | User soft-deletions on seed categories. |
| `app.category_source_map` | One row per `(source_type, source_origin, source_category_code, source_subcategory_code)` | Curated imported-term mappings and user overrides for provider-code → `category_id` mappings. Combined with `seeds.category_source_map` via `core.bridge_category_source_map`. |
| `app.budgets` | One row per `budget_id` | Monthly spending targets by category over a `start_month`–`end_month` window. |
| `app.imports` | One row per labeled `import_id` | User-applied labels on import batches. FK → `app.import_log.import_id`. |
| `app.audit_log` | One row per mutation | Unified audit log; emitted synchronously in the same transaction as the mutation. |
| `app.match_decisions` | One row per `match_id` | Matcher + user-review decisions. `match_type` ∈ `{dedup, transfer}`. Source for `core.bridge_transfers`. |
| `app.tabular_formats` | One row per format `name` | Saved column mappings for tabular imports (Tiller, Mint, and YNAB built-ins + auto-detected). |
| `app.securities` | One row per `security_id` | Security catalog (ticker, CUSIP, ISIN, FIGI, `cost_basis_method` override). Entries are user-created or minted by `SecurityResolver` during a Plaid sync; `created_by` records which. Surfaced via `core.dim_securities`. |
| `app.lot_selections` | One row per `(investment_transaction_id, lot_id)` | Specific-identification overrides: which lots a disposal draws from and how much; unselected remainder falls back to FIFO. |

Table note:

- **`app.account_names`**: a former name stays with its account and is never given to another.

**Internal `app.*` tables (do not query directly):** `app.seed_source_priority`, `app.metrics`, `app.versions`, `app.schema_migrations`. These are ops plumbing — source-priority ranking, Prometheus snapshots, component versions, migration history.

MCP-visible app tables are tagged `audience="interface"` in [`src/moneybin/tables.py`](../../src/moneybin/tables.py); internal-only tables are reachable via the read-only SQL surface but not advertised on the `moneybin://schema` resource.

## `meta.*` — provenance and lineage

`sql_query` and `moneybin sql query` refuse this schema. Read it with `moneybin db query` or `moneybin db shell`, which mask nothing.

| Table | Grain | Purpose |
|---|---|---|
| `meta.fct_transaction_provenance` | One row per (gold record × contributing source row) | Links every `core.fct_transactions.transaction_id` to every source row that contributed. See [Provenance rows](#provenance-rows) below. |
| `meta.model_freshness` | One row per registered SQLMesh model | Public-contract wrapper over `sqlmesh._snapshots` and `sqlmesh._intervals`. See [Model freshness columns](#model-freshness-columns) below. |

### Provenance rows

Each row links one gold transaction to one source row that contributed to it. Matched groups have one row per contributing source. Unmatched records have exactly one provenance row (`match_id = NULL`). `meta.fct_transaction_provenance` columns:

| Column | Description |
|---|---|
| `transaction_id` | FK to `core.fct_transactions.transaction_id`. |
| `source_transaction_id` | Source-native ID, joinable to raw/prep. |
| `source_type` | Import pathway / origin system. |
| `source_origin` | Institution / connection / format. |
| `source_file` | File that produced the source row. |
| `source_extracted_at` | When the row was parsed (UTC). |
| `match_id` | FK to `app.match_decisions.match_id`; NULL for unmatched records. |

### Model freshness columns

For "how old is this data?", use `last_executed_at`. `meta.model_freshness` exposes:

| Column | Description |
|---|---|
| `last_changed_at` | When the current content version was first materialized. |
| `last_applied_at` | When SQLMesh last wrote to any snapshot row, promotions included. |
| `last_executed_at` | When the model was last actually backfilled. |
| `model_kind` | The model's SQLMesh kind. |

`last_executed_at` has two exceptions by kind:

- It is NULL for symbolic kinds (`EXTERNAL`, `EMBEDDED`), which never execute.
- It is frozen at the first build for `VIEW` / `SEED`, which SQLMesh does not re-run once their interval is complete.

## `seeds.*` — reference data

`sql_query` and `moneybin sql query` refuse this schema. Read it with `moneybin db query` or `moneybin db shell`, which mask nothing.

| Table | Grain | Backing |
|---|---|---|
| `seeds.categories` | One row per `category_id` | CSV-backed (`src/moneybin/sqlmesh/models/seeds/categories.csv`). 17 primary categories with ~95 subcategories. See the table note. |
| `seeds.category_source_map` | One row per `(source_type, source_category_code, source_subcategory_code)` | CSV-backed (`src/moneybin/sqlmesh/models/seeds/category_source_map.csv`). Default provider-code → `category_id` mappings (Plaid PFC). Surfaced via `core.bridge_category_source_map`. |
| `seeds.account_type_map` | One row per `alias` | CSV-backed (`.../seeds/account_type_map.csv`). Source-spelling → canonical `(account_type, account_subtype)` registry (OFX `<ACCTTYPE>`, Plaid, tabular). Lookup is on `UPPER(alias)`. Consumed by `core.dim_accounts`. |
| `seeds.exchange_mic_map` | One row per `alias` | CSV-backed (`.../seeds/exchange_mic_map.csv`). Alias → canonical ISO-10383 MIC registry for exchange-identity resolution. An alias absent from the table is treated as unknown, not a mismatch. |
| `seeds.institutions` | One row per `fid` | CSV-backed (`.../seeds/institutions.csv`). OFX `<FI><FID>` → `(slug, display_name)`. Consumed by `core.dim_accounts.institution_name`. See the table note. |
| `seeds.price_source_map` | One row per `source_type` | CSV-backed (`.../seeds/price_source_map.csv`). The price-source registry. See [Price-source registry columns](#price-source-registry-columns) below. |

Table notes:

- **`seeds.categories`** is based on Plaid Personal Finance Category v2. Columns: `category_id`, `category`, `subcategory`, `description`, `class`. SQLMesh detects CSV changes automatically.
- **`seeds.institutions`**: `slug` also feeds `source_origin` at import time. Renaming an existing slug re-keys transaction ids and needs a migration.

`seeds.categories` is surfaced via `core.dim_categories` alongside `app.user_categories`; `seeds.category_source_map` via `core.bridge_category_source_map` alongside `app.category_source_map`.

### Price-source registry columns

These columns set each source's precedence, how it resolves a security, and which securities it fetches. `seeds.price_source_map` is consumed by `prep.stg_security_prices` and `core.fct_security_prices`. For the resulting order, see [Price sources](#price-sources).

| Column | Description |
|---|---|
| `source_rank` | Declared precedence. Append ranks, never reorder them. |
| `ref_kind` | The `app.security_links` reference the source resolves through; NULL for the two sources derived at model build. |
| `ref_role` | `feed_key` binds a feed; `identity` merges two catalog rows. |
| `security_types` | Pipe-delimited; which securities `PriceService` fetches from this source. |

- **`source_rank`**: inserting a source ahead of an incumbent silently revalues every date where both hold a close.
- **`security_types`** is the only column retiring a source touches.

## See also

Next, run one of the [canonical queries](#canonical-queries) with `moneybin sql query`, or through the MCP `sql_query` tool.

- [`docs/guides/data-pipeline.md`](../guides/data-pipeline.md) — how rows reach these tables (raw → prep → core), refresh semantics, dedup rules.
- [`docs/specs/architecture-shared-primitives.md`](../specs/architecture-shared-primitives.md) — the 12 shared primitives consumers rely on.
- [`docs/specs/investments-data-model.md`](../specs/investments-data-model.md) — the closed `type` taxonomy, cost-basis methods, and corporate-action handling behind the investments tables.
- [`docs/guides/sql-access.md`](../guides/sql-access.md) — opening the encrypted database from external clients.
- [`src/moneybin/tables.py`](../../src/moneybin/tables.py) — `TableRef` constants; the canonical list of advertised table names.
