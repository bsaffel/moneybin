<!-- Last reviewed: 2026-10-01 -->
# Data Pipeline

Every transaction you see in `core.fct_transactions` traces back to a specific source row in `raw.*`. The pipeline that gets it there is a layered medallion: Python loaders write raw, SQLMesh transforms raw into staging views and canonical tables, services maintain user state in a parallel `app.*` schema, and curated `reports.*` views shape the result for display. Each section below takes one layer and gives its writer, its models as they are spelled in the repo, and the surface a consumer reads it from.

For the one-page distillation, see [`docs/architecture.md`](../architecture.md). For column-level schema, see [`docs/reference/data-model.md`](../reference/data-model.md). For the canonical depth reference (invariants, layer rules, the writer-coordination contract), see [`docs/specs/architecture-shared-primitives.md`](../specs/architecture-shared-primitives.md).

## The pipeline at a glance

```mermaid
flowchart LR
  sources["External sources<br/>files · Plaid · manual entry"]
  raw["raw.*<br/>loader output, untouched"]
  prep["prep.stg_* / prep.int_*<br/>SQLMesh staging views"]
  core["core.fct_* · core.dim_* · core.bridge_*<br/>canonical, deduplicated"]
  app["app.*<br/>user state: notes, tags, splits, rules, matches"]
  reports["reports.*<br/>curated presentation views"]
  consumers["Consumers<br/>CLI · MCP · SQL shell · agents"]

  sources --> raw --> prep --> core --> reports --> consumers
  app -- joined into --> core
  consumers -- service-backed writes --> app
  consumers -. read-only SQL .-> core
  consumers -. "read-only SQL<br/>declared columns masked" .-> raw
  consumers -. "read-only SQL<br/>declared columns masked" .-> prep
```

The arrow direction is the rule. Data flows left to right through `raw → prep → core → reports`. Consumers read from `core` and `reports` for analysis; the agent-safe SQL paths (`sql_query` and `moneybin sql query`) also read `raw` and `prep` for inspection, where only the columns declared Critical are masked. CLI and MCP mutation operations target `app.*` (notes, tags, splits, categorizations, match decisions, balance assertions) and `raw.*` (imports and manual entry) through service-backed write paths. The general MCP SQL tool rejects DDL and writes.

## Layer reference

The schemas correspond exactly to the directories under `src/moneybin/sqlmesh/models/` and the schema DDL files under `src/moneybin/sql/schema/`. Each layer has one owner and one job.

| Schema | Materialized | Owner (writes) | Consumers (reads) | Purpose |
|---|---|---|---|---|
| `raw` | Tables | Python loaders, manual-entry service, Plaid sync | SQLMesh staging; agent-safe SQL (`sql_query`, `moneybin sql query`) for inspection | Untouched source data; re-importable from the original file or API response |
| `prep` | Views | SQLMesh | SQLMesh core; agent-safe SQL (`sql_query`, `moneybin sql query`) for inspection | Light cleaning, type casting, source unioning; internal to the pipeline — shapes change without notice |
| `core` | Views and tables | SQLMesh | All consumers (CLI, MCP, SQL shell, reports) | Canonical, deduplicated, multi-source; one table per real-world entity |
| `app` | Tables | Services, MCP write tools, migrations | Services and `core.dim_*` joins | User state and application metadata. Mutable; not derivable from `raw` |
| `reports` | Views | SQLMesh | CLI `reports *`, MCP `reports(report_id=...)`, future HTTP | Curated presentation models, one per report surface; read-only by design |
| `meta` | Tables and views | SQLMesh | Reconciliation tooling, freshness probes | Cross-source provenance and pipeline metadata |
| `seeds` | Tables | SQLMesh seeds (from CSV) | `prep`, `core`, services | Reference data shipped in-repo (e.g., the category taxonomy) |

### Source types and priority order

Every row in `core.fct_transactions` carries a `source_type` recording which loader produced it. The full set:

| `source_type` | Loader / origin | Lands in (raw) |
|---|---|---|
| `manual` | `transactions create` | `raw.manual_transactions` |
| `gsheet` | `gsheet pull` (Google Sheets) | `raw.tabular_transactions` |
| `plaid` | `sync pull` (Plaid `/transactions/sync`) | `raw.plaid_transactions` |
| `csv` | `import files` (CSV) | `raw.tabular_transactions` |
| `excel` | `import files` (`.xlsx`/`.xls`) | `raw.tabular_transactions` |
| `tsv` | `import files` (TSV) | `raw.tabular_transactions` |
| `parquet` | `import files` (Parquet) | `raw.tabular_transactions` |
| `feather` | `import files` (Feather/Arrow IPC) | `raw.tabular_transactions` |
| `pipe` | `import files` (pipe-delimited) | `raw.tabular_transactions` |
| `ofx` | `import files` (OFX/QFX/QBO) | `raw.ofx_transactions` |

When two sources both observed the same real-world transaction (matched via dedup, below) the per-field merge in `prep.int_transactions__merged` picks the highest-priority non-null value for each column. The default priority order (`MatchingSettings.source_priority` in `src/moneybin/config.py`) is:

1. `manual` (you typed it; trust it)
2. `gsheet`
3. `ofx`
4. `plaid`
5. `csv`, `excel`, `tsv`, `parquet`, `feather`, `pipe` (tabular file imports, lowest)

Configurable via the `matching.source_priority` setting; the live list is seeded into `app.seed_source_priority` on every matcher run.

### `raw.*` — what loaders produce

Owned by Python: every loader writes to a source-specific `raw` table via `Database.ingest_dataframe()` and records a row in `app.import_log` for re-import detection and revert. Data is preserved as it arrived, including columns SQLMesh won't end up reading. After a finished import, repeating the same OFX, tabular, or PDF bytes loads nothing; [Re-importing and dedup](data-import.md#re-importing-and-dedup) lists the exceptions. `--force` opens a new batch, and the raw table's primary key keeps a same-path repeat from adding transaction rows.

| Table | Source | Written by |
|---|---|---|
| `raw.ofx_accounts` | OFX/QFX/QBO account blocks (including institution org/FID) | `import files` |
| `raw.ofx_transactions` | OFX/QFX/QBO transactions | `import files` |
| `raw.ofx_balances` | OFX/QFX/QBO balance snapshots | `import files` |
| `raw.tabular_accounts` | CSV/TSV/Excel/Parquet/Feather account columns | `import files` |
| `raw.tabular_transactions` | CSV/TSV/Excel/Parquet/Feather and Google Sheets transaction rows | `import files`, `gsheet pull` |
| `raw.plaid_accounts` | Plaid `/accounts/get` | `sync pull` |
| `raw.plaid_transactions` | Plaid `/transactions/sync` | `sync pull` |
| `raw.plaid_balances` | Plaid balance snapshots | `sync pull` |
| `raw.manual_transactions` | Manual entries | `transactions create` |

Adding a new source = a new `raw.<source>_transactions` (and `_accounts`, `_balances` as relevant) plus the staging view below. No consumer code changes.

### `prep.*` — staging and intermediate views

Owned by SQLMesh. All views, all recomputed on each transform. Two naming patterns:

- **`stg_<source>__<entity>`** — one staging view per `raw.*` table. Type casting, column renaming, trimming, null handling. One view per source so adding a new source is a local edit.
- **`int_<domain>__<step>`** — domain-level intermediate views that union sources, apply match decisions, and produce the deduplicated golden record.

| View | Role |
|---|---|
| `prep.stg_ofx__accounts` | Normalize OFX account rows |
| `prep.stg_ofx__transactions` | Normalize OFX transaction rows; cast `date_posted` to `DATE`, trim payee strings |
| `prep.stg_ofx__balances` | Normalize OFX balance snapshots |
| `prep.stg_tabular__accounts` | Normalize tabular account rows |
| `prep.stg_tabular__transactions` | Normalize tabular transaction rows |
| `prep.stg_plaid__accounts` | Normalize Plaid account rows |
| `prep.stg_plaid__transactions` | Normalize Plaid transactions; carry `merchant_name` and `plaid_category` |
| `prep.stg_plaid__balances` | Normalize Plaid balance snapshots |
| `prep.stg_manual__transactions` | Normalize manual entries |
| `prep.int_accounts__survivors` | The surviving account for each account merged away |
| `prep.int_balance_assertions__merged` | User-entered balances under the surviving account, one per account and date |
| `prep.int_transactions__unioned` | `UNION ALL` of every source's transactions; one row per source row, shape-aligned |
| `prep.int_transactions__matched` | Unioned rows annotated with accepted dedup match decisions from `app.match_decisions`; assigns a `transaction_id` shared by all rows in a match group |
| `prep.int_transactions__merged` | One row per `transaction_id`, with per-field source-priority merge: highest-priority source wins per column, earliest `transaction_date` wins, `is_pending = OR(...)` across sources |

**Consumers should never read `prep.*` directly.** The shape is unstable and the column comments aren't published to DuckDB's catalog by design (it's an internal layer). If you find yourself wanting to read `prep`, you want `core` instead.

### `core.*` — canonical, deduplicated, multi-source

Owned by SQLMesh. Mix of views and tables. **One canonical table per real-world entity.** Consumers read here.

| Model | Grain | Role |
|---|---|---|
| `core.fct_transactions` | One row per transaction (after cross-source dedup) | The fact table everything else hangs off. Joins `prep.int_transactions__merged` with `app.transaction_categories`, `core.dim_categories`, `core.dim_merchants`, `core.bridge_transfers`, and the curation tables (`app.transaction_notes`, `app.transaction_tags`, `app.transaction_splits`) to produce a single read shape. Notes, tags, and splits arrive as `LIST(STRUCT)` columns; `is_categorizable` marks the rows categorization works on. |
| `core.dim_accounts` | One row per account | Deduplicated accounts from every source. Joins `app.account_settings` so the dim is the single source of truth for display name, archived state, and `include_in_net_worth` (no consumer joins `app.account_settings` directly). |
| `core.dim_merchants` | One row per merchant | Normalized merchant identity for joining and aggregation |
| `core.dim_categories` | One row per category | Combines the Plaid-PFC seed taxonomy with `app.user_categories` user-added entries |
| `core.bridge_transfers` | One row per matched transfer pair | Confirmed transfer matches between two `transaction_id`s; derived from `app.match_decisions` where `match_type = 'transfer'` |
| `core.fct_transaction_lines` | One row per transaction line | Splits expanded for line-level analysis |
| `core.fct_balances` | One row per balance snapshot | Snapshot balances from `raw.*_balances` reconciled across sources |
| `core.fct_balances_daily` | One row per (account, date) | End-of-day balance, gap-filled (Python model, not SQL) |

**Identity:** `transaction_id` is a deterministic SHA-256 hash. For unmatched rows, it's a hash of `(source_type, source_transaction_id, account_id)`. For matched groups, it's a hash of the sorted set of those tuples — so reimporting the same two sources produces the same `transaction_id` every time. See `.claude/rules/identifiers.md` for the full strategy.

**Sign convention:** negative amount = expense, positive = income. `amount_absolute` is also exposed for sign-agnostic aggregation. Money is `DECIMAL(18,2)`; quantities and prices are `DECIMAL(18,8)`.

### `app.*` — user state

Owned by services (Python). The `app` schema holds anything you do *to* a transaction that isn't derivable from the source — notes, tags, splits, categorizations, match decisions, balance assertions, budgets, audit log entries, format profiles, user-added categories and merchants. Mutable. Backed up via `moneybin db backup`; **not** rebuildable from `raw.*`.

| Table | Role | Touched by |
|---|---|---|
| `app.transaction_notes` | Free-form notes | `transactions notes add/edit/delete` |
| `app.transaction_tags` | Tag labels | `transactions tags add/remove` |
| `app.transaction_splits` | Split child rows | `transactions splits add/remove` |
| `app.transaction_categories` | Category/subcategory per transaction | `transactions categorize`, categorization engines |
| `app.categorization_rules` | Pattern-based auto-categorization rules | `transactions categorize rules` |
| `app.proposed_rules` | Pending auto-rule suggestions | rules service |
| `app.match_decisions` | Accept/reject decisions from the matching engine | `transactions matches`, refresh |
| `app.balance_assertions` | User-asserted balance checkpoints | `accounts balance assert` |
| `app.budgets` | Monthly budget targets | `budget set` |
| `app.account_settings` | Display name, archived, `include_in_net_worth`, credit limit | `accounts set` |
| `app.user_categories` | User-added categories layered onto the seed taxonomy | category service |
| `app.user_merchants` | User-asserted merchant identities and aliases | merchant service |
| `app.audit_log` | Append-only audit trail of every state-changing operation | every write |
| `app.import_log`, `app.imports`, `app.tabular_formats`, `app.schema_migrations`, `app.versions` | Pipeline state and migration bookkeeping | system |

**`app.*` writes are flat-relational** (one row per note, tag, split). The nesting into `LIST(STRUCT)` happens at the read boundary inside `core.fct_transactions`. That's a deliberate split: writes are simple and indexable; reads are agent-friendly.

### `reports.*` — curated presentation views

One view per CLI/MCP report. Read-only by design; the privacy middleware enforces it. Adding a new report means adding a new view here, not changing core.

| View | Powers |
|---|---|
| `reports.net_worth` | `moneybin reports net-worth` / `reports(report_id='core:net_worth')` — day-grain, home-currency total |
| `reports.net_worth_currencies` | `moneybin reports net-worth-currencies` / `reports(report_id='core:net_worth_currencies')` — day×currency breakdown |
| `reports.net_worth_accounts` | `moneybin reports net-worth-accounts` / `reports(report_id='core:net_worth_accounts')` — day×account breakdown |
| `reports.cash_flow` | `moneybin reports cash-flow` / `reports(report_id='core:cash_flow')` |
| `reports.spending_trend` | `moneybin reports spending-trend` / `reports(report_id='core:spending_trend')` |
| `reports.recurring_subscriptions` | `moneybin reports recurring-subscriptions` / `reports(report_id='core:recurring_subscriptions')` |
| `reports.large_transactions` | `moneybin reports large-transactions` / `reports(report_id='core:large_transactions')` |
| `reports.merchant_activity` | `moneybin reports merchant-activity` / `reports(report_id='core:merchant_activity')` |
| `reports.balance_drift` | `moneybin reports balance-drift` / `reports(report_id='core:balance_drift')` |
| `reports.realized_fx` | `moneybin reports realized-fx` / `reports(report_id='core:realized_fx')` |

### `meta.*` and `seeds.*`

- `meta.fct_transaction_provenance` — per-transaction lineage: which source rows merged into the golden record. Use this when reconciling "where did this row come from." Shape:

  | Column | Meaning |
  |---|---|
  | `transaction_id` | The gold key in `core.fct_transactions`. Join here. |
  | `source_transaction_id` | Source-native ID (Plaid `transaction_id`, OFX `FITID`, content hash for tabular). Joinable back to `raw.*`. |
  | `source_type` | One of the values in the table above. |
  | `source_origin` | Institution / connection / format profile that produced the row. |
  | `source_file` | Path to the file that produced the row, or `NULL` for API sources. |
  | `source_extracted_at` | When the source row was parsed. |
  | `match_id` | FK into `app.match_decisions` for matched groups; `NULL` for unmatched (single-source) records. |

  Grain: one row per (gold `transaction_id`, contributing source row). Unmatched rows have exactly one provenance row; matched groups have one row per contributing source.
- `meta.model_freshness` — per-model recency: when each model last ran, what it last consumed.
- `seeds.categories` — the Plaid Personal Finance Categories taxonomy, shipped in-repo at `src/moneybin/sqlmesh/models/seeds/categories.csv`. Combined with `app.user_categories` to produce `core.dim_categories`.

## How a row gets in

Trace a single transaction end to end, starting from a CSV row.

1. **The CSV lands in the inbox or you run `moneybin import files`.** The tabular importer detects delimiter, header, and sign convention; matches columns against the alias dictionary; resolves the account.
2. **The loader writes `raw.tabular_transactions`** via `Database.ingest_dataframe()`. Each row carries a content-hash `transaction_id` (SHA-256 of `date|amount|description|source_account_key`, truncated to 16 hex, prefixed by source — see `.claude/rules/identifiers.md`). A row also lands in `app.import_log` capturing the file hash, batch ID, and source path.
3. **`refresh` runs automatically after the import** (unless you passed `--no-refresh`). The cascade is gsheet → match → investment_match → transform → categorize → identity → rates, in that order.
4. **`prep.stg_tabular__transactions`** projects the raw row into the canonical staging shape: casts types, trims strings, normalizes column names. Still one row per source row.
5. **`prep.int_transactions__unioned`** unions OFX, tabular, manual, and Plaid staging views. The CSV row sits alongside any other source rows with their own source-specific `transaction_id`s.
6. **The matcher writes `app.match_decisions`** for any new dedup candidates (e.g., the CSV row matched against an existing OFX row from the same statement). Decisions persist; on a future `refresh`, the matcher replays accepted decisions rather than re-running scoring.
7. **`prep.int_transactions__matched`** annotates each unioned row with its match group. Matched rows share a single `transaction_id` (a hash of the sorted source-tuple set). Unmatched rows get their own.
8. **`prep.int_transactions__merged`** collapses each match group into one row. Per field, the highest-priority source wins. `transaction_date` takes the earliest non-null. `is_pending` is `OR` across sources. `source_count` records how many source rows contributed.
9. **`core.fct_transactions`** joins the merged row with `app.transaction_categories` (your categorization), `core.dim_categories` and `core.dim_merchants` (canonical taxonomies), `core.bridge_transfers` (the `is_transfer` and `transfer_pair_id` flags), and the curation aggregates (`notes`, `tags`, `splits` as nested types). This is the row you actually query.
10. **`reports.*` views shape it for display.** `reports.cash_flow` pivots into period/category buckets; `reports.net_worth` joins with `core.fct_balances_daily`; etc.

Derived values depend on retained `raw` evidence, authoritative `app` state,
and compatible code and reference data. Recover from a verified encrypted
snapshot, then refresh its materializations. Arbitrary deletion of derived
schemas or SQLMesh state is not a supported recovery procedure. Preserve the
snapshot and its encryption key: a new provider sync may omit expired history,
and Raw alone cannot reproduce user mappings, notes, or decisions.

## What dedup actually compares

The matcher's blocking key is strict: two rows are even *considered* a dedup candidate only if **all** of these hold (verify in `src/moneybin/matching/scoring.py`):

- Same `account_id`.
- Exactly equal `amount` (DuckDB `DECIMAL` equality — no tolerance).
- `transaction_date` within `matching.date_window_days` days of each other (default `5`).
- Neither row has `source_type = 'manual'` (manual entries are deliberately exempt — see `transaction-curation` spec Req 6).

Surviving candidates are then scored by:

- **Date distance** — linear decay across the window.
- **Description similarity** — Jaro-Winkler over the two `description` strings.

Two things decide what happens to a candidate — the score and whether the two
descriptions agree — one contained in the other on word boundaries and carrying a
word that names a merchant rather than only boilerplate or digits, or the two
identical (identical boilerplate counts only when both rows posted the same day).
A match may end mid-word, as a truncating source produces, only when a whole word
naming a merchant matched before the cut — so `SHELL` inside `SHELLY'S CAFE` goes
to review, and so does `CARD SHELL` inside `CARD SHELLY'S CAFE`, where the only
whole word shared is boilerplate:

- `>= high_confidence_threshold` (default `0.95`) **and descriptions agree** → auto-accept, written to `app.match_decisions` with `match_status = 'accepted'`.
- Anything else, cross-source → the review queue (`moneybin transactions matches pending` lists them; `moneybin review --type matches --status` reports the count). No cross-source candidate is discarded for scoring low.
- Anything else, within one source → not merged; both rows stay in the ledger, since that tier has no review queue.

`review_threshold` (default `0.70`) no longer admits or discards a duplicate
candidate. It bounds the scoring weights and is validated against
`high_confidence_threshold`; tuning it will not move a pair between auto-merge
and review. Transfer detection uses `transfer_review_threshold` instead.

`transactions matches pending` lists the queue with both transactions of each match, one above the other, so the dates, accounts, amounts and descriptions can be compared directly:

```console
$ uv run moneybin transactions matches pending
Pending matches
Scope: Showing 50 of 108 pending matches
┏━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ match id     ┃ type     ┃ score ┃ source ┃ date       ┃ account                ┃        amount ┃ description               ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ 03b448af2913 │ transfer │  0.92 │ ofx    │ 2023-05-20 │ Chase Bank Checking    │   −659.55 USD │ ONLINE PAYMENT CITI       │
│              │          │       │ csv    │ 2023-05-20 │ Citi Credit Card       │   +659.55 USD │ ONLINE PAYMENT CITI       │
│ 042f5985c2c4 │ transfer │  0.92 │ ofx    │ 2024-11-22 │ Chase Bank Checking    │   −453.10 USD │ ONLINE PAYMENT CHASE CARD │
│              │          │       │ csv    │ 2024-11-22 │ Chase Bank Credit Card │   +453.10 USD │ ONLINE PAYMENT CHASE CARD │
│ 0628cc25b752 │ transfer │  0.92 │ ofx    │ 2023-11-05 │ Chase Bank Checking    │   −500.00 USD │ TRANSFER TO SAVINGS       │
│              │          │       │ ofx    │ 2023-11-05 │ Ally Bank Savings      │   +500.00 USD │ TRANSFER TO SAVINGS       │
└──────────────┴──────────┴───────┴────────┴────────────┴────────────────────────┴───────────────┴───────────────────────────┘
More pending matches remain; raise --limit to review them.
Use 'moneybin transactions matches set <match-id> --status accepted|rejected' to decide a match.
```

`--limit` defaults to 50, so this run reads the first 50 of 108 pending matches on this profile, and the `Scope:` line says so. The table above is cut to its first three matches. On a narrow terminal `source`, then `score`, then `type` are left out, and a line under the table says so. When one transaction has several possible copies, those matches are kept together under a `Possible copies of one transaction` row that says how many there are. `--output json` carries the same details for each side. Raise `--limit` to read the rest of the queue. A pending match is left out while either of its transactions is not loaded, for example after `import revert`; it returns when you import the file again.

Notably **not** part of the comparison: payee fuzzy match (description similarity does the work), merchant ID, category, or any field that the matcher itself is supposed to harmonize downstream. Dedup is identity, not normalization.

## Amendments and corrections

The pipeline is built so re-running a loader against changed source data converges, never duplicates:

- **Plaid revisions.** When Plaid corrects an existing transaction, `/transactions/sync` returns it under `modified` with the same `transaction_id`. The Plaid loader upserts on `transaction_id`, so the row in `raw.plaid_transactions` is overwritten in place. After the next `refresh`, the gold record reflects the new fields.
- **Plaid pending charges that post.** A posted transaction arrives as a new row with its own `transaction_id`, and its `pending_transaction_id` names the pending row it replaces. Plaid lists the pending id under `removed_transactions` in the same update. Your category, notes, tags, and splits move to the posted transaction on the next `refresh`.
- **Plaid removals.** `removed_transactions` IDs are deleted from `raw.plaid_transactions`. The downstream gold row vanishes on the next refresh. An undecided match that names a removed ID is retired in the same sync, with the reason in the audit log; if the charge posted under a new ID, the next `refresh` compares the posted transaction afresh.
- **CSV re-imports.** The tabular loader upserts on the content-hash `transaction_id` (SHA-256 of `date|amount|description|source_account_key`, truncated and prefixed). Re-importing a file with a *fixed* description, amount, or date produces a *new* `transaction_id` — so the corrected row lands alongside the original. Use `moneybin import revert <import-id>` to remove the prior import first if you want a clean swap.
- **Manual edits.** Manual entries live in `raw.manual_transactions` and have their own write paths; correcting one is a normal `transactions` update.

The invariant: `raw.*` is the system of record. If you need to undo, revert the import; if you need to amend, re-run the loader (Plaid) or revert-then-reimport (tabular).

## Categorizations across refresh

Your category, tags, notes, and splits live in `app.transaction_*` keyed by `transaction_id`. Whether they follow a row across `refresh` depends on whether the `transaction_id` itself changes:

- **Stable case (unchanged source).** Re-running `refresh` against the same raw rows produces the same `transaction_id`s (hashes are deterministic). All `app.*` curation joins back cleanly — nothing moves.
- **Match-group change.** If a previously-unmatched row gains a dedup partner (or loses one), its `transaction_id` flips from `hash(single tuple)` to `hash(sorted set of tuples)` or vice versa. The superseded id is recorded in `app.transaction_id_aliases`, and the curation rows keyed to it — category, notes, tags, splits — move to the new id at the moment of the re-key, so a user-typed category follows the row. A second pass heals curation stranded by a re-key that rows *disappearing* caused (an import revert, a Plaid removal), and undoing a merge returns the curation to the revived rows.
- **Source-row hash change.** Editing the underlying CSV (different date, amount, or description) produces a different content-hash, so it's a different transaction entirely — see "Amendments and corrections."

Confirming or rejecting a pending match in `moneybin review` re-keys the affected rows on the next `refresh`; their categories, notes, tags, and splits follow.

## Transfers vs dedup

Dedup and transfer matching solve different problems:

- **Dedup** collapses two records of the *same* real-world payment observed by different sources (e.g., the same charge in OFX and in Plaid) into one row in `core.fct_transactions`.
- **Transfer matching** pairs the *outflow* on one account with the *inflow* on another (you moved $500 from checking to savings — two distinct real-world rows, one logical transfer event). Confirmed pairs land in `core.bridge_transfers`, exposed on `core.fct_transactions` as `is_transfer` + `transfer_pair_id`.

Both share the `app.match_decisions` table — `match_type = 'dedup'` versus `match_type = 'transfer'` — but the candidate rules, scoring weights, and downstream consumers differ.

## `refresh` — the canonical command

`refresh` is the post-load cascade: gsheet → match → investment_match → transform → categorize → identity → rates. Idempotent. Safe to retry. It's the right answer when you want derived state to catch up with new raw data.

Run with no arguments and every stage reports itself in the receipt, whether or not it found work. The six lines above the receipt are the stage labels, written to stderr as each stage starts; everything from `✓ Refresh complete` down is the receipt on stdout:

```console
$ uv run moneybin refresh
Refreshing spreadsheets
Matching transactions
Applying reports
Categorizing transactions
Resolving identities
Refreshing exchange rates
✓ Refresh complete
Outcome:          Requested refresh steps completed
gsheet:           Sheets: 0 pulled, 0 rows
match:            Matching: 0 merged, 0 to review, 0 transfers to review
investment_match: Investment matching: 0 unique, 0 competing, 0 stale, 0 suppressed
transform:        Transforms: rebuilt
categorize:       Categorization: 0 categorized (0 merchant, 0 rule, 0 provider, 0 source map)
identity:         Identity: 0 accounts linked, 0 merchants bound
rates:            Rates: skipped (nothing examined)
```

The receipt carries no duration. Stage timings are verbose-only, so `--verbose` is where a slow run gets attributed.

`--step` narrows the cascade, and the receipt shrinks to the steps that ran:

```console
$ uv run moneybin refresh --step match
Matching transactions
✓ Refresh complete
Outcome: Requested refresh steps completed
match:   Matching: 0 merged, 0 to review, 0 transfers to review
```

`--step` is repeatable and runs its steps in cascade order regardless of the order you pass them. The flag list and every other option live in [`docs/reference/cli/refresh.md`](../reference/cli/refresh.md), generated from the command itself.

`import files` and `sync pull` invoke the full cascade automatically. Reach for the explicit `moneybin refresh` when:

- You edited a categorization rule and want it applied to existing transactions.
- You confirmed pending matches in `moneybin review` and want `core.*` to reflect the new dedup state.
- You ran `import files --no-refresh` to chain many imports, and now want to settle the pipeline once.
- A scheduled job (cron, `launchd`, `systemd`) drives it on a cadence.

Both surfaces default to the full cascade, but their selectable step spellings
intentionally differ:

- MCP default: `gsheet → match → investment_match → transform → categorize → identity → rates`.
  `refresh_run(steps=[...])` accepts any subset of all seven stages, including
  `gsheet`.
- CLI selectable steps: `match → investment_match → transform → categorize → identity → rates`.
  `moneybin refresh --step ...` omits `gsheet`; use the dedicated
  `moneybin gsheet pull` command to request a sheet pull from the CLI.

Cash matching, categorization, identity, and rates are best-effort. Their failures do not
populate `data.error` or make the CLI exit non-zero, but they are surfaced in
the response payload and as CLI warnings. Only a SQLMesh apply error populates
`data.error`. An investment-planning failure also causes a non-zero CLI exit
when it blocks a requested transform; its error stays in `data.stages`.
`ResponseEnvelope.error` remains
empty because refresh returns a result payload rather than an error envelope.

### Concurrency and locking

`refresh` is idempotent but **not concurrency-friendly**. DuckDB is single-writer per file: a second `refresh` started while one is already running will hit the writer lock and either retry-with-backoff (start 50 ms, ×1.5, cap 500 ms) until the write-lock wait budget elapses (10 s — a build-time constant, not a config field), or fail with `DatabaseLockError`. Two agents driving `refresh_run` against the same database in parallel is **not supported** — they serialize at best, deadlock at worst. Run one driver at a time; if you need parallel imports, queue the imports and let a single `refresh` settle them.

There is no per-step progress signaling today. `refresh_run` returns when the cascade finishes (or fails); intermediate state is observable only via logs.

### What `refresh_run` returns

The response envelope follows the standard shape
([`mcp-server.md`](mcp-server.md)):

| Outcome | `data.applied` | Surface contract |
|---|---|---|
| All seven default stages succeed | `true` | Success; all error fields are empty. |
| A Google Sheets pull is non-complete | Depends on transform | Warning in logs; query `gsheet(view="status")` for per-connection detail. |
| Matching crashes | `true` if transform later succeeds | The `match` entry in `data.stages` carries `ran: true` and its own `error`, plus executable `recovery_actions` for a match-only retry and doctor diagnosis. |
| Investment planning blocks a requested transform | `false` | The `investment_match` entry in `data.stages` carries its error; SQLMesh is not attempted and the CLI exits non-zero. |
| SQLMesh apply fails | `false` | `data.error` is populated; CLI exits non-zero. Later categorization and identity stages do not run. |
| Categorization crashes | `true` | The `categorize` entry in `data.stages` carries `ran: true` and its own `error`, plus executable `recovery_actions` for a categorize-only retry and doctor diagnosis. |
| An identity domain fails | Depends on transform | `identity_errors` contains `accounts` and/or `merchants`; successful domains still complete. |
| A scoped call omits `transform` | `false` (with `duration_seconds = null`) | Success; this explicitly means SQLMesh apply did not run. |

The CLI's `--output json` path and MCP `refresh_run` share this payload. Each
step reports itself in one `data.stages` entry — `{"step": "match", "ran":
true, "counts": {"auto_merged": 1, "pending_review": 0, "pending_transfers":
0}, "error": null}` — and three states stay distinct: no entry means the caller
never requested that step, `ran: false` means it was requested and declined,
and `ran: true` with zero counts means it examined rows and honestly found
none. A first-load missing-view precondition is not treated as a matching or
categorization crash, so that step reports `ran: false` with `error: null`
rather than a crash.

The lower-level `moneybin transform` group exposes individual SQLMesh operations (`apply`, `plan`, `seed`, `status`, `validate`, `audit`, `restate`). Reach for those when debugging a specific model or restating a date range; for normal post-load work, `refresh` is the entry point.

## Querying the pipeline

The same data is reachable from three surfaces, with the same shape.

### From SQL

```bash
moneybin db shell                        # interactive DuckDB shell against the encrypted file
moneybin db query "SELECT * FROM core.fct_transactions WHERE category = 'Groceries' LIMIT 20"
```

Read from `core.*` and `reports.*`. The full column reference is in [`docs/reference/data-model.md`](../reference/data-model.md). For external clients (DBeaver, Datasette, `duckdb` CLI, Python or R notebooks), `moneybin db key show` prints the encryption key — see [`docs/guides/sql-access.md`](sql-access.md).

### From the CLI

```bash
moneybin transactions list --from 2026-04-01 --category Groceries
moneybin reports cash-flow --from-month 2026-01 --by category
moneybin accounts list
```

All read commands accept `--output json` and emit the standard response envelope.

### From MCP

The `sql_query` tool runs read-only DuckDB against five schemas — `core.*`, `app.*`, `reports.*`, `raw.*`, and `prep.*`; `meta` and `seeds` are refused (DDL and writes are rejected too). In `raw` and `prep` only the columns declared Critical are masked, and `raw.pdf_*` rows need your consent — see [`sql-access.md`](sql-access.md#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli). For discovery, the `moneybin://schema` resource enumerates the *interface set* — the consumer-facing tables and views in `core.*` and `reports.*` declared as `TableRef` constants in code — with column-level descriptions auto-derived from SQLMesh model comments. Domain-specific tools (`transactions`, `reports(report_id=...)`, and `accounts`) are the higher-affordance path; `sql_query` is the escape hatch.

Every MCP response is classified and its critical fields are masked. An AI app connected over a network gets no Medium or High data without your consent; a local app is not gated.

## What can go wrong

Symptom-to-fix, in rough order of how often they come up.

- **A new transaction is in `raw.*` but not `core.*`.** Run `moneybin refresh`. The import probably ran with `--no-refresh`.
- **A row appears twice in `core.fct_transactions`.** Two sources contributed without being matched. Run `moneybin transactions matches pending` to list the candidates, then accept them with `moneybin review --type matches --confirm <match_id>` (or `--confirm-all`) and `refresh`. The bare `moneybin review --type matches` reports the count; `moneybin review --interactive --type matches` walks the pending matches in a terminal, showing source evidence before each decision.
- **A row is missing entirely after a successful import.** Check `moneybin import status` for the batch counts, then `moneybin import history --import-id <id>` for per-file detail. If the row is in `raw.*` but not flowing through, run `moneybin refresh` and watch for SQLMesh errors.
- **Numbers don't reconcile against your statement.** Run `moneybin system doctor` for integrity checks. Look at `meta.fct_transaction_provenance` to see which sources contributed to a given `transaction_id`. Balance assertions in `app.balance_assertions` let you pin known-good checkpoints.
- **Numbers look out of date after an update.** The first command, or the first start of an AI app's MCP server, applies pending migrations and rebuilds the calculated tables if their definitions changed (both skipped under `no_auto_upgrade`). If a migration failed, `moneybin db migrate status` names it and `moneybin db migrate apply` tries it again. To rebuild by hand, run `moneybin refresh`.
- **A categorization rule isn't taking effect.** Rules apply on `categorize run` (part of `refresh`). Edit the rule, then `moneybin refresh --step categorize`. See the [categorization guide](categorization.md) for rule precedence.
- **A categorization came back wrong after a `refresh`.** Per-row user categorizations (`app.transaction_categories` with `categorized_by = 'user'`) win over rules and AI. If a rule is overriding a user categorization, the rule has a bug — file it.

## What consumers must not do

A few invariants that the codebase enforces, but worth knowing as the contract:

- **Don't write to `core.*`.** It's derived. The MCP privacy middleware rejects `INSERT`/`UPDATE`/`DELETE` outside `app.*` and `raw.*`; the CLI doesn't expose any direct-write paths into `core`. Every shape you see in `core` traces back to a model in `src/moneybin/sqlmesh/models/core/` or a join into `app.*`.
- **Don't read from `prep.*`.** Internal layer. Shape is unstable across releases. Read `core.*` instead — every column you'd want from `prep` is there or surfaced via the dimension joins.
- **Use module-level `TableRef` constants in code, not hardcoded names.** Import `FCT_TRANSACTIONS` from `moneybin.tables` rather than spelling `"core.fct_transactions"`. The `moneybin://schema` MCP resource is derived from `INTERFACE_TABLES`, so what you can query via SQL is exactly what the agent sees.
- **Parameterize SQL with `?` placeholders** for any user-supplied value. Identifier interpolation (when needed) goes through `TableRef`, an allowlist, or `sqlglot.exp.to_identifier(...)` — never bare f-strings. See `.claude/rules/security.md`.
- **Money is `DECIMAL(18,2)`, never `FLOAT`.** Quantities and prices are `DECIMAL(18,8)`. See `.claude/rules/database.md` for the type table.

## Sanity-check the pipeline

After an import, the cheapest cross-check that nothing was dropped is a per-source rollup against `core.fct_transactions`:

```sql
SELECT
  source_type,
  date_trunc('month', transaction_date) AS month,
  count(*)             AS row_count,
  sum(amount)          AS net_amount,
  sum(amount_absolute) AS gross_amount
FROM core.fct_transactions
GROUP BY 1, 2
ORDER BY 1, 2;
```

Run through `db query`, one row per (source, month):

```console
$ uv run moneybin db query "SELECT source_type, date_trunc('month', transaction_date) AS month, count(*) AS row_count, sum(amount) AS net_amount, sum(amount_absolute) AS gross_amount FROM core.fct_transactions GROUP BY 1, 2 ORDER BY 1, 2;"
! Direct DB access - no privacy middleware applies.
   Account numbers and sensitive fields are NOT masked here.
   For agent-mediated access with privacy enforcement, use:
     moneybin sql query "<your SQL>"
+-------------+---------------------+-----------+------------+--------------+
| source_type |        month        | row_count | net_amount | gross_amount |
+-------------+---------------------+-----------+------------+--------------+
| csv         | 2023-01-01 00:00:00 | 32        | 0.00       | 1993.46      |
| csv         | 2023-02-01 00:00:00 | 38        | 0.00       | 3064.68      |
| csv         | 2023-03-01 00:00:00 | 42        | 0.00       | 3094.32      |
| csv         | 2023-04-01 00:00:00 | 40        | 0.00       | 2902.06      |
| csv         | 2023-05-01 00:00:00 | 42        | 0.00       | 3220.28      |
| csv         | 2023-06-01 00:00:00 | 40        | 0.00       | 3722.44      |
+-------------+---------------------+-----------+------------+--------------+
```

The full result is 72 rows — two source types over 36 months — and the last 66 are trimmed above, along with the DuckDB CLI's `-- Loading resources from <path>` stderr line. Read `net_amount` per source, not across them: on this profile all 36 CSV months net to `0.00` and none of the 36 OFX months does — a property of this synthetic profile, not a reconciliation result.

`source_type` here reflects the canonical (highest-priority) source of each gold row; matched rows count once. To trace the full provenance — including which sources merged into each row and how many contributed — join through `meta.fct_transaction_provenance`:

```sql
SELECT
  t.transaction_id,
  t.transaction_date,
  t.amount,
  t.description,
  list(p.source_type)   AS contributing_sources,
  count(*)              AS source_count
FROM core.fct_transactions  AS t
JOIN meta.fct_transaction_provenance AS p USING (transaction_id)
GROUP BY 1, 2, 3, 4
ORDER BY source_count DESC, transaction_date DESC
LIMIT 50;
```

Compare these counts against your source-file row counts (the per-file totals in `moneybin import history`) to confirm every row reached `core`. Discrepancies usually mean either (a) dedup collapsed multiple sources into one gold row — visible as `source_count > 1` above — or (b) `refresh` hasn't run since the last import.

`import status` gives the same check from the raw side — every `raw.*` table with its row count and, where the table carries dates, its span:

```console
$ uv run moneybin import status
Imported data summary
Tables:   21
Records:  2,892 rows
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ table                                     ┃  rows ┃ first date ┃ last date  ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ raw.exchange_rates                        │     0 │ -          │ -          │
│ raw.gsheet_seeds                          │     0 │ -          │ -          │
│ raw.import_preview_snapshots              │     0 │ -          │ -          │
│ raw.manual_investment_transactions        │     0 │ -          │ -          │
│ raw.manual_transactions                   │     0 │ -          │ -          │
│ raw.ofx_accounts                          │     2 │ -          │ -          │
│ raw.ofx_balances                          │     2 │ -          │ -          │
│ raw.ofx_transactions                      │ 1,381 │ 2023-01-01 │ 2025-12-31 │
│ raw.pdf_seeds                             │     0 │ -          │ -          │
│ raw.plaid_accounts                        │     0 │ -          │ -          │
│ raw.plaid_balances                        │     0 │ -          │ -          │
│ raw.plaid_investment_holding_lots         │     0 │ -          │ -          │
│ raw.plaid_investment_holdings             │     0 │ -          │ -          │
│ raw.plaid_investment_holdings_snapshots   │     0 │ -          │ -          │
│ raw.plaid_investment_transaction_receipts │     0 │ -          │ -          │
│ raw.plaid_investment_transactions         │     0 │ -          │ -          │
│ raw.plaid_securities                      │     0 │ -          │ -          │
│ raw.plaid_transactions                    │     0 │ -          │ -          │
│ raw.security_prices                       │     0 │ -          │ -          │
│ raw.tabular_accounts                      │     2 │ -          │ -          │
│ raw.tabular_transactions                  │ 1,505 │ 2023-01-06 │ 2025-12-31 │
└───────────────────────────────────────────┴───────┴────────────┴────────────┘
```

A raw table at `0 rows` is not an error — it is a source this profile has never used; 16 of the 21 are in that state here. Two lines are trimmed above: the `Database:` label and the absolute path under it.

`system doctor` is the assertion-level check. It reports the number of invariants it ran and the number of transactions it ran them over, and says nothing else when they all hold. The family demo's synthetic history ends 2025-12-31, so a run more than 30 days past that date turns up a stale-balance warning instead of a silent pass:

```console
$ uv run moneybin system doctor
! net_worth_stale_balance — 4 account(s) in net worth have no balance observed in the last 30 days,
so their balances are carried forward — import a recent statement, sync, or record one with
`moneybin accounts balance assert` and run `moneybin refresh` <!-- cli-invocation-ok: real CLI output quoting two valid commands back to back; the fenced-block tokenizer doesn't split inline backtick spans the way prose does -->
   Affected: account:****0001, account:****0002, account:****0003, account:****0004

69 invariants checked across 2,886 transactions — 68 passing, 1 warn, 0 skipped
```

## What is not built yet

- **Stage labels, not progress, from `refresh`.** The CLI writes one label to stderr as each stage starts — the six lines above the receipt in the transcript earlier on this page — so a long run tells you which stage it is in. There is no count, percentage, or elapsed figure inside a stage, and MCP `refresh_run` returns only when the whole cascade finishes or fails. Run `moneybin logs cli --follow` in a second terminal for more detail, or drive the stages one at a time with `--step` so each returns its own receipt.
- **Concurrent `refresh` is not supported.** DuckDB is single-writer per file: a second `refresh` against the same database retries on backoff until the 10 s write-lock budget elapses, then raises `DatabaseLockError`. Run one driver at a time; queue imports and let a single `refresh` settle them.
- **`moneybin refresh --step` cannot select `gsheet`.** The CLI's six selectable steps are `match`, `investment_match`, `transform`, `categorize`, `identity`, and `rates`; MCP `refresh_run(steps=[...])` accepts all seven. Use `moneybin gsheet pull` to request a sheet pull from the CLI.

## Where to go from here

- [`docs/architecture.md`](../architecture.md) — one-page distillation; the framing this guide expands on.
- [`docs/reference/data-model.md`](../reference/data-model.md) — column-level schema for raw, core, and app.
- [`docs/guides/data-import.md`](data-import.md) — what enters `raw` and how.
- [`docs/guides/categorization.md`](categorization.md) — how `app.transaction_categories` gets populated and how rules layer in.
- [`docs/guides/cli-reference.md`](cli-reference.md) — the full CLI surface, including the `transform` subgroup for SQLMesh-only operator work.
- [`docs/guides/sql-access.md`](sql-access.md) — opening the encrypted DuckDB file from external clients.
- [`docs/specs/architecture-shared-primitives.md`](../specs/architecture-shared-primitives.md) — the canonical reference for invariants and layer mechanics.
