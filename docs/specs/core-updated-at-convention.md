# Core `updated_at` Convention

## Status

- **Type:** Architecture
- **Status:** implemented
- **Authority:** Defines the row-level freshness contract for `core.*` models and the model-level freshness surface in `meta.*`. Cited by future specs that probe pipeline or row freshness (e.g., the eventual `agent-ingest-completion.md`).

## Goal

Make "how fresh is this row?" answerable from any `core.*` model with a single column read, and "how fresh is this model?" answerable from one stable view, without misleading semantics or per-table heuristics.

## Background

An internal audit (tracked as follow-up work) found that `updated_at` is present on `core.dim_accounts` (populated via `CURRENT_TIMESTAMP` at SQLMesh refresh) but absent from `core.fct_transactions`, `core.dim_categories`, and `core.dim_merchants`. The asymmetry creates two failure modes:

1. **Downstream tools assume a uniform per-row freshness column and fall back to per-table heuristics** (e.g., reading `loaded_at` here, `created_at` there). Each new consumer relearns the inventory.
2. **The existing `dim_accounts.updated_at` works only by coincidence of materialization.** `CURRENT_TIMESTAMP` evaluates at write time when the model is `kind FULL`. If `dim_accounts` ever becomes incremental, the column silently stops meaning what its name says — every row would carry the latest partition's write time rather than the row's own change time. The same expression in a view (`fct_transactions`, `dim_categories`, `dim_merchants` are all `kind VIEW`) evaluates at `SELECT` time and is meaningless as a freshness signal.

A separate concern is that two different questions get conflated under the name "freshness":

- **Row freshness** — when did any input contributing to *this row's current values* most recently change? Per-row fact.
- **Model freshness** — when did SQLMesh last apply (or last change the data for) *this model*? Per-event, per-model fact.

`CURRENT_TIMESTAMP AS updated_at` on a FULL table technically answers the first question but is used as the second. They should be separated.

### Related specs

- [`architecture-shared-primitives.md`](architecture-shared-primitives.md) — Owns the data-layer table and the `core.*` / `meta.*` schema definitions. Receives a small scope-clarification edit from this spec (see [Cascading edits](#cascading-edits)).
- [`account-management.md`](account-management.md) — Establishes `app.account_settings.updated_at` (with service-managed `NOW()` on UPDATE). This spec extends the same pattern to other `app.*` reference tables.
- [`categorization-cold-start.md`](categorization-cold-start.md) — Establishes the seed (categories) / user layering that this spec's per-row formulas reflect. (Merchant seed catalogs retired 2026-05-15; `dim_merchants.updated_at` now reads from `app.user_merchants` only.)

### Non-goals

- Building the `agent-ingest-completion.md` consumer or a CLI `freshness` subcommand. Those land when downstream specs need them; this spec defines the surface they read from.
- Reconciliation tooling that compares row freshness to expected SLAs. Out of scope.
- Backfill of historical `updated_at` for rows that pre-date this convention. Pre-existing rows get the value computed from the inputs they currently reference (which may be the first apply after this lands).

## Convention

**`core.<entity>.updated_at` = `MAX` of timestamps from inputs that change *per row*. Inputs that change *per model* (seeds, reference tables) contribute `NULL` to the per-row formula and are surfaced separately as model-level freshness in `meta.model_freshness`.**

Three corollaries:

1. **Never use `CURRENT_TIMESTAMP AS updated_at` inside a view.** It evaluates at `SELECT` time and conveys nothing about row provenance.
2. **Never use `CURRENT_TIMESTAMP AS updated_at` inside a FULL table either** unless the intent really is "every row gets the same timestamp on every apply." For the dim models in scope here, that's the wrong semantic — replace with a `GREATEST(...)` over real per-row inputs.
3. **A FULL model folds only restating timestamps.** A curation timestamp (a settings row's `updated_at`, a note's `created_at`) advances at write time, while a materialized row moves only on its next rebuild, so folding one reports a change before it has happened. Materialized models fold a field's own `*_changed_at` instead — see [`materialization-freshness-contract.md`](materialization-freshness-contract.md).

### Distinct clocks

For clock definitions, see [Financial time](../../CONTEXT.md#financial-time).
The existing fields map to those roles as follows:

| Clock | Existing fields |
|---|---|
| Business date | Transaction posting date; `balance_date`. |
| Source update / source as-of time | Plaid `last_updated_datetime` / SimpleFIN `balance_at`. |
| Broker fetch time | SimpleFIN `fetched_at`; Plaid `extracted_at`. |
| Local arrival time | Raw `loaded_at`. |
| Row freshness | Core `updated_at`. |
| Model freshness | `meta.model_freshness.last_changed_at`, `last_applied_at`, `last_executed_at`. |

A recent arrival or execution can contain an old source observation. Use the
source's as-of time to assess source staleness; `updated_at` alone cannot answer
that question. An absent source clock remains absent: receipt or fetch time
must not be presented as evidence of when the source changed. The
[Warehouse UTC contract](warehouse-utc.md) governs timestamp representation and
business-date preservation.

Selection order is source-specific. SimpleFIN balance staging first selects
revisions at one `balance_at` by broker fetch order, then the latest source
observation in each UTC day. Plaid investment transactions select the latest
receipt by `extracted_at` and `ingestion_sequence`. Daily balances apply source
precedence before observation receipt freshness. These orders answer different
questions; substituting Core row freshness would let a classification edit
change which financial observation wins.

### Per-model formulas

`updated_at` uses `TIMESTAMPTZ` with aware UTC contributing clocks. Values may
be `NULL` only where the row's inputs all contribute `NULL` (pure-seed rows in
`dim_categories`). [Warehouse UTC](warehouse-utc.md) governs the coordinated
pre-v1 type replacement, machine formatting and explicit legacy conversion.

| Model | `kind` | `updated_at` expression |
|---|---|---|
| `core.dim_accounts` | VIEW (FULL until [`materialization-freshness-contract.md`](materialization-freshness-contract.md) split it over `prep.int_accounts__merged`) | `GREATEST(base.updated_at, settings.updated_at, name.updated_at)`, where `name` is the account's current `app.account_names` row and `base.updated_at = GREATEST(winner.loaded_at, settings.investment_source_type_changed_at, settings.archived_changed_at, settings.currency_code_changed_at, settings.default_cost_basis_method_changed_at, settings.account_type_changed_at, settings.account_subtype_changed_at)`. The change times are folded because an undo writes the settings row's old `updated_at` back. |
| `core.fct_transactions` | VIEW | `GREATEST(t.loaded_at, c.categorized_at, notes_latest, tags_latest, splits_latest, inherited_currency_latest, a.archived_changed_at, classification_latest)` where `notes_latest = MAX(notes.created_at)`, `tags_latest = MAX(tags.applied_at)`, `splits_latest = MAX(splits.created_at)`, each grouped per transaction. Notes/tags/splits are insert-only today, so their per-row freshness column is the create-time column. `c` is `app.transaction_categories`, whose write-time column is `categorized_at`. `inherited_currency_latest` is `account_base.updated_at` (`prep.int_accounts__merged`, which a rename does not move), only for a row without its own currency. `a.archived_changed_at` applies to every row of the account, because archiving or restoring it moves `is_categorizable`. For accounts with an accepted SimpleFIN `source_native` link, `classification_latest = GREATEST(account_base.account_type_changed_at, account_base.account_subtype_changed_at)` because those settings control source eligibility. This account-scoped signal survives a missing delivery or eligibility hold and covers mixed-source groups even when their canonical source type is not SimpleFIN or changes away from it. |
| `core.dim_categories` | VIEW | `COALESCE(user_categories.updated_at, override.updated_at)` — `NULL` for pure-seed rows. |
| `core.dim_merchants` | VIEW | `user_merchants.updated_at` — never `NULL` (all rows are user/system-created). |
| `core.fct_balances` | VIEW | The contributing observation's freshness column: `loaded_at` from OFX/tabular/Plaid/SimpleFIN staging sources, `updated_at` from `app.balance_assertions` (mutable; refreshed by `BalanceService.assert_balance` on conflict so edited assertions advance freshness). SimpleFIN rows additionally fold `account_base.account_type_changed_at` and `account_base.account_subtype_changed_at` with `GREATEST`, because classification controls balance eligibility. |

Daily balance source selection compares observation receipt timestamps
(`loaded_at`, or `updated_at` for user assertions). SimpleFIN classification
changes advance public row freshness but do not make an older observation win
a same-day source tie. The daily model reads the selected SimpleFIN staging
observation's receipt timestamp independently of that classification freshness.

### Semantics for consumers

- A row's `updated_at` reflects the timestamps included in its documented input formula. An idempotent SQLMesh re-apply does not itself advance it. It is neither guaranteed monotonic nor a universal change-data-capture cursor: some edits and deletes are invisible, deletion can remove the largest contributing timestamp, and account-scoped signals can advance rows whose projected values did not change. The limitations below govern incremental consumers; strict change tracking needs an operation-specific signal that covers the required edits and deletes.
- `NULL` `updated_at` means "this row's freshness is the model's freshness." Consumers needing a non-`NULL` answer should `COALESCE(updated_at, <meta.model_freshness.last_changed_at for this row's contributing seed model>)`. The model name is derivable from row-level fields where it matters (e.g., `is_default = TRUE` rows in `dim_categories` came from `seeds.categories`).
- `updated_at` does not imply causality across rows. Two rows with the same `updated_at` may have changed for unrelated reasons.

SimpleFIN classification freshness is conservative at the account boundary:
changing type or subtype advances all transactions on an account with an
accepted SimpleFIN native link, including rows whose projected values remain
unchanged. The retained link is used because the current contributing rows no
longer contain a SimpleFIN member after an eligibility hold. Accounts without
such a link do not fold classification timestamps into transaction freshness.

### Known limitation: curation deletes and edits on `fct_transactions`

`fct_transactions.updated_at` aggregates `MAX(created_at)` from `app.transaction_notes`, `MAX(applied_at)` from `app.transaction_tags`, and `MAX(created_at)` from `app.transaction_splits`. Each of these app tables tracks only an insert-time column today — there is no per-row "last edited" timestamp. As a consequence:

- **Edits to a note's text (`UPDATE app.transaction_notes SET text`)** do not advance `fct_transactions.updated_at` for the parent transaction.
- **Tag updates (`UPDATE app.transaction_tags`)** do not advance it.
- **Deletes** (notes / tags / splits) leave `MAX(...)` over the remaining rows unchanged or smaller, so a delete is silently invisible.

Closing this gap requires either (a) adding an `updated_at` column to each curation table and refreshing it on UPDATE in `transaction_service.py`, or (b) introducing a count-based signal alongside `MAX(...)` so deletes can be detected. Both are real follow-up work, scoped out of this spec and tracked separately. Until then, consumers needing strict edit/delete sensitivity on transactions must consult `app.audit_log` rather than relying on `fct_transactions.updated_at` alone.

### Known limitation: the investment ledger can rewind when a second source's rows are removed

`core.fct_investment_transactions.updated_at` folds an account-scoped term on every row whose `reconciliation_status` is `unreconciled`: the latest row timestamp over the account's ledger rows (`MAX(row_updated_at)` per account, after the `investment_source_type` filter). The watermark therefore advances on every row the moment a second source's event lands, because that event changes every row's status. `core.fct_investment_lots`, `core.fct_realized_gains`, `core.fct_currency_lots`, `core.fct_realized_fx_gains` and `core.dim_holdings` inherit the folded timestamp from the ledger rows they read, so the same advance reaches them ([`reconciliation-status.md`](reconciliation-status.md) D6).

Clearing the overlap by choosing a source does not rewind it: `app.account_settings.investment_source_type_changed_at` is the persisted, account-scoped signal, and `core.fct_investment_transactions.updated_at` and `core.dim_holdings.updated_at` fold it per account, so rows that re-enter the ledger after a clear or a change carry a timestamp newer than it.

The rewind remains for the paths that clear an overlap by deleting rows: `import_revert`, which deletes the redundant batch's raw rows, and a sync disconnect purge, which deletes the connection's raw rows. Once the delete lands, the account carries one `source_type`, its rows read `reconciled`, and the account-scoped fold stops applying. Each surviving row's `updated_at` falls back to its own inputs, which can be *older* than the folded timestamp an incremental reader already observed — a rewind, not an advance. The deleted rows leave nothing behind to fold, so the same holds for the lots, gains, currency lots, FX gains and holdings derived from the surviving rows.

This is the same class of gap as the transaction-delete case above: the models are recomputed from the live raw and `app` tables, so they have no memory of a value reported before the delete. Closing it needs a persisted, account-scoped signal that survives the delete — for example `app.import_log.reverted_at` folded in by account. `import_log` has no typed `account_id` today (only a free-text `account_names` JSON list), and by the time such a join could run, the raw rows that would supply the real `account_id` are gone — the delete removes exactly the rows that identified the account. Folding a revert or purge time therefore first needs those paths to persist the affected account ids somewhere durable and typed, which is schema and service work, not a query change. It is scoped out here and tracked separately.

No current consumer polls these models' `updated_at` as an incremental cursor, so this does not bite in practice today. A future incremental consumer of the investment models must not treat a decrease in `updated_at` as impossible until this is closed.

## Model-level freshness: `meta.model_freshness`

`meta.model_freshness` is a SQLMesh view that wraps SQLMesh's internal state schema and exposes a stable public contract:

```sql
-- meta.model_freshness columns
model_name        VARCHAR   -- fully-qualified name, e.g. 'core.dim_accounts', 'seeds.categories'
last_changed_at   TIMESTAMPTZ -- when SQLMesh last created a new snapshot for this model (i.e., the model's content or definition changed)
last_applied_at   TIMESTAMPTZ -- when SQLMesh last wrote to any snapshot row for this model; advances on metadata-only touches too, including environment promotion
last_executed_at  TIMESTAMPTZ -- when SQLMesh last actually backfilled this model; NULL if it has never run, or if its kind is symbolic
model_kind        VARCHAR   -- SQLMesh model kind: 'FULL', 'VIEW', 'SEED', 'EXTERNAL', 'EMBEDDED', an INCREMENTAL_* variant, …
```

The view reads from SQLMesh's `_snapshots` (`last_changed_at`, `last_applied_at`, `model_kind`) and `_intervals` (`last_executed_at`) tables. The exact source-column mapping is determined at implementation time by inspecting a SQLMesh-applied database — this spec commits only to the public column shape so the view can absorb upstream renames without breaking consumers.

**`last_applied_at` vs `last_executed_at`.** They answer different questions and a consumer that picks the wrong one fails silently. `last_applied_at` tracks snapshot-record writes, so a plan that merely promotes `prod` advances it for every model — including ones it did not touch. `last_executed_at` uses the current version's interval `last_altered_ts`, which SQLMesh records after physical evaluation and audit and preserves through interval compaction. Interval `created_ts` is bookkeeping: compaction rewrites it without rebuilding data. Missing alteration timestamps on legacy intervals remain NULL until a genuine rebuild supplies execution evidence. Any check of the form "is this model's data older than X?" wants `last_executed_at`; `TransformService.freshness()` uses it for exactly that reason.

**Symbolic kinds never execute.** SQLMesh calls EXTERNAL and EMBEDDED models symbolic: they are registered and versioned but never run, so `last_executed_at` is permanently NULL for them. Every table `external_models.yaml` declares is EXTERNAL — the `raw.*` sources the transforms read among them. A consumer aggregating `last_executed_at` across models must exclude symbolic kinds, or every read sees NULLs that mean "not applicable," not "stale." VIEW and SEED models need excluding for the adjacent reason: they *do* execute, but only on the first apply — SQLMesh re-runs nothing whose interval is already complete — so their stamp freezes and reads as permanent staleness.

### Schema placement: why `meta`, not `reports`

`reports.*` is for **user-facing curated presentation models** (`reports.net_worth`, `reports.spending`, ...). Pipeline metadata is internal-state plumbing — not a report. `meta` already houses provenance (`meta.fct_transaction_provenance`), and pipeline freshness is the same conceptual family: facts about how data got to where it is.

This expands `meta`'s scope description in `architecture-shared-primitives.md` from "cross-source provenance" to "provenance and pipeline metadata" — see [Cascading edits](#cascading-edits).

### Typed programmatic accessor

A `SystemService.model_freshness()` method provides a typed alternative to ad-hoc SQL, alongside the existing `SystemService.status()` data-inventory snapshot:

```python
# src/moneybin/services/system_service.py
@dataclass(slots=True)
class ModelFreshness:
    model_name: str
    last_changed_at: datetime | None
    last_applied_at: datetime | None
    last_executed_at: datetime | None = None
    model_kind: str | None = None


class SystemService:
    def model_freshness(self, model_name: str) -> ModelFreshness | None:
        """Return freshness for one SQLMesh model, or None if not yet applied."""
```

A thin wrapper over `meta.model_freshness`. Lives on `SystemService` because model-level freshness is the same conceptual family as data inventory and `last_import_at` — answered with the same service surface that other "system status" queries already use.

## App-table schema changes

The per-row formulas above require that every `app.*` reference table contributing to a `core.dim_*` row carries an `updated_at` column. Four already do (`app.account_settings`, `app.budgets`, `app.imports`, `app.category_overrides`); two do not. This spec adds:

| Table | DDL change |
|---|---|
| `app.user_categories` | Add `updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP`. |
| `app.user_merchants` | Add `updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP`. |

DuckDB has no `ON UPDATE` trigger, so services that write to these tables must set `updated_at = NOW()` on `UPDATE` (and `INSERT … ON CONFLICT DO UPDATE` statements). This is the established pattern — see `account_service.py` and the write paths in `src/moneybin/services/categorization/applier.py` (post-PR #155 split). The exact call sites are enumerated during plan execution.

The DDL change ships as a SQL migration under `src/moneybin/sql/migrations/`. Backfill: existing rows take `CURRENT_TIMESTAMP` at migration time (via the default). This is a one-time approximation — pre-existing rows lose their true last-edit time, which the project does not track today anyway.

For the two existing `*_overrides` tables, the live schema is `updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP` (nullable). The DDL migration also tightens these to `NOT NULL` for uniform per-row freshness guarantees — all existing rows are already populated by the default, so the tightening succeeds without backfill.

## What ships

1. **DDL migration** — `app.user_categories` and `app.user_merchants` gain `updated_at`. `app.category_overrides` tightens existing `updated_at` to `NOT NULL`. (`app.merchant_overrides` was also tightened by V010 historically; V012 drops the table outright.)
2. **Service writes** — every `INSERT … ON CONFLICT DO UPDATE` and bare `UPDATE` against the four tables above sets `updated_at = NOW()`. Specific call sites identified during plan execution.
3. **SQLMesh model edits** — five core models (`dim_accounts`, `fct_transactions`, `dim_categories`, `dim_merchants`, `fct_balances`) gain/replace `updated_at` per the formulas above. The misleading `CURRENT_TIMESTAMP AS updated_at` on `dim_accounts` is replaced. `fct_balances` also gains `loaded_at` propagation through its source CTEs.
4. **`meta.model_freshness` view** — new SQLMesh model in `src/moneybin/sqlmesh/models/meta/` exposing the public column contract above.
5. **`SystemService.model_freshness()` method** — typed wrapper over the view; lives alongside `SystemService.status()` and the `ModelFreshness` dataclass in `src/moneybin/services/system_service.py`.
6. **Per-column comments** — every `updated_at` column on the five core models gets a comment matching the convention (see [Documentation](#documentation)).
7. **Cascading edits** — see below.

## What does NOT ship

- Materialization changes to `fct_transactions`, `dim_categories`, `dim_merchants`. They stay views; the `GREATEST(...)` / `COALESCE(...)` expressions work in views.
- A `meta.transform_apply_log` table or any other custom event log. SQLMesh state already tracks this; we wrap it via `meta.model_freshness`.
- Any user-facing CLI surface (`moneybin freshness`, etc.). Surfaces are added when consuming specs (`agent-ingest-completion.md` or similar) need them.
- Reconciliation logic that compares `updated_at` against SLAs or alerts on stale data. Out of scope.
- **`core.fct_balances_daily`.** It is a Python carry-forward model that synthesizes one row per account-day from first to last observation. Interpolated days have no per-row "input that changed" — assigning them an `updated_at` would either propagate the contributing observation's timestamp (defensible, but adds complexity) or fall back to model-level rebuild time (misleading). Defer until a consumer needs per-day balance freshness; for now, callers needing balance-table freshness use `core.fct_balances.updated_at` directly or `meta.model_freshness` for the daily model.

## Cascading edits

These ride along with the spec landing:

1. **`architecture-shared-primitives.md` — `meta` schema row.** Update the "Purpose" column in the data-layer table from "Cross-source provenance. Tracks which source row(s) contributed to each canonical row in `core`." to "Provenance and pipeline metadata. Cross-source row lineage (`fct_*_provenance`) and model-level freshness (`model_freshness`)."
2. **`architecture-shared-primitives.md` — column-comment convention.** Add a one-line note under "SQLMesh Layer Conventions" naming the `updated_at` convention so future model authors don't re-derive it.
3. **Internal follow-up tracker — remove the `core-updated-at-consistency` entry.** Resolved by this spec.

## Documentation

Per-column comments on every `updated_at` column:

> `-- Latest of all per-row input timestamps contributing to this row's current values. NULL when all contributing inputs are model-level (seeds, reference tables) — query meta.model_freshness for those. Does not advance on idempotent SQLMesh re-applies.`

Both consumers and reviewers should be able to read this without opening this spec.

## Testing surface

| Layer | Coverage |
|---|---|
| **Unit** | `SystemService.model_freshness()` returns the right dataclass; returns `None` for unknown models. |
| **SQLMesh model** | Each touched core model has an audit (or scenario assertion) that `updated_at` is non-`NULL` for rows whose inputs all have timestamps, and is `NULL` only where expected (pure-seed rows in `dim_categories`). |
| **Migration** | DDL migration adds the column with the documented default; existing rows get `CURRENT_TIMESTAMP` at migration time. |
| **Service** | Each updated write path sets `updated_at = NOW()` on UPDATE; verified by inspecting the row after edit. |
| **Scenario** | Three end-to-end tests in `tests/scenarios/test_dim_categories_updated_at.py`, each against the `idempotency-rerun` scenario: a seed category with no override has `NULL` `updated_at`; a newly inserted user category surfaces in `core.dim_categories` with a non-`NULL` `updated_at`; a seed category given an override carries the override's `updated_at`. Not covered: that editing a row advances its `updated_at`, or that unrelated rows keep theirs. |
| **`meta.model_freshness`** | Smoke test: applying the pipeline, then querying the view, returns a row per registered SQLMesh model with non-`NULL` `last_applied_at`. |

## Open verification — resolved

The four verification items deferred to plan time were resolved during plan preparation:

1. **SQLMesh state schema** — confirmed as `sqlmesh._snapshots` (SQLMesh `c.SQLMESH` constant = `"sqlmesh"`; default `state_schema`). Relevant columns: `name` (quoted FQN like `"core"."dim_accounts"`), `version` (content fingerprint), `updated_ts` (BIGINT, Unix milliseconds). The `meta.model_freshness` view strips the quotes from `name` and converts `updated_ts` from millis to `TIMESTAMPTZ`.
2. **`fct_balances` aggregation shape** — confirmed: one row per observation today, three UNION ALL CTEs (OFX, tabular, user assertion). Source CTEs do not currently project `loaded_at`/`created_at` to the final SELECT; the plan extends them.
3. **Service call sites** — enumerated in the plan's File Structure section.
4. **Curation-table timestamp columns** — confirmed via live schema: `app.transaction_notes.created_at`, `app.transaction_tags.applied_at`, `app.transaction_splits.created_at`, `app.transaction_categories.categorized_at`. All four tables are insert-only or have a single write-time column; the formulas use those columns directly.

## Risk

- **Largest risk: a query consumer somewhere does `SELECT *` from a touched view and breaks when the column shape changes.** `SELECT *` against `core.*` is discouraged but not forbidden. Plan execution greps for `SELECT \*` against the five models and either narrows the projection or accepts the new column.
- **Second-largest risk: the SQLMesh state schema differs from expectation.** Mitigated by verifying against an applied database before writing the view definition.
- **Third: a service write path is missed and `updated_at` goes stale for some rows.** Mitigated by the service-level test surface above and by the `NOT NULL DEFAULT` constraint preventing accidental `NULL` inserts.
