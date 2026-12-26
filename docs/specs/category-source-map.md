# Category Source Mapping — provider-code → canonical-category bridge

> Last updated: 2026-10-24
> Status: Implemented — M1V (Ingestion Core). Feature spec. See "Extension: imported (tabular/manual) category text (MB-180)" below for a post-launch addition, including the PR2 CLI curation surface, "Extension: ignoring a term" for the translation to nothing, "Extension: MCP surface and removal", and "Extension: retiring the pass-through", which completes MB-180.
> Companions: [`categorization-overview.md`](categorization-overview.md) (umbrella; priority hierarchy — provider pass-through is priority 6), [`categorization-matching-mechanics.md`](categorization-matching-mechanics.md) (write-time precedence contract this feeds), [`architecture-shared-primitives.md`](architecture-shared-primitives.md) (layer rules, `source_type` vocabulary), `.claude/rules/identifiers.md` (source-provided IDs, FK Guard 3), `.claude/rules/database.md` (seed vs app layering, migration realism, column comments). Prerequisite for the Plaid provider-native categorizer, which shipped as [`categorization-source-model.md`](categorization-source-model.md) (M1U) — no longer parked.

## Purpose

Give MoneyBin a durable, aggregator-agnostic data model for mapping **any** provider's transaction-category code to **one** canonical MoneyBin category, keyed so the reverse lookup — *given a provider code, which MoneyBin category?* — is deterministic by data, not by a runtime heuristic. This is the mapping layer ("axis 1"). It deliberately does **not** expand the taxonomy content itself ("axis 2" — comprehensive / accounting-aligned category curation), which becomes purely additive once the bridge exists.

## Problem

The seed taxonomy carries a single `plaid_detailed` tag per category
(`src/moneybin/sqlmesh/models/seeds/categories.csv` → exposed as
`core.dim_categories.plaid_detailed`). It was built as a *descriptive tag*
("which Plaid bucket is this category?"), not a reverse-lookup key. Three
defects follow:

1. **Non-deterministic reverse lookup.** 108 categories tag 83 distinct
   codes; 16 codes are tagged by 2–4 categories each. A naive
   `JOIN … ON dc.plaid_detailed = s.category_detailed` returns multiple rows
   per transaction — non-deterministic category choice and inflated counts.
2. **Single-aggregator by construction.** `plaid_detailed` is a
   provider-specific column. A second provider (MX, SimpleFIN) has nowhere to
   land without a schema change.
3. **Codes drifted from the real Plaid taxonomy.** Reconciling the 83 tags
   against Plaid's published Personal-Finance-Category (PFC) taxonomy (16
   primary / 104 detailed codes) found:
   - **62** valid detailed codes.
   - **16** rows tag a Plaid **primary** code in the detailed column — every
     MoneyBin top-level category (`INC`→`INCOME`, `LNP`→`LOAN_PAYMENTS`, …).
     This is an *implicit two-tier mapping* the flat column could not express,
     not an error — and it motivates the two-tier design below.
   - **5** invalid tags that do not exist in the Plaid taxonomy:
     `INCOME_OTHER` (should be `INCOME_OTHER_INCOME`),
     `MEDICAL_DENTISTS_AND_OPTOMETRISTS` (no such code — Plaid has separate
     `MEDICAL_DENTAL_CARE`, `MEDICAL_EYE_CARE`, `MEDICAL_PRIMARY_CARE`),
     `RENT_AND_UTILITIES_ELECTRICITY` and `RENT_AND_UTILITIES_GAS` (Plaid
     combines these as `RENT_AND_UTILITIES_GAS_AND_ELECTRICITY`), and `OTHER`
     (no Plaid equivalent at any level).
   - **42** real Plaid detailed codes are unused (coverage gap).

This spec replaces `plaid_detailed` with a bridge and reconciles the tags
against the verified taxonomy as part of the migration.

## Design

### Layering

Mirrors the existing `seeds.categories` + `app.category_overrides` →
`core.dim_categories` pattern: versioned reference rows in `seeds`, user
extensions/overrides in `app`, one resolved view in `core`.

```mermaid
flowchart TD
    seed["seeds.category_source_map<br/>PK (source_type, source_category_code, source_subcategory_code)<br/>+ code_level, category_id, source_taxonomy_version"]
    app["app.category_source_map<br/>PK (source_type, source_origin, source_category_code, source_subcategory_code)<br/>+ code_level, category_id, source_taxonomy_version, created_at, updated_at"]
    view["core.bridge_category_source_map (VIEW)<br/>source_type · source_origin · source_category_code · source_subcategory_code · code_level · category_id · source_taxonomy_version · is_default"]
    dim["core.dim_categories<br/>+ class (income/expense/transfer/debt)"]
    seed -- "anti-join: seed MINUS overridden" --> view
    app -- "UNION ALL (user wins per key)" --> view
    view -- "FK category_id" --> dim
```

**Precedence uses an anti-join, not `UNION`.** A user row and a seed row for
the same `(source_type, source_origin, source_category_code,
source_subcategory_code)` may
point at *different* `category_id`s; `UNION` would keep both and re-break the
one-row-per-key guarantee. The view is therefore: seed rows whose key is
**not** present in `app`, `UNION ALL` all `app` rows. A seed row is
provider-wide, so the view gives it `source_origin = ''` and only an `app`
row with a blank origin overrides it. This preserves
exactly-one-row-per-key across the union.

### Grain: canonical-by-primary-key

The bridge is keyed **`(source_type, source_origin, source_category_code,
source_subcategory_code)`**. Exactly one canonical MoneyBin category per key
is guaranteed by the primary key itself — there is no `is_canonical` flag
that could go two-TRUE or zero-TRUE. The ambiguous-mapping winner is a
visible, editable data row that cannot be made ambiguous (satisfies the
"magic stays visible" requirement in `.claude/rules/design-principles.md`).
`source_subcategory_code` uses `''` as its sentinel for "the source supplied
no subcategory" — DuckDB primary keys reject NULL, so an absent subcategory
cannot be represented as one.

### Two-tier: detailed with primary fallback

Plaid sends **both** a primary and a detailed code on every transaction, and
the coverage gap means many detailed codes are unmapped for now. The bridge
therefore stores rows at **both** levels, distinguished by a `code_level`
column (`'detailed'` | `'primary'`). The reverse lookup prefers a detailed
match and falls back to the primary:

```sql
-- given a transaction's (detailed, primary) provider codes, return its one
-- canonical category (or nothing). Detailed wins; primary is the fallback.
SELECT category_id
FROM   core.bridge_category_source_map
WHERE  source_type = ?                       -- 'plaid' | 'mx' | 'simplefin' | …
  AND  source_origin = ''                   -- provider-wide rows
  AND  source_category_code IN (?, ?)        -- (detailed, primary)
ORDER  BY source_category_code = ? DESC     -- the detailed code's row first
LIMIT  1;
```

`apply_plaid_categories` ranks first on the row whose
`source_category_code` equals the transaction's own detailed code, and only
then on `code_level`. `code_level` is a label the writer supplies, and
`CategorySourceMapRepo.upsert` defaults it to `'detailed'`, so a primary-code
row written without it would otherwise tie with the real detailed row. An
ignored primary row could then win and leave the transaction uncategorized.

A code string is unique across levels (no primary equals any detailed), so
the primary key holds with both levels in one table. An unmapped detailed
code still lands in the right top-level category via its primary instead of
falling through to rules/AI.

The fallback covers an *unmapped* detailed code only. An *ignored* one — a
user row with a NULL `category_id`, see "Extension: ignoring a term" — wins
the ranking like any other detailed row and then yields nothing, so the
transaction is not categorized through its primary code. The snippet above
shows the ranking; a consumer must also discard a winner whose `category_id`
is NULL, as `apply_plaid_categories` does.

### Columns

| Column | Type | Notes |
|---|---|---|
| `source_type` | `VARCHAR` | The transaction row's own `source_type` — the same values the column holds everywhere else: `plaid` for provider-native codes (future `mx`/`simplefin`), and `csv`, `tsv`, `excel`, `parquet`, `feather`, `pdf`, or `manual` for imported mappings (see "Extension" below). Never a provider alias and never an origin slug. Closed-vocabulary discriminator, not an entity reference. |
| `source_origin` | `VARCHAR` | The row's own `source_origin` for an imported mapping (`chase_credit`, `mint`). `''` on a provider row means provider-wide. An import whose account label slugs to nothing also carries `''`; its `source_type` keeps it apart from provider rows. App table and view only — the seed table holds provider rows, and the view supplies their blank origin. |
| `source_category_code` | `VARCHAR` | The provider's code, stored verbatim (source-provided ID, `.claude/rules/identifiers.md` strategy 1). |
| `source_subcategory_code` | `VARCHAR` | Second half of the source's (category, subcategory) key. `''` is the sentinel for "no subcategory" — DuckDB primary keys reject NULL, so an absent subcategory cannot be stored as one; never a distinct real value. |
| `code_level` | `VARCHAR` | `'detailed'` \| `'primary'` — the tier this code sits at for the provider. |
| `category_id` | `VARCHAR` | **FK** to `core.dim_categories.category_id` (Guard 3 — never text-key the relationship). May reference a `user_categories` row (app table only). Nullable in the app table and the view: NULL on a user row marks the term as ignored. A seed row always carries a category. |
| `source_taxonomy_version` | `VARCHAR` | The provider taxonomy revision the row was curated against (e.g. `plaid_pfc_v2`). Non-PK — drift insurance; promote into the key only if historical multi-version rows ever coexist. |
| `is_default` | `BOOLEAN` | View-only: `TRUE` for seed rows, `FALSE` for user rows (mirrors `dim_categories.is_default`). |
| `created_at` / `updated_at` | `TIMESTAMPTZ` | App table only — audit of user edits. |

### Accounting classification on the category dim

Add a **`class`** column to the category dimension (`seeds.categories` +
`app.user_categories` → `core.dim_categories`), values
`income` | `expense` | `transfer` | `debt`. Every category carries exactly
one class, assigned at curation time (seed) or by the user (user category,
default `expense`). This replaces sign-convention-only classification and
unlocks income-statement separation, transfer-exclusion from spend
reporting, and a future tax (IRS Schedule C) crosswalk. It lives on the
category, not the bridge — reached through `category_id`.

### Multi-aggregator and free-text boundary

A second provider is additional rows with a different `source_type` and its
own `source_taxonomy_version` — **zero schema change**. The bridge serves
**controlled-vocabulary** providers (Plaid, MX, Yodlee). Free-text sources
(e.g. SimpleFIN, whose `category` is an arbitrary string) have no enumerable
code set; they correctly produce no bridge row and fall through to
rules/AI/LLM, which is the right solver for free text. Absence of a row is
fall-through, not data loss.

## Extension: imported (tabular/manual) category text (MB-180)

An imported row (tabular/CSV, manual entry) was passed straight through to
`core.fct_transactions.category` via `fct_transactions.sql`'s
`COALESCE(dc.category, c.category, t.category)` — no `categorized_by`
attribution, invisible to the queue filter, and never overridable
by a later rule. The owner's ruling: this text is only ever an INPUT to the
existing bridge above, never a passed-through value. The engine leg
(`CategorizationOrchestrator.apply_source_category_map`, PR1 of MB-180)
reuses `app.category_source_map` / `core.bridge_category_source_map`
unchanged; only the reverse-lookup key and code shape are new:

- **Keyed on the row's own `(source_type, source_origin)`.** An imported
  mapping stores the pair exactly as the transaction row carries it —
  `('csv', 'chase_credit')`, `('excel', 'mint')` — and matching is exact
  equality on both, with no precedence rule. Two exporters can therefore
  map an identical category string to two different MoneyBin categories.
  Provider rows are `('plaid', '')`, so an import whose origin slug
  happens to be `plaid` cannot collide with Plaid's vocabulary in either
  direction: the type differs. An earlier version stored the origin slug
  in the `source_type` column, which gave one column two meanings and
  made that collision possible; `V068` rebuilt the key. The accepted cost:
  one origin exported as CSV and as Excel is two vocabularies, mapped
  separately. This reframes rather than contradicts "Multi-aggregator and
  free-text boundary" above: a single exporter's own category list IS a
  closed vocabulary from that exporter's perspective — SimpleFIN's
  genuinely arbitrary free text is a different case and still falls
  through as documented.
- **Real second key column, not a composite code.** An imported row carries
  `category` and `subcategory` independently. An earlier version of this
  extension packed both into `source_category_code` via
  `to_json({'category': ..., 'subcategory': ...})` — but comparing that
  VARCHAR column against a JSON-typed literal made DuckDB cast the column to
  JSON, and seeded Plaid rows hold bare codes (`INCOME`) that are not valid
  JSON, so the cast raised `ConversionException` on every categorization run
  that touched the bridge with seeded data present. `source_subcategory_code`
  is a real second key column instead: `category` maps to
  `source_category_code` verbatim, `subcategory` maps to
  `source_subcategory_code` (normalized to `''` when absent, because a
  DuckDB primary key rejects NULL; collapsing `''` and NULL to one value
  matches how V054–V056 already treat blank taxonomy text). The write side
  (`CategorySourceMapRepo.upsert`) and the read side
  (`_source_category_bridge_candidates`, via
  `_shared.source_category_bridge_match_predicate`) both key on the two
  columns directly, so there is no serializer to keep in sync.
- **No confidence gate.** Unlike Plaid's ML-classifier confidence, a curated
  mapping row is a deterministic assertion — the same footing as a rule or
  merchant — so every match writes `confidence=1.0`.
- **Row grain, not merge grain.** Reads `prep.int_transactions__matched`
  (row-grain, pre-merge — carries the gold `transaction_id` alongside each
  source row's own `source_type`/`source_origin`/`category`/`subcategory`), not
  `prep.int_transactions__merged` (which resolves one winning value per
  transaction but drops which member contributed it).
- **Schema widening: `V067__add_source_subcategory_code.py`.** Adds
  `source_subcategory_code` and rebuilds the table's primary key (DuckDB
  cannot `ALTER` a primary key), replacing the JSON-encoded composite code
  described above.
- **Schema widening: `V068__key_category_source_map_by_origin.py`.** Adds
  `source_origin` to the primary key by the same rebuild. A `plaid` row
  backfills `source_origin = ''`. An imported mapping written under the old
  key held its origin slug in `source_type` and applied to every row of that
  origin, so it is re-keyed once per source type the raw tables hold for the
  origin. A `plaid` row is also copied to an import whose origin is `plaid`,
  because the old key matched both and cannot say which was meant. A mapping
  whose origin no raw row carries has no source type to take and is dropped;
  its term returns to `pending` if those rows are imported again.

PR1 shipped the engine only (repo write method + orchestrator leg, wired into
`categorize_pending`). PR2 adds the authoring surface:
`CategorizationQueries.list_unmapped_source_terms` enumerates distinct
unmapped `(source_type, source_origin, category, subcategory)` terms — the
decision unit
is the term, not the transaction, since one curated mapping resolves every
row carrying that text — with up to 3 `did_you_mean` suggestions against
active MoneyBin category names; `CategorizationService.resolve_source_term` maps one
term to an existing category or a newly-created one (via `create_category`),
sharing one transaction with the `CategorySourceMapRepo.upsert` write. Both
are exposed as `moneybin categories mappings pending` / `... set`.

In PR2, `set` on an already-mapped term rebound it for later sweeps only:
transactions the earlier mapping had categorized kept that category, because
the sweep fills only uncategorized rows. A mapping now always follows
through — see "Extension: ignoring a term" below. `set` refuses an inactive
target category, since an inactive category takes no new categorizations.

`set` accepts a term only when an imported row carries it — keyed through the
sweep's own `source_category_bridge_match_predicate`, so it accepts exactly
the terms the sweep can apply — or when the term is already mapped, so a
mapping outlives a reverted import and can still be changed. Anything else is
refused with `mutation_not_found` instead of being stored as a mapping that
never matches. The term carries no length cap: imports bound none of its
parts, and a value that must already exist in the database is bounded by it.

`pending` reports each term's `source_type`. `set` takes it as an optional
argument: omitted, it is derived from the imported rows and mappings that
carry the rest of the term, and when several types carry it the write is
refused with `mutation_ambiguous` and the candidate types, never guessed.
`set` accepts a blank `source_origin`, because an import whose account label
slugs to nothing carries one, and refuses `source_type = 'plaid'`: provider
vocabularies are not curated through this surface.

PR2 was CLI-only. The MCP surface extends two existing tools instead of
adding one; see "Extension: MCP surface and removal" below. A mapping is a
translation of a source's label, not a pattern rule. It reads the category
the source attached rather than the transaction's own text, and it writes at
`provider_native` rank, so every rule and merchant mapping outranks it. That
is why it sits with merchant items in `taxonomy_set` and not in
`transactions_categorize_rules_set`.

## Extension: ignoring a term

Some source terms carry no category worth keeping — an exporter's own
`Uncategorized`, or a provider code whose shipped translation is wrong for
one user. Ignoring is modelled as a translation to nothing, not as a second
kind of row.

- **A NULL `category_id` is the ignored state.** `app.category_source_map`
  stores the term under its ordinary key with no category
  (`V070__allow_ignored_category_source_mapping.py` drops the column's
  `NOT NULL` in place; `category_id` is outside the primary key, so no
  rebuild). The term is *known*: the bridge holds a row for it, so it leaves
  `categories mappings pending` and is not counted by the `plaid_unmapped`
  coverage stat. It *categorizes nothing*: every sweep resolves a category
  through `core.dim_categories`, and there is none to resolve.
- **A user row overrides a seed row, ignored or not.** The view's anti-join
  already drops a seed row whose key an `app` row holds, so an ignored user
  row for `('plaid', '', <code>, '')` switches off the shipped translation
  for that code. No new precedence rule was needed.
- **No Plaid fallback past an ignored code.** See "Two-tier" above: the
  ignored detailed row is ranked before it is tested for a category, so the
  primary code never takes its place. An ignored *primary* code leaves a
  mapped detailed code working, since detailed outranks it.
- **An ignored imported term abstains.** When one transaction has two
  imported members with different terms, ignoring one leaves the other's
  mapping free to categorize it. The no-fallback rule is specific to a
  provider's two codes for one transaction.
- **`categories mappings set --ignore`** writes the ignored state. It is
  mutually exclusive with `--into` and `--new`; passing none or more than one
  exits 2 with `mutation_invalid_input`. Mapping an ignored term later, with
  `--into` or `--new`, is how it is un-ignored.

### A mapping always follows through

`set` no longer waits for the next sweep, and a changed mapping no longer
leaves history behind:

1. In the transaction that writes the mapping, when the term was mapped to a
   *different* category before, the categorizations that mapping produced are
   removed (`TransactionCategoriesRepo.delete_provider_native`, one
   `category.clear` audit row each, under the caller's actor).
2. After the commit, `categorize_pending` runs.

`app.transaction_categories` records no source term, so "produced by this
term" is derived: an imported row of the transaction carries the term (the
sweep's own match predicate), and the categorization holds the mapping's
previous `category_id`, the term's `source_type`, and
`categorized_by = 'provider_native'`. A categorization made by hand, by rule,
or by merchant fails the last test and is never touched. One made by a
different term fails the first, with one exception: a merged transaction
whose imported members share a source type and carry two terms mapped to the
same category. Both
terms pass every test for that one row, so changing either mapping withdraws
it, whichever term produced it. The sweep that follows recreates it from the
term still mapped, so the transaction ends in the right category. The cost is
bookkeeping: `recategorized` counts that row, and the audit log holds a
`category.clear` and a `category.set` for a categorization that did not
change.

The receipt reports two disjoint counts, as `categorized` and `recategorized`
in `--output json`:

- **categorized** — transactions the term newly categorized in this sweep.
- **recategorized** — transactions whose earlier categorization from this
  term was withdrawn and re-evaluated. After a remap they hold the new
  category; after `--ignore` they are uncategorized again unless another
  signal claimed them.

Setting a term to the category it already has withdraws nothing. The sweep
runs after the commit, so a sweep failure leaves the mapping stored and the
withdrawn rows the sweep had not yet reached pending for the next sweep, as
`create_rules`' reapply does. Passes that finished before the failure keep
their writes.
`set` then
fails with `refresh_categorize_failed`: the message states that the mapping
is stored and how many categorizations were withdrawn, and the hint names
`moneybin refresh --step categorize`, which runs the same sweep and finishes
the change. The original exception is chained, not shown.

**Known limit: another term's categorization is not displaced.** The sweep
only considers transactions with no categorization, and withdrawal removes
only what this term's previous mapping produced. So when a merged transaction
has two imported members carrying different terms, the term mapped first
keeps the transaction even if the second term's member has the higher source
priority and is mapped (or un-ignored) later. The result depends on the order
the two terms were mapped, where a sweep from scratch would pick the
higher-priority member. This predates follow-through and is not changed by
it; it needs two imports of one real transaction from different exporters.

**Not delivered: a path to curate a provider code.** The engine honours an
ignored Plaid row, and `CategorySourceMapRepo.upsert` writes one, but `set`,
`remove`, and the MCP `source_category` item all refuse
`source_type = 'plaid'`. Admitting provider codes needs `code_level`
(detailed or primary) on the write and term validation against
`plaid_category` rather than `category`, so it is a separate change.

## Extension: MCP surface and removal

The curation surface reaches MCP through two existing tools, and both
surfaces gain removal.

- **`reviews(kind="source_categories")`.** `status="pending"` lists the
  unmapped terms `categories mappings pending` lists, one row per term with
  `transaction_count` and `suggestions`. `status="history"` lists the curated
  imported mappings from `app.category_source_map`, provider rows excluded:
  `target_state` is `present` (with the MoneyBin `category_id`, `category`,
  and `subcategory`) or `ignored`. Each row's `decision_id` is the mapping's
  composite audit target, `source_type:source_origin:code:subcode`. Pages
  order by the term itself, `(source_type, source_origin,
  source_category_code, source_subcategory_code)`, because the pending count
  changes while a cursor is live. The term fields are named as
  `taxonomy_set` takes them, so a row's `details` is the item's term. Both
  statuses carry the `taxonomy_set` action: a mapped term stays editable.
- **A `source_category` item in `taxonomy_set`.** The term is `source_type`
  (optional, derived as `set` derives it), `source_origin`,
  `source_category_code`, and `source_subcategory_code`. `state="present"`
  takes exactly one of `category_id` or `category`/`subcategory`. By name, it
  resolves against existing categories and those the same batch creates, so
  one batch can create a category and map a term to it. `state="ignored"` and
  `state="absent"` take no category. The term passes the same checks `set`
  applies: blank parts, `plaid`, and a term no import carries and no mapping
  holds are refused. A missing, inactive, or same-batch-removed category is
  refused with `taxonomy_category_not_found`, so it reads apart from an
  unknown term's `mutation_not_found`.
- **`absent` removes the mapping**, through `categories mappings remove` on
  the CLI. The row is deleted with a `category_source_map.delete` audit, and
  the `provider_native` categorizations the mapping produced are withdrawn as
  a changed mapping's are; an ignored term produced none. The term returns to
  pending. An unmapped term is a no-op in a `taxonomy_set` batch and a
  `mutation_not_found` refusal from `remove`.
- **One write path.** `MatchApplier.write_source_term` stores, ignores, or
  deletes one validated term inside its caller's transaction and withdraws
  what the previous mapping produced. `set`, `remove`, and the batch all call
  it. The batch applies source-category items after the categories it creates
  and before the categories it deletes, inside its one transaction, then runs
  one `categorize_pending` sweep after the commit. Each changed item's result
  carries `categorized` and `recategorized`, as the CLI receipt does; other
  kinds report them as null. A sweep failure raises
  `refresh_categorize_failed` with the batch already committed, as `set` does.
- **Confirmation.** `absent` on a mapped term plans a `delete`, which is the
  hard delete `taxonomy_set` confirms, the same as removing a merchant
  mapping. Mapping, re-mapping, and ignoring are not confirmed: they withdraw
  only `provider_native` rows the sweep recomputes, and
  `system_audit_undo(operation_id=...)` reverses the batch's audited writes.

## Extension: retiring the pass-through

The last arm of `core.fct_transactions`' category fallback is gone: the column
is `COALESCE(dc.category, c.category)`, so only a MoneyBin categorization
reaches it. A source's own category text is an input to this bridge and
nothing else. It becomes a category when a mapping translates it, at
`provider_native` rank, and until then the row is uncategorized and in the
queue. An exact name match earns no exception: `Groceries` in a CSV column
stays unmapped until a mapping says it means MoneyBin's `Groceries`, and
`categories mappings pending` offers that category among its suggestions.

- **One predicate for "uncategorized".** With the fallback gone, a non-NULL
  `category` always has an `app.transaction_categories` row behind it.
  `transactions list --uncategorized` moves from `categorized_by IS NULL`
  onto the queue's own `is_categorizable AND category IS NULL`, through
  `TransactionService.get(uncategorized_only=...)`. The listing, the
  queue, and every coverage figure now count the same rows, which closes the
  split MB-155 left in place. The flag also stops listing transfer legs and
  rows on archived or unresolved accounts, which the queue never offered.
- **No `source_supplied` bucket.** `categorize stats` reported text-only rows
  in a reporting bucket of their own, since no `categorized_by` described
  them. No row can take that shape now, so the bucket is gone and the
  breakdown joins `app.transaction_categories` with an inner join. A mapped
  term's rows count under `provider_native`.
- **The source text stays readable as evidence.** `prep.int_transactions__merged`
  still carries `category` and `subcategory` from the winning source row, and
  `prep.int_transactions__matched` carries each source row's own, which is
  what the sweep and `pending` read. No core column was added.
- **Consumers that changed nothing.** The queue, coverage, the doctor's
  `categorization_coverage` check, and the review surfaces already read
  `is_categorizable AND category IS NULL` through
  `CategorizationQueries.coverage` (MB-155). The report models
  (`spending_trend`, `cash_flow`, `large_transactions`, `merchant_activity`)
  and `core.fct_transaction_lines` are views over `category` that already
  treat NULL as uncategorized, so they group a formerly passed-through row
  under the uncategorized bucket until its term is mapped. The CLI's
  `Uncategorized` placeholder now stands for exactly that population.
- **No backfill.** A term already mapped categorized its rows when the
  mapping was written, because the sweep's pending set reads
  `app.transaction_categories`, not `category`. An unmapped term's rows read
  as uncategorized from the next query on, since the fact is a view, and the
  term is in `pending`.
- **Manual entry is unaffected.** `transactions create` writes its category
  through `app.transaction_categories` at `user` rank, which `c.category`
  still carries.

## Reverse-lookup contract

The `core.bridge_category_source_map` view **is** the contract the
provider-native categorizer consumes. Given a transaction's `(source_type,
detailed, primary)`, it returns exactly one `category_id` (detailed
preferred, else primary) or nothing — and nothing when the preferred row is
ignored. No Python resolver ships in this PR —
M1U's `apply_plaid_categories`
(`src/moneybin/services/categorization/orchestrator.py`) is that resolver;
see [`categorization-source-model.md`](categorization-source-model.md).

## Verified-taxonomy reconciliation (curation)

The migration seeds `seeds.category_source_map` by re-deriving each mapping
against Plaid's published PFC taxonomy, not by copying `plaid_detailed`
verbatim. Rules:

- **Every seeded code must exist in the published taxonomy** for its
  `source_taxonomy_version`. Implementation re-fetches the taxonomy CSV and
  fails the seed build on any unknown code.
- **Fix the 5 invalid tags:** `INCOME_OTHER` → `INCOME_OTHER_INCOME`; split
  `MEDICAL_DENTISTS_AND_OPTOMETRISTS` into the real `MEDICAL_DENTAL_CARE`
  (Dental), `MEDICAL_EYE_CARE` (Vision), `MEDICAL_PRIMARY_CARE` (Doctor) —
  this **dissolves** that 3-way fan-out; map both `HSG-ELC`/`HSG-GAS` to the
  combined `RENT_AND_UTILITIES_GAS_AND_ELECTRICITY`; `OTHER`-tagged
  categories get **no** row (no Plaid basis).
- **Formalize the 16 primary-level mappings** as `code_level = 'primary'`
  rows for the MoneyBin top-level categories.
- **Canonical selection for genuine fan-out** (multiple MoneyBin categories
  legitimately match one code that has no finer Plaid code): choose the
  category whose semantics match the code's own granularity; MoneyBin-finer
  subcategories the provider cannot distinguish get **no** row. The choice is
  a curated data row, reviewable in the seed.
- **Coverage gap (29 codes):** the detailed codes still unmapped after the
  re-derivation (of 104 total) are recorded as an axis-2 follow-up; unmapped
  codes fall through. A coverage query (source codes with no row) is **deferred
  to Tier-2b** — see "Deferred to Tier-2b" below. Resolved: the axis-2 pass
  ([`category-taxonomy-audit.md`](category-taxonomy-audit.md), M1W) triaged
  all 29 — added 6 as genuinely-distinct finer categories, rolled 23 up to
  their primary under a documented orphan/roll-up allowlist — and shipped the
  coverage query as an enumerated test
  (`tests/moneybin/test_seeds/test_category_source_map_seed.py::test_coverage_report_matches_intentional_rollups`).

The row-by-row curation table is produced in the implementation plan.

## `dim_categories` transition

**Hard-cut `plaid_detailed`** (pre-launch — the cheapest moment for a
one-way-door core-schema change). Remove it from every definition and
consumer in the same PR: `src/moneybin/sqlmesh/models/core/dim_categories.sql`,
`src/moneybin/sqlmesh/models/seeds/categories.sql`, `src/moneybin/seeds.py`
(`refresh_views` + `_ensure_seed_tables_exist` — the Python bootstrap twin),
`src/moneybin/services/categorization/queries.py`,
`src/moneybin/privacy/taxonomy.py`, `src/moneybin/privacy/payloads/categories.py`,
`tests/moneybin/db_helpers.py`, and the `plaid_detailed` reference in
`src/moneybin/tables.py`. Add `TableRef` constants for the three new tables.
CHANGELOG under `Changed`/`Removed`.

## Migration

A single forward migration, `V032__add_category_source_map_and_class.py`:

- Create `app.category_source_map` (schema DDL + `app_category_source_map.sql`).
- `ALTER TABLE app.user_categories ADD COLUMN class VARCHAR` (default
  `'expense'`; backfill existing rows).
- Drop `plaid_detailed` from the resolved views (rebuilt by `refresh_views`).

Seed data (`seeds.category_source_map`, `seeds.categories.class`) is SQLMesh
seed content, not migration DDL. Tested against **populated** fixtures (≥3
rows, idempotent, wrapped in the runner's `BEGIN`/`COMMIT`) per
`.claude/rules/database.md` migration realism. Step detail logs at `debug`.

## Observability

Per the app-code-touches-metrics rule, the `app.category_source_map` write
path (rows added / updated / removed) gets counters in
`src/moneybin/metrics/registry.py`, mirroring existing `app.*` writers — this
lands with the override writer itself. MB-180 PR2's curation writer records
`moneybin_category_source_mapping_outcomes_total{outcome}` — `added`,
`updated`, `removed`, or `refused` — after its transaction commits.
`remove` and a `taxonomy_set` batch record the same outcomes; a refused batch
records none, since its refusal may come from any item kind. Every write also increments the generic
`app_mutation_audit_emitted_total{action="category_source_map.upsert"}`. The coverage query
(source codes with no bridge row) shipped as observability with its first
consumer as planned — [`category-taxonomy-audit.md`](category-taxonomy-audit.md)
(M1W), not the categorizer.

## Scope

### MCP taxonomy boundary

Agents read the canonical category and merchant catalog through
`taxonomy(view="categories")` or `taxonomy(view="merchants")`. They declare
category or merchant target state through `taxonomy_set(items=[...])`; each
item is discriminated by `kind` and `state`. The seeded provider-code rows
remain an internal categorization input, not a separate MCP mutation surface.
User-authored rows for imported vocabulary (MB-180) get no separate surface
either: they are a `source_category` item in the same `taxonomy_set` batch.

**In scope (this PR / M1V):** the three tables + view + two-tier contract;
the `class` column on the category dim (available on `core.dim_categories`
and the dict-based `get_active_categories()`); verified-taxonomy
re-derivation of the seed (fix the 5 invalid tags, formalize the 16 primary
rows); hard-cut `plaid_detailed`; migration (`V032`); `TableRef` constants;
spec + `INDEX.md` + `docs/roadmap.md` + CHANGELOG updates.

**Out of scope (deferred):**

- The Tier-2b categorizer itself — shipped as
  [`categorization-source-model.md`](categorization-source-model.md) (M1U),
  whose `apply_plaid_categories` is built on this view.
- **Axis-2 taxonomy content**: comprehensive / accounting-aligned expansion,
  the 29-code coverage-gap backfill, an `irs_schedule_c_line` crosswalk,
  de-duplicating redundant categories (e.g. `HSG-MTG` vs `LNP-MTG` Mortgage),
  and auditing whether the finer MoneyBin subcategories should exist. Each is
  purely additive on top of this bridge; gets its own increment and design.
  Shipped as [`category-taxonomy-audit.md`](category-taxonomy-audit.md)
  (M1W) — the coverage-gap backfill, mortgage-duplicate resolution, and
  `class` reconciliation are done; the IRS Schedule C crosswalk remains
  deferred to the `us_tax` package (M2M).
- ~~Map-to-null suppression of a seed mapping.~~ Delivered in the data model
  and the sweeps — see "Extension: ignoring a term"; the CLI path for a
  provider code is still open.
- `parent_id` N-level nesting; promoting `source_taxonomy_version` into the
  primary key.
- See "Deferred to Tier-2b" immediately below for the three items pushed to
  the next increment by explicit decision.

### Deferred to Tier-2b

Three items were deliberately pushed past this PR — each lands with the
consumer that needs it, rather than speculatively here:

1. **Coverage query** (source codes with no bridge row). Landed with
   [`category-taxonomy-audit.md`](category-taxonomy-audit.md) (M1W), not the
   Tier-2b categorizer as originally planned — M1W's enumerated
   coverage-report test was the first real consumer.
2. **Typed-payload `class` exposure.** `class` is already available on
   `core.dim_categories` and on the dict-based `get_active_categories()`
   (`"class"` key, `src/moneybin/services/categorization/queries.py`). The
   typed `CategoryRow` field (`src/moneybin/privacy/payloads/categories.py`)
   is still not added — M1U's categorizer shipped without needing it on the
   typed path, so this remains open for whichever future consumer needs it.
3. **Write-path metrics** for `app.category_source_map`. Landed with the
   MB-180 PR2 curation writer — see Observability above.

## Coordination

Landed **before** the parked `feat/plaid-pfc-categorizer` branch, as planned.
That work merged `main`, picked up `core.bridge_category_source_map`, and
rebuilt its categorizer on the reverse-lookup contract instead of joining
`plaid_detailed` — it shipped as
[`categorization-source-model.md`](categorization-source-model.md) (M1U).

## Open questions

- ~~Confirm the exact next migration number against `main` at
  implementation.~~ Resolved: `V032`.
- ~~The two-tier `ORDER BY code_level` lookup assumes the caller passes both
  detailed and primary; confirm the Plaid extractor surfaces both on
  `prep`/`raw` transactions before the categorizer consumes the view.~~
  Resolved: M1U's `apply_plaid_categories` reads both
  `category_detailed` and `plaid_category` off
  `prep.int_transactions__merged` and QUALIFYs to one row per transaction,
  detailed preferred.
