# Feature: Queryable Internal Schemas

## Status
implemented

## Milestone
M2O. Phase 1 (`reports.*`) and Phase 2 (`raw`/`prep`) both implemented.

> **Amended: no value-shape masking.** Phase 2 first shipped with a scan that
> masked SSN shapes and long digit runs in undeclared `raw`/`prep` columns. It
> was removed: it missed short and separated numbers, hid ordinary ids, and
> decided by appearance what a declaration or a consent should decide. Masking
> follows declarations only, and rows stored from a PDF are gated on consent.

## Type
Feature — extends the `sql_query` surface. Builds on the declared-class
pattern established by [ADR-013](../decisions/013-report-classification-declared.md)
and the `CLASSIFICATION` registry from `privacy-data-classification.md`.

## Goal
Let `sql_query` (and its CLI twin `moneybin sql query`) read `reports`,
`raw`, and `prep` — not just `core`/`app` — **without weakening the
account-number masking guarantee**. The tool becomes the power tool it's
meant to be: agents query curated report views, inspect seed data, and
debug the ingestion pipeline through the same privacy-safe surface, with
strong guidance to prefer `core`/`app` for everything else.

Masking stays sound because every queryable column resolves to a
`DataClass` by a **declared** source — the `CLASSIFICATION` registry
(`core`/`app`), each report's `@report(classes=…)` map (`reports`), or a
short CRITICAL-column declaration for `raw`/`prep`. An undeclared `raw`/`prep`
column is `INTERNAL` and returned as stored.

> **Design correction (why not lineage-derivation).** An earlier draft of
> this spec proposed *deriving* internal-schema classes automatically via
> the `sql_lineage` graph, "self-maintaining, no hand-authored registry."
> [ADR-013](../decisions/013-report-classification-declared.md) already
> rejected exactly that. As a current runtime invariant, ten SQLMesh report views back ten report routes:
> SQLMesh deploys every `kind VIEW` model as `SELECT * FROM
> <internal physical table>`, so runtime lineage classifies the pointer,
> not the logic, and CRITICAL columns **leak in the clear**; and lineage
> answers "where from," not "how sensitive," so it over-classifies derived
> columns anyway. `prep` is 100% `kind VIEW` and several `core` models are
> too, so derivation is defeated across the internal schemas. The sound,
> already-shipped answer is **declared** classes; lineage stays what
> ADR-013 scoped it to — propagating declared `core`/`app` base classes
> through an arbitrary query that reads those schemas directly.

## Background & Motivation

### The fence this spec removed
Before M2O, `sql_query` refused any schema outside `core`/`app`
(`ALLOWED_QUERY_SCHEMAS` in `privacy/sql_query.py`). The reason was
sound: CRITICAL columns (account/routing numbers) are masked by
resolving each output column's `DataClass`, and only `core`/`app` were in
the `CLASSIFICATION` registry. An unclassified-schema query hit
`_conservative_floor`'s `AGGREGATE` default (unmasked) and would have
returned account numbers in the clear.

### Two problems the fence created

1. **A broken contract on seed data.** The gsheet and PDF importers ship
   a `seed` adapter whose purpose is a "catch-all escape hatch → JSON
   storage + auto-generated typed views **queryable via SQL/MCP**"
   (`connect-gsheet.md`; the PDF seed path in `smart-import-pdf.md` reuses
   it). Seed data is **terminal at `raw` by design** — reference data (a
   manual budget, a lookup table), not transactions, so it correctly
   never flows to `core`. The schema catalog already advertised these
   views (`_gsheet_seed_views` / `_pdf_seed_views` in
   `schema_catalog.py`) plus the `beyond_the_interface` pointer — and
   `sql_query` then refused to serve them. The only way to query a seed
   view was the unmasked operator CLI (`moneybin db query`), not the
   agent surface the adapter was built for.

   > Seed data staying in `raw` is **correct**, not a pipeline bug. Only
   > the `transactions` adapter reaches `core`; the `seed` adapter is
   > terminal by design. A *transactions* sheet that failed to land in
   > `core` would be a separate defect — out of scope here.

2. **Recurring debugging friction.** Diagnosing an import or transform
   issue means inspecting `raw`/`prep`, which the agent surface could not
   do (only `DESCRIBE`), forcing a drop to the operator CLI.

### Curated reports weren't queryable either
`reports.*` views already carried declared privacy classes (ADR-013) and
backed entries in the `reports` catalog, but `sql_query` refused the
`reports` schema — so an agent could not join a report against `core` or
filter it ad hoc. Phase 1 closed that; Phase 2 closed the other two.

## Design

### Classification, by declared source

| Data | How its columns get a `DataClass` |
|---|---|
| `core` / `app` | The `CLASSIFICATION` registry (unchanged source of truth) |
| `reports.*` | Each report's **declared** `@report(classes=…)` map (ADR-013), reused as-is |
| `raw` / `prep` fixed tables | A **short CRITICAL-column declaration** (account/routing numbers); all else → `INTERNAL`, returned as stored |
| Google Sheets rows (`raw.gsheet_<alias>`) | No per-column declaration → returned as stored |
| Rows stored from a PDF (`raw.pdf_seeds`, `raw.pdf_<alias>`) | Returned as stored, and over MCP only under a remembered PDF consent ([`pdf-disclosure-consent.md`](pdf-disclosure-consent.md) §5) |
| Anything else unclassified in `raw`/`prep` | `INTERNAL`, returned as stored |

The uniform mechanism is **declaration**, not derivation. No value is masked for what it looks like.

```mermaid
flowchart TD
    Q["sql_query — arbitrary read of<br/>core / app / reports / raw / prep"] --> R{column's declared class?}
    R -->|"core/app: CLASSIFICATION"| M[resolve + mask CRITICAL]
    R -->|"reports: @report classes"| M
    R -->|"raw/prep: CRITICAL decl"| M
    R -->|"no declaration"| F["returned as stored<br/>(PDF rows: consent first)"]
    M --> O[redacted rows]
    F --> O
```

### Detailed design

**D1 — Widen the queryable-schema gate.** `ALLOWED_QUERY_SCHEMAS` grows
from `{core, app}` to `{core, app, reports, raw, prep}`. `meta` and
`seeds` stay fenced (no consumer need surfaced).

**D2 — Widen the lineage snapshot.** `get_current_schema_snapshot`
currently queries `duckdb_columns() WHERE schema_name IN ('core','app')`.
Extend to include `reports`, `raw`, `prep` so sqlglot can qualify and
star-expand queries against them. (For `reports`/`prep` views this reads
the *pointer* columns, which is all we need — classification comes from
the declared maps, not from expanding the view body.)

**D3 — Resolve `reports.*` columns via declared report classes.** When a
column resolves to a `reports.*` table, look its class up in that
report's declared `classes` map (via
`moneybin.reports._framework.registry` / `ReportSpec.classes`) instead of
the `CLASSIFICATION` registry. The report completeness contract (ADR-013,
enforced by `tests/scenarios/test_reports_classification.py`) guarantees
every deployed report column is declared, so no `reports` column reaches
the floor at runtime.

**D4 — Declare CRITICAL columns for fixed `raw`/`prep` tables.** Add the
account/routing-bearing columns of the known, loader/model-defined
`raw`/`prep` tables to a declaration (extending `CLASSIFICATION`, or a
sibling `raw`/`prep` map). This is a short, high-value list — not a full
per-column registry — chosen because the only property `sql_query`
protects is CRITICAL masking. Everything else in `raw`/`prep` is returned as stored (D5).

**D5 — Undeclared columns pass through.** An undeclared `raw`/`prep` column
resolves to `INTERNAL` (LOW). `core`/`app` keep their fail-closed fallback, and
an output column lineage cannot resolve still masks whole. The two kinds of
seed rows differ by who chose to share them:

- A person connects a Google Sheet deliberately, so its rows are readable.
- Rows stored from a PDF are document content. `execute_sql_query` refuses a
  query that reads them unless its caller allows it: the CLI does, and the MCP
  tools do when the host has a remembered PDF consent.

**D6 — Steer toward `core`/`app`.** Update the `sql_query` tool
description, the `beyond_the_interface` note, and `actions[]` hints:
prefer `core`/`app`; reach into `reports`/`raw`/`prep` for report joins,
seed inspection, and pipeline debugging. Positioning only — the full
surface stays queryable.

### Out of scope (this spec)
- **Full per-column `raw`/`prep` declaration**, **per-seed detect-time
  class declaration via `import_confirm`**, and **ADR-013's build-time
  "lineage-as-recommendation" engine** — deferred to a dedicated privacy
  pass. v1 relies on CRITICAL declarations.
- `meta` and `seeds` schemas — stay fenced.
- **Extension/package-contributed report classes.** `reports_class_map`
  covers the in-tree `ALL_REPORTS` runners plus the transitional bridge. The
  framework's `discover_reports()` scanner (for package `@report` runners) is
  not wired into the live server yet; when it is (M2M), it MUST feed
  `reports_class_map` so package reports' declared classes are covered —
  otherwise a package report with an undeclared CRITICAL column would leak via
  the unmasked fallback. The deployed-view completeness test is the backstop
  until then.
- Write access to internal schemas — never; `sql_query` stays read-only.
- The read-only / file-access safety gate (`validate_read_only_query`) is
  unchanged — this spec touches *which schemas* are queryable, never
  *what statements* are allowed.
- Fixing a *transactions*-adapter sheet that fails to reach `core`.

## Phased build

1. **Phase 1 — `reports.*` exposure.** D1 (reports), D2 (reports), D3.
   Reuses ADR-013's declared classes; the lowest-risk schema and the
   proof of the gate + declared-resolution path. Ships report
   queryability (join reports against `core`, ad-hoc filters).
2. **Phase 2 — `raw`/`prep` exposure.** D1 (raw/prep), D2 (raw/prep), D4
   (CRITICAL declarations), D5 (undeclared columns), D6 (steering).
   Delivers pipeline-debugging inspection and seed-view queryability.

Each phase is independently shippable and testable. Both have shipped.

## Privacy posture (one-way-door analysis)

Changing `sql_query`'s queryable schemas is a one-way door. It is handled
by **preserving** the account-number property, not trading it:

- `reports` columns are fully declared (ADR-013) — masking is as sound as
  the typed report tools today.
- `raw`/`prep` CRITICAL columns are declared (D4) — 71 columns across 34
  tables; everything else is returned as stored (D5). A column built to hold an account
  identifier must therefore be declared, and
  `tests/moneybin/test_privacy/test_prep_identifier_columns_declared.py` fails
  when a `prep` model projects one undeclared.
- Pre-launch posture: iterate freely on the exact declarations; lock at the launch trigger.

### Tier reporting, and the consent gate that will read it

`sql_lineage._combined_class` reports `Tier.LOW` for an undeclared `raw`/`prep`
column, because nothing states what it holds. No general consent gate reads that
tier today. Whoever implements one must decide what an undeclared column's tier
means to it rather than inherit this by default.

## Amendments to existing specs
- **`privacy-data-classification.md`** — its scope note ("the registry
  covers every column in `core.*` and `app.*`") is unchanged for
  `core`/`app`, but the *queryable* surface now also includes `reports`
  (declared per ADR-013) and `raw`/`prep` (CRITICAL-declared). The `core`/`app` completeness
  test is untouched.
- No ADR needed: this **applies** the ADR-013 declared-class pattern to a
  new surface rather than establishing a new one.

## Testing
- `sql_query` against `reports.*` masks CRITICAL exactly as the typed
  report tools do; a query that reads `account_id` from a report returns
  it masked.
- `sql_query` against `raw`/`prep` masks declared CRITICAL columns, through lineage too; an account-shaped value in
  an undeclared seed-view column comes back as stored.
- Gate: `meta`/`seeds` still refused; write statements still refused.
- Steering: tool description / `beyond_the_interface` / `actions[]` assert
  the prefer-`core`/`app` guidance.
- Scenario coverage (`make test-scenarios`) for the widened surface, since
  it's a data-shape/privacy change:
  `tests/scenarios/test_sql_query_internal_schemas.py` connects a seed sheet
  through `GSheetConnectionService`, so the `raw.gsheet_<alias>` view it
  queries is minted by the code path a real pull uses, and asserts one row of seven columns, account- and SSN-shaped values included, comes
  back as stored. `tests/moneybin/test_mcp/test_pdf_row_consent.py` covers the
  PDF gate.

## Resolved questions
- ~~**Floor representation**~~ — moot; there is no floor. A saved report whose
  stored map still holds the retired class name `floored` loads it as
  `INTERNAL` (`DataClass._missing_`), and `DERIVATION_VERSION` re-derives it.
- ~~**`raw`/`prep` CRITICAL list source**~~ — a sibling map,
  `privacy/taxonomy.py::INTERNAL_CRITICAL`, keyed the same
  `(schema, table) → {column: DataClass}` way as `CLASSIFICATION`.
  Extending `CLASSIFICATION` would have pulled every `raw`/`prep` table
  into its completeness test, which requires a class for *every* column —
  the full per-column registry this spec explicitly defers.
  `sql_lineage._class_of_key` consults `CLASSIFICATION` first, then the sibling map, then answers `INTERNAL`.
- ~~**Exact address (M2O)** — reconcile with the roadmap taxonomy.~~
  Resolved: `docs/roadmap.md` carries an **M2O** row (both phases shipped).

### Saved reports may read `raw`/`prep`

A durable report saved through `reports create` reads the same five schemas
`sql_query` does: `reports/_framework/derive.py::SAVE_SCHEMAS` equals
`ALLOWED_QUERY_SCHEMAS`, asserted as equality against the live constant so
the two cannot drift. `reports-dynamic.md` deferred this question under
`SAVE_SCHEMAS`; M2O.2 answers it yes, on three grounds:

1. **The same rules apply at execution.** A saved report masks by the same
   declarations, and one over `raw.pdf_*` needs the same PDF consent, so it cannot
   serve a value the ad-hoc surface would have withheld.
2. **A second, independent allowlist governs graduation.**
   `report_materialization.DERIVABLE_UPSTREAM_SCHEMAS` stays `{core, app}`,
   so a saved `raw`/`prep` report runs but can never become a materialized
   `reports.*` view. `reports explain` reports the blocker by name.
3. **Refusing the save would not have protected anything** an agent could
   not already read through `sql_query` in one call.

The save response names columns masked whole in `unresolved_columns`. That is a
note, never a gate.
