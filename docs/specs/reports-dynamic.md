# Dynamic Reports — The Ask→Save→Verify Loop

> Child spec of [`reports-overview.md`](reports-overview.md) (milestone **M2P.2**).
> Status: implemented
> Type: Feature
> Last updated: 2026-12-25 — saved reports now run against the masked views
> `sql_query` uses. The stored class map, drift key, and `reports reclassify`
> that R2, R3, R4, and R5 first specified are gone (R4 says why).
> Companions: [`reports-foundation.md`](reports-foundation.md) (M2P.1, the
> contract this builds on), [`app-integrity-invariant.md`](app-integrity-invariant.md)
> (Invariant 10), [`queryable-internal-schemas.md`](queryable-internal-schemas.md)
> (the `sql_query` surface this is built over),
> [`privacy-data-classification.md`](privacy-data-classification.md),
> [ADR-013](../decisions/013-report-classification-declared.md).

## Goal

Let a question become a durable report without leaving the conversation. Ask
something, get an answer, save it — and the saved thing is a report in every
sense that a shipped report is one: same envelope, same privacy path, same
provenance.

M2P.1 made the `reports.*` surface honest; this spec makes the report primitive
reachable at runtime. Roadmap item **M2I** ("show me the SQL" report lineage)
lands here as R6.

## Non-goals

- **Precomputation.** A dynamic report is evaluated at query time, always. It
  is not in the SQLMesh graph and cannot be `kind FULL`. Promotion is M2P.3.
- **Sharing or installing** a saved report. Also M2P.3.
- **Parameter inference.** Parameters are declared, never guessed from SQL.
  See [R8](#r8--parameters-bind-by-name) for how they bind.

## The one architectural claim

`ReportSpec` is already the sole contract. `run_report`
(`_framework/execute.py:186`), `build_cli_command`
(`_framework/cli_register.py:62`), and the catalog projections
`catalog_to_payload` / `result_to_payload` (`_framework/catalog.py:247,254`)
consume the frozen dataclass and never touch the `@report` decorator — verified
against the current code. There is no per-report tool factory to name here: the
MCP path is one generic dispatcher (`register_generic_reports_tool`,
`_framework/registry.py:85`) registering the single `reports` tool, which is
what makes [R5](#r5--one-access-path-three-tiers-behind-it)'s tier parity fall
out for free. So dynamic reports need **a second constructor, not a second
pattern**:

```mermaid
flowchart LR
    D["@report decorator<br/>(built-in / extension)"] --> S["ReportSpec"]
    R["app.user_reports row<br/>(user-created)"] --> S
    S --> X["execute_catalog_report<br/>→ redact_catalog_execution → envelope"]
```

Everything downstream of `ReportSpec` is shared by all three tiers, and R7 makes
that a test rather than an intention. One step differs inside it: a packaged
report's rows are masked by its declared classes, while a saved report's SQL runs
against views that already hide account numbers (R4).

One field needs widening. `ReportSpec.view: TableRef` is required, and a dynamic
report has no `reports.*` view backing it, so `view` becomes `TableRef | None`
with `None` meaning "not graph-backed." The field has **two** readers, not one:

- `reports_class_map()` keys on `(spec.view.schema, spec.view.name)` and skips
  `None`. It iterates the static `ALL_REPORTS` today, so nothing breaks — but
  the skip is required before any code path feeds it a synthesized spec.
- `exports/service.py` reads it into `PreparedTable.source`, which lands in the
  on-disk artifact as `manifest.tables[].source`. That field widens to nullable
  and emits `null` for a view-less report. The pre-existing fallback would have
  written `reports.<name>` — a view that does not exist — into the manifest, so
  the export path had to be decided rather than left to a default. Nothing is
  lost: the receipt's `lineage` already carries every upstream table.
  `export.md` §"Artifact manifest" states the reader contract.

The export path becomes reachable in the same milestone: `export report <id>`
resolves through `catalog.resolve()`, and R5 registers saved reports in that
catalog, so a saved report is exportable by construction.

### Why `@report` still exists

Recorded because "collapse both modes into `app.user_reports`" is a reasonable
thing for a future contributor to propose. A decorated runner buys four things
a stored row structurally cannot:

1. **Distribution.** A runner is a file: it ships via pip, gets reviewed, diffs
   in git. A row lives in one local DuckDB and cannot be installed by anyone.
2. **Conditional SQL assembly.** `large_transactions` validates `anomaly`
   against `LARGE_TXN_ANOMALIES` and appends `WHERE` clauses conditionally.
   Expressing that as data requires a template language — code, reinvented.
3. **CI-verifiable classes.** M2P.1 checks each declared map against SQLMesh
   model source in CI. A stored row has no repo artifact to verify against.
4. **Graph membership.** `view=TableRef` is what makes a report eligible to
   become `kind FULL` and to participate in scheduled refresh.

The inverse collapse is a non-starter: a decorator needs a module import and a
SQLMesh view at build time, so it cannot express runtime creation.

## Requirements

### R1 — `app.user_reports` and its repo

New protected `app.*` table, paired per convention across
`src/moneybin/sql/schema/app_user_reports.sql` and
`src/moneybin/sql/migrations/V045__create_app_user_reports.py`. `V045` is what
this shipped with, taken as the next free version **at implementation time**
after checking unmerged branches as well as `main` — which held higher
reservations than the tip. Follow that rule rather than this number for the next
table; a version pinned in a draft has already collided twice. Registered as
`USER_REPORTS = TableRef("app", "user_reports", audience="interface")`.

This draft prescribed `V041`, which #349 took for `app.export_destinations`
three days after the draft merged; `V042`–`V044` are claimed by branches in
flight. Migration discovery globs and sorts by version and rejects only
*duplicate* versions (`migrations.py`), so the gap is safe and `V045` is the
number that lands.

| Column | Type | Notes |
|---|---|---|
| `report_id` | `VARCHAR PRIMARY KEY` | `user:r<uuid4().hex[:12]>` — identifiers.md strategy 3, namespaced and letter-led to satisfy `ReportSpec` (below) |
| `name` | `VARCHAR NOT NULL UNIQUE` | Slug; resolved to `report_id` at the service boundary |
| `description` | `VARCHAR` | Agent-visible summary |
| `query_sql` | `VARCHAR NOT NULL` | Stored SQL with `$name` placeholders (R8) |
| `params` | `JSON NOT NULL DEFAULT '[]'` | Declared `ParamSpec` list (below) |
| `semantics` | `JSON NOT NULL` | `ReportSemantics` fields, explicitly-unknown for a user query (below) |
| `is_active` | `BOOLEAN NOT NULL DEFAULT true` | False = archived; hidden from the default catalog |
| `created_at` / `updated_at` | `TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP` | [Warehouse UTC](warehouse-utc.md); explanation freshness uses canonical machine timestamps and the saved calendar in human output. |

`V088` drops the `classes`, `class_downgrades`, and `class_fingerprint` columns
this table first shipped with. Audit images written before it still hold them, so
`UserReportsRepo.dropped_columns` names them and an undo restores the rest.

Under [Invariant 10](app-integrity-invariant.md), all mutation routes through
`UserReportsRepo(BaseRepo)` in `src/moneybin/repositories/` — `create`, `set`,
`delete`, each capturing the **full** pre-mutation row in `before_value` per
Req 4, each returning an `AuditEvent`. Services compose the repo; no service
issues raw DML against this table. The doctor's audit-coverage check covers it
because the repository class exists.

`name` is the handle every operation in R5 takes; the service layer resolves it
to `report_id` before touching the repo, per identifiers.md Guard 2. `report_id`
is the audit target and the stable identity across renames.

#### The stored `ParamSpec` fields are declared, not introspected

`ParamSpec` carries `name`, `annotation`, `default`, `required`, `help`, and
`data_class` (`_framework/contract.py`). For a decorated report the first five
are introspected from the runner's signature; a user report has no signature to
read, so they are supplied in the `params` JSON at save — this is declaration,
which the Non-goals forbid *inferring*, not a thing forbidden to state.
`data_class` is not stored: every saved report's parameter is `AGGREGATE`,
because its value is something the author or caller typed (R9).

`annotation` is the load-bearing one: it is both the type R5's binder coerces
each value to and the type R2's `DESCRIBE` binds a sentinel of. A parameter
with no declared `annotation` defaults to `str` — a query parameter is text
until its author says otherwise — and `default`/`required`/`help` follow the
same declared-or-defaulted rule (`required` is true exactly when no `default`
is given).

**Two of the six declarable types have no JSON form, and `params` is a JSON
column.** `date` and `decimal` coerce to Python objects `json.dumps` refuses, so
a `default` of either is stored as its ISO / decimal text and read back through
the declared `annotation` — the declared type stays authoritative, and nothing
hands DuckDB a `VARCHAR` where the report said `DATE`. The same asymmetry runs
the other way at *bind* time: an MCP `parameters` object can only carry text, so
the shared parameter validator coerces a JSON scalar to the declared type before
type-checking it. Without both halves those two types are CLI-only — the CLI's
own binder builds real objects from `--param` strings, which is exactly why a
parity test exercising only `str` proves nothing here.

A stored `default` is published as typed by the catalog, on the same terms as the
report's name, description, and SQL.

#### `report_id` is namespaced, and the namespace is not decoration

`ReportSpec.__post_init__` rejects any `report_id` that does not match
`[a-z][a-z0-9_-]*:[a-z][a-z0-9_-]*` (`_framework/contract.py:25`), so a bare
`uuid4().hex[:12]` cannot construct a spec at all — the second constructor
would raise on its first row. Every shipped report already carries the
namespace (`core:spending_trend`, `core:net_worth`), and `user:` extends the same
scheme to this tier, which is also what keeps a user report from colliding with
a built-in in the id space even when R5's name check is what users actually see.

The `r` prefix on the hex is load-bearing, not styling: **both** segments must
begin with `[a-z]`, and `uuid4().hex` starts with a digit roughly 62% of the
time. `user:3f9c2d81b4e0` fails the pattern; `user:r3f9c2d81b4e` passes. A mint
helper owns this so no call site re-derives it, and its test asserts the
letter-led property directly rather than sampling a few generated ids.

#### The required no-default fields, and how the constructor produces each

`ReportSpec` has three required fields with no default that the second
constructor must produce: `runner`, `columns`, and `semantics`
(`_framework/contract.py`). `columns` is empty for a saved report: nothing masks
by it, and the columns to list are read from the live schema when a listing or an
explanation asks for them.

`runner` is the executable mechanism, and it is a synthesized closure, not a
stored artifact. `Runner = Callable[..., ReportQuery]`, and `run_report` calls
exactly `spec.runner(db, **params)` to get the query (`_framework/execute.py`).
For a user report the constructor closes over the stored `query_sql` and the
declared `params`: the closure binds each keyword argument by name into the
`$name` placeholders and returns `ReportQuery(sql=query_sql, params=[…])`. This
is the concrete meaning of "second constructor, not second pattern" — the
stored row becomes the same callable a decorator produces, so everything
downstream of `ReportSpec` runs the same code. R8 defines the by-name binding this
closure performs.

`semantics` is not free, which is why it gets a stored column rather than a
synthesized constant. Its 11 fields (`unit`, `sign`, `kind`, `valuation_basis`,
`fx_basis`, `time_basis`, `denominator`, `comparison_window`, `exclusions`,
`provenance`, `currency`) are financial *interpretation*, and MoneyBin cannot
derive them from an arbitrary `SELECT`. Defaulting them to plausible-looking
values would publish a claim about a user's query that nobody made — an agent
reading `sign: "natural"` on a report whose author flipped the sign gets a
confidently wrong answer, which is worse than getting none.

So a user report stores **explicitly unknown** semantics, and the catalog
renders it as unknown rather than omitting the field. This requires
`ReportSemantics` to be able to *say* unknown: `kind` is currently
`Literal["position", "flow", "ratio", "count"]` with no fifth option, and
`unit`, `sign`, and `time_basis` are non-optional `str`. Widening `kind` to
include `"unknown"` and letting those three admit `None` is the smallest change
that keeps the type honest for this tier.

That widening touches a contract every shipped report already satisfies, so it
belongs in the implementing PR with its own review, not asserted here as
settled — see [Open questions](#open-questions). The alternative, keeping
`ReportSemantics` closed and requiring the user to supply 11 fields at save,
contradicts R2's rule that saving requires a name and a query and nothing else.

#### These columns must be classified

`app` is inside `ALLOWED_QUERY_SCHEMAS`, so `sql_query` — and a dynamic report
— can `SELECT query_sql FROM app.user_reports`. `V045` therefore lands with
`CLASSIFICATION` entries for **every** column or it fails
`tests/privacy/test_classification_completeness.py` on the first run. A spec
whose thesis is that classification is never skipped cannot skip its own table.

Classes follow the conventions the sibling `app` tables already set, not fresh
judgment — `app.categorization_rules` and `app.gsheet_connections` are the
references:

| Column | Class | Precedent |
|---|---|---|
| `query_sql` | `USER_NOTE` | User-authored free text; may embed literals from their own data |
| `description` | `USER_NOTE` | `categorization_rules.name` |
| `name` | `USER_NOTE` | `categorization_rules.name` — user-authored, despite also being the handle |
| `report_id` | `RECORD_ID` | `gsheet_connections.alias` — minted opaque handle |
| `params`, `semantics` | `DESCRIPTION` | `gsheet_connections.column_mapping` — structural JSON map |
| `is_active` | `TXN_TYPE` | `categorization_rules.is_active` |
| `created_at`, `updated_at` | `TIMESTAMP_OBSERVABILITY` | Universal across `app` tables |

`query_sql` is `USER_NOTE` (MEDIUM) and passes through unmasked, so a user who
writes a number straight into their SQL can have it read back by an agent. That
is the accepted boundary in `design-principles.md` → "Privacy": text someone
typed is not searched for numbers, because an account-shaped literal cannot be
told from an invoice number.

#### Archive is domain state; `deleted_at` is not the mechanism

`is_active` follows the lifecycle-flag pattern used by `app.categories` and
`app.categorization_rules`. Archiving is the report-lifecycle mutation with
`is_active=False`. `surface-design.md` sanctions a typed field on a target-state
mutation here because archiving carries no domain meaning the field erases.
That operation is a capability requirement, not a reserved MCP identity;
archived reports stay runnable by name, so archiving suppresses catalog noise
rather than revoking access.

There is deliberately **no `deleted_at`**. Soft delete as a *recoverability*
mechanism would be a second, weaker implementation of a job Invariant 10 already
does: full-row `before_value` capture plus the generic `undo_event` restore a
deleted report exactly. The archive flag is unrelated to recovery — it is user
intent about visibility. Nor does it need an `archived_at` companion: the
archiving mutation's own `app.audit_log` row carries its timestamp, so a
dedicated column would duplicate audit state and could drift from it.

Because `name` is `UNIQUE` and archived rows stay in the table, an archived name
stays taken. A save onto a colliding archived name must say so and name both
exits — restore it by setting `is_active=True` through the lifecycle capability,
or free the name through that capability's hard-delete branch. Reporting a bare
"name already exists" for a report the default catalog hides is the failure
this clause exists to prevent.

### R2 — Saving asks nothing about privacy

Saving requires a name and a row-returning read-only SELECT over permitted
schemas. Nothing else is asked, and nothing about privacy is stored.

`check_saved_query` (`_framework/derive.py`) runs these steps, and R4's
`plan_saved_query` repeats the first four on every run:

1. `validate_read_only_query` — `sql_query`'s own gate, unchanged. It refuses
   multi-statement input, so the statement checked is the one that runs.
2. `is_data_query` — reject anything that is not a row-returning SELECT.
   `validate_read_only_query` also admits `DESCRIBE` and `SHOW`, which return
   schema text rather than rows of data.
3. `expand_star` over the live schema snapshot, then the schema gate `sql_query`
   uses — `{core, app, reports, raw, prep}`. A catalog-qualified table name is
   refused here too: it would reach the real table instead of the masked view.
   The PDF consent gate applies to a run as it does to `sql_query`, and graduation
   to a `reports.*` view stays blocked by
   `report_materialization.DERIVABLE_UPSTREAM_SCHEMAS` (`{core, app}`), surfaced
   through `reports explain`.
4. `mask_query` — choose the masked views the query's tables need.
5. Refuse a parameter declared twice, or declared and never referenced.
6. `DESCRIBE <query_sql>` under those views, with every declared parameter bound
   to a typed sentinel value. **Duplicate result column names are rejected
   here**: rows are name-to-value maps, where a repeated name loses one.

Two properties of step 6 were established by reproduction against DuckDB rather
than from the docs:

- A **bare** NULL is not a safe binding. DuckDB cannot choose an overload for
  `date_part('year', $d)` over an untyped NULL and raises `BinderException` on a
  valid query, so each placeholder is bound to a value of its declared type.
- **The SQL is never rewritten.** `CAST(NULL AS <t>)` in place of the placeholder
  would resolve the overload but rename an unaliased projection that holds one.

A placeholder whose declared type still cannot bind is an authoring error: one
placeholder sits in two positions demanding incompatible types. The save is
rejected, with the parameter names in `details`.

An update that touches `query_sql` or `params` runs the same steps over the pair,
because either can stop fitting the other. One that touches neither skips them,
so a report whose table is gone can still be renamed or archived.

#### Not every savable report is graduation-eligible

`sql_query` permits reading `reports.*` and permits `SELECT *`; the M2P.3
graduation path permits neither, because `report_class_derivation` hard-rejects
both (`assert_acyclic` on any `reports.*` read, `assert_no_star` on a star in
any `SELECT`, including a CTE — both in `privacy/report_materialization.py`). A
report doing either saves and runs correctly but can never be materialized.

This spec keeps the wider save-time allowlist — composing on top of a built-in
report is real value, and the umbrella's graduation promise is explicitly
conditional ("if it proves its worth"). The obligation is honesty, not
restriction: report inspection returns graduation eligibility and the specific
reason it is unavailable. Narrowing the allowlist to `{core, app}` remains the
alternative if ineligible reports prove confusing in practice.

### R3 — A report says when it reads stand-ins

- **At save**, the response names each hidden column the query reads and says that
  a filter on a full number finds nothing, with `moneybin accounts resolve` as
  the way to find an account by its number. Not a gate: the report saves.
- **At run**, a report that read one carries the note `sql_query` carries in
  `actions[]`. The CLI text path prints `actions[]`, so the note reaches a
  terminal as well as JSON and MCP callers.
- **A refusal names the problem; `details` names the author's text.** Report
  names, output aliases, and parameter names are all user-authored, and
  `amazon_spend` is as plausible a merchant name as a filter one. A message
  travels further than the terminal, so it stays generic and carries the names in
  `details`.

### R4 — A saved report runs against masked views

A saved report's SQL is the user's own, so it is treated exactly as `sql_query`
treats a query typed by hand: it runs with the masked views in front of the
tables it names, and never sees a full account number.
[`privacy-data-classification.md`](privacy-data-classification.md) owns how the
views work and what a stand-in is.

What follows from that:

- **A column's class is read from the live registry on every run.** A column
  reclassified upward is hidden on the next run of every report that reads it.
  There is no stored copy to go stale, so there is no drift to detect.
- **Computed answers are real.** A count, a sum, or a z-score over a hidden or
  sensitive column is what DuckDB computed.
- **A saved report cannot filter on a full account or routing number**, and a
  stand-in's suffix changes from one process to the next, so neither is a value
  to store. R3 says so at save.
- **The refusals in R2 are asked again on each run.** The views are chosen from
  the live schema, and a row can hold SQL written before a rule existed.
- **An unredacted export reads the real tables** (`hide_account_numbers=False`).
  It is the one path that does, and the person asks for it by flag. A redacted
  export's rows come from the views and are not masked again.
- **A redacted export withholds authored text from the receipt, not from the
  rows.** For a saved report the receipt leaves out the SQL and writes each
  parameter value as `*****`. A column that returns a parameter or a literal
  (`$account AS echoed`) still carries that text in every row. This is a
  stated limit: that text is what the person typed, and
  [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md#what-moneybin-guarantees-when-data-leaves-the-machine)
  masks declared Critical fields, never a value inferred from the query's
  shape. Working out from SQL which columns hold only typed text was tried and
  dropped: each function is its own case, and the rule also masked ordinary
  label columns.
- **Tier and `classes_returned` describe what the query read**, filters included,
  as `sql_query`'s do. The class shown per column is traced for reading and
  number formatting only; `unresolved` there means untraced, not hidden.

**What this replaced.** The first version derived a class for every output column
at save time, stored the map, keyed it by a fingerprint of everything derivation
read, re-derived on mismatch, and masked the finished rows. It could not follow a
value through SQL, so it hid counts and ratios computed from amounts, and
`reports reclassify` existed to unhide them one at a time under an audited human
confirmation. Hiding the numbers before the query runs needs none of that.
Reports whose column had been unhidden by hand lose that approval in `V088`; the
only columns it still mattered for hold account numbers, which are hidden again.

**A row whose stored text no longer decodes degrades.** A retired parameter type,
or a parser that refuses SQL an earlier release accepted, raises on a row written
from an allowlist. That must degrade the one row (`unreadable_row`), never escape
`user_report_specs`: an exception there takes down the catalog for all three
tiers. The reason rides `summary.degraded_reason` beside the other causes a
response can be degraded for, each with its own leading token.

**The schema snapshot is read once per catalog build**, not once per report, and
threaded through `user_report_specs`.

### R5 — One access path, three tiers behind it

Reading a report — catalog or execution — adds **no MCP tool**. The shipped
`reports(report_id=..., parameters=..., limit=...)` contract is already the
universal path, and a user report resolves through it exactly as a built-in
does. This spec extends that tool's resolution to span all three tiers; it does
not sit a second dispatcher beside it.

| Operation | MCP | CLI |
|---|---|---|
| Catalog, all tiers | `reports` (omit `report_id`) | `moneybin reports list` |
| Run any report | `reports(report_id=..., parameters=...)` | `moneybin reports run` |
| Save / update / rename / archive / delete | Unadmitted capability; MCP identity remains unnamed | `moneybin reports create`, `set`, `delete` |
| Inspect | Unadmitted capability; MCP identity remains unnamed | `moneybin reports explain` |

**The MCP registry remains the operating 50-tool contract.** This draft does
not reserve identities or count them against the hard maximum of 50. The
implementing PR must first try an existing projection, method, batch, target
state, report entry, or workflow umbrella, then complete the seven-question
admission record in `mcp-tool-surface-scaling.md` for each capability that still
requires a distinct identity. Because the registry is already above 40, that PR
also owes the full carrying-weight review, exact serialized metadata delta, and
persisted selection, argument, workflow, safety, and schema-compatibility
evidence. Until those gates pass, the capabilities remain unnamed and the only
MCP report contract is the shipped `reports` catalog/runner.

The capability boundaries follow `surface-design.md`, not a desired tool count.
Create, update, rename, archive, and delete share intent, authorization,
sensitivity, and audit contract, so the lifecycle requirement is one typed
target-state capability with a hard-delete branch that advertises maximum
static risk and confirms only that branch. Report inspection has a materially
different trust contract: [R9](#r9--provenance-renders-identically-across-tiers)
returns SQL text, and its SQL, lineage, and column output is not the tagged row
union returned by `reports`. These are capability boundaries for admission
review, not public names.

The catalog read is the **noun** `reports`, because `_list` is on the rule's
explicit drop list and no shipped MCP tool carries the suffix. The CLI keeps
`reports list`, matching 18 existing `list` subcommands, and keeps `create` /
`set` / `delete` as separate subcommands — CLI discoverability is cheap
(`--help` navigation costs no context window), so the surfaces map to the same
capability through the same service without requiring name equality, which is
the capability symmetry `.claude/rules/surface-design.md` asks for.

**Visibility is the listing's decision, never the catalog's.** The catalog is
always built over every stored row, archived included, and `ReportCatalog.list`
filters: active by default, archived-only, or everything — the third arm serves
both the collision check and a widened listing. `resolve` — and therefore every run, export, and
explanation — spans both, which is what makes "archived reports stay runnable" a
property of the resolver instead of a thing each caller must remember. It was
built the other way first, with an `include_archived` flag on the *builder*, and
three of its four call sites omitted it: `reports run`, the `reports` MCP tool,
and `export report` could not reach an archived report at all.

**The CLI listing widens and marks, rather than switching views.** `reports list
--include-archived` adds the archived rows to the active catalog, and each entry
carries `archived` beside its `tier`. The alternative — an archived-**only** view,
which this spec specified first — avoids adding a field to an entry all three
tiers share, and was wrong for one reason: MoneyBin already answers "show me the
hidden ones" with `accounts list --include-archived`, so a second,
differently-shaped answer for reports is the two-patterns rot
`.claude/rules/design-principles.md` names. The field is the price of one
pattern, and it earns itself — a combined listing that cannot mark an archived
row hands the caller a runnable report with no sign the user had put it away.

**MCP lists active reports only, for now.** The matching `include_archived`
parameter is deferred, not rejected: it would change the `reports` tool's
serialized input schema, and that byte count is pinned by ADR-016's
carrying-weight evidence and a dated comparison record. That is a cost to spend
deliberately with fresh evidence, not as a side effect of a listing tweak. The
asymmetry is bounded — an archived report still runs, exports, and explains by id
through MCP, and `archived` is already on the entry when a widened listing
arrives. If it does, it should be named for what a report *is* (archived, not
closed), unlike `accounts`' older `include_closed`.

**Names are unique across the whole registry, not just against built-ins.**
`reports` resolves one `report_id` across three tiers, so two reports sharing a
name make the catalog and its runner ambiguous. The check runs in both
directions: the lifecycle capability rejects a name already held by a built-in
*or* an installed extension, and installing an extension whose report name
collides with an existing user report fails with both names rather than silently
shadowing one. Defining a precedence order instead would mean a user's saved
report can change meaning when an unrelated package is installed — a rule
nobody can see from the catalog.

**Both of those are mutation-time checks, and a collision can arrive without a
mutation.** Upgrading MoneyBin can add a built-in whose name a user already
took; upgrading an installed package can rename one of its reports onto the
same ground. Neither path calls the lifecycle mutation or the install check, so
a registry validated at every write can still be ambiguous at the next startup
— and the tier that loses is always the user's, since the colliding name was
theirs first.

So catalog construction validates the assembled registry rather than trusting
that every entry was checked on the way in, and a collision found there is
surfaced, never silently resolved: the affected reports are listed by name and
tier, and the user report stays runnable by `report_id` while its name is
contested. Resolving it silently in either direction is the failure — shadowing
the user's report hides their work behind an upgrade they did not ask for, and
shadowing the built-in makes a shipped report vanish for one user with no
visible cause.

**Renames go through the same collision check as creation.** The lifecycle
capability owns report renames (R1), so a rename into a name already held by a
built-in or an installed extension would satisfy the table's `UNIQUE`
constraint — which only spans `app.user_reports` — and still leave `reports`
ambiguous across tiers. The check is a property of the registry, not of any one
lifecycle branch; every path that can set a name runs it.

**Parameters cross the wire as a mapping, not `**kwargs`.** Both registrars
synthesize an explicit signature from `spec.params`, and FastMCP and Typer
derive their schemas from it — so a variadic tool would advertise no parameters
at all and an agent could not discover or pass any. `reports` already takes a
typed `parameters: dict[str, JsonValue] | None` for exactly this reason, and a
user report binds through it unchanged; the CLI twin takes repeated
`--param key=value`. Validating names against the report's declared list is the
binder's job, which is where R8's "an unknown name raises" is enforced.

The binder also **coerces each value to its `ParamSpec.annotation`** before
either surface invokes the report, raising a validation error naming the
parameter and the expected type when it cannot. `--param top=5` arrives as the
string `"5"`, and a runner declaring `top: int` would otherwise receive it raw
and fail somewhere inside its own body — an error about the report's internals
for what is a boundary mistake. Coercing at the binder keeps the two surfaces
behaving identically: the MCP path gets typed values from the synthesized
signature, and the CLI path reaches the same place instead of failing later and
worse.

Both surfaces are peers per `.claude/rules/cli.md` — same envelope, same
redaction, same audit actor threading.

#### Where parity is real and where it is not

The umbrella requires user reports to reach "the same tool surface, envelope,
privacy path, and provenance" as a shipped report. All four now hold exactly,
and the fourth arrived from outside this spec.

Tool surface used to be the concession: a user report could not get a generated
`reports_<name>` tool, because registration happens at startup and the MCP tool
list cannot mutate mid-session without clients that refresh. The surface
consolidation removed generated per-report tools from every tier — a report
"registers behind the single read-only `reports` catalog/runner and never adds
an MCP tool" (`.claude/rules/mcp.md`) — so a built-in no longer has the shortcut
a user report was measured against. Every tier is now reached identically, by
`report_id` through one tool.

This is parity by deletion rather than by construction, and it holds only while
that rule does. If per-report tools ever return, they return for built-ins first
and the gap reopens against the tier that cannot have them — so a proposal to
reintroduce them has to answer for user reports in the same change. What
M2P.3's graduation path buys is no longer discoverability; it is the automation
and distribution a repo artifact gets and a database row does not.

### R6 — The verify surface (absorbs M2I)

The report-inspection capability returns the same evidence for every tier, but
this draft assigns it no MCP identity. If its implementing PR cannot place the
outcome behind an admitted existing projection, it must pass the bounded-
registry admission record before receiving a public name. Its handle resolves
by the shared reference contract's order — an exact `report_id` first, then an
exact name (`.claude/rules/services.md` "Entity resolution") — so a report whose name
is contested by a registry collision (R5) stays inspectable by its stable
`report_id`. Every handle-taking operation resolves the same way: the shipped
`reports` tool already accepts `report_id`, and the CLI's `reports run` /
`explain` commands accept a `report_id` wherever they accept a
name. This is what actually delivers the collision-recovery promise — a
contested name has an unambiguous `report_id` escape hatch on every admitted
path. The catalog *displays* names because that is what a user reads; resolution
accepts either because a name a user cannot currently type still has an id they
can.

For any tier, report inspection returns:

- the SQL in both forms defined by [R9](#r9--provenance-renders-identically-across-tiers);
- each output column's class, with provenance — which upstream column it descends
  from, or that it is computed or could not be traced. Provenance is keyed by
  result column: output names from the first branch, merged by
  *position* across a set operation's branches, because that is what SQL does —
  output column *i* receives rows from branch *i* of every branch. Merging by
  alias instead invents one output column per branch alias and reports the first
  branch's table as the sole upstream of a column every branch feeds;
- the upstream tables lineage resolved;
- `updated_at`, and `degraded_reason` when a saved report can no longer be read
  or described;
- graduation eligibility, with the disqualifying reason when it is unavailable
  (R2).

It accepts a parameter mapping because R9's executed form needs values to
render. Omitted parameters fall back to declared defaults; what happens when a
required parameter has no default depends on where the SQL comes from, and the
two tiers cannot be made uniform here:

- **User-created** — the SQL is a stored template. A missing required value
  renders as its `$name` placeholder in `sql_template`, the executed `sql` form
  is omitted, and the response names the parameters that suppressed it.
- **Built-in and extension backed by a `runner`** — there is no template. The
  only way to obtain the query is `spec.runner(db, **params)`
  (`_framework/execute.py:194`), which raises on a missing keyword argument
  before a query exists, and a placeholder sentinel would fail the runner's own
  validation or ID resolution instead. So report inspection requires every
  `required` parameter for these tiers and returns a validation error naming
  the missing ones.

**Retired (2026-09-19):** a third kind, service-backed (`ServiceReportSpec`),
shipped alongside these two and carried an `executor` returning a finished
`CatalogReportResult` rather than a `runner` returning a `ReportQuery`, so no
SQL string existed anywhere in its path — report inspection returned its
declared `semantics.provenance` (the relations the service read) plus an
explicit `sql_unavailable` reason instead of a query, and R9's "provenance
renders identically across tiers" was bounded rather than absolute because of
it. `core:networth` and `core:networth_history` were its only shipped
instances. [`reports-net-worth-sql-surface.md`](reports-net-worth-sql-surface.md)
retired the kind onto `@report` runners — `core:net_worth`,
`core:net_worth_currencies`, and `core:net_worth_accounts` are ordinary
runner-backed reports now, so every shipped report has a real query to render
and R9 no longer needs the bound: report inspection now renders a SQL chip
for every tier without exception.

Everything else report inspection returns — columns, lineage, freshness,
graduation eligibility — is parameter-independent and available for all three.

This is the *verify* half of "create and verify". R5's shared registry and
service contract make the outcome uniform across tiers without pre-admitting a
new tool.

### R7 — Parity is enforced by test, not by intention

A test asserts that a user-created report and a built-in report execute through
the same call path and produce structurally identical envelopes. A change that
forks the execution path fails CI rather than passing review.

The path is `ReportCatalog.execute` → `execute_catalog_report` →
`redact_catalog_execution`, and the test pins it by name as well as asserting the two tiers agree — two tiers that forked
the same wrong way would otherwise satisfy an equality-only assertion. (An
earlier draft of this requirement named `run_report`. That function is the same
composition of the last two steps and remains the way a test executes one spec
directly, but no production caller reaches it: every surface goes through the
catalog, which owns reference resolution and parameter validation.)

Per the fail-closed lesson from M2P.1, the privacy tests carry **benign**
fixtures in the same PR as the guards: unaliased `COUNT(*)`, unaliased
`MIN(amount)`, and a wrapped scalar subquery must each return a real value, not
`'*****'`. No privacy test fails on over-masking, so the over-masking test must
be written deliberately.

Reclassification needs its own test at the level R4 describes: reclassify a
column upward in `CLASSIFICATION`, then assert a saved report over it hides the
column on its next run.

Repository tests follow the house pattern: row mutation, paired `app.audit_log`
entry, `app_mutation_audit_emitted_total` increment, and rollback when audit
raises.

### R8 — Parameters bind by name

Stored SQL uses DuckDB's **named** parameter syntax (`$month`), and declared
parameters bind by name. Positional `?` binding is not used.

The deciding argument is silent failure, not ergonomics. Both surfaces are
keyword-based, so positional storage needs a name→position mapping maintained
alongside the SQL — and editing that SQL to add a `WHERE` clause shifts every
subsequent position. That mis-binds arguments silently, producing wrong numbers
rather than an error. Named binding cannot express that failure: an unknown or
missing name raises.

Concrete consequence for the implementer: `ReportQuery.params` widens from
`Sequence[object]` to `Sequence[object] | Mapping[str, object]`, and
`run_report`'s `db.execute(rq.sql, list(rq.params))` must stop calling `list()`
— `list()` on a mapping yields its *keys*, which would bind parameter names as
values. Both are internal abstractions behind a stable contract, so this is a
two-way door; built-in runners keep working unchanged and may adopt named
binding if it reads better.

### R9 — Provenance renders identically across tiers

`WidgetCard`'s contract states that "every widget that shows a number must pass
`sql` — a widget that can't state its query doesn't ship." All three tiers
satisfy it from one source: report inspection returns the query, so the brass SQL
chip is fed identically whether the report came from a decorator or a row. (The
prop is typed optional; the requirement is the component's stated convention.)

Report inspection returns two forms, because the provenance ladder's bottom rung
opens the query in the SQL console for direct editing, where a template with
unbound `$month` would fail:

- `sql` — the executed form with parameters rendered as literals via sqlglot
  literal construction, so DATE, DECIMAL, BOOLEAN, and NULL render with their
  types intact rather than as naive quoted strings. **Display only.** MoneyBin
  never executes this string; it exists so a user can paste it into the console,
  where it re-enters through `validate_read_only_query` and normal
  parameterization.
- `sql_template` — the stored form with named placeholders intact.

**A parameter classed above LOW keeps its placeholder in `sql`.** Rendering is
not execution, so it never passes through `run_report`'s `classify_columns` /
`redact_records` — a report filtered by account or routing number would return
that value verbatim from report inspection while the same value is masked in
every row of the result it explains. Every bound parameter therefore carries a
`DataClass`; the renderer emits a literal only for LOW-classed bindings and
leaves the rest as `$name`.

Masking the value instead (`'****1234'`) would be worse on both counts: it is
not valid SQL for the column it filters, and it invites the reader to believe
the string is the query that ran. A retained placeholder is honest about what
was withheld and stays pasteable — the user re-supplies the sensitive value in
the console, which is where a CRITICAL literal belongs anyway. This keeps the
provenance surface inside the same classification pipeline as the data surface
rather than beside it; a value that is *rendered* rather than *bound* is outside
every guard that reads the bound form.

For a packaged report, **an unclassified parameter is never LOW**: it is
`UNRESOLVED`, so omitting a class withholds the value rather than printing it.

**The class attaches to the binding, not to the signature.** A runner's
signature describes what the *user* passes; the bound value can be something
else entirely. `balance_drift` binds
`AccountService(db).resolve_account(account)` — the parameter is declared
`account: str`, free text a user typed, which classifies as the account name it
is (`INSTITUTION`, or `USER_NOTE` for a nickname at MEDIUM). The value that
reaches the query is a resolved `account_id`: `RECORD_ID`, LOW, because
`.claude/rules/reports.md` is explicit that an `account_id` is a minted opaque
surrogate and not an account number. An annotation on the signature classifies
the input and would render the transformed value under it.

Here that errs toward over-masking — a LOW opaque id displayed under the
MEDIUM class of the text it was resolved from — and the direction is the point:
signature and binding are not a stricter and a looser view of one value, they
are classes of two different values. Whichever way the mismatch falls, the
class rendered is not the class of the thing rendered. The
[fail-closed section](#r9--provenance-renders-identically-across-tiers) treats
over-masking as its own failure, so "it errs safe" does not rescue it.

Positional inference fails for the same reason one step earlier. R8 keeps
`ReportQuery.params` a positional `Sequence[object]`, and `balance_drift`
appends conditionally (`if account:`, `if status != "all":`), so binding *N* is
not a fixed offset into the signature — the correspondence between the two lists
is data-dependent. Recovering a class by counting positions is the same failure
this spec keeps finding elsewhere: two structures whose alignment is assumed
rather than carried, silently desyncing when one of them changes.

So a binding carries its own class:

- **Built-in and extension runners** classify at the append site, which is the
  only place that knows what the value became. A bare value binds as
  `UNRESOLVED` — existing runners keep working and fail closed rather than
  breaking — and a completeness test requires every binding site to declare one,
  the same shape as the `CLASSIFICATION` test that already requires a class for
  every `core`/`app` column. The fail-closed default keeps the migration safe;
  the test is what finishes it. Named binding stays optional (R8): with the class
  on the binding, nothing downstream needs to map a value back to a parameter
  name.
- **Saved reports are always `AGGREGATE`.** The author or caller typed the value,
  so, like a literal in the report's SQL, there is nothing to hide from them, and
  its `sql` form always renders complete.

One mechanism serves all three tiers, which is the parity R5 asks for: report
inspection reads the class off the binding it is about to render and never
reconstructs it from anything else.

### R10 — Surfaces this change falsifies

`.claude/rules/reports.md` opens by defining a complete report as three required
parts: a SQLMesh model, an `@report`-decorated runner, and a declared `classes`
map. A dynamic report has none of the first two. That sentence becomes false the
moment this ships, and under design-principles.md coherence the introducing
change owns the fix — the rule is rewritten to define the contract in terms of
`ReportSpec`, with the three-part form named as what a *materialized* report
requires.

Implementation also updates `docs/specs/moneybin-cli.md` for the CLI
subcommands in R5 and **`docs/specs/moneybin-capabilities.md`** for their shared
service outcomes. If any non-read capability passes MCP admission, the same PR
also updates `docs/specs/moneybin-mcp.md`; mcp.md's surface-change discipline
requires the surface-specific spec and cross-surface capability map to move
together. The shipped `reports(report_id=..., parameters=...)` catalog/runner
remains the only MCP identity this draft assumes.

## Observability

| Metric | Type | Labels |
|---|---|---|
| `moneybin_user_report_saves_total` | Counter | `outcome` (`saved`, `rejected`) |
| `moneybin_user_report_runs_total` | Counter | `tier`, `outcome` |

## Open questions

- **Does `ReportSemantics` widen, or does the catalog carry the unknown?** R1
  needs a user report to say its financial semantics are unknown, and the
  dataclass currently cannot: `kind` is a closed `Literal` of four values and
  `unit` / `sign` / `time_basis` are non-optional. Widening it is the smaller
  change and keeps one type across tiers, but it touches a contract every
  shipped report satisfies and every catalog consumer reads. The alternative —
  leaving `ReportSemantics` closed and letting the catalog payload represent an
  absent-semantics report — keeps the built-in contract frozen at the cost of
  two shapes for one concept, which is the two-patterns rot `design-principles.md`
  names as the largest source of decay.

  **Answered — `ReportSemantics` widens.** The implementing PR enumerated the
  consumers, and the widening is far cheaper than this draft assumed: 16
  construction sites (8 in `src`, 8 in tests) and 49 total touch points, of
  which **adding a `Literal` member or making a field optional breaks zero** —
  a frozen dataclass only breaks its constructors when a *field* is added. No
  exhaustiveness logic exists to widen against: zero `assert_never`, zero
  `match`/`case` on `kind`, zero `kind`-keyed dicts, zero `Literal`-typed
  parameters. The change is seven edits — `kind` gains `"unknown"` and
  `unit` / `sign` / `time_basis` admit `None`, on `ReportSemantics` and on its
  one mirrored type — and every consequence is a pyright-strict compile error
  rather than a silent behaviour change.

  One guard gap to know about, because it is the only thing keeping the pair in
  sync: the mirror `ReportSemanticsPayload`
  (`src/moneybin/privacy/payloads/reports.py`) is a Pydantic `BaseModel`, and
  `tests/moneybin/test_privacy/test_annotated_registry_sync.py` gates on
  `is_dataclass` — so no drift test covers it. The copy site
  (`_semantics_to_payload`) type-erroring under pyright is the whole safety net
  for a future field addition.
- **Which MCP identities, if any, pass bounded-registry admission?** Lifecycle
  and inspection are distinct capability boundaries,
  not reserved tool names. Fitting `surface-design.md`'s shapes is not the
  admission test: the implementing PR must first try an existing projection,
  method, batch, target state, report entry, or workflow umbrella, then supply
  the seven-question record, serialized byte delta, and evaluation evidence for
  every remaining identity. The 50-tool standard registry does not grow until
  that evidence passes; the fallback is an existing admitted operation or
  CLI-only operator control, not a speculative alias or an override of
  ADR-016's hard maximum.

  **Answered — no MCP identity was admitted, and the standard registry did not
  grow.** Every verb ships CLI-only.
  No admission record was submitted, so none was needed: the shipped
  `reports(report_id=..., parameters=...)` catalog/runner remains the only MCP
  identity in this area, and it already spans every tier — a saved report is
  listed, resolved, and executed through it by construction (R5), which is what
  made execution parity exact rather than approximate.

  Two capabilities are filed `admission-pending` in
  [`moneybin-capabilities.md`](moneybin-capabilities.md) — saved-report lifecycle
  and report verification. That category means the record is not yet written, not
  that the capability was refused; it is deliberately not `operator-territory`,
  because filing a registry-admission question under a permanent policy exception
  would write a false reason into a CI-checked artifact.
