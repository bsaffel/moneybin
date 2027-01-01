# MoneyBin

Personal financial data platform. Python + DuckDB + SQLMesh + Typer CLI + MCP server.

## Guiding Principle: Build the Inevitable Choice

Be the option a serious user converges on because the foundation is
rock-solid — inevitable, not first or fastest. A longer development
lifecycle is acceptable when it buys durability.

Three axes, distinct from "Simplicity First" below: **path selection**
(one-way doors), **coherence** (every change), **scope discipline**
(two-way doors). If you can't tell whether a decision is one-way, treat it
as one-way. Classifier, trigger list, the agent protocol, and what
"durable" means: `.claude/rules/design-principles.md`.

## Bias Toward UX / DX / AX

When two viable paths exist and one is noticeably nicer for the **user**
(UX — the human running the CLI, reading reports, driving MCP), the
**developer** (DX — the contributor reading and extending the code), or
the **agent** (AX — the LLM driving the MCP / CLI surface), take the
ergonomics and name the cost explicitly. "Simpler to build," "smaller v1
surface," or "less code" don't win if the result is meaningfully worse to
use, build on, or operate as an agent. AX is a peer, not a poor cousin.
This is a tiebreaker between viable paths — not a contradiction of
Simplicity First (scope discipline) or the Guiding Principle (durable path
selection), and not a license to gold-plate.

**Agent protocol:** lead with the better-ergonomics path; name what it buys
per audience (one-click vs. 15 min of clicking; one named primitive vs. two
parallel patterns; one tool the agent picks confidently vs. two it
disambiguates) and name the cost honestly ("more work for me" is not
disqualifying). When audiences conflict (e.g. AX wants verbose envelopes,
UX wants terse output), surface it and let the user pick.

## Think Before Coding

State assumptions explicitly; if uncertain, ask. If multiple interpretations
exist, present them — don't pick one silently. If a simpler approach exists,
say so; push back when warranted. When something is unclear, stop and name
what's confusing.

## Simplicity First

Minimum code that solves the problem. No features beyond what was asked. No
abstractions for single-use code. No "flexibility" or "configurability" that
wasn't requested. No error handling for impossible scenarios. If you write 200
lines and it could be 50, rewrite it.

## Evidence Before Code

Handle a case only after someone has seen it. This binds issues, specs, plans,
code, and review fixes alike: before adding a branch, guard, fallback, accepted
format, or acceptance criterion, name its evidence in the issue or pull request.

- **Evidence is** a real file or response, a bug someone hit, the provider's or
  library's documentation, or a caller in this repository that reaches the path.
  "A bank could print this", a reviewer's or agent's example, and a fixture we
  invented are guesses.
- **File formats and provider data need the first three.** Check the samples we
  have before planning the work. Describe a private sample by shape and count,
  never by its content.
- **Without evidence, cut the case.** Leave it out of the issue, the code, and
  the follow-up list. Input we do not recognize takes the existing generic path:
  stop with a clear message, or record nothing. The real file that hits it is
  the evidence to start from.
- **Evidence covers only what it shows.** One sample with a trailing `CR`
  justifies `CR`, not every other sign notation.

Protecting Critical identifiers, encryption, and untrusted input from the
network needs no prior incident.

## Design Philosophy

- **Sync server is opaque.** The client communicates only with moneybin-sync's API surface. External aggregators are implementation details hidden behind the server.

## Shared Vocabulary

[`CONTEXT.md`](CONTEXT.md) is the glossary: the canonical word for each concept,
and the resolution for overloaded ones (`provider`, `tier`, `audit`, `source`).
Consult it when naming or writing. Where code disagrees, the glossary wins for
new writing and internal names migrate as they are touched; renaming a shipped
schema column, MCP tool, or CLI command is a public-contract change first.

## Design System

MoneyBin's visual language lives in `design-system/`. The repo is canonical;
the claude.ai Design System project is a generated mirror — never hand-edit it
as the source. Before any UI, artifact, or frontend work, invoke the
`moneybin-design` skill: it carries the tokens, the four binding grammar docs,
and the non-negotiables. Update flow: `design-system/readme.md` → "Updating
the design system".

## Critical Rules

- **Package manager**: `uv` only. Never `pip install`, `uv pip install`, or `python -m`.
- **Linting/formatting**: `make format && make lint` (Ruff, line length 88).
- **Type checking**: `uv run pyright` (not mypy) — the gate is the bare, repo-wide run. A scoped `uv run pyright <path>` is a fast inner loop, never a substitute: it skips the tests you just edited, which is how a green local run becomes a red CI type check.
- **Tests**: invoke as `uv run pytest <path> -v`, never bare `pytest`; wrong interpreter → `uv sync --reinstall`.
- **Pre-commit gate**: `make check` on every `.py` diff and `make format-sql` on every `.sql` diff, repo-wide — format/lint/type catches the import/signature breakage that reds every CI job at once. Then run the tests covering what you changed and what imports it (`uv run pytest <paths>`); can't name them → grep `tests/` for the changed module's import path or model name. When "what imports it" is most of the suite — a shared primitive (`config.py`, `database.py`, `tables.py`, `privacy/`, `repositories/base.py`, `tests/**/conftest.py`, `tests/moneybin/db_helpers.py`) — run the primitive's own tests and stop there. **The broad tiers — `make test`, `make test-integration`, `make test-scenarios`, `make test-e2e` — are CI's job, not the laptop's**: every PR push runs all of them, 4-way sharded, while one local unit-tier run pins every core for minutes and parallel sessions multiply it. Open the PR ready for review and read its CI; the AI review runs alongside it. Open a draft only when the work is visibly incomplete — drafts skip the AI review, so a finished change parked in draft goes unreviewed until someone marks it ready. Run a broad tier locally only when the user asks, or to reproduce a CI failure by its failing test ids, not the whole tier. Work that gets no PR names the tiers that went unrun. Other diffs run their layer's gate: agent instructions and docs → `uv run pytest tests/test_documentation_policy.py`; `design-system/` → `uv run pytest tests/design_system`. Report the gate you ran.
- **SQL formatting**: `make format-sql` (sets `MAX_FORK_WORKERS=1`; the bare `uv run sqlmesh -p src/moneybin/sqlmesh format` forks a worker pool the encrypted-DB design disallows and the sandbox blocks).
- **Check library docs first**: Before implementing patterns with SQLMesh, DuckDB, Pydantic, etc., verify the correct API in official docs. Training knowledge may be outdated.

## Key Abstractions

| Need | Use | Never |
|------|-----|-------|
| Database access | `get_database()` → `Database` | `duckdb.connect()` |
| Configuration | `get_settings()` → `MoneyBinSettings` | `os.getenv()`, hardcoded values |
| Secrets/keys | `SecretStore` | `os.getenv()`, plain `str` fields |
| Table references | `from moneybin.tables import FCT_TRANSACTIONS`, etc. | Hardcoded table name strings |
| Protected `app.*` mutation | compose a `*Repo` (`src/moneybin/repositories/`) | raw `INSERT`/`UPDATE`/`DELETE` in a service (Invariant 10) |
| DataFrames | DuckDB > Polars > Pandas | Pandas (unless required for library compat — document why) |

## Code Standards

- **Logging**: `logger = logging.getLogger(__name__)`. Always f-strings — never `%s`/`%d` lazy formatting. Nothing filters a log line after it is written, so keep PII out of the statement itself.
- **Inline SQL**: Triple-quoted strings (`"""..."""`).
- **Suppression comments**: Always include a reason: `# noqa: S608  # test input, not executing SQL`.
- **Acronyms**: ALL CAPS in class names: `OFXExtractor`, `CSVReader`, `PDFExtractor`.
- **Comments and docstrings**: Default to one short line. Go longer only for a
  *non-obvious why* a future reader would otherwise undo — an upstream-bug
  workaround, a hidden constraint, a platform quirk, an unenforced invariant.

## Architecture: Data Layers

| Layer | Schema | Materialized | Purpose |
|-------|--------|-------------|---------|
| Raw | `raw` | Table | Untouched data from loaders (Python) |
| Staging | `prep` | View (`int_*` may be Table) | Light cleaning, type casting (SQLMesh `stg_*`) |
| Core | `core` | Table / View | Canonical, deduplicated, multi-source (`fct_*`, `dim_*`, `bridge_*`) |
| App | `app` | Table | User-state and application-managed metadata (mutable; not derivable from raw) |
| Reports | `reports` | View | Curated presentation models, one per CLI/MCP report |

Full schema reference (including `meta`, `seeds`, `synthetic`, prefix conventions, layer rules, and consumer access patterns): [`architecture-shared-primitives.md`](docs/specs/architecture-shared-primitives.md).

1. **One canonical table per entity** — `dim_accounts`, `fct_transactions`, etc. Consumers read from `core` and `reports` for analysis; the agent-safe SQL surface (`sql_query`, `moneybin sql query`) also reads `raw` and `prep` for inspection, where only the columns declared Critical are masked.
2. **Multi-source union** — Core models `UNION ALL` from every staging source with `source_type` column.
3. **Dedup in core** — `ROW_NUMBER()` windows for duplicates; mapping tables for cross-source dedup.
4. **Accounting sign convention** — negative = expense, positive = income. `DECIMAL(18,2)` for amounts, `DATE` for dates.
5. **Source-agnostic consumers** — MCP server, CLI use `moneybin.tables` constants, never source-specific logic.

## Specs & Implementation Tracking

Feature specs live in `docs/specs/`. The **[Spec Index](docs/specs/INDEX.md)** is the single source of truth.

- **Before implementing**, check `INDEX.md` for existing specs.
- **Verify the spec against the code before building** — specs (especially
  `draft` ones) can describe a model that was never built or has drifted. Keep
  the spec current as constraints surface during initial planning and
  implementation.
- **When starting**, update status to `in-progress` (spec file + `INDEX.md`).
- **When complete**, reconcile the spec to the delivered implementation, then
  update it to `implemented`. From then on a Feature or Umbrella spec is a
  frozen record: do not edit it for follow-up work, and supersede it only for a
  material replacement. Architecture and Framework specs stay current; update
  them with the change that alters them. The type is in `INDEX.md`. See
  `.claude/rules/shipping.md` for README updates.
- **Counters**: Add one only when you can name the question it answers and what someone would do differently; otherwise write a log line. Existing ones: `src/moneybin/metrics/registry.py`.
- Statuses: `draft` → `ready` → `in-progress` → `implemented`.

## Plans vs Specs

Specs are public, durable design records in `docs/specs/`; revise them through
the initial implementation, then freeze or maintain them by type (above). Plans
and session evidence are execution records, not current truth. Keep disposable plans in the
harness's scratch space. Store plans or evidence that must survive sessions in
`bsaffel/moneybin-private` through a pull request, and link them from the
MoneyBin Linear project. Never write new work to the legacy local `private/` <!-- retired-route-description-ok -->
tree. If either GitHub or Linear is
unreachable, complete the step supported by the reachable service, say exactly
which persistence or navigation step is blocked, and hand the blocked material
or link to the user; do not invent another tracker. Public delivery status and
implementation-ready work belong in this repository's issues and pull requests.

PAO reads `.agents/project-tracking.json`; `declaration_mode: locator` means it
only locates the canonical declaration in `bsaffel/moneybin-private`, while
coordination, knowledge, and archive state remain private and are not
duplicated here.

## Configuration

All config in `src/moneybin/config.py` — one `MoneyBinSettings` root via Pydantic Settings. Never hardcode paths, credentials, or tunable parameters. Env vars use `MONEYBIN_` prefix with `__` for nesting: `MONEYBIN_DATABASE__PATH`.

## Constants

Security-critical parameters (crypto cost factors, key lengths, salt sizes) defined once — module-level `_CONSTANTS` or config fields. Never duplicate across call sites.

## Security

- **Encryption at rest**: AES-256-GCM on all DuckDB databases. See [`privacy-data-protection.md`](docs/specs/privacy-data-protection.md).
- **No PII or financial data in logs.** The permitted list is `privacy-data-protection.md` §"What CAN appear" — record counts, entity ids, masked identifiers, category labels and institution names, status codes and operation names, and file paths (never file contents). Nothing outside it. Account identifiers are stricter than that list: never put a caller's key or an `account_id` in a log line. What a refusal hint may echo instead is in `.claude/rules/identifiers.md` → "Account identifiers".
- **Public text is stricter than logs.** Branch names, PR and issue titles and bodies, review comments, and commit messages are effectively permanent. The log list above does *not* transfer: it permits institution names and masked identifiers, which are exactly what must never identify a real holding in public. See `.claude/rules/branching.md` → "Branch names, PR and issue text, and comments are a public surface".
- **Parameterized SQL** with `?` placeholders. See `.claude/rules/security.md` for full standards.

## Review guidelines

[`REVIEW.md`](REVIEW.md) sets the limits for every code or security review of
this repository, by any AI reviewer. Read it before raising a finding, and apply
it before acting on one: drop a finding it rules out instead of deferring it.

## Sandbox

- **Bypassing it**: quote the exact denied path, propose the smallest allowlist fix (never a credential path, `.env*`, or Claude settings), then ask Brandon before running anything unsandboxed. This applies even where the harness allows retrying without asking.
- **Deletions**: never run `rm` outside the sandbox, and never run `rm -rf` at all. Give Brandon the exact command instead.
- **Harness settings**: before editing `.claude/settings*.json`, say in chat what the change does and why, so the approval prompt is an informed one.
- **Blocked hooks and config reads**: when a commit hook or Git fails on a denied path, the deny is intentional. Scope the hook or surface the error; don't use `--no-verify`, `HOME=` or `GIT_CONFIG_GLOBAL=` to get past it.
- **False alarms**: check [`sandbox-known-cases.md`](.claude/references/sandbox-known-cases.md) before treating a failure as a sandbox block; it lists the real fixes.

## Rules Index

Files in `.claude/rules/` auto-load via `paths:` frontmatter — path-scoped load on matching-file reads, unscoped load every session. This table aids discoverability before you've touched a matching file; read a rule directly if you need it sooner.

### Path-scoped

| Rule | Covers |
|------|--------|
| `security.md` | SQL injection, input validation, XSS, PII, exception wrapping |
| `database.md` | DuckDB patterns, SQL conventions, schema, column comments |
| `mcp.md` | Tool taxonomy, response envelope, sensitivity tiers |
| `services.md` | Service-layer data access, error messages, entity resolution, destructive confirmation |
| `cli.md` | Typer patterns, error handling, command registration, icons |
| `testing.md` | Pytest patterns, fixtures, mocking strategy, DB test helpers |
| `data-extraction.md` | Incremental sync, dedup, parameter design, new data sources |
| `identifiers.md` | Content hashes, truncated UUIDs, source IDs, semantic slugs |
| `documentation.md` | Public vs private docs, the public-issue admission gate, external product references, ledger-grade voice, diagram conventions |
| `doc-readability.md` | Public-doc shape: one job per page, answer first, paragraph/sentence/bullet/cell limits, the procedure unit, claim-preserving restructures, three subagent review reads before a PR — loads when touching README, CONTRIBUTING, `docs/*.md`, `docs/guides/**`, or `docs/reference/**` |
| `reports.md` | The SQL-backed default (a non-SQL report kind needs approval before you write it), the `@report` contract, declared privacy classes + derivation/CI verification, the `reports.*`-means-user-facing boundary — loads when touching `reports/**` or SQLMesh `reports` models |
| `shipping.md` | Post-implementation checklist (CHANGELOG, roadmap, features, README, INDEX) — loads when editing those |
| `surface-design.md` | Cross-surface operation-shape taxonomy, verb vocabulary, audience layering — loads when touching mcp/cli/services code or the moneybin-mcp/cli/capabilities + mcp-architecture specs |
| `column-ordering.md` | Column order on every dataset surface: dbt data-type order in `prep`/`core`, grain-first in `reports`, statement order inside the measure block, the SQL projection as the one source consumers read — loads when touching SQLMesh models, report specs, or exports |

Unscoped rules (`design-principles.md`, `branching.md`, `agent-experience.md`) load every session.
