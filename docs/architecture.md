<!-- Last reviewed: 2026-12-26 -->
# Architecture

This page gives the shape of MoneyBin: its guarantees, data flow, schema layers, surfaces, and the contracts behind them. It is the one-page distillation.

The full reference is [`docs/specs/architecture-shared-primitives.md`](specs/architecture-shared-primitives.md): invariants, layer mechanics, and the writer-coordination contract. Read that when you need depth.

Implemented in Python 3.12 on DuckDB, SQLMesh, FastMCP, and Typer.

## What MoneyBin guarantees

Five contracts hold across every surface, every release.

### Encrypted at rest by default

The DuckDB file is encrypted with AES-256-GCM. Passphrase mode derives the key with the Argon2id KDF; auto-key mode uses the OS keychain. There is no "demo mode" plaintext path. See [`docs/guides/database-security.md`](guides/database-security.md).

**Threat model:** a stolen laptop or compromised synced folder must not expose financial data. An attacker with file access still faces AES-256-GCM with an Argon2id-derived or keychain-held key. See [`docs/guides/threat-model.md`](guides/threat-model.md).

### Every number is traceable

Numbers in `core.*` and `reports.*` are produced by named SQLMesh models from `raw.*` source rows. `meta.fct_transaction_provenance` records the cross-source lineage; `meta.model_freshness` records model-level recency. No service snapshots derived state into a side table.

### CLI and MCP are peer surfaces

Both drive the same service layer, with the same response shape (`ResponseEnvelope`) and the same redaction rules. Parity is the contract. The per-capability map in [`docs/specs/moneybin-capabilities.md`](specs/moneybin-capabilities.md) tracks the few operations that lag on one side.

The CLI is a first-class agent surface, not a human-only fallback. Direct SQL is deliberately different: an operator surface with a raw-row contract.

### PII never appears in logs

Services log record counts, IDs, and status codes. They never log amounts, descriptions, or account numbers. Nothing filters a line after it is written, so each log statement has to leave them out.

### Schema migrations are idempotent and reversible-by-snapshot

- **Tracking.** Versioned migrations track in `app.schema_migrations`.
- **Self-healing.** Stuck rows self-heal when the migration body changes.
- **Gate.** Migrations respect the `no_auto_upgrade` gate.
- **Recovery.** `moneybin db backup` / `moneybin db restore` provide the recovery path for `app.*` state that isn't derivable from `raw.*`.

## Data flow

```mermaid
flowchart LR
  sources["External sources<br/>OFX · CSV · Plaid · PDF · manual"]
  raw["raw.*<br/>loader output, untouched"]
  prep["prep.stg_* / prep.int_*<br/>SQLMesh staging (views)"]
  core["core.fct_* · core.dim_* · core.bridge_*<br/>canonical, deduplicated, multi-source"]
  app["app.*<br/>user state, notes, tags, rules"]
  reports["reports.*<br/>curated presentation views"]
  meta["meta.*<br/>provenance · freshness"]
  consumers["Consumers<br/>MCP server · CLI · agents · SQL shell"]

  sources --> raw --> prep --> core --> reports --> consumers
  app -.joined into.-> core
  consumers -- service-backed writes --> app
  core --> meta
  consumers -. read-only SQL .-> core
  consumers -. "read-only SQL<br/>declared columns masked" .-> raw
  consumers -. "read-only SQL<br/>declared columns masked" .-> prep
```

**Reads.** Consumers read from `core` and `reports` for analysis. The agent-safe SQL paths (`sql_query` and `moneybin sql query`) also read `raw` and `prep` for inspection. In `raw` and `prep`, only the columns declared Critical are masked.

**Writes.** MCP and CLI mutation operations target `app.*` (and `raw.*` for the import family) through their service-backed write paths. The general MCP SQL tool is read-only.

This is the medallion / dbt-style layering pattern. The `app.*` tier is added for user-owned mutable state that isn't derivable from raw inputs.

## Schema layers

| Schema | Materialized | Owner (writes) | Consumers (reads) | Purpose |
|---|---|---|---|---|
| `raw` | Tables | Python loaders, MCP write tools | SQLMesh staging; agent-safe SQL (`sql_query`, `moneybin sql query`) for inspection | Untouched source data; re-importable from the original file |
| `prep` | Views | SQLMesh | SQLMesh core; agent-safe SQL (`sql_query`, `moneybin sql query`) for inspection | Light cleaning, type casting, source-system unioning |
| `core` | Tables + views | SQLMesh | All consumers (services, MCP, CLI, reports) | Canonical, deduplicated, multi-source. One table per real-world entity at its primary grain |
| `app` | Tables | Services, MCP write tools, migrations | Services + `core.dim_*` joins | User state and application metadata. Mutable; not derivable from `raw` |
| `reports` | Views | SQLMesh | CLI `reports *`, MCP `reports`, future HTTP | Curated presentation models, one per report surface. Read-only by design |
| `meta` | Tables / views | SQLMesh | Reconciliation tooling, freshness probes | Cross-source provenance and pipeline metadata |
| `seeds` | Tables | SQLMesh seeds (from CSV) | `prep`, `core`, services | Reference data shipped in-repo |
| `synthetic` | Tables | `moneybin synthetic generate` | Scenario tests | Test scenario tables; excluded from production builds |

Prefixes inside each schema describe **grain and role**:

- `fct_<entity>` for events.
- `dim_<entity>` for slowly-changing entities.
- `bridge_<entity>` for M:N relationships. For example, `bridge_transfers` links a debit row to its matching credit row across accounts.

The full prefix table and the layer rules (direction of flow, money convention, row-level `updated_at`) are in [`architecture-shared-primitives.md` §Data Layer](specs/architecture-shared-primitives.md#data-layer).

### Key SQL models you'll actually query

| Model | Grain | What's in it |
|---|---|---|
| `core.fct_transactions` | One row per transaction, all sources | Deduplicated transactions with `transaction_id`, `date`, signed `amount`, `currency`, `merchant_id`, `category`, `account_id`, `source_type` |
| `core.dim_accounts` | One row per account, all sources | Canonical accounts with type, institution, currency, open/close dates |
| `core.dim_merchants` | One row per merchant | Normalized merchant identity for joining and aggregation |
| `core.fct_balances_daily` | One row per (account, date) | End-of-day account balance, gap-filled |
| `core.bridge_transfers` | One row per matched transfer pair | Confirmed transfer matches between two transaction IDs |
| `reports.net_worth` | One row per (date, account) snapshot | Asset/liability rollup driving the net-worth report |
| `reports.cash_flow` | One row per (period, category) | Income and expense rollup driving the cash-flow report |

Schema is **stable but not yet frozen.** Pre-launch, breaking column changes
are still on the table. Post-launch the convention is additive: add columns,
never rename or retype in place. Removal is deprecate-then-remove across two
releases.

## Surfaces

Query it three ways: the CLI, raw SQL, or a 50-tool MCP server for Claude,
Cursor, VS Code, Gemini CLI, Codex, and other clients. Every surface reads the
same tables.

The CLI and MCP server are thin formatters around the service layer. The SQL layer carries the same contract: the `core.*` and `reports.*` models are the canonical data products. Query them through any of three routes:

- `moneybin db shell`
- the `moneybin://schema` MCP resource
- the read-only SQL MCP tool

### MCP registry

The MCP server exposes one 50-tool standard registry across 13 user-facing
domain groups over stdio. Those groups organize 17 literal tool-name prefixes;
for example, `identity_*` belongs to Reviews and `gsheet_*` belongs
to Sync. Full enumeration is in
[`docs/specs/moneybin-mcp.md`](specs/moneybin-mcp.md).

- **Reports.** The generic `reports` catalog and runner lists and executes
  registered reports; reports do not consume additional tool slots.
- **Deferred schemas.** Capable hosts may optionally defer schemas from that
  same registry. Its tool names, approvals, allowlists, annotations, and audit
  identity do not change.
- **Output schemas.** The registry advertises zero output schemas.

Surface symmetry (same nouns, different verb position):

| Capability | CLI | MCP |
|---|---|---|
| List accounts | `moneybin accounts list` | `accounts` |
| Net worth report | `moneybin reports net-worth` | `reports(report_id="core:net_worth", parameters={...})` |
| Refresh the pipeline | `moneybin refresh` | `refresh_run` |
| Decide a match | `moneybin transactions matches set <id> --status accepted` | `reviews_decide(decisions=[{"kind":"match","decision_id":"<id>","decision":"accept"}])`; use `"decision":"reject"` to reject |

Parity is functional, not nominal: the same outcomes are reachable on both surfaces, without 1:1 name matching. The capability map is at [`docs/specs/moneybin-capabilities.md`](specs/moneybin-capabilities.md).

### Transport and auth

MCP runs over **stdio today**. These clients attach that way:

- Claude Desktop
- Claude Code
- Cursor
- Windsurf
- VS Code
- Gemini CLI
- Codex
- the ChatGPT desktop app, which hosts Codex and shares its config

**ChatGPT on the web and mobile do not.** They reach MCP only through remote connectors over HTTPS, so they cannot see a local MoneyBin. A Streamable HTTP transport with authentication, tracked on the [roadmap](roadmap.md), is what unlocks those.

Each profile is encrypted with a key held in the OS keychain (auto-key mode) or derived from a passphrase you supply (passphrase mode). `moneybin db unlock` opens the database once per session. Subsequent CLI commands and MCP sessions share that unlocked state via short-lived in-process connections.

### External SQL clients

The DuckDB file is encrypted, so external clients (DBeaver, Datasette, plain `duckdb` CLI, Python/R notebooks) need the key. `moneybin db key show` prints the active encryption key for the current profile; pass it as the `encryption_key` config option when opening the file. See [`docs/guides/sql-access.md`](guides/sql-access.md).

### Multi-device, multi-writer

Each profile has a single writer. The encrypted DuckDB file is the unit of sync, so Git, Syncthing, NextCloud, and iCloud Drive all work. Concurrent writes from two machines are **not** supported.

The writer-coordination contract is in [`docs/decisions/010-writer-coordination.md`](decisions/010-writer-coordination.md). It covers short-lived per-call read-only vs write connections, retry semantics, and the upgrade path to an IPC gateway.

### Data portability

The DuckDB file is the durable artifact: open it with any DuckDB client and you have your data. Two commands export from it, as CSV, Parquet, or XLSX, to a local file or Google Sheets:

- **`moneybin export bundle`** writes the 13-table canonical bundle: accounts, transactions, balances, categories, merchants, securities, and investment activity.
- **`moneybin export report`** does the same for one catalog report.

Beancount and arbitrary SQL-dump formats aren't offered. The read-only SQL surface plus a DuckDB `COPY ... TO` covers that gap today.

MoneyBin is AGPL-licensed, so the code that wrote your data will always be available to read it. See [`docs/licensing.md`](licensing.md).

## Primitives you'll touch

These are the contracts a consumer (MCP user, CLI driver, SQL writer) actually encounters. The [next section](#internal-invariants) covers the internal invariants the codebase enforces behind them.

### Response envelope

`ResponseEnvelope` is the JSON shape returned by every MCP tool and every CLI command with `--output json`. Its top-level keys:

| Key | Holds |
|---|---|
| `status` | `"ok"` or `"error"` |
| `summary` | Counts, sensitivity tier, display currency, optional period |
| `data` | List or dict |
| `actions` | Next-step hints |
| `error` | Optional |
| `next_cursor` | Optional |

**`Decimal` values serialize as JSON numbers** (not strings); see [`src/moneybin/protocol/envelope.py`](../src/moneybin/protocol/envelope.py). DuckDB-side `DECIMAL(18,2)` covers personal-finance magnitudes well below the float64 precision cap.

Example:

```json
{
  "status": "ok",
  "summary": {
    "total_count": 2,
    "returned_count": 2,
    "has_more": false,
    "sensitivity": "medium",
    "display_currency": "USD"
  },
  "data": [
    {"transaction_id": "csv_a1b2c3d4e5f6a7b8", "date": "2026-04-12", "amount": -42.17, "merchant_id": "9f8e7d6c5b4a"},
    {"transaction_id": "csv_b2c3d4e5f6a7b8c9", "date": "2026-04-13", "amount": -18.50, "merchant_id": "9f8e7d6c5b4a"}
  ],
  "actions": ["categorize uncategorized transactions"]
}
```

### Table references

`TableRef` values carry schema, name, and audience. Named values such as `FCT_TRANSACTIONS` are module-level constants imported from `moneybin.tables`. The `moneybin://schema` MCP resource derives from the interface set, so what you can query is what the agent sees.

### Sensitivity tiers

The tiers are `low`, `medium`, `high`, and `critical`. How a response gets its tier depends on the tool:

- **Static tools** derive a floor tier from their typed payload. A response may raise that floor but never lower it.
- **Projection-varying tools** classify each response dynamically under a declared ceiling.

The middleware enforces three things:

- **Masking and audit.** It masks critical fields and records audit metadata.
- **Consent.** It refuses Medium and High data to an AI app connected over a network without consent. Local `stdio` apps are not gated.
- **Timeouts.** It applies a 30-second default dispatch cap, with explicit 180-second overrides for bounded long-running workflows.

### Privacy middleware

The general SQL tool gets read-only validation: DDL and writes are rejected. See [`docs/specs/mcp-architecture.md`](specs/mcp-architecture.md).

## Internal invariants

Behind the consumer-facing surface, the codebase enforces a small set of patterns so the guarantees above can hold. You won't write against these directly, but they're how new specs avoid re-deriving the same contracts. Depth is in [`architecture-shared-primitives.md`](specs/architecture-shared-primitives.md).

- **`Database`** — sole connection factory. Owns encryption, schema init, migrations, SQLMesh adapter injection.
- **`SecretStore`** — keychain-first secret retrieval with env-var fallback. The only place encryption keys and high-sensitivity credentials live.
- **Service-layer contract** — Python class in `src/moneybin/services/`, constructor takes `db: Database`, methods return typed dataclasses or Pydantic models, errors are classified `UserError` with a `code`. No `print`, no Typer, no MCP imports.
- **`Database.ingest_dataframe()`** — the ingestion primitive every loader uses. Takes a DataFrame plus a `TabularProfile`, writes `raw.*`, records an `import_log` row for re-import detection and revert.
- **`MoneyBinSettings`** — Pydantic Settings root, profile-scoped, frozen after construction. Every tunable is a typed field; `MONEYBIN_` env-var prefix with `__` for nesting.
- **Observability hooks** — `setup_observability()`, manually-recorded `prometheus_client` metrics (`src/moneybin/metrics/registry.py`), `flush_metrics()` at shutdown.
- **Scenario fixture YAML** — declarative test inputs and expectations at `tests/scenarios/data/<scenario>.yaml`. Five-tier assertion taxonomy. Expectations independently derived — never observe-and-paste.

## What this doc deliberately does not cover

- **How encryption, key management, and the threat model actually work.** → [`docs/guides/database-security.md`](guides/database-security.md), [`docs/guides/threat-model.md`](guides/threat-model.md).
- **MCP design philosophy, full tool catalog, sensitivity-tier semantics.** → [`docs/specs/mcp-architecture.md`](specs/mcp-architecture.md), [`docs/specs/moneybin-mcp.md`](specs/moneybin-mcp.md), [`docs/guides/mcp-server.md`](guides/mcp-server.md).
- **CLI command tree and the cross-protocol naming rule in full.** → [`docs/specs/moneybin-cli.md`](specs/moneybin-cli.md), [`docs/guides/cli-reference.md`](guides/cli-reference.md).
- **The writer-coordination contract.** → [`docs/decisions/010-writer-coordination.md`](decisions/010-writer-coordination.md).
- **Architecture decisions and their rationale.** → [`docs/decisions/`](decisions/). ADR-000 (DuckDB), ADR-001 (medallion layers), ADR-002 (privacy tiers), ADR-009 (encryption key management), ADR-010 (writer coordination), ADR-012 (`app.*` integrity invariant).

For a single architectural change, read in this order:

1. Read the relevant spec.
2. If it's a load-bearing pattern choice, also read the ADR.
3. If you need the contract every spec inherits from, read [`architecture-shared-primitives.md`](specs/architecture-shared-primitives.md).
