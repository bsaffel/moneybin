<!-- Last reviewed: 2026-12-26 -->
# System Overview

MoneyBin is a local-first, AI-native personal finance platform. This page is the orientation map: what each major piece does, how they fit together, and what runs when. It also covers storage, locking, encryption keys, and network access, and ends with a [first run](#first-run).

For more depth:

- [`docs/architecture.md`](../architecture.md) — primitives, contracts, layers, internal invariants.
- [`data-model.md`](data-model.md) — column-level schema.
- [`docs/specs/architecture-shared-primitives.md`](../specs/architecture-shared-primitives.md) — the full reference.

## Components at a glance

One store, four runtime components, and three cross-cutting concerns make up MoneyBin. They share one encrypted DuckDB file per profile, organized into layers (`raw` → `prep` → `core` → `reports`) plus the `app.*` overlay:

- **`raw`** holds source data, preserved as imported.
- **`prep`** is light staging: type casts, renames, and matched and merged rows.
- **`core`** holds the canonical analytical tables.
- **`reports`** holds curated presentation views.
- **`app.*`** is the user-state layer holding categorizations, notes, tags, manual corrections, and other locally-managed metadata.

Two smaller schemas sit beside them: `meta` (transaction provenance and model freshness) and `seeds` (reference data). [`data-model.md`](data-model.md#schema-layers) covers all seven.

| Component | Kind | What it does | Read more |
|---|---|---|---|
| **Local DuckDB store** | Storage | One encrypted file per profile under `~/.moneybin/profiles/<name>/moneybin.duckdb`. Holds `raw → prep → core → reports` plus the `app.*` overlay. | [`database-security.md`](../guides/database-security.md), [`data-model.md`](data-model.md) |
| **CLI** | Runtime (per-invocation) | Typer-based command surface; first-class agent peer to MCP. See [CLI](#cli). | [`cli-reference.md`](../guides/cli-reference.md) |
| **MCP server** | Runtime (per session) | FastMCP-based local server with one 50-tool standard registry over stdio. See [MCP server](#mcp-server). | [`mcp-server.md`](../guides/mcp-server.md) |
| **SQLMesh pipeline** | Runtime (on-demand) | Compiles and runs the `raw → prep → core → reports` transformations. SQLMesh owns every write to `prep.*`, `core.*`, `reports.*`, `meta.*`, and `seeds.*`. | [`data-pipeline.md`](../guides/data-pipeline.md) |
| **Sync client** | Runtime (on-demand) | Talks to `moneybin-sync` to broker Plaid pulls. The server is opaque — the client only knows the API surface. | [`server-api-contract.md`](server-api-contract.md) |
| **Privacy middleware** | Cross-cutting | Classifies responses, masks critical fields, and enforces the read/write allowlist. See [Privacy middleware](#privacy-middleware). | [`docs/specs/mcp-architecture.md`](../specs/mcp-architecture.md) |
| **Observability** | Cross-cutting | Structured logs,  Prometheus-style metrics persisted to `app.metrics`, daily-rotating log files per profile. | [`observability.md`](../guides/observability.md) |
| **Migrations** | Cross-cutting | Forward-only versioned migrations in `app.schema_migrations`; self-heal stuck rows when the migration body changes; `no_auto_upgrade` gate for explicit operator control. Runs at every `Database` open. | [`docs/specs/architecture-shared-primitives.md`](../specs/architecture-shared-primitives.md) |

`moneybin-sync` is not listed here because it is not part of the client install. It runs separately, either self-hosted or as a hosted reference instance. The client reaches it only through the sync client.

## Data flow

```mermaid
flowchart LR
  sources["External sources<br/>files · Plaid · manual"]
  client["MoneyBin client<br/>CLI · MCP server · SQLMesh"]
  store["Local encrypted DuckDB<br/>raw · prep · core · app · reports"]
  agents["AI assistants<br/>Claude · Cursor · Codex · …"]
  server["moneybin-sync<br/>Plaid broker"]
  sql["SQL clients<br/>DuckDB shell · notebooks · BI"]

  sources --> client
  server --> client
  client --> store
  store --> client
  client --> agents
  store --> sql
```

Files, manual entry, and Plaid pulls flow into the client, which writes them to the local store. The client is the only writer to that store. Agents and SQL clients then read it:

- **Agents** use the MCP tools the client exposes.
- **External SQL clients** read the file directly, with the encryption key from `moneybin db key show`. [Attach them read-only](../guides/sql-access.md#read-only-invariant).

There is no ambient egress or telemetry. Explicit `sync_*` calls reach opaque `moneybin-sync` APIs, and explicit `gsheet_*` calls reach Google OAuth/Sheets APIs.

## How components fit together

The client is a single Python package. Every CLI command and MCP tool funnels through the same service layer. The surface (CLI vs MCP) is decided at the edge, and the work below it is identical.

```mermaid
flowchart TD
  cli["CLI command<br/>(Typer entrypoint)"]
  tool["MCP tool<br/>(@mcp_tool decorator)"]
  mw["Privacy middleware<br/>(sensitivity, timeout,<br/>envelope, validation)"]
  orch["Orchestration layer<br/>src/moneybin/orchestration/*"]
  svc["Service layer<br/>src/moneybin/services/*"]
  db["Database<br/>(encrypted DuckDB)"]
  sm["SQLMesh pipeline"]
  sync["Sync client"]
  srv["moneybin-sync"]

  cli --> svc
  cli --> orch
  tool --> mw --> svc
  tool --> mw --> orch
  orch -->|refresh composes| svc
  svc --> db
  svc -->|transform| sm
  sm --> db
  svc -->|sync.* only| sync
  sync --> srv
```

### CLI and MCP share one service layer

CLI and MCP both call the service layer; neither invokes the other. CLI commands import services directly (e.g., `from moneybin.services.transaction_service import TransactionService`); MCP tool bodies do the same. Same redaction, same audit log, same response envelope.

### Privacy middleware

Every MCP tool response passes through the privacy middleware. It classifies responses, masks critical fields, and enforces the read/write allowlist. It refuses Medium and High data to an AI app connected over a network without consent.

- **Medium** covers merchant names, descriptions, notes, and transaction dates.
- **High** covers balances and amounts.
- **Critical** covers account and routing numbers, and fields that can carry one.

[Consent rules](../guides/what-the-ai-sees.md#consent-gates-some-pdf-content-and-network-apps-only) covers what consent does today, for local and network apps.

The middleware is a tool decorator (`@mcp_tool`) plus FastMCP middleware, and it sits in front of every MCP call:

- **The `@mcp_tool` decorator** wraps each tool body with sensitivity tagging, a wall-clock timeout, error classification, and envelope assembly.
- **FastMCP's `ValidationErrorMiddleware`** translates argument-validation failures into friendly error envelopes before the body runs.

CLI commands skip the decorator (they reach the service layer directly) but emit the same audit primitives.

### Orchestration and services

Orchestration sits one layer above services. `src/moneybin/orchestration/` holds pipelines that compose several services into one operation; today, that is the `refresh` cascade.

An orchestrator imports services; a service does not import an orchestrator. `tests/moneybin/test_architecture/test_orchestration_layering.py` enforces that direction. It enumerates every upward import that predates the package, whether written at a module top or deferred into a method body.

### SQLMesh pipeline

SQLMesh builds the `prep`, `core`, and `reports` layers. It is invoked below the adapters (the CLI and MCP surfaces), never from CLI/MCP code directly:

- **`services/transform_service.py`** owns the `sqlmesh_context(db)` and applies plans against the open DuckDB connection.
- **`orchestration/refresh.py`** reaches it by composing that service alongside the matcher, the categorizer and the identity link services.

### Sync client

`moneybin-sync` is reached only via the sync client (`src/moneybin/connectors/sync_client.py`), when `moneybin sync *` commands or `sync_*` MCP tools fire. File-based imports (OFX, CSV, PDF) and inbox watch never touch the network.

### Categorization service

Refresh, the CLI, and MCP all categorize through one categorization service. Its three callers are:

- the orchestrator during `refresh` (best-effort, after SQLMesh apply);
- the `transactions categorize *` CLI commands;
- the `transactions_categorize_*` MCP tools.

### Migration runner

The migration runner runs at process startup (inside `Database.__init__`, gated by `no_auto_upgrade`) and as a manual command (`db migrate apply`). Every process that opens the database checks the migration log first, and refuses a database that did not reach the V082 baseline.

Upgrades therefore apply on their own when a database opens. With [`MONEYBIN_DATABASE__NO_AUTO_UPGRADE`](configuration.md) set, MoneyBin refuses a database that needs an upgrade instead of applying it. If a database predates the V082 baseline, the message names the revision that can bring a copy forward. [Migrations and schema evolution](../guides/database-security.md#migrations-and-schema-evolution) has the details.

## What's running when

There is no daemon and no background worker. Components are either always present in the file, on-demand per invocation, or on-demand per session.

- **Always on (in the file, not a process):** the encrypted DuckDB file, the `app.metrics` table, the audit log table, the daily-rotating log file.
- **On-demand per CLI invocation:** the Typer entrypoint (one process per command), the service layer it imports, and the DuckDB connection it opens. `refresh` / `transform` add the SQLMesh adapter.
- **On-demand per MCP session:** the MCP server child process, launched by the client when the session opens and torn down when it closes.
- **Optional / opt-in:** the sync client and the LLM-assist step in categorization.
- **Never running locally:** `moneybin-sync` itself runs separately (self-hosted or hosted reference instance). The client has no listener, no background sync, no scheduler.

**MCP connections.** Database-touching tools open a fresh short-lived connection per call. Sync authentication and other connector-only tools may open none.

**Opt-in triggers.** The sync client runs only when `moneybin sync *` commands or `sync_*` MCP tools fire. The LLM-assist step runs only when `transactions categorize assist` runs, and only the user's hosted LLM sees the prompt. Amounts and account identifiers are stripped first.

The whole runtime model is one sequence. A command runs, the relevant connection opens against the encrypted DuckDB file, work happens, the connection closes.

## What each surface can do

The three peer surfaces (CLI, MCP, SQL) read from the same `core.*` / `reports.*` interface set and the same `app.*` overlay. Write access differs by path:

- **MCP:** the privacy middleware restricts writes to `app.*` (user state) and `raw.*` (imports and manual entry). The `sql_query` tool enforces read-only via SQL parsing.
- **The CLI's `moneybin db shell` and `moneybin db query`:** both attach the database **writable**. The convention forbids writes to `core.*` and `reports.*`, but the middleware does not run on those paths, so ad-hoc SQL is on you.

### CLI

The CLI is built for agents driving the shell (Claude Code, Codex CLI) as much as for humans. It uses Typer, the argparse-style CLI framework. Command groups are workflow-ordered: `import`, `sync`, `refresh`, `transactions`, `reports`, `accounts`, `categorize`, `system`, `profile`, `db`, `mcp`. The [command tree](cli/README.md) has a page for each top-level command; `categorize` sits under `transactions`.

Every command supports `--output json` for scripting and agent use. The JSON shape is the same `ResponseEnvelope` returned by the matching MCP tool. → [`cli-reference.md`](../guides/cli-reference.md)

### MCP server

The server is local and built on FastMCP, the Python MCP server library. It is supported in eight clients; see [`mcp-clients.md`](../guides/mcp-clients.md).

- **Registry.** One 50-tool standard registry spans 13 user-facing domain groups across 17 literal tool-name prefixes over stdio. It advertises zero output schemas.
- **Reports.** The generic `reports` catalog and runner lists and executes registered reports, so a new report does not add a tool slot.
- **Deferred schemas.** Capable hosts may optionally defer schemas, only from that same registry. Deferral does not change its tool names, approvals, allowlists, annotations, or audit identity.
- **Sensitivity.** MoneyBin uses four sensitivity tiers (`low` / `medium` / `high` / `critical`). Static tools derive classification from typed payloads; variable projections classify dynamically under a declared maximum.

→ [`mcp-server.md`](../guides/mcp-server.md)

### SQL

SQL reads the same database through several paths. `sql_query` and `moneybin sql query` are read-only; `moneybin db shell` and `moneybin db query` attach writable, so use them for reads only. What you can reach depends on the path:

- **`moneybin db shell` and any DuckDB-compatible client** given the profile's encryption key reach every schema.
- **The `sql_query` MCP tool and `moneybin sql query`** admit five: `core`, `app`, `reports`, `raw`, and `prep`. They refuse `meta` and `seeds`.

`sql_query` and `moneybin sql query` mask `raw`/`prep` through 69 hand-written CRITICAL declarations and return every other value as stored. A `raw` or `prep` column without a declaration therefore comes back unmasked.

External clients (DBeaver, Datasette, the plain `duckdb` CLI, Python/R notebooks) need the encryption key. `moneybin db key show` prints it for the current profile. → [`sql-access.md`](../guides/sql-access.md)

## Lifecycle of an MCP tool call

Every tool call has its arguments validated before the tool body runs. The result is then wrapped in an envelope and logged. A single invocation, end-to-end:

1. **Session opens.** The MCP client launches the `moneybin mcp serve` process; FastMCP advertises the registered tool catalog on `tools/list`. No session-wide DuckDB connection is held.
2. **Client invokes a tool** with arguments. FastMCP's `ValidationErrorMiddleware` runs first. Pydantic argument binding errors become a friendly error envelope (`error.code = invalid_arguments`), returned without ever reaching the tool body.
3. **`@mcp_tool` decorator wraps the body.** It applies static or dynamic classification and starts the wall-clock timeout guard (30s default, with bounded 180s workflow overrides). It dispatches synchronous bodies through a worker thread.
4. **Tool body delegates to the service layer.** It imports a service (e.g., `TransactionService`), runs SQL against the open DuckDB connection, and returns a typed dataclass.
5. **Envelope wrap-up.** The decorator checks the return is a `ResponseEnvelope`, attaches sensitivity metadata, and lets the body's action hints (suggested next tools) ride along.
6. **Audit + return.** The audit primitive logs `tool=<name> sensitivity=<tier> metadata=<...>`. FastMCP serializes the envelope and returns it to the client.

If the tool body fails, the decorator decides the outcome. Classified domain exceptions become error envelopes. Timeouts become a `timed_out` envelope. Anything unclassified propagates to FastMCP.

Source: `src/moneybin/mcp/decorator.py`, `src/moneybin/mcp/middleware.py`, `src/moneybin/privacy/sensitivity.py`.

## Storage

Each profile is one encrypted DuckDB file: `~/.moneybin/profiles/<name>/moneybin.duckdb`. Encryption is AES-256-GCM at rest, the standard authenticated-encryption cipher used by TLS 1.3 and disk-encryption stacks. There is no plaintext "demo mode" path. Profile-isolated logs, backups, and temp files live alongside the database file:

```text
~/.moneybin/profiles/<name>/
  moneybin.duckdb    # encrypted database
  config.yaml        # profile configuration
  logs/              # daily-rotating log files
  backups/           # moneybin db backup output
  temp/              # short-lived working files
```

The DuckDB file is the durable artifact, so back it up like any other file. The unit of sync (Git, Syncthing, NextCloud, iCloud Drive) is this file. Write to it from [one host at a time](#one-host-at-a-time). The key does not travel with the file: a second machine [needs it separately](../guides/database-security.md#multi-machine-sync). → [`database-security.md`](../guides/database-security.md), [`profiles.md`](../guides/profiles.md)

## Concurrency and isolation per profile

### Profiles are isolated by file

Profiles have no shared mutable state. Each profile has its own:

- encrypted DuckDB file;
- `logs/` and `backups/`;
- keychain entry (keyed by profile name);
- `app.metrics` rows.

Two simultaneous CLI invocations against different profiles are fully isolated: different files, different connections, different keychain entries.

### DuckDB is single-writer per file

Two `moneybin` processes writing to the same profile concurrently will conflict: one waits or fails. Multiple read-only attaches to the same file work concurrently when no write is active. A read-only open that lands during an active write retries on the same backoff as writers.

### The write lock is per-operation, not per-session

An MCP server takes the exclusive write lock only for the duration of each write tool call. Read calls hold the read lock only for their own duration.

A long-running MCP session and a concurrent `moneybin import files ...` against the same profile therefore contend in two cases:

- both try to write at once;
- a write lands during a long-running read.

The later operation retries on the same backoff before failing. [Lock contention and retry](../guides/sql-access.md#lock-contention-and-retry) gives the wait times, the paths that do not retry, and what to do when one fails.

### One host at a time

Treat the file as owned by one host at a time: per-machine, not per-cluster. The encrypted DB file can be replicated across machines via Syncthing / iCloud / etc. Concurrent writes from two machines are not supported.

## Profiles and encryption keys

Identity is profile-based. Each profile has its own database, encryption key, and configuration. The key is held in one of two modes, the OS keychain by default or a passphrase:

- **Auto-key mode** — the encryption key is held in the OS keychain. Unlock is transparent on a trusted machine.
- **Passphrase mode** — the key is derived via Argon2id (the password-hashing standard, OWASP-recommended) from a passphrase you supply. The keychain is bypassed; `moneybin db unlock` opens the database for the session.

There is no user account, no login, and no remote identity provider. The profile is the boundary; the encryption key is the credential. → [`profiles.md`](../guides/profiles.md), [`database-security.md`](../guides/database-security.md)

## Sync and external services

MoneyBin has no ambient network egress. Explicit `sync_*` operations call the opaque `moneybin-sync` API, whose provider implementations remain hidden from the client. Explicit `gsheet_*` operations call Google OAuth/Sheets directly. The sync client/server boundary is documented in the API contract. → [`server-api-contract.md`](server-api-contract.md)

Import-only flows (files, inbox watch, manual entry) require no network access.

## Extensibility

**Contributors** add MCP tools and CLI commands via the patterns documented in [`CONTRIBUTING.md`](../../CONTRIBUTING.md) and the relevant specs. The MCP architecture spec defines the tool registration pattern and sensitivity-tier requirements. The CLI spec defines the command-group taxonomy. New surfaces follow the existing patterns; coherence is the rule.

**Consumers** do not extend MoneyBin via plugins. There is no plugin system, no extension API, and none is planned for v1. The extension surface is **open SQL**, documented in [`sql-access.md`](../guides/sql-access.md):

- Query `core.*` and `reports.*` from any DuckDB client.
- Build your own Streamlit-style dashboards.
- Chain your own scripts against the CLI's JSON output.

**Replaceability of core dependencies is not a goal.** DuckDB, SQLMesh, FastMCP, and Typer are foundational. To swap them, every model in `src/moneybin/sqlmesh/models/`, every tool, and every command would have to be rewritten. The stack is chosen to be the durable answer; see [`docs/architecture.md`](../architecture.md) for the rationale.

## First run

Go from a fresh install to a first query, end-to-end. [Install from source](../guides/getting-started.md#1-install-from-source) first, then prefix each command below with `uv run` and run it from the checkout's root. There, profiles live under the checkout's `.moneybin/` instead of `~/.moneybin/`, unless you set `MONEYBIN_HOME`.

```bash
# 1. Create a profile (writes ~/.moneybin/profiles/default/).
moneybin profile create default

# 2. Initialize the encrypted database. Generates the AES-256-GCM key,
#    persists it to the OS keychain (default), and writes the empty DB file.
#    Use --passphrase to derive the key with Argon2id from a passphrase
#    instead — the keychain is bypassed.
moneybin db init

# 3. Land your first data. Smart-import detects format (OFX, QFX, CSV,
#    Beancount, PDF) and prompts for account assignment.
moneybin import files my_export.csv

# 4. Run the pipeline (gsheet → match → transform → categorize → identity → rates).
#    Most commands trigger refresh automatically; you rarely run it by hand.
moneybin refresh

# 5. Query the result.
moneybin reports net-worth         # canned report
moneybin db shell                  # interactive SQL against core.* / reports.*
```

Once `db init` completes, the keychain (or your passphrase) holds the key; subsequent commands unlock the database transparently. See [`database-security.md`](../guides/database-security.md) for key management and [`profiles.md`](../guides/profiles.md) for multi-profile setup.

[What each stage does](../guides/data-pipeline.md#what-each-stage-does) describes the pipeline stages behind step 4, including `gsheet`, which pulls any Google Sheets you connected.

## Next steps

- [`data-import.md`](../guides/data-import.md) for the deeper import story.
- [`mcp-clients.md`](../guides/mcp-clients.md) to connect an AI client.
- [`CONTRIBUTING.md`](../../CONTRIBUTING.md) to add a tool or command.
