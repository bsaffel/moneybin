# Technical Design Index

This public index lists published design references and their status. It is not
the project's full delivery backlog: uncommitted planning and execution detail
remain private until they become a durable public or contributor-facing
contract. Update this table when a listed spec's status changes.

## Spec types

| Type | Purpose |
|---|---|
| **Umbrella** | High-level overview that defines the vision, pillars, and child specs for a major initiative. Not directly implementable — decomposes into Feature specs. |
| **Feature** | A single implementable unit of work with concrete schema, API, CLI, and test surface. The primary spec type. |
| **Architecture** | Cross-cutting design decisions, patterns, and contracts that multiple features depend on. |
| **Framework** | Policy and governance specs (privacy, security) that constrain how features are built rather than defining features themselves. |
| **Roadmap** | Public product direction or posture. Not an internal delivery plan. |

## Status definitions

| Status | Meaning |
|---|---|
| `draft` | Published design proposal. Subject to change before implementation. |
| `ready` | Reviewed design ready for implementation. |
| `in-progress` | Implementation underway. |
| `implemented` | Shipped. What happens to the spec next depends on its type: see below. |

## After a spec ships

The spec's type decides whether it is still edited:

- **Feature and Umbrella** specs freeze. An implemented one is a dated record of
  what was decided and why. For today's behavior, read the code, the tests and
  the [guides](../README.md).
- **Architecture and Framework** specs stay current. Update one in the change
  that alters what it describes. A spec that project rules cite for today's
  behavior has one of these types.

A frozen spec still takes a broken-link fix, a correction of private or unsafe
content, or a note pointing to its replacement.

| Change size | Action |
|---|---|
| **Bug fix / minor tweak** | No spec needed. Code change speaks for itself, unless it alters an Architecture or Framework spec. |
| **Enhancement to existing feature** | New spec referencing the original as context. Original stays in place untouched. |
| **Full redesign / replacement** | New spec. Original gets a note at the top pointing to the replacement. Old spec moves to `archived/` since it's been superseded. |

## Cross-Surface

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Capabilities Map](moneybin-capabilities.md) | Architecture | implemented | Which MCP tool and which CLI command reach each outcome, and the tests that hold the two in parity. |

## Smart Import

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](smart-import-overview.md) | Umbrella | ready | Six-pillar initiative: smart tabular detection, PDF, ML categorization, auto-rules, AI-assisted parsing |
| [Tabular Import](smart-import-tabular.md) | Feature | implemented | Universal tabular importer (CSV, TSV, Excel, Parquet, Feather); heuristic detection engine, multi-account support, migration formats (Tiller, Mint, YNAB, Maybe). Supersedes archived `csv-import` spec. |
| [Tabular Cleanup](smart-import-tabular-cleanup.md) | Feature | implemented | Post-ship cleanup: ResolvedMapping dataclass, Literal types, config params, DatabaseKeyError handler, Decimal correctness, N+1 merchant batch optimization, account matching wiring |
| [Smart Import Inbox](smart-import-inbox.md) | Feature | implemented | Watched-folder import UX: drop files in `~/Documents/MoneyBin/<profile>/inbox/`, run `moneybin import inbox` (or `import_inbox_sync` MCP), files move to `processed/YYYY-MM/` or `failed/YYYY-MM/` with YAML error sidecar. Per-profile lockfile + crash-recovery via staging-rename. |
| [Financial Format Import](smart-import-financial.md) | Feature | implemented | OFX/QFX/QBO parity with `smart-import-tabular.md`: shared `import_log` infrastructure, reversible imports, `Database.ingest_dataframe()` writes, magic-byte detection, institution resolution chain, formalized QBO support. Supersedes archived `ofx-import.md`. |
| [Transform Handoff](smart-import-transform.md) | Feature | implemented | Transform status, plan, validate and audit as CLI operator controls; `import_files` takes a batch and refreshes once at the end. |
| [Confirmation & Confidence](smart-import-confirmation.md) | Feature | in-progress | One confidence contract and one preview-then-confirm flow for columns, shared by spreadsheets, Google Sheets and PDF. Owns `import_confirm`. |
| [PDF Import](smart-import-pdf.md) | Feature | implemented | PDF import: a deterministic reader first, then the connected agent as a fallback that produces a reusable, user-vetted recipe. |
| [PDF Disclosure Consent](pdf-disclosure-consent.md) | Feature | implemented | PDF content reaches an AI host only after a person accepts the stated risk. Supersedes `smart-import-pdf.md` Requirement 14. |
| [Import Recovery](smart-import-recovery.md) | Feature | in-progress | Every import ends loaded and checked, or explained with choices. Amends PDF Import Requirements 5, 9, 11 and 18. |

## Transaction Matching

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](matching-overview.md) | Umbrella | implemented | Cross-source dedup, transfer detection, golden-record merge rules; core as gold analytics layer. Both v1 pillars shipped (PRs #43, #46, #47). |
| [Same-Record Dedup](matching-same-record-dedup.md) | Feature | implemented | Cross-source dedup + golden-record merge rules (pillars A+C); shared matching engine, `prep.int_transactions__matched`/`__merged`, `meta.fct_transaction_provenance`, `app.match_decisions`, `moneybin transactions matches run/history/undo/backfill` CLI plus `moneybin transactions matches pending` |
| [Transfer Detection](matching-transfer-detection.md) | Feature | implemented | Transfer pair detection across accounts (pillar B); shared matching engine (Tier 4), `core.bridge_transfers`, always-review v1, 2-signal scoring (date distance, keyword) |
| [N-Way Dedup](matching-nway-dedup.md) | Feature | implemented | Merges three or more copies of one transaction. Supersedes the 1:1 assignment requirement in `matching-same-record-dedup.md`. |
| [Cross-Source Agreement Dedup](matching-exact-key-dedup.md) | Feature | implemented | Cross-source pairs merge automatically only when their descriptions agree; every other surviving pair goes to review. |
| [Repeated Source Row Dedup](matching-repeated-source-rows.md) | Feature | implemented | Counts a PDF statement once when it is downloaded and imported again, and corrects statements already stored twice. |
| [Matching Consistency Boundaries](matching-consistency-boundaries.md) | Architecture | implemented | Gives match-decision consequences and dedup-candidate planning one executable owner each. |

## Categorization

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](categorization-overview.md) | Umbrella | ready | Auto-rule generation, ML categorization, priority hierarchy, bootstrap strategies. Supersedes archived `transaction-categorization` spec. |
| [Auto-Rule Generation](categorization-auto-rules.md) | Feature | implemented | Auto-generate categorization rules from user edits (pillar E); merchant-first pattern extraction, proposal review queue |
| [Categorize Commit](categorization-bulk.md) | Feature | implemented | `moneybin transactions categorize commit` has CLI parity with the `transactions_categorize_commit` MCP tool; a shared `CategorizationItem` Pydantic model provides per-item validation, and `RecordingContext` drops per-item duplicate DB lookups. |
| [Cold Start](categorization-cold-start.md) | Feature | implemented | First-run categorization: LLM-assist workflow with type-enforced PII redaction, CLI export/apply bridge for agent + manual modes, and `app.user_merchants` schema. Seed merchant catalogs retired 2026-05-15 — see spec amendment. |
| [Matching Mechanics](categorization-matching-mechanics.md) | Feature | implemented | The matcher's algorithm: how match text is built, how exemplars accumulate, and which source wins on write. |
| [Merchant Entity Resolution](merchant-entity-resolution.md) | Feature | implemented | M1T. Resolves a transaction's merchant by the provider's stable merchant id before matching names; fuzzy matches go to review. |
| [Categorization Source Model](categorization-source-model.md) | Feature | implemented | M1U. Separates how a category was assigned from where it came from, so a later rule can override a provider's category. |
| [Category Source Map](category-source-map.md) | Feature | implemented | M1V. Maps each provider category code to one canonical category, and adds an accounting class to every category. |
| [Categorizable Transactions](categorizable-transactions.md) | Feature | implemented | M1C.1. Adds `is_categorizable` to `core.fct_transactions`, so every categorization queue and count filters on one column. |
| [Category Taxonomy Audit](category-taxonomy-audit.md) | Feature | implemented | M1W. Audits the built-in category set against four principles and settles it at 112 categories. |

## Investments

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](investments-overview.md) | Umbrella | in-progress | M1J. Four pillars: investment data model, cost basis and gains, price feeds and valuation, and net-worth integration. |
| [Investment Data Model & Cost-Basis Engine](investments-data-model.md) | Feature | implemented | Securities, the investment ledger, and the lots, realized gains and holdings derived from it, with four cost-basis methods. |
| [Investment Event Matching](investment-event-matching.md) | Feature | implemented | M1J.7. Review-first matching of whole investment events across manual and synced histories. |
| [Reconciliation Status](reconciliation-status.md) | Feature | implemented | M1J.9. Marks investment figures `reconciled` or `unreconciled` when an account's ledger mixes two sources, and still publishes them. |
| [Investment Source Choice](investment-source-choice.md) | Feature | implemented | M1J.8. A per-account setting for which source feeds the investment ledger when recorded and synced histories overlap. |
| [Employer Equity](investments-employer-equity.md) | Feature | in-progress | How RSUs, ESPP shares and employer stock options map onto holdings and net worth. Unvested and unexercised amounts stay out of totals. |
| [Investment Price Feeds & Valuation](investments-price-feeds.md) | Feature | in-progress | M1J.3. Security prices from brokers, market feeds, user marks and trades, and the rules for choosing one to value a holding. |

## Global Schema

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Warehouse UTC](warehouse-utc.md) | Architecture | in-progress | M1G.5 prerequisite: UTC instants, preserved business dates, saved reporting calendar, fresh profiles and separately arranged offline maintenance for retained history. |
| [Multi-Currency](multi-currency.md) | Feature | in-progress | M1K. Original currency is canonical at every grain and conversion happens at presentation. Covers capture, exchange rates, and currency gains. |

## Privacy & Security

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Privacy & AI Trust](privacy-and-ai-trust.md) | Framework | ready | AI data flow tiers, consent model, provider profiles, redaction engine, audit log, and the deterministic-computation / LLM-prose invariant: MoneyBin computes financial truth; AI may explain cited results. |
| [Data Classification](privacy-data-classification.md) | Feature | implemented | The `DataClass` registry, redaction middleware, consent ledger, and the SQL lineage that masks account identifiers in query results. |
| [Data Protection](privacy-data-protection.md) | Framework | implemented | DuckDB encryption at rest (AES-256-GCM), `Database` connection factory, profile-scoped key management and read-only key verification, centralized sync credential storage, file permissions, log content rules |
| [Remote Consent Gate](remote-consent-gate.md) | Feature | implemented | An AI app connected over a network gets no Medium- or High-sensitivity data until the person grants that app consent. |
| [Queryable Internal Schemas](queryable-internal-schemas.md) | Feature | implemented | M2O. Lets `sql_query` read `reports`, `raw` and `prep`, masking the columns declared Critical. Extends `privacy-data-classification.md`. |
| [Privacy & Security Posture](privacy-security-roadmap.md) | Framework | implemented | Current local-first trust boundary and links to the authoritative threat-model and database-security guides. |

## MCP

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Authenticated Remote MCP](authenticated-remote-mcp.md) | Feature | in-progress | One self-hosted HTTPS connection per assistant and profile, with identity, session controls, authorization and revocation. |
| [AI Data Integration](claude-dashboard-integration.md) | Feature | draft | Live analysis through the approved assistant connection and independent snapshots in Claude Data, OpenAI Data and compatible clients. |
| [Architecture & Design](mcp-architecture.md) | Architecture | in-progress | MCP v1 design philosophy, tool taxonomy, privacy integration, CLI symmetry, Apps readiness. Supersedes archived `mcp-read-tools` and `mcp-write-tools` specs. |
| [MoneyBin MCP](moneybin-mcp.md) | Architecture | in-progress | The 50-tool standard registry, response contract, prompts and schema resource. |
| [MCP Tool Surface Scaling](mcp-tool-surface-scaling.md) | Architecture | in-progress | M3K.2. How the tool registry stays bounded and what a new tool must show to be admitted. Governed by proposed [ADR-016](../decisions/016-bounded-mcp-tool-registry.md). |
| [SQL Schema Discoverability](mcp-sql-discoverability.md) | Feature | implemented | `moneybin://schema` resource exposes curated interface tables (core + select app) with columns, comments, and example queries; eliminates per-session schema reconnaissance |
| [Tool Timeouts & Cancellation](mcp-tool-timeouts.md) | Feature | implemented | Global 30s wall-clock cap on every tool dispatch with DuckDB `interrupt()` + connection close on timeout, so a hung call can't wedge the server's write lock |
| [Agent Visualization](agent-visualization.md) | Feature | draft | M3K.1. Chart-ready responses and presentation hints, so any AI host can draw MoneyBin data. |
| [Localhost Setup Wizard](localhost-setup-wizard.md) | Feature | in-progress | Temporary browser-guided assistant setup with profile-bound status, local approvals, resumable provisioning and a versioned HTTP contract. |
| [First-Run Setup](mcp-first-run-setup.md) | Feature | implemented | M3N. `mcp serve` starts without a profile, and the first tool call sets one up. |
| [AI Client Compatibility & Distribution](ai-client-compatibility.md) | Roadmap | draft | Support matrix for the major AI clients, the preferred install path for each, and the packaging sequence. |

## Sync

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](sync-overview.md) | Umbrella | in-progress | Provider-agnostic sync framework: interaction model, client, commands and provider contract. Supersedes the archived `sync-client-integration` spec. |
| [Client-owned sync encryption](sync-client-encryption.md) | Feature | in-progress | Encrypted delivery contracts and synthetic fixtures under ADR-017. Client import and cutover remain pending. |
| [SimpleFIN Provider](sync-simplefin.md) | Feature | in-progress | M1G.5: mediated cash/credit sync through moneybin-sync, pinned provider batches, durable acknowledgement, stable native identity, account review, and visible partial/history coverage; deployment and non-author live acceptance remain open. |
| [Plaid Provider](sync-plaid.md) | Feature | implemented | Canonical Plaid Transactions record: moneybin-sync Link-session API, raw schemas, staging views, core integration, and error codes. Reconciles the superseded 2026-05-13 design record. M1G Phase 1 shipped. |
| [Plaid Investments Provider](sync-plaid-investments.md) | Feature | implemented | M1G.4. Plaid securities, investment transactions and dated holdings, delivered by the existing `sync pull`. |

## Connect (Live External Sources)

Client-direct OAuth to user-owned data sources. Distinct from `sync` (which mediates third-party financial providers via moneybin-sync): `connect-*` providers are user-controlled storage that the MoneyBin client speaks to directly.

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Google Sheets](connect-gsheet.md) | Feature | implemented | M1F. Live import from Google Sheets through two adapters: transactions, and a catch-all for any other table. |

## Testing & Validation

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](testing-overview.md) | Umbrella | ready | Verification infrastructure: synthetic data, assertions, scenarios, format/migration testing |
| [Synthetic Data Generator](testing-synthetic-data.md) | Feature | implemented | Persona-based synthetic financial data: YAML-driven personas/merchants, deterministic seeding, ground-truth labels, Level 2 realism |
| [E2E Testing](testing-e2e.md) | Feature | implemented | Subprocess-based E2E tests: smoke tests (help, no-DB, DB commands), golden-path workflow tests (synthetic, CSV, OFX, categorization) |
| [Scenario Runner](testing-scenario-runner.md) | Feature | implemented | Whole-pipeline correctness: empty DB → pipeline → assertions/expectations/evaluations against synthetic ground truth and hand-labeled fixtures; scenario suite (`make test-scenarios`); test-only assertion primitives under `tests/validation/` (live-data checks are SQLMesh audits) |
| [Normalize-Description Fixtures](testing-normalize-description-fixtures.md) | Feature | implemented | YAML golden cases for `normalize_description()`; parametrized exact-equality tests; contributor-facing surface for adding real-world transaction descriptions |
| [Comprehensive Scenario Testing](testing-scenario-comprehensive.md) | Architecture | implemented | Five-tier assertion taxonomy, independent-expectations rule, bug-report recipe, relocation of scenarios to `tests/scenarios/`. Architectural authority for all future scenario work. |
| [Anonymized Data Generator](testing-anonymized-data.md) | Feature | draft | Structure-preserving anonymization of real databases for shipping bug-report fixtures and format seeds without leaking PII; statistical similarity guarantees. M1 (Ingestion Core) — the real-data parity enabler for the Ingestion-Complete gate. |

## Infrastructure

| Spec | Type | Status | Summary |
|---|---|---|---|
| [CLI Human Experience](cli-human-experience.md) | Architecture | implemented | Extends CLI Output Coherence with result-first hierarchy, restrained styling and functional symbols, automatic paging, live progress, guided input, and truthful partial/cancelled receipts. Preserves shell workflows and machine-readable output; no persistent terminal application. |
| [Shared Primitives](architecture-shared-primitives.md) | Architecture | implemented | The shared primitives, schema layers and naming conventions that every other spec builds on. |
| [Source Observations](source-observations.md) | Architecture | implemented | M1M. Names the one home for each per-source factual claim, and forbids parallel observation tables. |
| [Extension Contracts](extension-contracts.md) | Architecture | in-progress | Contributor contract for reports, analysis packages and providers. Reports and packages are open to third parties; providers stay built in. |
| [UI Architecture](ui-architecture.md) | Architecture | draft | One shared frontend core beneath two thin shells, the MCP App and the Web UI. |
| `self-host-headless-operations.md` | Feature | planned | Post-`moneybin-sync` design batch. Covers any build specs needed for self-host/headless operation plus the operator guides: profile/data paths, backup/restore verification, cron/systemd scheduled imports/sync, MCP setup, logs, key management, Docker Compose/env reference for `moneybin-sync`, OIDC/billing/object-store choices, and security caveats. Gated on `moneybin-sync` completion; no supported self-host server promise before the runtime exists. |
| [MoneyBin CLI](moneybin-cli.md) | Architecture | in-progress | The command taxonomy, and where each operation belongs across CLI, MCP and a future HTTP API. |
| [CLI Output Coherence](cli-output-coherence.md) | Architecture | implemented | M3K.3. One way to render each kind of CLI result, with readable default columns and one money format. |
| [Materialization Freshness Contract](materialization-freshness-contract.md) | Architecture | implemented | M0D.1. A stored model reads only inputs whose every writer restates it, and views alone read user edits. |
| [Core `updated_at` Convention](core-updated-at-convention.md) | Architecture | implemented | What `updated_at` means on `core.*` models, and where model-level freshness lives instead. |
| [Observability](observability.md) | Feature | implemented | Logging consolidation, `prometheus_client` metrics with DuckDB persistence recorded manually at each call site, log/stats CLI commands |
| [Database Migration](database-migration.md) | Feature | implemented | Dual-path schema migration system: auto-upgrade on first invocation, SQL/Python migrations, rebaseline, SQLMesh version detection |
| [Database Writer Coordination](database-writer-coordination.md) | Architecture | implemented | Implement ADR-010: replace long-lived read-write singleton with short-lived purpose-declared connections; `read_only` flag on `Database`; `get_database()` retry; multi-process E2E tests |
| [`app.*` Integrity Invariant](app-integrity-invariant.md) | Architecture | implemented | Invariant 10. Every protected `app.*` change goes through a repository and writes its audit row in the same transaction. |
| [User-Facing Doc Polish](user-facing-doc-polish.md) | Feature | implemented | README, threat-model guide, roadmap and public documentation rewrites, with the README's structure rationale. |

## Data Quality

| Spec | Type | Status | Summary |
|---|---|---|---|
| [MoneyBin Doctor](moneybin-doctor.md) | Feature | implemented | `moneybin system doctor`: integrity checks over the pipeline that end in a count of passing invariants. |
| [Data Pipeline Reconciliation](data-reconciliation.md) | Feature | draft | Broader ETL integrity checks: raw→prep→core row accounting, import batch validation, temporal coverage gaps, orphan detection. `moneybin-doctor.md` is the user-facing subset; this spec covers the full warehouse-grade reconciliation surface. |
| [Recoverable State Contract](data-recovery-contract.md) | Feature | in-progress | M1L. Recovery actions on every error, undo through the audit log, and a short list of repairs that may run unattended. |

## Reports & Health

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Overview](reports-overview.md) | Umbrella | in-progress | M2P. Ask a money question, answer it, and keep the answer as a verifiable report. One contract covers built-in, extension and user reports. |
| [Reports Foundation](reports-foundation.md) | Feature | implemented | M2P.1. Every `reports.*` column has a privacy class, derived from its SQL and verified in CI. |
| [Dynamic Reports](reports-dynamic.md) | Architecture | implemented | M2P.2. Save an answered question as a report: storage, execution, and the masked views its SQL runs against. |
| [Reports Recipe Library](reports-recipe-library.md) | Feature | implemented | M2A. The first registered report routes and their SQL views. Superseded by [`reports-net-worth-sql-surface.md`](reports-net-worth-sql-surface.md). |

## Data export

| Spec | Type | Status | Summary |
|---|---|---|---|
| [Export Bundles and Report Delivery](export.md) | Feature | implemented | M1O. Full data bundles and single reports as CSV, Parquet, Excel or Google Sheets, with an explicit redaction choice on every run. |

## Standalone
| [Demo Profile Preset](demo-preset.md) | Feature | implemented | M3A. `moneybin demo` takes a fresh install to a populated, categorized profile in one command. |
| [Account Management](account-management.md) | Feature | implemented | The `accounts` commands, reversible merges, and per-account settings. Bundles with `reports-net-worth.md`. |
| [Account Identity Resolution](account-identity-resolution.md) | Feature | implemented | M1S. One real account gets one opaque `account_id` across every source, through a resolution step each import and sync runs. |
| [Account Names and Handles](account-names.md) | Feature | implemented | One stored, unique name per account with a typeable handle. Every command and tool accepts an id, name or handle. |
| [Document–Account Binding](document-account-binding.md) | Feature | draft | M1Y. Keeps transaction ids stable when a file is renamed, moved or downloaded again, by separating document identity from account identity. |
| [Net Worth & Balance Tracking](reports-net-worth.md) | Feature | implemented | M2B.1. Balance tracking per account with daily carry-forward, reconciliation deltas and net worth. Bundles with `account-management.md`. |
| [Net Worth on the SQL Surface](reports-net-worth-sql-surface.md) | Feature | implemented | M2B.2. Net worth by day, by currency and by account, each as one report over one SQL view. Extends `reports-net-worth.md`. |
| [Net-Worth Guard on the Daily Balance Spine](net-worth-guard-on-daily-balances.md) | Feature | implemented | M2B.4. An account with activity but no known balance gets empty balance rows, and totals built on it are withheld. |
| [Asset Tracking](asset-tracking.md) | Feature | draft | Physical asset registry (real estate, vehicles, valuables) with periodic valuations, staleness warnings, liability linking, and net worth integration. CLI namespace: top-level `assets` per `moneybin-cli.md` v2 (parallel to `accounts`). |
| [Budget Tracking](budget-tracking.md) | Feature | draft | Monthly budgets with target-vs-actual and rollovers. CLI namespace: top-level `budget` (mutation) + `reports budget` (vs-actual) per `moneybin-cli.md` v2. |
| [Transaction Curation](transaction-curation.md) | Feature | implemented | M1E. Notes, tags, splits, manual entry and import labels on transactions, plus the unified `app.audit_log`. |
