<!-- Last reviewed: 2027-01-01 -->
# Roadmap

This page lists MoneyBin's milestones, the gate each one closes on, the three
planned releases, and the status of every increment. It shows direction, not
dates; we don't commit to dates pre-v1.

MoneyBin is pre-v1 and solo-maintained. The AGPL license guarantees the code
outlives the maintainer — anyone can fork, host, or continue development under
the same terms.

For what you can use now, see [What Works Today](features.md); the
[Changelog](../CHANGELOG.md) carries the dated record.

## Where it stands

M0 is shipped. M1, M2, and M3 are in flight, and Public Beta is the next
release. The engine comes before the storefront: each milestone closes on a
falsifiable gate, not a calendar date.

The Plaid link → sync → reconcile flow is author-tested against a production
account but still needs non-author validation.

Start with the synthetic `moneybin demo` profile to explore the product without
real financial data. No package is published yet, so
[install from source](guides/getting-started.md#1-install-from-source) first.

## How to read the addresses

Each milestone breaks into **increments** (`M1A`, `M1B`, …) — a coherent capability that closes on its own, roughly one spec. Where an increment is decomposed into discrete design/PR units, those are **work items** (`M1J.1`, `M1J.2`). The milestone is the gate; increments and work items are addresses within it, not separate gates.

> **Note (2026-05-30):** the milestone taxonomy was unified. Earlier versions used a flat M0–M3F grid where the numbers carried a different meaning; the four milestones below are now the scheme. `CHANGELOG.md` dated sections below the revision line use the old grid.

## Status legend

| Icon | Meaning |
|---|---|
| ✅ shipped | Merged to `main` and working end-to-end |
| 🚧 in flight | Implementation underway; partial surface available |
| 📐 designed | Spec exists; no implementation yet |
| 🗓️ planned | On the roadmap; no spec yet |
| 🔒 | A fixed condition: what must hold before an item closes, or when its contract locks |

A row that covers several increments can carry more than one icon.

## Milestones and their gates

M0 is closed; M1, M2, and M3 are open.

| Milestone | Focus | Closes when | State |
|---|---|---|---|
| **M0 — Foundation** | Secure local storage, CLI/MCP frameworks, privacy middleware | Shipped. | ✅ |
| **M1 — Ingestion Core** | Every way money gets in, landing in one trustworthy encrypted warehouse | Import, currency, cost-basis, and integrity checks all pass; see the [Ingestion-Complete gate](#ingestion-complete-gate). | 🚧 |
| **M2 — Analysis & Reports** | Every essential report, each answer traceable to source rows | Each report has a correctness scenario against known ground truth; categorization and transfer accuracy hold their thresholds; every number is explainable via lineage. | 🚧 |
| **M3 — Productization & Distribution** | Evaluation, packaging, web UI, and the opt-in hosted tier | The full suite is green; the anonymized real-data parity check passes; privacy and security checks pass. | 🚧 |

Three releases cut across those gates:

- **Public Beta** — installable, guided CLI setup, self-hosted sync and authenticated self-hosted remote MCP.
- **Early Access** — feature-complete; makes MoneyBin the default backend for finance apps people build. It also adds simple budgets, recurring bills, the minimal browser surface and MoneyBin-hosted sync.
- **General Availability** — v1, publicized.

[Release stages](#release-stages) has the bar for each.

## Current and planned increments

M0 is complete; M1, M2, and M3 each mix shipped and open increments. The [M1](#m1--ingestion-core-), [M2](#m2--analysis--reports), and [M3](#m3--productization--distribution) tables give one row per increment.

| Address | Outcome | Status |
|---|---|---|
| **M0** | Encryption, multi-profile storage, database coordination, CLI/MCP foundations, privacy controls, integrity checks | ✅ shipped |
| **M1A–M1F** | Tabular and financial-file imports, inbox workflow, matching, categorization, curation, Google Sheets | ✅ shipped |
| **M1G** | Plaid cash, credit-card, and investment sync | 🚧 cash, credit, and investments shipped; non-author validation and SimpleFIN (M1G.5) open — [sync-plaid.md](specs/sync-plaid.md) |
| **M1I** | Native PDF import: deterministic recipe ladder, saved per-format replay, agent-bridge escalation | ✅ shipped — [smart-import-pdf.md](specs/smart-import-pdf.md) |
| **M1J** | Investment ledger, tax lots, cost basis, realized gains, Plaid investment ingestion | 🚧 ledger shipped; [status by work item](#m1j-investments-core) — [investments-data-model.md](specs/investments-data-model.md), [investment-source-choice.md](specs/investment-source-choice.md), [investment-event-matching.md](specs/investment-event-matching.md), [investments-price-feeds.md](specs/investments-price-feeds.md) |
| **M1H, M1Q** | Import confirmation and contributor extension contracts | 🚧 — [smart-import-confirmation.md](specs/smart-import-confirmation.md), [extension-contracts.md](specs/extension-contracts.md) |
| **M1K** | Multi-currency (capture shipped; conversion staged on top) | 🚧 — [multi-currency.md](specs/multi-currency.md) |
| **M1L–M1P** | Recovery completion, pipeline reconciliation, export bundle, anonymized fixtures | 🚧/✅/📐 per increment — see the [M1 table](#m1--ingestion-core-) |
| **M1S–M1W** | Cross-source account, merchant, and category identity resolution; category taxonomy audit | ✅ shipped |
| **M1R, M1X** | Format-compatibility fixtures; account subtype detail and Plaid liabilities | 🗓️ planned |
| **M1Y** | Document–account binding and transaction-identity stability | 📐 — [document-account-binding.md](specs/document-account-binding.md) |
| **M2A–M2B** | Curated reports plus net-worth and balance tracking | ✅ shipped — M2A, M2B.1, M2B.2, and M2B.3's unanchored-account guard ([reports-net-worth-sql-surface.md](specs/reports-net-worth-sql-surface.md)), and M2B.4's move of that guard onto the daily balance spine ([net-worth-guard-on-daily-balances.md](specs/net-worth-guard-on-daily-balances.md)) |
| **M2C–M2P** | Budgets, recurring review, goals, projections, packages, richer report lineage | 📐/🗓️ per increment — see the [M2 table](#m2--analysis--reports) |
| **M3A** | Safe evaluator path: `moneybin demo` and first-run | 🚧 demo shipped; first-run work remains |
| **M3B** | Packaging and tester distribution (Homebrew, `.mcpb`, PyPI, and MCP Registry for Public Beta) | 🚧 release automation in place, `.mcpb` bundle included; nothing published yet |
| **M3C** | Local web UI for review, data quality, accounts, reports | 🗓️ planned; its foundation (M3L) is designed — [ui-architecture.md](specs/ui-architecture.md) |
| **M3D** | Authenticated remote MCP for cloud clients | 📐 [Self-hosted Public Beta](#m3d-remote-mcp), hosted identity in Early Access |
| **M3H, M3J** | Hosted tier and self-host operations | 🗓️ MoneyBin-hosted service is planned for Early Access |
| **M3E–M3G, M3I** | Migration guides, doc polish and landing, agent context resource, extension contributor UX | 🚧/🗓️ per increment — see the [M3 table](#m3--productization--distribution) |
| **M3K–M3M** | CLI/MCP UX standards, shared UI architecture, MCP App surface | 📐/🗓️ per increment — see the [M3 table](#m3--productization--distribution) |
| **M3N** | MCP first-run setup (elicitation-driven profile creation) | ✅ shipped |
| **M3O** | First-party directory listings (Claude Connectors Directory, ChatGPT Apps) | 📐 — [ai-client-compatibility.md](specs/ai-client-compatibility.md) |
| **M3P** | AI Data integrations | 📐 [Live analysis and disconnected snapshots](specs/claude-dashboard-integration.md) for Claude Data and OpenAI Data. Verify each mode per client. |
| **M3Q** | Backend for finance apps people build: web API, docs for coding agents, example app | 🗓️ planned for [Early Access](#early-access-primary-goal) |

Deliberately, the **front end is sequenced after the engine and the reports**. A narrow review console ships earlier (M3A, pulled forward) — but as a *testing and trust* surface, not a user-acquisition play. We'd rather be complete and correct than first.

### Release stages

Three releases, in order. Each one's bar is a set of conditions, not a date.

| Release | What it is | Public contracts |
|---|---|---|
| **Public Beta** | Installable self-hosted test build. Guided CLI setup, local stdio MCP, authenticated self-hosted remote MCP, and sync through a server you host with your own Plaid credentials. No MoneyBin Cloud login required. No announcement. | May still change without a migration path. |
| **Early Access** | Feature-complete. The [default backend](#early-access-primary-goal) for finance apps people build. Adds [simple budgets and recurring bills](#budgets-and-recurring-bills), a minimal browser surface, and MoneyBin-hosted services. | Freeze here: CLI commands, MCP tools, the web API, `core`/`app` schema, on-disk formats. |
| **General Availability** | v1, publicized. Early Access plus the remaining investment, tax and asset, everyday-planning, and extensibility work. | Changes need a migration or deprecation path. |

#### Public Beta bar

Public Beta ships when the six conditions below hold and the release checks after them pass. The bar is deliberately narrower than Ingestion-Complete — it makes MoneyBin *installable* without declaring the engine *done*. Public Beta therefore precedes the milestone gates above.

1. **Imports validated** — every shipped import format driven end-to-end against real data.
2. **Net worth correct out of the box** — a fresh install produces an accurate net-worth number across every connected source. Otherwise it says plainly that it cannot. See [Net worth on the Public Beta bar](#net-worth-on-the-public-beta-bar).
3. **Self-hosted Plaid round-trip** — link → sync → reconciled balances on a real account. The sync server is one the user runs with their own Plaid credentials.
    - The author built and validated it end-to-end against a Production Plaid account.
    - A non-author user has not yet exercised it.
4. **Guided CLI setup** — the first-run wizard and `moneybin demo` preset (from M3A) take a fresh install to a doctor-checked first result. The demo has shipped; first-run work remains.
5. **Distribution** — a Homebrew formula, the `.mcpb` bundle, and the official MCP Registry entry that lists the bundle. Availability, not promotion. Release automation is in place; nothing is published yet.
6. **Authenticated self-hosted MCP** — consent, profile isolation, Mac-session access and revocation work without a MoneyBin Cloud account. [M3D](#m3d-remote-mcp) must pass operational checks and real Claude and ChatGPT client tests.

The full test suite, `system doctor`, and privacy/security checks must be green for the release artifacts.

`sql_query` is the read-only SQL tool AI clients call. No `sql_query` projection may return a CRITICAL value, such as an account or routing number, unmasked. Deliberate bit-by-bit reconstruction through filter conditions is a documented limit ([`privacy-data-classification.md` → "What the masking protects against"](specs/privacy-data-classification.md#what-the-masking-protects-against)).

**Distribution is not launch**: no announcement, no landing push. Marketing waits until the product proves itself in daily use.

#### Net worth on the Public Beta bar

Public Beta needs a net-worth total that is either correct or visibly incomplete. Both guards that enforce this have shipped: the missing-rate guard in M2B.2 and the unanchored-account guard in M2B.3.

This item is the engine, not the analysis on top of it. Sophisticated analysis waits; a wrong number does not get to ship. Two conditions make the total visibly incomplete rather than silently contributing zero:

- **A currency with no rate.**
- **An unanchored account** — any eligible account with evidence of holding value and no balance observation of any kind (M2B.3's guard). Evidence is priced holdings or recorded transaction activity.

The unanchored-account guard applies to each of these:

- a NULL-balance Plaid connection;
- a tabular import with no balance column;
- a manual account with postings and no assertion.

The requirements are M2B.2 Requirement 7 and M2B.3, in [`reports-net-worth-sql-surface.md`](specs/reports-net-worth-sql-surface.md).

#### Early Access primary goal

MoneyBin is the default backend for anyone building a personal finance app with a coding agent. The app supplies the screens. MoneyBin supplies imports, cleanup, categorization, reports, and undo.

Planned as M3Q. Early Access waits for all three conditions:

1. **A full local web API** — an app running on the user's machine can do what the CLI and MCP tools do.
   - Each operation is defined once and shared by all three.
   - The API freezes with the other public contracts.
2. **Buildable from the docs** — a coding agent builds a working app.
   - It uses only the public docs and the `moneybin demo` profile.
   - It never reads MoneyBin's source.
3. **A published example** — at least one front end built this way ships with its source and runs on demo data.
   - It covers accounts, transactions, reports, and review.
   - It makes a change the user can undo.
   - It shows a view MoneyBin does not ship.

Today an app can run [CLI commands with `--output json`](guides/cli-reference.md#output-envelopes) or connect to the [MCP server](guides/mcp-server.md). No guide covers building an app on either path. An app that only calls MoneyBin [can keep its own license](licensing.md#derivative-work-boundary).

The example is separate from MoneyBin's own browser surface, described in [Web surface and remote MCP](#web-surface-and-remote-mcp). Apps hosted on another computer are outside this goal.

#### Budgets and recurring bills

Early Access includes a small version of two planned features, so each app does not have to rebuild them:

- **Budgets** (part of M2C) — a monthly target per category, and target against actual spending.
- **Recurring bills** (part of M2D) — confirm a suggested recurring charge and see its next expected date.

Budget rollovers and the rest of both increments stay after Early Access.

#### Web surface and remote MCP

The minimal web surface moved to Early Access on 2026-09-18. Self-hosted remote MCP targets Public Beta. It needs public HTTPS reachability, which the user can provide without MoneyBin-hosted compute. MoneyBin-hosted sync and remote access remain Early Access.

The [AI Data design](specs/claude-dashboard-integration.md) targets Claude Data and OpenAI Data. Live analysis would reuse the assistant’s approved connection. A self-contained private cloud snapshot would work after MoneyBin disconnects. Verify native refresh and snapshot persistence separately for each client. Local export and file import can be tested independently of M3D.

AI Data verification does not gate Public Beta.

The web surface was originally a minimal MCP-app surface (M3M). It was re-pointed web-first on 2026-06-12. A spike proved MoneyBin's MCP-App server contract works, but shipping hosts don't render MCP Apps yet. See [M3M](#m3m-mcp-app-surface).

#### Distribution channels

The channels split on one line: **does the channel require a vendor human-review workflow?**

- **No: tester distribution.** A Homebrew tap, the `.mcpb` bundle, the Claude Code plugin, and the MCP Registry are self-serve. They may be prepared and made available to testers ahead of Public Beta.
- **Yes: held.** Only first-party directory listings that do require human review (M3O) wait until Public Beta is validated.

The full ladder is in [`ai-client-compatibility.md`](specs/ai-client-compatibility.md).

#### Order of work after Public Beta

The remaining post-release wave runs in this order:

1. **Investments [Pillars C/D](#m1j-investments-core)** (the daily holdings series, then net-worth integration; price feeds have shipped)
2. **Account subtype detail and Plaid liabilities** (M1X)
3. **Multi-currency** (M1K)
4. **Budgets** (M2C), beyond the [small version in Early Access](#budgets-and-recurring-bills)

Those still close the Ingestion-Complete and Analysis-Complete gates and still gate General Availability. They no longer gate Public Beta.

Investments (M1J) jumped this queue. Its foundation shipped 2026-07-09, ahead of Public Beta: Pillars A+B, the investment-transaction ledger and four-method cost-basis engine.

**One piece of Pillar D does not wait.** Release bar item 2 asks the net-worth number to be right or to admit it isn't. That guard is cheap while the integration is not. Until holdings feed net worth, the M2B.3 rule applies:

- **The account:** it has priced holdings or recorded transaction activity, and no balance observation.
- **The effect:** it must make the total visibly incomplete rather than contribute a silent zero.

The same line separates M1K from the release bar. The beta needs M2B.2's rate spine over the rates M1K.2 already captures. It does not need the rest of M1K's conversion work.

---

## M0 — Foundation ✅ shipped

The engine room — the generic substrate every later milestone builds on. No domain-specific features here.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M0A** | Encryption at rest (AES-256-GCM), secret store, multi-profile isolation | ✅ | OS keychain. [`privacy-data-protection.md`](specs/privacy-data-protection.md). |
| **M0B** | Database engine: connection factory, migrations, writer coordination | ✅ | Short-lived per-call connections; writer coordination hardened (ADR-010 + 2026-Q2 hardening pass). |
| **M0C** | Observability: metrics + logging | ✅ | No PII or financial data in logs. |
| **M0D** | Shared primitives + `core.updated_at` convention | ✅ | The internal contract later features inherit. [`architecture.md`](architecture.md). |
| **M0D.1** | Materialization freshness contract | ✅ | Model kind as a freshness contract; the hybrid materialization of the transaction identity layers. [`materialization-freshness-contract.md`](specs/materialization-freshness-contract.md). |
| **M0E** | MCP framework: scaffold, v2 taxonomy, schema discoverability, timeouts | ✅ | `moneybin://schema`, 30s dispatch cap, response envelope. v2 naming ongoing. |
| **M0F** | CLI framework: command taxonomy | ✅ | v1 shipped; v2 taxonomy ongoing. |
| **M0G** | Testing infrastructure | ✅ | Synthetic data, e2e harness, scenario runner, five-tier assertion taxonomy. |
| **M0H** | Privacy middleware + data classification | ✅ | `DataClass` registry, redaction, consent ledger, SQL-lineage masking. AI-trust framework `ready`. |
| **M0I** | `system doctor` integrity command | ✅ | Named audits + coverage checks; the trust artifact. |

---

## M1 — Ingestion Core 🚧

Every planned way your money gets in lands cleanly in a correct, auditable, multi-currency-aware warehouse. The *ergonomics* come with it: confidence/confirm plus saved per-institution templates. A real-data parity harness proves it. Mostly built; completing now.

Rows marked *Detail* have a section under the table.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M1A** | File import: tabular (CSV/TSV/Excel/Parquet) + OFX/QFX/QBO + watched-folder inbox + refresh pipeline | ✅ | Auto-detects Tiller/Mint/YNAB/Maybe. [`smart-import-tabular.md`](specs/smart-import-tabular.md). |
| **M1B** | Matching engine: cross-source dedup, transfer detection, golden-record, N-way collapse | ✅ | Content hashes + two-signal transfer scoring (date distance, keyword). [Detail](#m1b-matching-engine). |
| **M1C** | Categorization engine: auto-rules, bulk, cold-start, memo-aware matching | ✅ | Review queue surfaces proposed rules. [Detail](#m1c-categorization-engine). |
| **M1D** | Account management: list/get/set/resolve, reversible merge | ✅ | [`account-management.md`](specs/account-management.md). |
| **M1E** | Transaction curation: notes, tags, splits, manual entry, audit log | ✅ | [`transaction-curation.md`](specs/transaction-curation.md). |
| **M1F** | Google Sheets connect (live tabular source via direct OAuth) | ✅ | Airtable/Smartsheet siblings planned. [`connect-gsheet.md`](specs/connect-gsheet.md). |
| **M1G** | Plaid sync | 🚧 | Cash, credit, and investments shipped; non-author validation and SimpleFIN (M1G.5) remain. [Detail](#m1g-plaid-sync). |
| **M1H** | Confirm-the-columns confidence layer | 🚧 | Confirmation contract and cross-channel `import_preview`→`import_confirm` ✅ (PR #227). [Detail](#m1h-confirm-the-columns-layer). |
| **M1I** | Native PDF import | Shipped | Phases 1, 2a, and 2b shipped; reading scanned PDFs without a driving agent is deferred. [Detail](#m1i-native-pdf-import). |
| **M1J** | Investments core | 🚧 | 🔒 Closes on a real broker 1099-B tie-out. [Detail](#m1j-investments-core). |
| **M1K** | Multi-currency schema wave | 🚧 | Original currency canonical at every grain; conversion staged on top. [Detail](#m1k-multi-currency). |
| **M1L** | Engine integrity & recovery completion | 🚧 | Paired audit writes + lint routing gate + doctor coverage + undo consumer. [`app-integrity-invariant.md`](specs/app-integrity-invariant.md), [`data-recovery-contract.md`](specs/data-recovery-contract.md). |
| **M1M** | Source observations — vocabulary & canonical homes (positioning doc) | ✅ | Names where source-observed facts already live. [`source-observations.md`](specs/source-observations.md). [Detail](#m1m-source-observations). |
| **M1N** | Data-pipeline reconciliation | 📐 | raw→prep→core accounting, orphan detection. [`data-reconciliation.md`](specs/data-reconciliation.md). |
| **M1O** | [`moneybin export` bundle and report delivery](specs/export.md) (CSV / Parquet / Excel / Google Sheets) | ✅ | Closed 13-table canonical bundles and one registered report run share a prepared-snapshot service. [Detail](#m1o-export). |
| **M1P** | Anonymizer (real data → reproducible test fixtures) | 📐 | The real-data parity enabler for the Ingestion-Complete gate. [`testing-anonymized-data.md`](specs/testing-anonymized-data.md). |
| **M1Q** | Extension framework (provider / report / package) | 🚧 | Powers customizable reports; strengthens the warehouse. **🔒 public contract locks at the M1→M2 boundary**, after the schema stabilizes. [`extension-contracts.md`](specs/extension-contracts.md). |
| **M1R** | Format-compatibility test scaffolding | 🗓️ | Curated bank-export fixtures + extractor verification; supports the Ingestion-Complete gate. |
| **M1S** | Cross-source account identity resolution | ✅ | One real account = one canonical, opaque non-PII `account_id` across OFX/CSV/PDF/Plaid. [Detail](#m1s-account-identity). |
| **M1T** | Cross-source merchant identity resolution | ✅ | The merchant twin of M1S. One real merchant = one canonical `merchant_id`. [Detail](#m1t-merchant-identity). |
| **M1U** | Category source model + Plaid PFC categorizer | ✅ | The category twin of M1S/M1T. Provider-native categorization is a labelled source. [Detail](#m1u-category-source-model). |
| **M1V** | Category ↔ source mapping bridge | ✅ | Durable provider-code → canonical-category model. [Detail](#m1v-category-source-bridge). |
| **M1W** | Category taxonomy audit (axis-2 content) | ✅ | The content twin of M1V's mapping: 108 seed categories audited → **112 categories**. [Detail](#m1w-category-taxonomy-audit). |
| **M1X** | Account subtype detail + Plaid Liabilities | 🗓️ | Subtype-validated account fields. No spec yet. [Detail](#m1x-account-subtype-detail). |
| **M1Y** | Document–account binding + transaction-identity stability | 📐 | Stops `transaction_id` rotating when a user renames, moves, or re-downloads a file. [Detail](#m1y-document-account-binding). |

### Ingestion-Complete gate

M1 closes when all of these hold:

- Every import format (CSV/TSV/OFX/QFX/QBO/Excel/Parquet/PDF/gsheet/Plaid) passes an end-to-end scenario.
- A deliberate multi-currency round-trip reconciles to a bank-statement expectation within $0.01.
- Investment cost basis ties to a real broker 1099-B for a full tax year.
- The pipeline reproduces a parity check against anonymized real data.
- `system doctor` is clean.

### M1B: Matching engine

**M1B.4 ✅** centralizes match-decision consequences. It makes the matcher and `doctor` consume one read-only candidate plan. Spec: [`matching-consistency-boundaries.md`](specs/matching-consistency-boundaries.md).

### M1C: Categorization engine

**M1C.1 ✅ shipped**: one definition of which transactions need a category. An `is_categorizable` column on `core.fct_transactions` replaces two things:

- the `core.uncategorized_queue` view;
- the predicate copied into the categorization service.

What the CLI or MCP returns does not change. Spec: [`categorizable-transactions.md`](specs/categorizable-transactions.md).

### M1G: Plaid sync

**Phase 1 (cash + credit) ✅.** The link → sync → reconcile round-trip is built and validated against a Production Plaid account by the author. Validation by a non-author user remains. Spec: [`sync-plaid.md`](specs/sync-plaid.md).

**Plaid-Investments (M1G.4) ✅ shipped.** Spec: [`sync-plaid-investments.md`](specs/sync-plaid-investments.md).

- Securities, investment transactions, and dated holdings snapshots ride the same `sync pull` job into the investment ledger.
- An adopt-or-mint resolver (reuse a known security or create one) settles security identity, with a review queue on any ambiguity.
- An opening-lot bootstrap covers pre-window positions.
- `system doctor` gains nine investment checks.
- End-to-end integration tests are gated on moneybin-sync implementing the contract.

Three M1G.4 behaviors are conservative or deferred:

- **Fee inclusion** ships a conservative default pending Plaid Sandbox golden data.
- **Split multipliers** also ship a conservative default: every Plaid split is held out of the ledger for review. This is **not** pending Sandbox data, because no Sandbox payload can carry a split row. M1J.5 owns the derivation contract instead.
- **Staging event groups** remain NULL. M1J.7 owns validated reinvest construction and explicitly defers compound internal-transfer and corporate-action construction.

**M1G.5 🚧 in progress**: SimpleFIN cash/credit sync through moneybin-sync, for Early Access. Spec: [sync-simplefin.md](specs/sync-simplefin.md).

- Client and broker are merged, and synthetic acceptance passed.
- Deployment verification and non-author live acceptance are pending.
- Warehouse-wide UTC normalization is an in-progress prerequisite; see the [contract](specs/warehouse-utc.md).

### M1H: Confirm-the-columns layer

The confirmation and confidence contract and its cross-channel implementation are ✅ (PR #227). Saved layouts reuse silently. Remaining channels wire in as M1I/M1Q land. Spec: [`smart-import-confirmation.md`](specs/smart-import-confirmation.md).

### M1I: Native PDF import

✅ Shipped: MoneyBin can import statements from PDFs that have a text layer. It replays a saved recipe when a later statement has the same layout. Spec: [`smart-import-pdf.md`](specs/smart-import-pdf.md).

- **Phase 1** — seed path shipped (PR #228).
- **Phase 2a** — deterministic recipe ladder, replay, and transactions routing shipped (PR #233).
    - Auto-derived recipes persist to `app.pdf_formats`, keyed by layout fingerprint, and replay for free on the next statement.
    - A reconciliation gate (±1¢) routes transaction-shaped PDFs to `raw.tabular_transactions`.
- **Phase 2b** — agent escalation shipped.

Phase 2b handles a layout the deterministic rung can't crack:

1. The import escalates to the driving agent: `import_files`/`import_preview` return a bridge payload.
2. `import_confirm(preview_id=..., bridge_response=...)` re-runs the agent's recipe, reconciles, persists, and loads.

The escalation is MCP-only and gated on the agent caller. A drifted saved recipe auto-`bump_version`s on replay-guard re-derive.

A scanned or image-only PDF (no text layer) returns an explicit unsupported outcome. The in-process LLM/vision rung, which would read scanned PDFs without a driving agent, is deferred (Out of Scope).

### M1J: Investments core

**🔒 M1J closes only when cost basis ties to a real broker 1099-B for a full tax year.**

That is still open. The shipped tie-out is a hand-labeled fixture, not yet a real broker statement. Spec: [`investments-data-model.md`](specs/investments-data-model.md).

The work is divided into four pillars:

- **Pillars A+B** — the investment ledger and cost-basis engine (M1J.1).
- **Pillar C** — price feeds and the daily series (M1J.3). Pillar C.1, C.2, and C.3 are its phases.
- **Pillar D** — net-worth integration (M1J.4).

| Work item | Outcome | Status |
|---|---|---|
| **M1J.1** | Foundation (Pillars A+B) | ✅ shipped |
| **M1J.2** | Dividend diff-detection | 🗓️ planned |
| **M1J.3 phase C.1** | Broker-carried market prices | ✅ shipped |
| **M1J.3 phase C.2** | Independent feeds and user price marks | ✅ shipped |
| **M1J.3 phase C.3** | Daily series (`core.fct_holdings_daily`) | 📐 designed; remains |
| **M1J.4** | Net-worth integration (Pillar D) | Remains |
| **M1J.5** | Split-source symmetry | Remains |
| **M1J.6** | Pre-window valuation | Remains |
| **M1J.7** | Review-first whole-event matching | ✅ implemented; synthetic proof complete, field validation pending |
| **M1J.8** | Per-account investment source choice | ✅ shipped |
| **M1J.9** | Derived `reconciliation_status` | ✅ shipped |

#### Ledger and cost basis

**M1J.1** shipped these parts:

- a securities catalog and an investment-transaction ledger;
- derived lots, realized gains, and holdings;
- the four-method cost-basis engine (FIFO/HIFO/specific-ID/average, Decimal precision), reconciled against a hand-labeled full-tax-year 1099-B fixture;
- a top-level `investments` CLI/MCP group.

**M1G.4 child ✅ shipped**: Plaid Investments sync feeds the same ledger automatically (see [M1G](#m1g-plaid-sync)).

**M1J.2** would propose dividends missing from the ledger through a visible confirm. It computes them from held-quantity history × aggregator dividend data. It was deferred out of the Plaid Investments sync spec.

#### Accounts with two source ledgers

Manual entry and Plaid sync can be consolidated through reviewed whole-event Matches (M1J.7). Mixed-source overlap remains contained:

- Every derived row of an account that carries two source ledgers is marked `reconciliation_status = 'unreconciled'` (M1J.9).
- `system doctor`'s `investment_source_overlap` check **fails** (exit 1, a release gate) and offers the remedy that clears it.
- The holdings, lots, and gains reads set `summary.degraded_reason`.

The remedy is to choose which source feeds the account: `accounts set <account> --investment-source-type manual|plaid`. A disconnect keeps the rows already pulled.

**M1J.7: whole-event matching.** Spec: [`investment-event-matching.md`](specs/investment-event-matching.md).

- Review-first, source-neutral matching treats manual and aggregator histories as whole economic events.
- It deepens `event_group_id` into the stable Golden event identity.
- It preserves raw observations, curation, provenance, and transaction-id continuity.
- Labeled real-history validation remains separate and pending. The visible-collision guard and mandatory confirmation remain active until separately promoted.

**M1J.8: source choice.** `accounts set --investment-source-type manual|plaid` picks which history feeds the account's ledger. The overlap clears without deleting either history or disconnecting. It replaces `import_revert` as the doctor's suggested remedy and is reversible by clearing the setting. Spec: [`investment-source-choice.md`](specs/investment-source-choice.md).

**M1J.9: reconciliation status.** The status is derived on the six `core` models fed by the investment ledger. They are ledger, lots, realized gains, holdings, currency lots, and FX gains. Spec: [`reconciliation-status.md`](specs/reconciliation-status.md).

- Every figure of an overlapping account publishes marked unreconciled in the data.
- The CLI and MCP reads and lot selection warn with the remedy.
- The bundle manifest carries the count as `unreconciled_row_count`.
- This replaces #541's holdings withholding.

#### Prices and valuation

**Pillar C.1 ✅ shipped**: broker-carried close valuation, with no network code. Positions carry market value and unrealized gain. It adds `core.fct_security_prices` and, on `core.dim_holdings`, market value, unrealized gain, and `valuation_status`.

**Pillar C.2 ✅ shipped**:

- Tiingo and CoinGecko adapters, and the `investments prices pull/set/delete/list/token` CLI.
- Per-date user price marks in `app.security_price_overrides` that outrank every market-data-vendor close.
- Trade-implied prices from executions.
- Feed keys bound through the existing `app.security_links` review queue.
- Four `system doctor` price checks. One is a staleness check that warns when a position is still valued from a close older than its security type allows.

### M1K: Multi-currency

🚧 In flight: every amount keeps the currency it arrived in, and conversion is staged on top. Capture is closed; display conversion and realized FX are open. Spec: [`multi-currency.md`](specs/multi-currency.md).

#### M1K.1: capture and integrity ✅ closed

- Every source captures the currency it was given (no blind `'USD'`).
- `core` carries `currency_code` at every monetary grain.
- A profile-level `home_currency` lives in `app.profile_settings` behind an audited repo.
- Every report that sums money sub-totals per currency instead of blending.
- `system doctor`'s `currency_integrity` check fails on unknown-currency rows and warns on mixed ones.

Single-currency profiles are unchanged.

#### M1K.2: display conversion 🚧

Display conversion uses auditable Frankfurter rates and is sequenced after investments. These parts landed, in order:

1. **Rate layer.** `raw.exchange_rates` caches what the provider published, and `app.exchange_rate_overrides` sits behind an audited repo. A top-level `fx` CLI resolves one rate, lists a pair's series, and records or removes a correction.
2. **Demo persona.** `moneybin demo --persona international` builds five accounts in EUR, GBP, CAD, AED, and USD. One is outside the rate provider's published set, so the unpriced-pair path is reachable from a shipped fixture.
3. **Gathering on refresh.** A best-effort `rates` step closes the cascade, fetching each needed pair's whole span while the pipeline already holds the exclusive writer lock. A report read therefore prices rows without a network call or a cache write.
4. **Read-time conversion.** `--display-currency` is on every report command and `display_currency` on the `reports` tool. Both default to the profile's home currency.

Read-time conversion prices the three reports whose rows are one event on one date. The five that aggregate per currency stay sub-totalled, with a machine-readable reason. `investments holdings` totals a mixed-currency portfolio at each position's own close rate.

The spec's Requirement 16, converting investment holdings to the home currency for one net-worth number, stays open. Holdings do not contribute to net worth at all yet, which is Pillar D. The converted daily series additionally needs `core.fct_holdings_daily` (Pillar C.3).

#### M1K.3: realized FX 🚧

- The Core conversion, Currency-lot, and realized-FX foundation was implemented 2026-09-04. It reuses the unchanged investments cost-basis engine.
- Bounded metrics and deterministic $5.00-per-completed-month synthetic ground truth cover it.
- The per-consumed-lot `core:realized_fx` report is implemented with incomplete coverage visible.

Only the deliberate EUR/USD statement tie-out remains, so M1K.3 and its tracker issue, MB-111, stay in progress.

### M1M: Source observations

✅ Shipped: a positioning doc that names where facts observed from a source already live.

| Facts | Where they live |
|---|---|
| Transactions | `raw.*` + `meta.fct_transaction_provenance` |
| Balances | `core.fct_balances` + `app.balance_assertions` |
| M:N curation | `app.match_decisions` |

The doc forbids parallel `core.fct_source_observations` / `core.bridge_transaction_observations` / `app.observations`. It is also the Web UI read map.

Like M0D, this slot's deliverable is the doc itself. The underlying primitives shipped across `matching-*` and `reports-net-worth.md`.

### M1O: Export

Local artifacts are immutable, with a manifest, checksums, and a generated data dictionary. Output-only Sheets destinations manage latest-state tabs separately from inbound connections.

### M1S: Account identity

✅ Shipped: one real account gets one canonical `account_id`, whichever source it arrives from. An `app.account_links` registry and a resolution ladder decide identity. The ladder auto-adopts on a full number or token and confirms on `institution+last4`. Architecture + M1S.1–.6 ✅. Spec: [`account-identity-resolution.md`](specs/account-identity-resolution.md).

**M1S.7–.9** ✅ (#257/#258): cross-source linking didn't fire in live testing. Three capture gaps caused it:

- last4 was never derived into `dim_accounts`;
- mutable CSV labels were keyed hard, so a rename made duplicates;
- the exporter name was used as the institution, so the aggregator bridge was dead.

Three changes closed them:

- capture-into-`dim` plus a capture contract;
- CSV bind-first and format-account decoupling;
- the exporter↔institution split.

All three account-resolving channels (tabular, OFX, PDF) gate before load on an unratified identity, agents included. M1S **unblocks** cross-source txn dedup and the deferred account merge.

### M1T: Merchant identity

✅ Shipped: one real merchant gets one canonical `merchant_id`. Resolution uses Plaid's stable `merchant_entity_id` **before** name matching. Spec: [`merchant-entity-resolution.md`](specs/merchant-entity-resolution.md).

- **Bindings** — `app.merchant_links` holds provider-id → merchant bindings, provider-neutral and N:1 (many provider ids to one merchant).
- **Review** — `app.merchant_link_decisions` is the fuzzy-review queue.
- **Adopt-or-mint ladder** — adopt → auto-bind exact → review fuzzy → mint `created_by='plaid'`.
- **Provider id** — stays in `raw`/`prep`, never `core.fct_transactions`.
- **Backfill** — harvests existing categorizations, with conflicts-only review.

M1T covers identity only; category is Tier-2b, which shipped as [M1U](#m1u-category-source-model). It consumes Tier-1, the capture of Plaid's own fields (`merchant_entity_id`, PR #283).

### M1U: Category source model

✅ Shipped: Plaid's own category codes now categorize transactions, and each result is labelled with its source. Spec: [`categorization-source-model.md`](specs/categorization-source-model.md).

**Method and source are separate.** `categorized_by` stays the *method*. A new `source_type` (aggregator) on `app.transaction_categories` names the source. Provider-native categorization is therefore a labelled source, not a laundered priority integer.

- Merchant matches stamp `rule`.
- A provenance-aware demotion was built, then reverted as inert and harmful to auto-rule health. Provenance precision is deferred.
- A rule or merchant authored after the Plaid import overrides `provider_native` across runs.

**`apply_plaid_categories` ships the categorizer.**

- It reverse-looks-up Plaid PFC (Personal Finance Category) codes against the **M1V category-source bridge**.
- The lookup is two-tier (detailed→primary) and deterministic: one canonical category per transaction.
- It is gated at ≥MEDIUM confidence and runs last-before-AI in `categorize_pending`.
- Provider-native metrics and a `plaid_unmapped` coverage stat ship with it.

The consumer contract (one resolved row per transaction) is unchanged. The opt-in upgrade pass shipped as `improve-ai`, the immediate follow-up. The per-source candidates view remains deferred, with the axis-2 category-seed audit ([M1W](#m1w-category-taxonomy-audit)). M1U consumes Tier-1, the capture of Plaid's own fields (`category_detailed`/`category_confidence`, PR #283).

### M1V: Category source bridge

✅ Shipped: a durable map from a provider's category codes to MoneyBin categories, one per code. The shipped seed covers Plaid. This mapping is axis 1; the category content itself is axis 2 ([M1W](#m1w-category-taxonomy-audit)). Spec: [`category-source-map.md`](specs/category-source-map.md).

- **Flow** — `seeds`/`app.category_source_map` → `core.bridge_category_source_map` (VIEW).
- **Key** — `(source_type, source_category_code)` → `category_id`. It is canonical-by-PK: one category per code, with a deterministic reverse lookup.
- **Tiers** — detailed and primary, via `code_level`.
- **Drift** — `source_taxonomy_version` is the marker.
- **Extension** — the bridge absorbs any aggregator with no schema change.

M1V also made these changes:

- It adds an accounting `class` (income/expense/transfer/debt) to the category dim.
- It re-derives the seed against Plaid's verified PFC taxonomy. That fixes 5 invalid tags and formalizes 16 primary-level rows; the 29-code gap goes to axis-2.
- It hard-cuts `plaid_detailed` (migration `V032`).

The coverage query, typed-payload `class`, and write-path metrics are deferred to the Tier-2b categorizer (M1U) that consumes this bridge.

### M1W: Category taxonomy audit

✅ Shipped: the audit took the seed categories from 108 to 112 (108 − 5 + 9). It tested all 108 against four principles: earn-the-split granularity, class-by-accounting-nature, no redundant or orphan categories, and provider-neutral. Spec: [`category-taxonomy-audit.md`](specs/category-taxonomy-audit.md).

- **Retired 5** duplicates and orphans, resolving the two-mortgage ambiguity to `LNP-MTG`.
- **Added 9**: 6 finer categories from the 29-code triage, plus a 3-category **Family & Kids** group (`FAM`/`FAM-ACT`/`FAM-SUP`).
- **Reconciled the accounting `class`**, with zero reclasses.
- **Hardened the seed-validation test.**

The Family & Kids group was folded in after a cross-aggregator comprehensiveness crosswalk (MX/Mint/Monarch/Maybe) validated the set.

The audit is purely additive on the M1V bridge: seed-content changes, no consumer rewrite. It uses the internal 4-class scheme only. The IRS/chart-of-accounts crosswalk belongs to `us_tax` (M2M).

### M1X: Account subtype detail

🗓️ Planned: validated fields for each account subtype. The spec, `account-subtype-detail.md`, is not yet written.

| Account type | Fields |
|---|---|
| Credit cards | Credit limit, payoff date |
| Loans and mortgages | APR, servicer, escrow, maturity |
| Property | Appraisal data |
| Vehicles | Vehicle metadata |

M1X extends `account-management.md` (M1D) with subtype-aware schema. Today's `app.account_settings` carries flat fields with no subtype validation.

This is a table-stakes competitive gap. Peers, including AI-native competitors, surface liability sub-type detail MoneyBin doesn't yet capture.

M1X is sequenced as the **next increment after M1J investments**. It unblocks a planned Plaid Liabilities sync child spec. That spec mirrors `sync-plaid-investments.md`'s foundation/provider split off `investments-data-model.md`.

### M1Y: Document-account binding

📐 Designed: M1Y stops `transaction_id` rotating when you rename, move, or re-download a file. Spec: [`document-account-binding.md`](specs/document-account-binding.md).

**The problem.** Today an unregistered tabular file's account key is `slugify(stem) + digest(bytes)`. Next month's export therefore re-keys every row and orphans all `app.*` curation.

**The identity split.**

- **Document identity** is `source_document_key`, a truncated SHA-256 of the artifact's bytes.
- **Account identity** is a minted opaque key bound by an explicit human decision.
- **Row identity** splits the overloaded `source_transaction_id` in two, selected once as `identity_component`:
    - the source's own id, which is nullable — NULL is now its honest answer;
    - MoneyBin's `source_row_key`.

**The path becomes informational.** `source_file` → `source_path`. In 3 of 6 channels it is already a batch token rather than a path, and in a 4th a bare basename. The matcher's physical-import guard moves onto the document key, which closes the same-path re-import blind spot.

**Relation to M1S.** M1Y extends M1S rather than replacing it. A minted key is a `source_native` ref, so `app.account_links` needs no new `ref_kind`.

**The migration.** There is one (V052). It is schema-only and written to be deleted wholesale in a later pre-release reset. It preserves two groups of tables:

- the six `raw.*` tables a re-import cannot rebuild;
- the three Plaid investment tables, whose rows are carried across the reshape. `source_document_key` is derived in place from the `sync_{job_id}` already in `source_file`.

Clearing the Plaid investment tables would permanently change opening positions and cost basis. The opening-lot bootstrap anchors to the first snapshot, and a forced pull can only add the newest.

The migration writes exactly three things beyond schema:

- a source key per existing manual account;
- a pre-clear row-count baseline, so doctor can report unrecovered Plaid history;
- a re-pointing of the `app.account_links` rows whose `source_origin` came from the old `--account-name` fallback. The spec's R8 makes `source_origin` a constant for unregistered formats; the re-pointing keeps it from stranding bindings the user already confirmed.

**Doctor coverage.** M1Y extends `moneybin system doctor` to all six `app.*` tables hard-coupled to `transaction_id`. No FK exists there to cascade.

---

## M2 — Analysis & Reports

Every essential analysis feature a serious user (and the PFM field) expects, built on the now-complete ingestion data. Each answer is traceable back to source rows via lineage. Partly shipped.

Rows marked *Detail* have a section under the table.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M2A** | Reports recipe library | Shipped | 8 registered report routes at ship; **Superseded by M2B.2**. [Detail](#m2a-reports-recipe-library). |
| **M2B** | Net worth & balance tracking | ✅ | M2B.1 through M2B.4 ✅ shipped. [Detail](#m2b-net-worth-and-balance-tracking). |
| **M2C** | Monthly budgets, target-vs-actual, **rollovers** | 📐 | Rewrite of [`budget-tracking.md`](specs/budget-tracking.md). Targets and target-vs-actual come first, [in Early Access](#budgets-and-recurring-bills). |
| **M2D** | Recurring / subscription review workflow | 🗓️ | Accepted definitions + evidence + report impact — reviewable, with provenance. Confirming a charge and its next date come first, [in Early Access](#budgets-and-recurring-bills). |
| **M2E** | Reimbursements / transaction links | 🗓️ | Reversible linking of refunds, reimbursements, shared expenses. |
| **M2F** | Goals | 🗓️ | Allocate balances toward named goals with progress + projected target dates. |
| **M2G** | Cash-flow projection | 🗓️ | Forward balance from scheduled/recurring items; bundles with M2D. |
| **M2H** | Anomaly detection | 🗓️ | A window compared against a trailing-N-month baseline. |
| **M2I** | "Show me the SQL" report lineage | ✅ | The warehouse trust primitive. Shipped inside M2P.2 (R6) as `moneybin reports explain <handle>`. [Detail](#m2i-report-lineage). |
| **M2J** | Report subscriptions / digests | 🗓️ | Scheduled report recipes + params + lineage + optional cited prose. |
| **M2K** | Asset tracking (real estate, vehicles, valuables) | 📐 | Periodic valuations, net-worth integration. [`asset-tracking.md`](specs/asset-tracking.md). |
| **M2M** | Reference packages: `assets` + `us_tax` | 📐 | Ship at Platinum, the top [quality tier](specs/extension-contracts.md#quality-scale); `us_tax` builds on M1J investments. Worked examples for community packages. |
| **M2N** | LLM prose summaries | 🗓️ | Deterministic numbers; AI writes prose only from cited refs. |
| **M2O** | Queryable internal schemas | ✅ | `reports.*`, `raw`, and `prep` readable through `sql_query`. [Detail](#m2o-queryable-internal-schemas). |
| **M2P** | Reports surface: one report contract, dynamic + materialized modes | 🚧 | M2P.1 foundation ✅ shipped; M2P.2 dynamic reports ✅ shipped (absorbed M2I); M2P.3 materialization & distribution 🗓️. [`reports-overview.md`](specs/reports-overview.md). |

### Analysis-Complete gate

M2 closes when all of these hold:

- Each major report has a correctness scenario checked against synthetic ground truth.
- Categorization and transfer-detection accuracy hold their thresholds.
- Budget/recurring/reimbursement scenarios pass.
- Every report number is explainable through lineage.

### M2A: Reports recipe library

- **As shipped:** 8 registered report routes, backed by seven `reports.*` SQLMesh views. Six were `@report` SQL runners and two were service-backed net-worth routes.
- **Superseded by M2B.2:** 10 registered routes, all `@report`-backed over 10 `reports.*` views; no service-backed route remains.

### M2B: Net worth and balance tracking

**M2B.1 ✅ shipped**: daily carry-forward, reconciliation deltas, and per-currency aggregation. Spec: [`reports-net-worth.md`](specs/reports-net-worth.md).

**M2B.2 ✅ shipped**: net worth is answerable by a rerunnable query at three grains. Spec: [`reports-net-worth-sql-surface.md`](specs/reports-net-worth-sql-surface.md).

- **One report and one view per grain** — day, currency x day, and account x day.
- **Conversion in SQL** — home-currency conversion runs over a window-bounded daily rate spine.
- **Freshness as columns** — balance and rate freshness are published.
- **Date-scoped archival** — closing an account stops rewriting its own history.
- **One runner pattern** — both service-backed net-worth reports are retired onto `@report` runners.
- **One date range** — each report takes the same optional range, so the snapshot/history split retires too.

M2B.2 also sets the repo-wide rule that a report's id, view, and CLI command share one name. It closes its own slice of the release bar. An unpriced currency makes the total visibly incomplete (Requirement 7) rather than contributing a silent zero.

**M2B.3 ✅ shipped**: the unanchored-account guard, Requirement 14 of the same spec. It was delivered apart from M2B.2 so the release gate does not retire when M2B.2 closes.

- **Condition** — an eligible account has evidence of holding value (priced holdings or recorded transaction activity) and no balance observation at all.
- **Effect** — the total is NULL with a count beside it, rather than contributing a silent zero.
- **`net_worth_unanchored_accounts` (`fail`)** — the `system doctor` check that enforces the release-gating claim.
- **`net_worth_stale_balance` (`warn`)** — the second check, which flags an aging balance without blocking release.

The guard is scoped to the account rather than the date. The dated position spine it would otherwise need is Pillar C.3.

**M2B.4 ✅ shipped**: the guard moves onto `core.fct_balances_daily`. Spec: [`net-worth-guard-on-daily-balances.md`](specs/net-worth-guard-on-daily-balances.md).

- An unanchored account gets dated NULL-balance rows, and every row carries `in_net_worth`.
- Each rung withholds its total from one aggregation, the currency rung included.
- `core.dim_unanchored_accounts` is deleted.

### M2I: Report lineage

For every report, `moneybin reports explain <handle>` states:

- its query in both forms;
- the derived class of each column and where that column came from;
- its upstream lineage;
- its drift freshness;
- whether it can graduate to a materialized view.

It covers all three tiers and is CLI-only. No MCP tool name was admitted for it.

### M2O: Queryable internal schemas

✅ Shipped: AI clients can read `reports.*`, `raw`, and `prep` through `sql_query`. Spec: [`queryable-internal-schemas.md`](specs/queryable-internal-schemas.md).

- **Phase 1** — `reports.*` is readable through `sql_query`. Each column's `DataClass` comes from its declaration on `@report` (ADR-013), so masking matches the typed report tools.
- **Phase 2** — `raw` and `prep` are readable too, behind 70 CRITICAL-column declarations. Every other value is returned as stored. `raw.pdf_*` rows are gated on consent.

Saved reports read the same five schemas.

---

## M3 — Productization & Distribution

M3 makes MoneyBin delightful and acquirable. It layers packaging, distribution, and the web UI on top of the M1 engine and M2 analysis work above, both still in progress.

Rows marked *Detail* have a section under the table.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M3A** | Evaluator/testing surface (**pulled forward**) | 🚧 | `moneybin demo` preset + first-run wizard + a **narrow** Web review console. Demo preset shipped. [Detail](#m3a-evaluator-surface). |
| **M3B** | Install & packaging | 🚧 | GitHub Releases + Homebrew formula + `.mcpb` bundle + MCP Registry entry, all Public Beta items. [Detail](#m3b-install-and-packaging). |
| **M3C** | Full Web UI | 🗓️ | Extends the M3A console to the complete dashboard surface; **built on M3L**. [Detail](#m3c-full-web-ui). |
| **M3D** | Authenticated remote MCP | 📐 | Self-hosted Public Beta. [Detail](#m3d-remote-mcp). |
| **M3E** | Migration guides | 🗓️ | Mint/Tiller/YNAB/Actual/Maybe/OFX; each gated on its import path being real. |
| **M3F** | Doc polish + landing + screenshots + demo video | 🚧 | Earned positioning — after the core is real. Doc polish shipped. [Detail](#m3f-doc-polish-and-landing). |
| **M3G** | Generated agent financial-context briefing | 🗓️ | Briefing layer from warehouse state; any MCP exposure remains unnamed until bounded-registry admission. |
| **M3H** | Hosted launch | 🗓️ | Auth + billing + per-user encrypted DuckDB + GDPR + on-call. **Deployment choice, not the headline.** [Detail](#m3h-hosted-launch). |
| **M3I** | Extension contributor UX | 🗓️ | Scaffolders, validator, plugin bundle; in-tree provider sweep to the Platinum [quality tier](specs/extension-contracts.md#quality-scale). |
| **M3J** | Self-host / headless operations | 🗓️ | Gated on `moneybin-sync`. Operator guides + any build specs. |
| **M3K** | CLI / MCP UX standards | 📐 | Interaction patterns, output formatting, prompt/resource conventions. [Detail](#m3k-cli-and-mcp-ux-standards). |
| **M3L** | Shared UI architecture (foundation) | 📐 | One `ui-core` behind two shells — Web UI and MCP App. Prerequisite for M3A/M3C/M3M. [Detail](#m3l-shared-ui-architecture). |
| **M3M** | MCP App surface | 🗓️ | **Paused on an upstream host fix (2026-06-12).** [Detail](#m3m-mcp-app-surface). |
| **M3N** | MCP first-run setup (**pulled forward**) | ✅ | `mcp serve` always boots with no profile; the first tool call drives profile creation. [Detail](#m3n-mcp-first-run-setup). |
| **M3O** | First-party directory listings | 📐 | Claude Connectors Directory + ChatGPT Apps SDK. **Held until Public Beta is validated.** [Detail](#m3o-first-party-directory-listings). |
| **M3P** | AI Data integrations | 📐 | Live queries use M3D. [Snapshot and compatibility requirements](specs/claude-dashboard-integration.md). |
| **M3Q** | Backend for finance apps people build | 🗓️ | **M3Q.1** full local web API; **M3Q.2** app-building docs for coding agents; **M3Q.3** published example app. [Detail](#early-access-primary-goal). |

### Pre-Distribution gate

M3 work proceeds once all of these hold:

- The full suite is green.
- The anonymized real-data parity check passes.
- `system doctor` is clean on a real profile.
- Privacy/PII/security checks pass.

Two groups deliberately precede this gate; see [Release stages](#release-stages):

- the Public Beta items including the M3A demo and wizard, M3B distribution and self-hosted M3D under its security acceptance criteria
- the other self-serve, no-vendor-review tester-distribution channels (Claude Code plugin).

The rest of M3, including hosted deployment and the human-reviewed directory listings (M3O), waits. **v1 is General Availability.**

### Extensibility across milestones

The contributor surface — adding reports, analysis packages, and providers — is a stated differentiator. It is deliberately narrower than a general plugin SDK. The contract is specified in [`extension-contracts.md`](specs/extension-contracts.md).

- **M1 (M1Q)** — the framework, which is engine work.
- **M2 (M2M)** — the reference packages, `assets` and `us_tax`.
- **M3 (M3I)** — the contributor-facing tooling and docs.

### M3A: Evaluator surface

🚧 The evaluator surface lets someone try and check MoneyBin: a demo preset, a first-run wizard, and a narrow web review console. The console covers categorization, import, doctor, and lineage, and is **built on M3L**.

The surface ships early as a *testing/trust* surface so the M1 core is legible. It is still productization, hence M3.

- **Public Beta** — the CLI wizard and demo preset. The demo preset is shipped: [`demo-preset.md`](specs/demo-preset.md) (✅ `moneybin demo`).
- **Early Access** — the web console (see [Release stages](#release-stages)).

### M3B: Install and packaging

Each release also goes to PyPI as `moneybin-finance`. [`ai-client-compatibility.md`](specs/ai-client-compatibility.md) designs the packaging ladder and per-client blessed paths:

- Claude Code plugin/marketplace;
- MCP Registry publish;
- install-badge deep links;
- Antigravity T1 install.

At close, README/docs also add earned quality-gate trust signals, per [`user-facing-doc-polish.md`](specs/user-facing-doc-polish.md) Requirement 19. The signals are doctor, scenario suite, CI/security checks, privacy/redaction, and audit/undo. Each is linked only when the underlying check exists and is inspectable.

### M3C: Full web UI

The dashboard surface is backed by real domains. The same web UI is planned to run locally and on the hosted tier.

### M3D: Remote MCP

📐 The [authenticated remote MCP design](specs/authenticated-remote-mcp.md) targets self-hosted Public Beta. The [Public Beta checks](#public-beta-bar) must pass before support begins.

- **Clients** — Claude and ChatGPT web. Mobile MCP was undocumented in July 2026 and needs verification at M3D.
- **Identity** — one owner with independent HTTP and Pocket ID/OIDC services per profile. MoneyBin handles consent, unlock and revocation. MoneyBin-hosted access uses Auth0 in Early Access.
- **Lifetime** — the local MCP session or a foreground CLI process starts and stops remote access. Lock or sleep pauses access until local Resume. A shorter timer remains optional.
- **Access** — one connection per assistant and profile covers chat and analysis. Today’s report approval excludes writes. Public Beta requires reads and a financial change covered by one informed approval. Full financial tool parity follows separately.
- **Client compatibility** — see the [OAuth and client acceptance requirements](specs/ai-client-compatibility.md).

### M3F: Doc polish and landing

Doc polish is specified in [`user-facing-doc-polish.md`](specs/user-facing-doc-polish.md) (implemented). The landing page, screenshots, and demo video remain undone. They are gated on the founder reopening the public-preview posture question; see [Post-launch / Beyond v1](#post-launch--beyond-v1).

### M3H: Hosted launch

MoneyBin-hosted sync ships in Early Access; v1 is General Availability.

### M3K: CLI and MCP UX standards

**M3K.1** [`agent-visualization.md`](specs/agent-visualization.md) (draft) specifies chart-ready projections and presentation hints.

**M3K.2** [`mcp-tool-surface-scaling.md`](specs/mcp-tool-surface-scaling.md) (in progress) defines:

- one bounded, capability-complete registry of 50 intent-shaped tools;
- a generic report runner;
- consumer-driven output-schema admission;
- count/metadata gates.

Capable hosts may defer schemas from that same registry; generic clients receive it in full.

**M3K.3** [`cli-output-coherence.md`](specs/cli-output-coherence.md) (✅ shipped) gives the CLI's text branch:

- three named renderers;
- per-report default column sets with `--wide`;
- one money formatter with redundant sign encoding;
- quiet-on-success checks;
- message hygiene that keeps MCP tool and service function names out of human output.

The broader `mcp-ux-standards.md` umbrella is still planned.

### M3L: Shared UI architecture

📐 Designed: the web UI and the MCP App share one component core, `ui-core`. It is React + shadcn/Tailwind/Tremor. `MoneyBinClient` is transport-agnostic, and the bundle is embedded in the Python wheel. See [`ui-architecture.md`](specs/ui-architecture.md) and [ADR-014](decisions/014-shared-ui-architecture.md).

### M3M: MCP App surface

M3M renders MoneyBin's own dashboards inside an MCP host (Claude, ChatGPT, …), built on M3L's `ui-core`.

A walking-skeleton spike verified MoneyBin's server side end-to-end (FastMCP `_meta.ui` + `ui://` serving). Shipping hosts don't render MCP Apps yet ([ext-apps #671](https://github.com/modelcontextprotocol/ext-apps/issues/671), [claude-ai-mcp #165](https://github.com/anthropics/claude-ai-mcp/issues/165)).

The web shell (M3A/M3C) ships first. M3M resumes when a host renders. The verdict is in [`ui-architecture.md`](specs/ui-architecture.md), open question #1.

### M3N: MCP first-run setup

The first tool call drives profile creation in one of three ways:

- **Claude Desktop bundle** — it uses the name entered on the install screen.
- **Clients that support prompts** — MoneyBin asks for the name.
- **Tools-only clients** — MoneyBin returns one structured `setup_required` envelope.

This fixes the interactive wizard corrupting the JSON-RPC stream. It was pulled forward for the near-term distribution surface. Spec: [`mcp-first-run-setup.md`](specs/mcp-first-run-setup.md).

### M3O: First-party directory listings

📐 Designed: list MoneyBin in the Claude Connectors Directory and ChatGPT Apps. These are the only channels that reach ordinary consumer users. ChatGPT Apps SDK listings are distributed to users as "Plugins". Spec: [`ai-client-compatibility.md`](specs/ai-client-compatibility.md) (draft).

M3O is gated on M3D (authenticated remote) and a human-review workflow. No officially-reviewed listing comes before the product is tested.

Self-serve channels (PyPI, `.mcpb`, Claude Code plugin, Homebrew, MCP Registry) ship earlier as tester distribution.

---

## Post-launch / Beyond v1

Designed or noted, but not gating launch. Listed without commitment.

- **Privacy tiers + consent model** deepening. Framework spec at [`privacy-and-ai-trust.md`](specs/privacy-and-ai-trust.md).
- **Connect: more live sources** — Airtable, Smartsheet, and Notion connectors under the same connection-lifecycle pattern as Google Sheets (M1F).
- **AI-assisted parsing of non-PDF file types** — the smart-import bridge (ships first for PDF in M1I) applied to other formats.
- **ML-powered categorization + merchant entity resolution.** Needs accumulated labeled data from real users.
- **FIRE / retirement projection** (Monte Carlo, Roth conversions, RMDs). A wealth analysis package on top of M1J — built only after the investment ledger is correct, never as a shallow dashboard.
- **Multi-account-holder sharing / household ownership.** Single-user is the v1 posture; if adopted, modeled as core ownership bridges, not app-only filters.
- **EU Open Banking** sync providers. After Plaid and SimpleFIN (M1G.5) validate the sync framework.
- **Public-preview landing page, screenshots, and demo video.** Not committed to any milestone; gated on the founder reopening the public-preview posture question. Scoped originally in [`user-facing-doc-polish.md`](specs/user-facing-doc-polish.md), whose docs-only scope shipped without them.

---

## Explicitly out of scope

The items below are not on the roadmap — many never will be. Solo capacity
stays focused. Where one is a hard requirement, the noted alternative is the better fit
(the [audience guide](audience.md) has the full table).

- **Native mobile apps.** The planned web UI will run in a phone browser; account linking and editing stay on desktop.
- **Envelope budgeting.** Use YNAB or Actual Budget.
- **Direct broker APIs beyond Plaid.** CSV import covers the long tail.
- **Receipt scanning, per-item OCR, and email-forwarding ingestion.**
- **Tax-form generation** (Schedule D, Form 8949). The `us_tax` package ships reporting helpers, not official form output.
- **Public REST API.** Built when a real consumer requests it.
- **Windows native distribution.** macOS is the primary target; Linux runs from source.
- **Enterprise / SOC 2 path.** Consumer and indie tier; revisit on enterprise signal.
- **Crypto-heavy or DeFi-only tracking.** Use Rotki.
- **Small-business accounting with payroll.** Use QuickBooks.

## Design references

Specs live in [`docs/specs/`](specs/), indexed by [INDEX.md](specs/INDEX.md);
decision records in [decisions](decisions/). A spec can be more granular than
this page; the roadmap stays the canonical map of milestone addresses and
product direction.

## Next steps

- **Try what has shipped:** [Getting started](guides/getting-started.md) goes from a source install to first reports.
- **Contribute:** [CONTRIBUTING.md](../CONTRIBUTING.md) covers setup, the branch workflow, and when a change needs a spec.
