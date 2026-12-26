<!-- Remote MCP and Dashboard scope reviewed: 2026-10-30; other scope: 2026-09-18 -->
# Roadmap

MoneyBin is pre-v1 and solo-maintained. The AGPL license guarantees the code
outlives the maintainer — anyone can fork, host, or continue development under
the same terms. This page shows direction, not dates; we don't commit to dates
pre-v1.

For what you can use now, see [What Works Today](features.md); the
[Changelog](../CHANGELOG.md) carries the dated record.

## Where it stands

The engine comes before the storefront: each milestone closes on a falsifiable
gate, not a calendar date. The Plaid link → sync → reconcile flow is
author-tested against a production account but still needs non-author
validation. Start with the synthetic `moneybin demo` profile to explore the
product without real financial data.

## Milestones and their gates

| Milestone | Focus | Closes when | State |
|---|---|---|---|
| **M0 — Foundation** | Secure local storage, CLI/MCP frameworks, privacy middleware | Shipped. | ✅ |
| **M1 — Ingestion Core** | Every way money gets in, landing in one trustworthy encrypted warehouse | Every import format passes an end-to-end scenario; a multi-currency round-trip reconciles to a bank statement within $0.01; investment cost basis ties to a real broker 1099-B for a full tax year; `system doctor` is clean. | 🚧 |
| **M2 — Analysis & Reports** | Every essential report, each answer traceable to source rows | Each report has a correctness scenario against known ground truth; categorization and transfer accuracy hold their thresholds; every number is explainable via lineage. | 🚧 |
| **M3 — Productization & Distribution** | Evaluation, packaging, web UI, and the opt-in hosted tier | The full suite is green; the anonymized real-data parity check passes; privacy and security checks pass. | 🚧 |

Three releases cut across those gates: **Public Beta** (installable, guided
CLI setup, self-hosted sync and authenticated remote MCP), **Early Access** (feature-complete, adds
the minimal browser surface and MoneyBin-hosted sync), and **General
Availability** (v1, publicized). [Release stages](#release-stages) has the bar
for each.

## Current and planned increments

| Address | Outcome | Status |
|---|---|---|
| **M0** | Encryption, multi-profile storage, database coordination, CLI/MCP foundations, privacy controls, integrity checks | ✅ shipped |
| **M1A–M1F** | Tabular and financial-file imports, inbox workflow, matching, categorization, curation, Google Sheets | ✅ shipped |
| **M1G** | Plaid cash, credit-card, and investment sync | ✅ shipped; non-author validation open — [sync-plaid.md](specs/sync-plaid.md) |
| **M1I** | Native PDF import: deterministic recipe ladder, saved per-format replay, agent-bridge escalation | ✅ shipped — [smart-import-pdf.md](specs/smart-import-pdf.md) |
| **M1J** | Investment ledger, tax lots, cost basis, realized gains, Plaid investment ingestion | 🚧 ledger shipped; closes on a real-broker 1099-B tie-out; broker-carried market prices shipped (M1J.3 phase C.1 — positions carry market value and unrealized gain), independent feeds and user price marks shipped (C.2 — Tiingo and CoinGecko); per-account investment source choice shipped (M1J.8); review-first whole-event matching implemented and synthetically verified (M1J.7; real-history validation pending); the daily series designed (C.3), net-worth integration (M1J.4), dividend diff-detection (M1J.2), split-source symmetry (M1J.5) and pre-window valuation (M1J.6) remain — [investments-data-model.md](specs/investments-data-model.md), [investment-source-choice.md](specs/investment-source-choice.md), [investment-event-matching.md](specs/investment-event-matching.md), [investments-price-feeds.md](specs/investments-price-feeds.md) |
| **M1H, M1Q** | Import confirmation and contributor extension contracts | 🚧 — [smart-import-confirmation.md](specs/smart-import-confirmation.md), [extension-contracts.md](specs/extension-contracts.md) |
| **M1K** | Multi-currency (capture shipped; conversion staged on top) | 🚧 — [multi-currency.md](specs/multi-currency.md) |
| **M1L–M1P** | Recovery completion, pipeline reconciliation, export bundle, anonymized fixtures | 🚧/✅/📐 per increment — see the [spec index](specs/INDEX.md) |
| **M1S–M1W** | Cross-source account, merchant, and category identity resolution; category taxonomy audit | ✅ shipped |
| **M1R, M1X** | Format-compatibility fixtures; account subtype detail and Plaid liabilities | 🗓️ planned |
| **M1Y** | Document–account binding and transaction-identity stability | 📐 — [document-account-binding.md](specs/document-account-binding.md) |
| **M2A–M2B** | Curated reports plus net-worth and balance tracking | ✅ shipped — M2A, M2B.1, M2B.2, and M2B.3's unanchored-account guard ([reports-net-worth-sql-surface.md](specs/reports-net-worth-sql-surface.md)), and M2B.4's move of that guard onto the daily balance spine ([net-worth-guard-on-daily-balances.md](specs/net-worth-guard-on-daily-balances.md)) |
| **M2C–M2P** | Budgets, recurring review, goals, projections, packages, richer report lineage | 📐/🗓️ per increment — see the [spec index](specs/INDEX.md) |
| **M3A** | Safe evaluator path: `moneybin demo` and first-run | 🚧 demo shipped; first-run work remains |
| **M3B** | Packaging and tester distribution (Homebrew, `.mcpb`, and MCP Registry for Public Beta) | 🚧 release automation in place, `.mcpb` bundle included; nothing published yet |
| **M3C** | Local web UI for review, data quality, accounts, reports | 📐 — [ui-architecture.md](specs/ui-architecture.md) |
| **M3D** | Authenticated remote MCP for cloud clients | 📐 — [authenticated-remote-mcp.md](specs/authenticated-remote-mcp.md); self-hosted Public Beta first, hosted identity in Early Access |
| **M3H, M3J** | Opt-in hosted tier and broader self-host/headless operations | 🗓️ planned; MoneyBin-hosted service is Early Access |
| **M3E–M3G, M3I** | Migration guides, doc polish and landing, agent context resource, extension contributor UX | 🚧/🗓️ per increment |
| **M3K–M3M** | CLI/MCP UX standards, shared UI architecture, MCP App surface | 📐/🗓️ per increment |
| **M3N** | MCP first-run setup (elicitation-driven profile creation) | ✅ shipped |
| **M3O** | First-party directory listings (Claude Connectors Directory, ChatGPT Apps) | 📐 — [ai-client-compatibility.md](specs/ai-client-compatibility.md) |
| **M3P** | Native Claude Dashboards: live and self-contained cloud snapshots | 📐 — [claude-dashboard-integration.md](specs/claude-dashboard-integration.md); native compatibility gates remain open |

Deliberately, the **front end is sequenced after the engine and the reports**. A narrow review console ships earlier (M3A, pulled forward) — but as a *testing and trust* surface, not a user-acquisition play. We'd rather be complete and correct than first.

### Release stages

Three releases, in order. Each one's bar is a set of conditions, not a date.

| Release | What it is | Public contracts |
|---|---|---|
| **Public Beta** | Installable self-hosted test build. Guided CLI setup, local stdio MCP, authenticated self-hosted remote MCP, and sync through a server you host with your own Plaid credentials. No MoneyBin Cloud login required. No announcement. | May still change without a migration path. |
| **Early Access** | Feature-complete. Adds the minimal browser surface (M3A on M3L) and MoneyBin-hosted services with Auth0 identity. | Freeze here: CLI commands, MCP tools, `core`/`app` schema, on-disk formats. |
| **General Availability** | v1, publicized. Early Access plus the remaining investment, tax and asset, everyday-planning, and extensibility work. | Changes need a migration or deprecation path. |

#### Public Beta bar

Public Beta precedes the milestone gates above. Its bar is deliberately narrower than Ingestion-Complete — it makes MoneyBin *installable* without declaring the engine *done*:

1. **Imports validated** — every shipped import format driven end-to-end against real data.
2. **Net worth correct out of the box** — a fresh install produces an accurate net-worth number across every connected source, or says plainly that it cannot. This is the engine, not the analysis on top of it: a currency with no rate makes the total visibly incomplete rather than silently contributing zero, and so does any eligible account with evidence of holding value — priced holdings, or recorded transaction activity — and no balance observation of any kind, whether that account is a NULL-balance Plaid connection, a tabular import with no balance column, or a manual account with postings and no assertion (M2B.3's guard). Sophisticated analysis waits; a wrong number does not get to ship. (M2B.2 Requirement 7 and M2B.3 — [`reports-net-worth-sql-surface.md`](specs/reports-net-worth-sql-surface.md).)
3. **Self-hosted Plaid round-trip** — link → sync → reconciled balances on a real account, through a sync server the user runs with their own Plaid credentials. Built and validated end-to-end against a Production Plaid account by the author; not yet exercised by a non-author user.
4. **Guided CLI setup** — the first-run wizard and `moneybin demo` preset (from M3A) take a fresh install to a doctor-checked first result.
5. **Distribution** — a Homebrew formula, the `.mcpb` bundle, and the official MCP Registry entry that lists the bundle. Availability, not promotion.
6. **Authenticated self-hosted MCP** — the M3D consent, profile isolation, unlock/revocation, real Claude/ChatGPT client, and operational acceptance criteria pass without a MoneyBin Cloud account. Hosted deployment remains Early Access.

The full test suite, `system doctor`, and privacy/security checks must be green for the release artifacts, and no `sql_query` projection may return a CRITICAL value unmasked. Deliberate bit-by-bit reconstruction through filter conditions is a documented limit (`privacy-data-classification.md` → "What the masking protects against"). **Distribution is not launch**: no announcement, no landing push — marketing waits until the product proves itself in daily use.

The minimal web surface remains Early Access. Authenticated remote MCP now targets
self-hosted Public Beta under [its security contract](specs/authenticated-remote-mcp.md);
public HTTPS reachability does not require MoneyBin-hosted compute. The transport's
consent, isolation, real-client, and operational acceptance gates must pass before
it is supported. Hosted service remains Early Access. Native Claude Dashboard
behavior is a separate [integration contract](specs/claude-dashboard-integration.md).

The distribution channels split on one line: **does the channel require a vendor human-review workflow?** Self-serve channels that don't — a Homebrew tap, the `.mcpb` bundle, the Claude Code plugin, the MCP Registry — are *tester distribution*: they may be prepared and made available to testers ahead of Public Beta. Only first-party directory listings that do require human review (M3O) are held until Public Beta is validated. (Full ladder: [`ai-client-compatibility.md`](specs/ai-client-compatibility.md).)

Investments (M1J) jumped this queue: its foundation (Pillars A+B — the investment-transaction ledger and four-method cost-basis engine) shipped 2026-07-09, ahead of Public Beta. The remaining post-release wave is **investments Pillars C/D (price feeds, net-worth integration) → account subtype detail & Plaid liabilities (M1X) → multi-currency (M1K) → budgets (M2C)**. Those still close the Ingestion-Complete and Analysis-Complete gates and still gate General Availability; they no longer gate Public Beta. **One piece of Pillar D does not wait**: release bar item 2 asks the net-worth number to be right or to admit it isn't, and that guard is cheap while the integration is not. Until holdings feed net worth, an account with priced holdings or recorded transaction activity and no balance observation must make the total visibly incomplete rather than contribute a silent zero (M2B.3). The same line separates M1K from the release bar: the beta needs M2B.2's rate spine over the rates M1K.2 already captures, not the rest of M1K's conversion work.

### How to read the addresses

Each milestone breaks into **increments** (`M1A`, `M1B`, …) — a coherent capability that closes on its own, roughly one spec. Where an increment is decomposed into discrete design/PR units, those are **work items** (`M1J.1`, `M1J.2`). The milestone is the gate; increments and work items are addresses within it, not separate gates.

> **Note (2026-05-30):** the milestone taxonomy was unified. Earlier versions used a flat M0–M3F grid where the numbers carried a different meaning; the four milestones above are now the scheme. `CHANGELOG.md` dated sections below the revision line use the old grid.

## Status legend

| Icon | Meaning |
|---|---|
| ✅ shipped | Merged to `main` and working end-to-end |
| 🚧 in flight | Implementation underway; partial surface available |
| 📐 designed | Spec exists; no implementation yet |
| 🗓️ planned | On the roadmap; no spec yet |

---

## M0 — Foundation ✅ shipped

The engine room — the generic substrate every later milestone builds on. No domain-specific features here.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M0A** | Encryption at rest (AES-256-GCM), secret store, multi-profile isolation | ✅ | Passphrase or OS keychain. [`privacy-data-protection.md`](specs/privacy-data-protection.md). |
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

Every planned way your money gets in lands cleanly — with the *ergonomics* (confidence/confirm + saved per-institution templates) — in a correct, auditable, multi-currency-aware warehouse, and a real-data parity harness proves it. Mostly built; completing now.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M1A** | File import: tabular (CSV/TSV/Excel/Parquet) + OFX/QFX/QBO + watched-folder inbox + refresh pipeline | ✅ | Auto-detects Tiller/Mint/YNAB/Maybe. [`smart-import-tabular.md`](specs/smart-import-tabular.md). |
| **M1B** | Matching engine: cross-source dedup, transfer detection, golden-record, N-way collapse | ✅ / 🚧 | Content hashes + two-signal transfer scoring (date distance, keyword). **M1B.4 🚧:** centralize match-decision consequences and make matcher/`doctor` consume one read-only candidate plan. [`matching-consistency-boundaries.md`](specs/matching-consistency-boundaries.md). |
| **M1C** | Categorization engine: auto-rules, bulk, cold-start, memo-aware matching | ✅ | Review queue surfaces proposed rules. **M1C.1 ✅ shipped**: one definition of which transactions need a category — an `is_categorizable` column on `core.fct_transactions` replaces the `core.uncategorized_queue` view and the predicate copied into the categorization service, with no change to what the CLI or MCP returns. [`categorizable-transactions.md`](specs/categorizable-transactions.md). |
| **M1D** | Account management: list/get/set/resolve, reversible merge | ✅ | [`account-management.md`](specs/account-management.md). |
| **M1E** | Transaction curation: notes, tags, splits, manual entry, audit log | ✅ | [`transaction-curation.md`](specs/transaction-curation.md). |
| **M1F** | Google Sheets connect (live tabular source via direct OAuth) | ✅ | Airtable/Smartsheet siblings planned. [`connect-gsheet.md`](specs/connect-gsheet.md). |
| **M1G** | Plaid sync | 🚧 | Phase 1 (cash + credit) ✅; the link → sync → reconcile round-trip is built and validated against a Production Plaid account by the author. **Plaid-Investments (M1G.4) ✅ shipped**: securities, investment transactions, and dated holdings snapshots ride the same `sync pull` job into the investment ledger via an adopt-or-mint security-identity resolver (review queue on any ambiguity) and an opening-lot bootstrap for pre-window positions; `system doctor` gains nine investment checks. The fee-inclusion convention ships a conservative default pending Plaid Sandbox golden data; split-multiplier derivation also ships a conservative default (every Plaid split is held out of the ledger for review), but **not** pending Sandbox data — no Sandbox payload can carry a split row, so M1J.5 owns the derivation contract instead; staging event groups remain NULL, while M1J.7 owns validated reinvest construction and explicitly defers compound internal-transfer and corporate-action construction. End-to-end integration tests are gated on moneybin-sync implementing the contract. [`sync-plaid-investments.md`](specs/sync-plaid-investments.md). Remaining: validation by a non-author user. **M1G.5 🚧 in progress**: SimpleFIN cash/credit sync through moneybin-sync for Early Access; client and broker merged, synthetic acceptance passed, deployment verification and non-author live acceptance pending ([sync-simplefin.md](specs/sync-simplefin.md)). [`sync-plaid.md`](specs/sync-plaid.md). Warehouse-wide UTC normalization is an in-progress prerequisite for M1G.5; [contract](specs/warehouse-utc.md). |
| **M1H** | Confirm-the-columns confidence layer | 🚧 | Confirmation & confidence contract + cross-channel `import_preview`→`import_confirm` implementation ✅ (PR #227); saved layouts reuse silently. Remaining channels wire in as M1I/M1Q land. [`smart-import-confirmation.md`](specs/smart-import-confirmation.md). |
| **M1I** | Native PDF import | Shipped | Phase 1 seed path shipped (PR #228). Phase 2a deterministic recipe ladder + replay + transactions routing shipped (PR #233): auto-derived recipes persist to `app.pdf_formats` keyed by layout fingerprint and replay for free on the next statement; reconciliation gate (±1¢) routes transaction-shaped PDFs to `raw.tabular_transactions`. Phase 2b shipped: a layout the deterministic rung can't crack escalates to the driving agent (`import_files`/`import_preview` return a bridge payload), and `import_confirm(preview_id=..., bridge_response=...)` re-runs the agent's recipe, reconciles, persists, and loads (MCP-only; gated on the agent caller); a drifted saved recipe auto-`bump_version`s on replay-guard re-derive; a scanned/image-only PDF (no text layer) returns an explicit unsupported outcome. The in-process LLM/vision rung (reading scanned PDFs without a driving agent) is deferred (Out of Scope). [`smart-import-pdf.md`](specs/smart-import-pdf.md). |
| **M1J** | Investments core | 🚧 | **M1J.1 foundation (Pillars A+B) ✅ shipped**: securities catalog, investment-transaction ledger, derived lots/realized-gains/holdings, and the four-method cost-basis engine (FIFO/HIFO/specific-ID/average, Decimal precision) reconciled against a hand-labeled full-tax-year 1099-B fixture; top-level `investments` CLI/MCP group. **M1G.4 child ✅ shipped**: Plaid Investments sync feeds the same ledger automatically (see M1G above) — manual entry and Plaid sync can be consolidated through reviewed whole-event Matches; mixed-source overlap remains contained: every derived row of an account that carries two source ledgers is marked `reconciliation_status = 'unreconciled'` (M1J.9 below), `system doctor`'s `investment_source_overlap` check **fails** (exit 1, a release gate) and offers the remedy that clears it — choose which source feeds the account (`accounts set <account> --investment-source-type manual|plaid`); a disconnect keeps the rows already pulled — and the holdings, lots and gains reads set `summary.degraded_reason`. Whole-event investment matching is M1J.7. **M1J.7 ✅ implemented; synthetic proof complete, field validation pending**: review-first, source-neutral matching treats manual and aggregator histories as whole economic events, deepens `event_group_id` into the stable Golden event identity, and preserves raw observations, curation, provenance, and transaction-id continuity. Labeled real-history validation remains separate and pending; the visible-collision guard and mandatory confirmation remain active until separately promoted. [`investment-event-matching.md`](specs/investment-event-matching.md). **M1J.8 ✅ shipped**: a per-account investment source choice — `accounts set --investment-source-type manual|plaid` picks which history feeds the account's ledger, so the overlap clears without deleting either history or disconnecting; it replaces `import_revert` as the doctor's suggested remedy and is reversible by clearing the setting. [`investment-source-choice.md`](specs/investment-source-choice.md). **M1J.9 ✅ shipped**: a derived `reconciliation_status` on the six `core` models fed by the investment ledger (ledger, lots, realized gains, holdings, currency lots, FX gains), so every figure of an overlapping account publishes marked unreconciled in the data and warned with its remedy on the CLI and MCP reads, lot selection, and the bundle manifest's `unreconciled_row_count`, replacing #541's holdings withholding. [`reconciliation-status.md`](specs/reconciliation-status.md). **M1J.2 🗓️ planned**: dividend diff-detection — propose dividends missing from the ledger (held-quantity history × aggregator dividend data) through a visible confirm; deferred out of the Plaid Investments sync spec. **Pillar C.1 ✅ shipped**: broker-carried close valuation (`core.fct_security_prices`, `core.dim_holdings` market value / unrealized gain / `valuation_status`) with no network code. **Pillar C.2 ✅ shipped**: Tiingo and CoinGecko adapters, the `investments prices pull/set/delete/list/token` CLI, per-date user price marks in `app.security_price_overrides` that outrank every market-data-vendor close, trade-implied prices from executions, feed keys bound through the existing `app.security_links` review queue, and four `system doctor` price checks — including a staleness check that warns when a position is still valued from a close older than its security type allows. Remaining: Pillar C.3 (`core.fct_holdings_daily`) and Pillar D (net-worth integration). **🔒 M1J closes only when cost basis ties to a real broker 1099-B for a full tax year** — still open; the shipped tie-out is a hand-labeled fixture, not yet a real broker statement. [`investments-data-model.md`](specs/investments-data-model.md). |
| **M1K** | Multi-currency schema wave | 🚧 | Original currency canonical at every grain; conversion staged on top. **M1K.1 capture + integrity ✅ closed**: every source captures the currency it was given (no blind `'USD'`), `core` carries `currency_code` at every monetary grain, a profile-level `home_currency` lives in `app.profile_settings` behind an audited repo, and every report that sums money sub-totals per currency instead of blending — `system doctor`'s `currency_integrity` check fails on unknown-currency rows and warns on mixed ones. Single-currency profiles are unchanged. **M1K.2 🚧**: display conversion via auditable Frankfurter rates (after investments) — the rate layer landed first: `raw.exchange_rates` caching what the provider published, `app.exchange_rate_overrides` behind an audited repo, and a top-level `fx` CLI that resolves one rate, lists a pair's series, and records or removes a correction. A multi-currency demo persona followed — `moneybin demo --persona international` builds five accounts in EUR, GBP, CAD, AED, and USD, one of them outside the rate provider's published set, so the unpriced-pair path is reachable from a shipped fixture. Gathering then moved onto refresh: a best-effort `rates` step closes the cascade, fetching each needed pair's whole span while the pipeline already holds the exclusive writer lock, so a report read prices rows without a network call or a cache write. Read-time conversion came next: `--display-currency` on every report command and `display_currency` on the `reports` tool, defaulting to the profile's home currency, pricing the three reports whose rows are one event on one date and leaving the five that aggregate per currency sub-totalled with a machine-readable reason. `investments holdings` totals a mixed-currency portfolio at each position's own close rate. Requirement 16 stays open: holdings do not contribute to net worth at all yet, which is Pillar D, and the converted daily series additionally needs `core.fct_holdings_daily` (Pillar C.3). **M1K.3 🚧**: Core conversion, Currency-lot, and realized-FX foundation implemented 2026-09-04 by reusing the unchanged investments cost-basis engine; bounded metrics and deterministic $5.00-per-completed-month synthetic ground truth cover it. The per-consumed-lot `core:realized_fx` report is implemented with incomplete coverage visible. Only the deliberate EUR/USD statement tie-out remains, so M1K.3 and MB-111 stay in progress. [`multi-currency.md`](specs/multi-currency.md). |
| **M1L** | Engine integrity & recovery completion | 🚧 | Paired audit writes + lint routing gate + doctor coverage + undo consumer. [`app-integrity-invariant.md`](specs/app-integrity-invariant.md), [`data-recovery-contract.md`](specs/data-recovery-contract.md). |
| **M1M** | Source observations — vocabulary & canonical homes (positioning doc) | ✅ | [`source-observations.md`](specs/source-observations.md). Names where source-observed facts already live: `raw.*` + `meta.fct_transaction_provenance` for transactions; `core.fct_balances` + `app.balance_assertions` for balances; `app.match_decisions` for M:N curation. Forbids parallel `core.fct_source_observations` / `core.bridge_transaction_observations` / `app.observations`. Web UI read map. (Like M0D, this slot's deliverable is the doc itself; the underlying primitives shipped across `matching-*` and `reports-net-worth.md`.) |
| **M1N** | Data-pipeline reconciliation | 📐 | raw→prep→core accounting, orphan detection. [`data-reconciliation.md`](specs/data-reconciliation.md). |
| **M1O** | [`moneybin export` bundle and report delivery](specs/export.md) (CSV / Parquet / Excel / Google Sheets) | ✅ | Closed 13-table canonical bundles and one registered report run share a prepared-snapshot service. Local artifacts are immutable with manifest, checksums, and generated data dictionary; output-only Sheets destinations manage latest-state tabs separately from inbound connections. |
| **M1P** | Anonymizer (real data → reproducible test fixtures) | 📐 | The real-data parity enabler for the Ingestion-Complete gate. [`testing-anonymized-data.md`](specs/testing-anonymized-data.md). |
| **M1Q** | Extension framework (provider / report / package) | 🚧 | Powers customizable reports; strengthens the warehouse. **🔒 public contract locks at the M1→M2 boundary**, after the schema stabilizes. [`extension-contracts.md`](specs/extension-contracts.md). |
| **M1R** | Format-compatibility test scaffolding | 🗓️ | Curated bank-export fixtures + extractor verification; supports the Ingestion-Complete gate. |
| **M1S** | Cross-source account identity resolution | ✅ | One real account = one canonical, opaque non-PII `account_id` across OFX/CSV/PDF/Plaid; `app.account_links` registry + resolution ladder (auto-adopt on full-number/token, confirm on `institution+last4`). Architecture + M1S.1–.6 ✅. **M1S.7–.9** ✅ (#257/#258): cross-source linking didn't fire in live testing — three capture gaps (last4 never derived into `dim_accounts`; mutable CSV labels keyed hard → duplicates on rename; exporter name used as institution → aggregator bridge dead), closed by capture-into-`dim` + capture contract, CSV bind-first / format-account decoupling, and the exporter↔institution split. All three account-resolving channels (tabular, OFX, PDF) gate before load on an unratified identity, agents included. **Unblocks** cross-source txn dedup and the deferred account merge. [`account-identity-resolution.md`](specs/account-identity-resolution.md). |
| **M1T** | Cross-source merchant identity resolution | ✅ | The merchant twin of M1S. One real merchant = one canonical `merchant_id`; resolve by Plaid's stable `merchant_entity_id` **before** name matching. `app.merchant_links` (provider-id → merchant binding, provider-neutral, N:1) + `app.merchant_link_decisions` (fuzzy-review queue); adopt-or-mint ladder (adopt → auto-bind exact → review fuzzy → mint `created_by='plaid'`). Provider id stays in `raw`/`prep`, never `core.fct_transactions`; backfill harvests existing categorizations (conflicts-only review). Identity only — category is Tier-2b. Consumes Tier-1 (`merchant_entity_id` capture, PR #283). [`merchant-entity-resolution.md`](specs/merchant-entity-resolution.md). |
| **M1U** | Category source model + Plaid PFC categorizer | ✅ | The category twin of M1S/M1T. Splits `categorized_by` into *method* vs a new `source_type` (aggregator) on `app.transaction_categories` so provider-native categorization is a labelled source, not a laundered priority integer; keeps `categorized_by` = the *method* (merchant matches stamp `rule`; a provenance-aware demotion was built then reverted as inert and harmful to auto-rule health — provenance precision deferred) and lets a rule or merchant authored after the Plaid import override `provider_native` across runs; ships `apply_plaid_categories` — reverse-looks-up Plaid PFC codes against the **M1V category-source bridge** (two-tier detailed→primary, one canonical category/txn — deterministic), gated at ≥MEDIUM confidence, run last-before-AI in `categorize_pending` — plus provider-native metrics + a `plaid_unmapped` coverage stat. Consumer contract (one resolved row/txn) unchanged. The opt-in upgrade pass shipped as `improve-ai` (the immediate follow-up); the per-source candidates view remains deferred (with the axis-2 category-seed audit). Consumes Tier-1 (`category_detailed`/`category_confidence`, PR #283). [`categorization-source-model.md`](specs/categorization-source-model.md). |
| **M1V** | Category ↔ source mapping bridge | ✅ | Durable provider-code → canonical-category model. `seeds`/`app.category_source_map` → `core.bridge_category_source_map` (VIEW), keyed `(source_type, source_category_code)` → `category_id` — canonical-by-PK (one category per code, deterministic reverse lookup), two-tier detailed+primary via `code_level`, `source_taxonomy_version` drift marker; absorbs any aggregator with no schema change. Adds accounting `class` (income/expense/transfer/debt) to the category dim. Re-derives the seed against Plaid's verified PFC taxonomy (fixes 5 invalid tags, formalizes 16 primary-level rows; 29-code gap → axis-2). Hard-cuts `plaid_detailed` (migration `V032`). Coverage query, typed-payload `class`, and write-path metrics deferred to the Tier-2b categorizer that consumes this bridge. [`category-source-map.md`](specs/category-source-map.md). |
| **M1W** | Category taxonomy audit (axis-2 content) | ✅ | The content twin of M1V's mapping. Audited all 108 seed categories against four principles (earn-the-split granularity, class-by-accounting-nature, no redundant/orphan categories, provider-neutral) → **112 categories** (108 − 5 + 9): retired 5 duplicates/orphans (resolving the two-mortgage ambiguity to `LNP-MTG`), added 9 — 6 finer categories from the 29-code triage plus a 3-category **Family & Kids** group (`FAM`/`FAM-ACT`/`FAM-SUP`) folded in after a cross-aggregator comprehensiveness crosswalk (MX/Mint/Monarch/Maybe) validated the set — reconciled the accounting `class` (zero reclasses), hardened the seed-validation test. Purely additive on the M1V bridge (seed-content changes, no consumer rewrite). Internal 4-class scheme only; IRS/chart-of-accounts crosswalk → `us_tax` (M2M). [`category-taxonomy-audit.md`](specs/category-taxonomy-audit.md). |
| **M1X** | Account subtype detail + Plaid Liabilities | 🗓️ | Subtype-validated account fields — credit limit/payoff-date on credit cards, APR/servicer/escrow/maturity on loans & mortgages, appraisal data on property, vehicle metadata. Extends `account-management.md` (M1D) with subtype-aware schema; today's `app.account_settings` carries flat fields with no subtype validation. Table-stakes competitive gap: peers (including AI-native competitors) surface liability sub-type detail MoneyBin doesn't yet capture. Sequenced as the **next increment after M1J investments** — unblocks a Plaid Liabilities sync child spec (planned, mirrors `sync-plaid-investments.md`'s foundation/provider split off `investments-data-model.md`). Spec `account-subtype-detail.md` not yet written. |
| **M1Y** | Document–account binding + transaction-identity stability | 📐 | Stops `transaction_id` rotating when a user renames, moves, or re-downloads a file. Splits **document identity** (`source_document_key`, a truncated SHA-256 of the artifact's bytes) from **account identity** (a minted opaque key bound by an explicit human decision), and splits the overloaded `source_transaction_id` into the source's own id (nullable — NULL is now its honest answer) plus MoneyBin's `source_row_key`, selected once as `identity_component`. Today an unregistered tabular file's account key is `slugify(stem) + digest(bytes)`, so next month's export re-keys every row and orphans all `app.*` curation. `source_file` → `source_path` (informational only; already a batch token rather than a path in 3 of 6 channels, and a bare basename in a 4th), and the matcher's physical-import guard moves onto the document key — closing the same-path re-import blind spot. Extends M1S rather than replacing it: a minted key is a `source_native` ref, so `app.account_links` needs no new `ref_kind`. One migration (V052), schema-only and written to be deleted wholesale in a later pre-release reset; it preserves the six `raw.*` tables a re-import cannot rebuild plus the three Plaid investment tables, whose rows are carried across the reshape with `source_document_key` derived in place from the `sync_{job_id}` already in `source_file` — clearing them would permanently change opening positions and cost basis, since the opening-lot bootstrap anchors to the first snapshot and a forced pull can only add the newest. It writes exactly three things beyond schema: a source key per existing manual account, a pre-clear row-count baseline so doctor can report unrecovered Plaid history, and a re-pointing of the `app.account_links` rows whose `source_origin` came from the old `--account-name` fallback, so R8's constant does not strand bindings the user already confirmed. Extends `moneybin system doctor` to all six `app.*` tables hard-coupled to `transaction_id`, since no FK exists there to cascade. [`document-account-binding.md`](specs/document-account-binding.md). |

> **Ingestion-Complete gate.** M1 closes when every import format (CSV/TSV/OFX/QFX/QBO/Excel/Parquet/PDF/gsheet/Plaid) passes an end-to-end scenario; a deliberate multi-currency round-trip reconciles to a bank-statement expectation within $0.01; investment cost basis ties to a real broker 1099-B for a full tax year; the pipeline reproduces a parity check against anonymized real data; and `system doctor` is clean.

---

## M2 — Analysis & Reports

Every essential analysis feature a serious user (and the PFM field) expects, built on the now-complete ingestion data — each answer traceable back to source rows via lineage. Partly shipped.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M2A** | Reports recipe library | Shipped | As shipped: 8 registered report routes: six `@report` SQL runners plus two service-backed net-worth routes, backed by seven `reports.*` SQLMesh views. **Superseded by M2B.2**: 10 registered routes, all `@report`-backed over 10 `reports.*` views — no service-backed route remains. |
| **M2B** | Net worth & balance tracking | ✅ | **M2B.1 ✅ shipped**: daily carry-forward, reconciliation deltas, per-currency aggregation. [`reports-net-worth.md`](specs/reports-net-worth.md). **M2B.2 ✅ shipped**: net worth answerable by a rerunnable query at three grains — one report and one view each, at day, currency x day, and account x day — with home-currency conversion moved into SQL over a window-bounded daily rate spine, balance and rate freshness published as columns, date-scoped archival so closing an account stops rewriting its own history, and both service-backed net-worth reports retired onto `@report` runners. Each report takes the same optional date range, so the snapshot/history split retires with them. Also sets the repo-wide rule that a report's id, view, and CLI command share one name. Closes its own slice of the release bar: an unpriced currency makes the total visibly incomplete (Requirement 7) rather than contributing a silent zero. **M2B.3 ✅ shipped**: the unanchored-account guard (Requirement 14 of the same spec), delivered apart from M2B.2 so the release gate does not retire when M2B.2 closes — an eligible account with evidence of holding value (priced holdings or recorded transaction activity) and no balance observation at all makes the total NULL with a count beside it, rather than contributing a silent zero, and carries two `system doctor` checks: `net_worth_unanchored_accounts` (`fail`), which enforces this row's release-gating claim, and `net_worth_stale_balance` (`warn`), which flags an aging balance without blocking release. Scoped to the account rather than the date, because the dated position spine it would otherwise need is Pillar C.3. [`reports-net-worth-sql-surface.md`](specs/reports-net-worth-sql-surface.md). **M2B.4 ✅ shipped**: the guard moves onto `core.fct_balances_daily` — an unanchored account gets dated NULL-balance rows and every row carries `in_net_worth`, so each rung withholds its total from one aggregation, the currency rung included, and `core.dim_unanchored_accounts` is deleted. [`net-worth-guard-on-daily-balances.md`](specs/net-worth-guard-on-daily-balances.md). |
| **M2C** | Monthly budgets, target-vs-actual, **rollovers** | 📐 | Rewrite of [`budget-tracking.md`](specs/budget-tracking.md). |
| **M2D** | Recurring / subscription review workflow | 🗓️ | Accepted definitions + evidence + report impact — reviewable, with provenance. |
| **M2E** | Reimbursements / transaction links | 🗓️ | Reversible linking of refunds, reimbursements, shared expenses. |
| **M2F** | Goals | 🗓️ | Allocate balances toward named goals with progress + projected target dates. |
| **M2G** | Cash-flow projection | 🗓️ | Forward balance from scheduled/recurring items; bundles with M2D. |
| **M2H** | Anomaly detection | 🗓️ | A window compared against a trailing-N-month baseline. |
| **M2I** | "Show me the SQL" report lineage | ✅ | Shipped inside M2P.2 (R6) as `moneybin reports explain <handle>`: every report states its query in both forms, the derived class of each column and where that column came from, its upstream lineage, its drift freshness, and whether it can graduate to a materialized view. All three tiers, CLI-only — no MCP tool name was admitted for it. The warehouse trust primitive. |
| **M2J** | Report subscriptions / digests | 🗓️ | Scheduled report recipes + params + lineage + optional cited prose. |
| **M2K** | Asset tracking (real estate, vehicles, valuables) | 📐 | Periodic valuations, net-worth integration. [`asset-tracking.md`](specs/asset-tracking.md). |
| **M2M** | Reference packages: `assets` + `us_tax` | 📐 | Ship at Platinum; `us_tax` builds on M1J investments. Worked examples for community packages. |
| **M2N** | LLM prose summaries | 🗓️ | Deterministic numbers; AI writes prose only from cited refs. |
| **M2O** | Queryable internal schemas | ✅ | Phase 1: `reports.*` readable through `sql_query`, each column's `DataClass` taken from its declaration on `@report` (ADR-013), so masking matches the typed report tools. Phase 2: `raw` and `prep` readable too, behind 68 CRITICAL-column declarations, with every other value returned as stored and rows stored from a PDF gated on consent. Saved reports read the same five schemas. [`queryable-internal-schemas.md`](specs/queryable-internal-schemas.md). |
| **M2P** | Reports surface: one report contract, dynamic + materialized modes | 🚧 | M2P.1 foundation ✅ shipped; M2P.2 dynamic reports ✅ shipped (absorbed M2I); M2P.3 materialization & distribution 🗓️. [`reports-overview.md`](specs/reports-overview.md). |

> **Analysis-Complete gate.** M2 closes when each major report has a correctness scenario checked against synthetic ground truth; categorization and transfer-detection accuracy hold their thresholds; budget/recurring/reimbursement scenarios pass; and every report number is explainable through lineage.

---

## M3 — Productization & Distribution

M3 layers packaging, distribution, and the web UI on top of the M1 engine and M2 analysis work above — both still in progress — to make MoneyBin delightful and acquirable.

| Address | Area | Status | Notes |
|---|---|---|---|
| **M3A** | Evaluator/testing surface (**pulled forward**) | 🗓️ | `moneybin demo` preset + first-run wizard + a **narrow** Web review console (categorization/import/doctor/lineage), **built on M3L**. Ships early as a *testing/trust* surface so the M1 core is legible — but it's productization, hence M3. The CLI wizard and demo preset are Public Beta items; the web console is Early Access (see [Release stages](#release-stages)). Demo preset shipped: [`demo-preset.md`](specs/demo-preset.md) (✅ `moneybin demo`). |
| **M3B** | Install & packaging | 🗓️ | GitHub Releases + Homebrew formula + `.mcpb` bundle + MCP Registry entry, all Public Beta items. Release artifacts also include the `moneybin-finance` wheel and source distribution on PyPI. Packaging ladder + per-client blessed paths designed in [`ai-client-compatibility.md`](specs/ai-client-compatibility.md) (Claude Code plugin/marketplace, MCP Registry publish, install-badge deep links, Antigravity T1 install). At close, README/docs also add earned quality-gate trust signals (doctor, scenario suite, CI/security checks, privacy/redaction, audit/undo) per [`user-facing-doc-polish.md`](specs/user-facing-doc-polish.md) Requirement 19 — linked only when the underlying check exists and is inspectable. |
| **M3C** | Full Web UI | 🗓️ | Extends the M3A console to the complete dashboard surface, backed by real domains; **built on M3L**. The same web UI is planned to run locally and on the hosted tier. |
| **M3D** | Authenticated remote MCP | 📐 | Self-hosted Public Beta: proposed per-profile Pocket ID/OIDC, independent HTTP/identity deployments, harness or foreground CLI launch, session-owned lifecycle, one owner, MoneyBin consent/unlock/revocation, real Claude and ChatGPT web acceptance. Hosted identity uses Auth0 in Early Access. [`authenticated-remote-mcp.md`](specs/authenticated-remote-mcp.md) (draft). |
| **M3E** | Migration guides | 🗓️ | Mint/Tiller/YNAB/Actual/Maybe/OFX; each gated on its import path being real. |
| **M3F** | Doc polish + landing + screenshots + demo video | 🚧 | Earned positioning — after the core is real. Doc polish shipped — [`user-facing-doc-polish.md`](specs/user-facing-doc-polish.md) (implemented). Landing page, screenshots, and demo video remain undone, gated on the founder reopening the public-preview posture question — see [Post-launch / Beyond v1](#post-launch--beyond-v1). |
| **M3G** | Generated agent financial-context briefing | 🗓️ | Briefing layer from warehouse state; any MCP exposure remains unnamed until bounded-registry admission. |
| **M3H** | Hosted launch | 🗓️ | Auth + billing + per-user encrypted DuckDB + GDPR + on-call. **Deployment choice, not the headline.** MoneyBin-hosted sync ships in Early Access; v1 is General Availability. |
| **M3I** | Extension contributor UX | 🗓️ | Scaffolders, validator, plugin bundle; in-tree provider Platinum sweep. |
| **M3J** | Self-host / headless operations | 🗓️ | Gated on `moneybin-sync`. Operator guides + any build specs. |
| **M3K** | CLI / MCP UX standards | 📐 | Interaction patterns, output formatting, prompt/resource conventions. **M3K.1** [`agent-visualization.md`](specs/agent-visualization.md) (draft) specifies chart-ready projections + presentation hints. **M3K.2** [`mcp-tool-surface-scaling.md`](specs/mcp-tool-surface-scaling.md) (in progress) defines one bounded, capability-complete registry of 50 intent-shaped tools, a generic report runner, consumer-driven output-schema admission, and count/metadata/evaluation gates. Capable hosts may defer schemas from that same registry; generic clients receive it in full. **M3K.3** [`cli-output-coherence.md`](specs/cli-output-coherence.md) (✅ shipped) gives the CLI's text branch three named renderers, per-report default column sets with `--wide`, one money formatter with redundant sign encoding, quiet-on-success checks, and message hygiene that keeps MCP tool and service function names out of human output. Broader `mcp-ux-standards.md` umbrella still planned. |
| **M3L** | Shared UI architecture (foundation) | 📐 | One `ui-core` (React + shadcn/Tailwind/Tremor) behind two shells — Web UI and MCP App; transport-agnostic `MoneyBinClient`; bundle embedded in the Python wheel. Prerequisite for M3A/M3C/M3M. [`ui-architecture.md`](specs/ui-architecture.md) + [ADR-014](decisions/014-shared-ui-architecture.md). |
| **M3M** | MCP App surface | 🗓️ | MoneyBin's own dashboards rendered inside an MCP host (Claude, ChatGPT, …), built on M3L's `ui-core`. **Paused on an upstream host fix (2026-06-12):** a walking-skeleton spike verified MoneyBin's server side end-to-end (FastMCP `_meta.ui` + `ui://` serving), but shipping hosts don't render MCP Apps yet ([ext-apps #671](https://github.com/modelcontextprotocol/ext-apps/issues/671), [claude-ai-mcp #165](https://github.com/anthropics/claude-ai-mcp/issues/165)). Web shell (M3A/M3C) ships first; resumes when a host renders. Verdict: [`ui-architecture.md`](specs/ui-architecture.md) open question #1. |
| **M3N** | MCP first-run setup (**pulled forward**) | ✅ | `mcp serve` always boots with no profile; first tool call drives profile creation, from the name on the Claude Desktop bundle's install screen or by asking on clients that support prompts, and one structured `setup_required` envelope on tools-only clients. Fixes the interactive wizard corrupting the JSON-RPC stream. Pulled forward for the near-term distribution surface. [`mcp-first-run-setup.md`](specs/mcp-first-run-setup.md). |
| **M3O** | First-party directory listings | 📐 | Claude Connectors Directory + ChatGPT Apps SDK (distributed to users as "Plugins") — the only channels that reach ordinary consumer users. Gated on M3D (authenticated remote) + a human-review workflow, so **held until Public Beta is validated** (no officially-reviewed listing before the product is tested). Self-serve channels (PyPI, `.mcpb`, Claude Code plugin, Homebrew, MCP Registry) ship earlier as tester distribution. [`ai-client-compatibility.md`](specs/ai-client-compatibility.md) (draft). |
| **M3P** | Native Claude Dashboard integration | 📐 | Live queries consume M3D; private cloud snapshots hold approved data and need no ongoing MoneyBin connection. The local export/import snapshot route is independent of M3D. Native-template compatibility and persistence must be verified. [`claude-dashboard-integration.md`](specs/claude-dashboard-integration.md) (draft). |

> **Pre-Distribution gate.** M3 work proceeds once the full suite is green, the anonymized real-data parity check passes, `system doctor` is clean on a real profile, and privacy/PII/security checks pass. The Public Beta items (M3A demo/wizard, M3B Homebrew, MCP Registry, `.mcpb`, and self-hosted M3D under its security acceptance criteria) — and the other self-serve, no-vendor-review tester-distribution channels (Claude Code plugin) — deliberately precede this gate; see [Release stages](#release-stages) above. The rest of M3, including hosted deployment and the human-reviewed directory listings (M3O), waits. **v1 is General Availability.**

**A note on extensibility.** The contributor surface — adding reports, analysis packages, and providers — is a stated differentiator, deliberately narrower than a general plugin SDK. The framework is M1 engine work (M1Q); the reference packages (`assets`, `us_tax`) are M2 (M2M); the contributor-facing tooling and docs are M3 (M3I). Contract specified in [`extension-contracts.md`](specs/extension-contracts.md).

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

Solo capacity stays focused. These are not on the roadmap — many never will
be. Where one is a hard requirement, the noted alternative is the better fit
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
