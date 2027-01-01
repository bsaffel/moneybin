<!-- Last reviewed: 2026-12-26 -->
# What Works Today

What MoneyBin can do today. Everything above [What's planned](#whats-planned) is shipped and exercised end-to-end, except where an entry names what is still open. The [roadmap](roadmap.md) covers direction, and the [CHANGELOG](../CHANGELOG.md) carries the dated record.

## Data ingestion

### File imports

Guide: [Data import](guides/data-import.md).

- **Smart tabular import** — CSV, TSV, Excel, Parquet, and Feather through one pipeline, with heuristic column detection, a three-tier confidence model, and multi-account support.
    - Tiller, Mint, and YNAB have first-class migration profiles. Other tools' exports import via the generic detector.
    - A layout MoneyBin has not seen [confirms once](guides/data-import.md#csv--tsv--excel--parquet--feather); a saved layout loads without asking.
- **OFX / QFX / QBO import** — Re-import detection, `--force` override, institution-name auto-resolution, and batch revert via `moneybin import revert <id>`.
- **PDF statement import** — Native-text bank statements extract locally and free. See [PDF statements](#pdf-statements).
- **Batch imports** — `moneybin import files PATHS...` and MCP `import_files` load multiple files in one call. Per-file failures leave the rest of the batch running.
    - MCP can [answer account questions for several files at once](guides/data-import.md#answering-account-questions-over-mcp).
- **Watched-folder inbox** — Drop files into `~/Documents/MoneyBin/<profile>/inbox/` and run `moneybin import inbox`.
    - Successes move to `processed/YYYY-MM/`; failures move to `failed/YYYY-MM/` with YAML error sidecars.
- **Manual transaction entry** — `moneybin transactions create` on the CLI; `transactions_create` on MCP accepts a validated batch of 1–100 transactions. Use it for cash, gifts, and anything that doesn't come from a file or sync.

### PDF statements

MoneyBin derives a recipe for each statement layout, saves it, and replays it for free next time.

- **Reconciled before it is saved** — A derived recipe must match the statement's reported balance delta to within 1¢.
- **Self-repairing** — A saved recipe that drifts is re-derived and version-bumped on the next import.
- **Where rows land** — Transaction-shaped rows route to `core`. Tables from a PDF that is not a statement land as queryable JSON seeds.
- **What it cannot read** — A statement MoneyBin cannot read fails with a next step instead of being stored. A scanned or image-only PDF with no text layer is refused with a message that it needs a vision-capable backend.

A harder layout can escalate to the AI app you're already driving MoneyBin with. It asks for your consent first:

1. MoneyBin sends a content-free request.
2. After you consent, it sends the statement text. Account numbers, routing numbers, and SSNs MoneyBin identified are redacted.
3. You confirm the recipe the app proposes. MoneyBin re-runs it, reconciles it against the statement balances, and loads the rows.

- **One-time approval** — An approval your agent relays covers that one request.
- **Remembered consent** — Consent you give MoneyBin directly can be remembered per app and revoked with `moneybin privacy revoke`.
- **Audit** — Every hand-off is audit-logged.

Design: [`smart-import-pdf.md`](specs/smart-import-pdf.md).

### Connected sources

- **Plaid bank sync** — Connect accounts through Plaid Hosted Link via `moneybin-sync`, the Plaid integration backend you self-host. -> [Plaid setup](guides/data-import.md#live-banking-sync-plaid)
    - Sync is incremental by default; `--force` runs a full re-fetch. Plaid data lands alongside OFX and CSV in the same canonical tables.
    - Cash and credit-card accounts get full transaction history.
    - Investment, loan, mortgage, and HSA accounts load too. Their balances count toward net worth as soon as Plaid reports one.
    - The same `sync pull` fills the [investment ledger](#investments).
- **Google Sheets sync** — Connect a Google Sheet as a live tabular source via direct OAuth. There is no setup beyond approving the consent screen. -> [Google Sheets guide](guides/connect-gsheet.md)
    - The `transactions` adapter puts Tiller-style ledgers through the full matching and categorization pipeline.
    - The `seed` adapter stores any other sheet as JSON plus an auto-generated typed view, queryable via SQL and MCP.
    - Every `moneybin refresh` re-pulls the latest sheet state. Drift detection refuses pulls on structural change until you reconnect.

### One account, one merchant

- **Cross-source account identity** — One real account = one canonical id, even when a `.qfx` statement and a `.csv` export both describe it. Cross-source transaction dedup depends on this. -> [Account matching](reference/account-matching.md)
    - Strong signals (remembered binding, scoped account number, persistent token) adopt silently.
    - A weak match (shared last four, name, or a reissued card) is surfaced, never silently merged.
    - An import that could be an account you already have stops before loading anything and asks. Agents get the same stop, not a pass.
    - For a duplicate no signal reaches, `accounts links run <id> <id>` proposes the pair you name. It queues for the same review and merges nothing by itself.
- **Cross-source merchant identity** — One real merchant = one canonical `merchant_id`, resolved by Plaid's stable `merchant_entity_id` before name matching. -> [Merchant links reference](reference/cli/merchants.md#moneybin-merchants-links)
    - Strong signals (remembered binding, exact name) adopt silently; a fuzzy match is surfaced, never silently merged.
    - Proposals wait in `moneybin review list --type merchant-links`; accept or decline them with `moneybin review decide`.
    - `merchants links run` backfills over existing Plaid history.

## Storage and security

Guide: [Database and security](guides/database-security.md).

- **Encrypted DuckDB at rest** — AES-256-GCM by default, in one encrypted file per profile under `~/.moneybin/profiles/<name>/`.
    - The key is random and kept in the OS keychain.
- **Threat model** — What encryption protects against, and what it doesn't (a lost key, malware on your machine, AI-vendor data flow). -> [Threat model](guides/threat-model.md)
- **Key management** — `moneybin db init / backup / restore` and `moneybin db key show / rotate`.
- **Encryption key verification** — `moneybin db key verify` checks the selected profile’s effective credential against its database without changing the database, credentials, or profile configuration. -> [Key management](guides/database-security.md#key-management)
- **Backup and restore** — `moneybin db backup` produces a portable encrypted snapshot; `db restore` recovers it, including one made under an older key.
    - Automated schedules are not yet built; use cron or your platform's scheduler.
- **Schema migrations** — Auto-upgrade on first invocation.
- **Capacity** — Supports years of multi-account history on a single laptop (DuckDB columnar storage).
- **Multi-profile isolation** — Per-profile DB, config, and logs. `moneybin profile create / list / switch / delete / show / set`. -> [Profiles guide](guides/profiles.md)

## Transformations and refresh

Guide: [Data pipeline](guides/data-pipeline.md).

- **Layered SQLMesh pipeline** — `raw` → `prep` (staging) → `core` (canonical facts, dimensions, and bridges). `app.*` holds user-managed state and `reports.*` holds curated views.
    - Read `core.*` and `reports.*` for analysis. The agent-safe SQL paths also read `raw.*` and `prep.*` for inspection, where only the columns declared Critical are masked.
- **Cross-source dedup** — SHA-256 content hashes with golden-record merge across CSV, OFX, and Plaid. Source priority is config-driven.
    - Three or more copies of the same transaction collapse to one record, even when duplicates span sources *and* overlapping files (a union-find spanning forest).
- **Transfer detection** — Cross-account matching with a two-signal scoring engine (date distance, keyword).
    - Results land in `core.bridge_transfers` and in `is_transfer` / `transfer_pair_id` on `fct_transactions`.
- **Refresh umbrella** — `moneybin refresh` (CLI) and `refresh_run` (MCP) are the single entry point for the default pipeline.
    - It runs `gsheet → match → investment_match → transform → categorize → identity → rates`. Pass `--step` (CLI) or `steps=[...]` (MCP) to scope it.
    - `sync pull` and `import files` invoke refresh automatically unless you opt out.
- **Reliable under load** — Timeouts, write coordination, and schema-drift recovery are handled automatically; see [architecture](architecture.md) if you want the mechanics.

## Categorization

Guide: [Categorization](guides/categorization.md).

### Automatic

- **Rule-based engine** — Exact, contains, regex, and `oneOf` exemplars.
    - Your manual categorizations are immune to later auto-categorization. Precedence is enforced on write: user beats rule, rule beats LLM-assist, and so on.
- **Smart matcher** — Matches description plus memo text, so PayPal, Venmo, Zelle, and generic-ACH wrappers categorize on the merchant named in the memo.
    - It also uses structural signals: check number, transfer flag, payment channel, and amount sign.
- **Provider categorization (Plaid)** — Plaid's Personal Finance Category maps to your canonical categories, and assigns only when Plaid is confident.
    - It runs after your rules and merchants, so it never overrides a deliberate choice.
- **Auto-rule learning** — User edits propose rules; review and promote them through a queue.
- **Auto-apply on commit** — Newly created rules and merchants apply across the rest of the dataset automatically. The LLM is meaningfully less involved by the third or fourth import.
- **Merchant catalog** — User- and system-created (no seeded catalog). Plaid pass-through, migration imports, LLM-assist, and the auto-apply pass all populate it.

### With your review

- **Interactive review** — `moneybin review --interactive` walks every review queue. Each item takes an explicit decision, skip, or quit. `moneybin review list` and `moneybin review decide` do the same from a script. -> [Interactive review](guides/cli-reference.md#interactive-review)
    - **Matches:** transaction and investment matches.
    - **Categorization:** uncategorized transactions, rule conflicts, and imported category terms.
    - **Identity:** account, merchant, and security links, and account names to confirm.
    - **Suggested automatic rules:** optional, so they come last and are counted apart from the items that need you.
- **Curator-impact queue** — What still needs categorizing, ranked by `ABS(amount) × age_days`. CLI: `moneybin transactions categorize pending`; MCP: `reviews(kind="categorization", status="pending")`.
- **LLM-assist (opt-in)** — `moneybin transactions categorize assist` starts a propose → review → commit workflow.
    - The model gets a scrubbed description and memo, plus fields such as the check number and the sign of the amount. It doesn't get the amount, date, or account id fields.
    - The scrub is best-effort: merchant names stay, and an amount, a date, or a long number written inside a description can get through. -> [What the assist tool sends](guides/getting-started.md#what-the-assist-tool-sends)
    - This covers categorization assist only. Other questions send the rows the assistant reads. -> [What the AI provider sees](guides/what-the-ai-sees.md)
    - Auto-created merchants accumulate `oneOf` exemplars instead of inventing over-general patterns.
- **Imported category text** — Category text from a CSV or other tabular import is never passed through as a category. Until you map it, its transactions read as uncategorized. -> [`categories` reference](guides/cli-reference.md#categories)
    - `moneybin review list --type source-categories` lists each distinct term once, with suggestions.
    - `moneybin review decide --type source-categories` maps a term to a category, creates a new one, or ignores the term.
- **Bulk operations** — CLI, MCP, and service-layer parity for batch categorize, rule create / delete, and merchant operations.

## Curation (transaction-level user state)

Reference: [CLI](guides/cli-reference.md) and [MCP server](guides/mcp-server.md). Curation lives on the `app.*` layer and changes nothing in the upstream pipeline.

- **Notes** — Free-text notes on transactions.
- **Tags** — Multi-tag table with rename semantics.
- **Splits via annotation** — Splits are annotations on the parent row; that's the intended shape. First-class split lines are parked, revisited only if budgeting needs or real-data feedback force them.
- **Import-batch labels** — Group imported rows under a human label.
- **Edit-history audit log** — Per-row history of every curation edit.
- **Reversible edits** — Every protected `app.*` mutation (notes, tags, splits, categories, rules, account settings) is audit-paired and undoable as a unit keyed on `operation_id`.
    - CLI: `moneybin system audit undo|history|get`.
    - MCP: `system_audit(view="history")`, `system_audit(view="detail", operation_id=...)`, and `system_audit_undo(operation_id=...)`.
    - Undo restores the full before-image, and is itself audited and undoable.
    - Undo refuses (rather than silently cascading) when a later operation touched the same rows.

## Accounts and balances

Reference: [CLI accounts](guides/cli-reference.md#accounts).

- **Account management** — `moneybin accounts list / get / resolve / set` with Plaid-parity metadata (subtype, holder category, currency, credit limit, last four).
    - One unified `set` covers display name, include-in-net-worth, and archive state.
    - Account merges are reversible.
- **Balance tracking** — Per-account balance show, history, assert, and reconcile.
    - Observations from OFX, Plaid sync balances, tabular running balances, and your assertions carry forward daily.
- **Net worth** — `moneybin reports net-worth / net-worth-currencies / net-worth-accounts`, with period-over-period change.

### Currencies and exchange rates

Guide: [Multi-currency](guides/multi-currency.md).

- **Original currency kept** — Every transaction and balance resolves its currency from its own source, its account's setting, or your home currency for a new file or sheet account, never an assumed USD. `moneybin system doctor` flags accounts whose currency is unknown.
- **Home currency** — `moneybin profile set home_currency EUR` records which currency the profile treats as home.
    - `moneybin profile set display_currency_targets EUR,GBP` declares other report targets, so refresh stores the rates those reads need.
- **Exchange rates** — `moneybin fx rate USD EUR 2026-03-13` answers one pair on one date and names where the number came from. -> [`fx` reference](guides/cli-reference.md#fx)
    - Your own correction wins, then a cached rate, then a live call to Frankfurter's ECB reference series. That call needs no credential; only the pair and the date leave your machine.
    - A weekend resolves to the last published business day and reports that day.
    - Rates are stored to 8 decimal places. A cached date is never asked for again, so a later provider revision never arrives; use `fx set` to change it.
- **Your own rate corrections** — `fx set` records your own rate for one pair and date, outranking every provider rate for that date. `fx delete` returns that date to provider pricing.
    - `fx list` shows the stored series with the source that won each date. It never fetches.

## Investments

Guide: [Investments](guides/investments.md).

### Ledger and securities

- **Investment ledger** — `moneybin investments add` records buys, sells, reinvested dividends, interest, capital-gain distributions, transfers, splits, fees, and return of capital by hand. `investments list` reviews them.
    - If the rebuild after recording fails, the batch is already saved: refresh rather than recording again.
- **Securities catalog** — `moneybin investments securities add / set / list` maintains a manual catalog keyed on a stable id.
    - It covers equity, ETF, mutual fund, bond, crypto, cash, and other.
    - Ticker, CUSIP, ISIN, FIGI, and CoinGecko id are optional attributes.
- **Plaid Investments sync** — `moneybin sync pull` also loads securities, investment transactions, and dated holdings snapshots for connected brokerage and retirement accounts.
    - Exact matches (ticker, CUSIP, ISIN) resolve automatically. Anything ambiguous is never silently merged; it queues under `moneybin review list --type security-links`.
    - A long-held position with no transactions in Plaid's ~24-month window is seeded from its first holdings snapshot. A later sale then doesn't realize a false zero-basis gain.
    - Stock splits are held for manual review rather than auto-applied, and corporate-action compound construction is unsupported. Both surface through `moneybin system doctor`.
- **Investment match review** — `moneybin investments matches run` plans whole-event matches across sources. `pending` and `history` show the evidence and alternatives. -> [Review potential duplicates](guides/investments.md#review-potential-duplicates)
    - Nothing is accepted without your confirmation: in `moneybin review --interactive`, by id on the CLI, or through `reviews_decide`. Undo is audited.
    - Real-history validation remains pending; mandatory confirmation and the collision guard remain active.

### Cost basis and prices

- **Four cost-basis methods** — FIFO (default), HIFO, specific identification, and average cost (funds/ETFs), all over the same derived lot ledger.
    - Set the default per account (`accounts set --default-cost-basis-method`) or per security (`investments securities set --method`).
    - `investments lots select` chooses which lots a sale draws from, for tax-loss harvesting. It is refused unless the security resolves to specific identification.
- **Realized gain/loss** — `investments gains` reports short- and long-term gain/loss, the 1099-B surface. It is checked against a hand-labeled full-tax-year fixture.
- **Holdings and market value** — `investments holdings` shows current quantity, cost basis, and market value per position.
    - Positions value from the close your broker already sends through `sync pull`, then from an independent feed or your own mark.
    - Each row reports the date of the price it used and how many days old that price is.
    - A position with no usable price reports no value rather than zero.
    - It warns when your broker lists a security with no shares, or with shares that have not vested. Company stock can then be missing or overstated. -> [Record employer stock by hand](guides/investments.md#employer-stock)
- **Price feeds** — `moneybin investments prices pull` refreshes closes for open positions from Tiingo (equities, ETFs, mutual-fund NAVs) and CoinGecko (crypto).
    - Store a Tiingo token with `investments prices token`; CoinGecko needs no credential.
    - One source failing does not cost you the others: a missing Tiingo token still refreshes crypto, and the refresh names the source that failed.
    - A feed key binds silently only when the symbol names one catalog entry and the provider agrees about its exchange and issuer name. Anything else queues for review.
- **Your own price marks** — `investments prices set` records your own price for one security and date, outranking every provider close for that date. `investments prices delete` withdraws it.
    - `investments prices list` shows the resolved series and which source won each date.
    - `moneybin system doctor` [checks the series](guides/investments.md#prices), including two sources more than 2% apart on one date.

## Reports

Ten registered report routes back both the CLI and MCP surfaces, all SQL runners over curated `reports.*` views. The [reports guide](guides/reports.md) shows each one's output.

- **`reports.net_worth`** — Cross-account total with period-over-period change.
- **`reports.net_worth_currencies`** — Net worth per currency per day.
- **`reports.net_worth_accounts`** — Net worth per account per day.
- **`reports.cash_flow`** — Income vs spending by month.
- **`reports.spending_trend`** — Category spending over time.
- **`reports.recurring_subscriptions`** — Recurring transactions with confidence scores, cadence, and annualized cost.
- **`reports.merchant_activity`** — Per-merchant spend rollup.
- **`reports.large_transactions`** — Outlier filter for human review.
- **`reports.balance_drift`** — Drift between asserted and computed balances.
- **`reports.realized_fx`** — Realized foreign-exchange gain/loss per consumed Currency lot, with incomplete unmatched-inventory placeholders left visible.
    - A deliberate EUR/USD statement tie-out is still required before the result is trusted against real data.

Reports accept filters for date range, `--account`, and `--category` where they apply. The [CLI reference](guides/cli-reference.md#reports) lists which report takes which flag.

### Reading a report in one currency

`--display-currency EUR` — and `display_currency` on the `reports` MCP tool — prices a report's amounts into one currency at read time, using the [rates above](#currencies-and-exchange-rates). Omit it and the target is the profile's home currency. `summary.display_currency` names what the numbers are in.

| Reports | What a display currency does |
|---|---|
| `large_transactions` | Converts at the transaction date |
| `balance_drift` | Converts at the assertion date |
| `net_worth`, `net_worth_currencies`, `net_worth_accounts` | Converts at the balance date |
| `cash_flow`, `spending_trend`, `recurring_subscriptions`, `merchant_activity` | Stays sub-totalled per currency |
| `realized_fx` | Not re-priced; stays mixed-unit by design |

- **Why five reports convert** — Each of their rows is one event on one date.
- **Why four do not** — They aggregate with the currency in their grouping key, so a row is already a per-currency subtotal. Pricing it would put two currencies behind one figure.
- **Why `realized_fx` is mixed-unit** — `disposed_amount` stays in `currency_code`, while `proceeds`, `cost_basis`, `fee_amount`, and `gain_loss` stay in `home_currency`. Display conversion does not re-price those audited amounts.
- **When a rate is missing** — The report stays sub-totalled per currency. A read never fetches; `moneybin refresh` gathers the rates.
    - Ask for a currency explicitly and the reason appears in `summary.degraded_reason`. The home-currency default falls back quietly.
- **Nothing converted is stored** — The original amount and its currency stay untouched in every table, and a converted figure is recomputed on each read.
    - On a profile with a home currency, `moneybin sql query` over the `reports.*` view returns the stored, unconverted figures.

### Your own reports

`moneybin reports create <name> --sql "SELECT ..."` saves a query as a durable report alongside the ten above. It appears in `reports list`, runs through `reports run`, and exports through `moneybin export report`. -> [Save your own report](guides/reports.md#save-your-own-report)

- **Account numbers stay hidden** — You never declare privacy classes. The SQL runs against views that already hide account and routing numbers, the way `sql_query` does.
    - A full number reads as a stand-in such as `****5678~a3b54a21`. Counts, sums and scores are the real answers.
    - `reports create` names the hidden columns your query reads.
    - A filter on a full number finds nothing. `moneybin accounts resolve` finds an account by its number.
- **What a query may read** — Row-returning, read-only SELECTs over `core.*`, `app.*`, `reports.*`, `raw.*`, and `prep.*`. Parameters are declared and bound by name.
    - A report reading `raw.*` or `prep.*` can never be promoted to a materialized `reports.*` view.
- **Undoable delete** — `reports delete` is undoable via `system audit undo`.
- **`moneybin reports explain <handle>`** — Any report states its work without running it. It shows the query, each output column's privacy class and upstream column, the tables it reads, and whether it can be materialized.

## Data export

Reference: [CLI export](guides/cli-reference.md#export) and [MCP export](guides/mcp-server.md#export-data).

- **Canonical export delivery** — `moneybin export bundle` publishes a closed 13-table portability catalog to `~/Documents/MoneyBin/<profile>/exports/`, as redacted CSV by default.
    - `--unredacted` is an explicit per-run choice.
    - CSV, Parquet, and XLSX all carry a manifest, checksums, and a generated data dictionary. Each local run is immutable.
- **Single-report export** — `moneybin export report <report-id>` executes one catalog report once and retains its parameters and SQL provenance.
- **Destinations** — `moneybin export destination` manages named local and output-only Sheets destinations.
    - Sheets replaces only MoneyBin-managed tabs and preserves the latest good state on failure.
- **From MCP** — `export_run`, `exports_set`, and `system_status(sections=["exports"])` reach the same outcomes.

## MCP server

Guide: [MCP server](guides/mcp-server.md). Every tool's definition, generated from the code: [MCP tool reference](reference/mcp-tools.md).

### Connect

- **[Assistant setup on a Mac](guides/mcp-clients.md#review-assistant-setup-on-a-mac)** — `moneybin mcp remote setup --profile NAME` guides Claude and ChatGPT desktop installation or redacted report export review. Live access stays disabled.
- **MCP install across eight clients** — `moneybin mcp install --client <name>` writes the client config. -> [MCP clients guide](guides/mcp-clients.md)
    - Claude Desktop, Claude Code, Cursor, Windsurf, VS Code, Gemini CLI, Codex (CLI / IDE), and the ChatGPT desktop app.
    - The ChatGPT desktop app has hosted Codex since the two apps merged in July 2026, and shares its config.
    - ChatGPT on the **web/mobile** cannot reach a local stdio server; remote MCP transport is [planned](#whats-planned).
- **First-run setup, in session** — Connect before creating a profile and MoneyBin sets itself up on the first tool call instead of failing.
    - Elicitation-capable clients (e.g. Claude Desktop) are prompted for a profile name, and the encrypted profile is created in place. No terminal step, no restart.
    - Tools-only clients get one clear message pointing at `moneybin profile create`.
- **Transport** — stdio today. Streamable HTTP ships with the [web UI](#whats-planned).
- **Session access** — Each MCP session reads its profile's key from the OS keychain and keeps it until it exits.
    - `moneybin db kill` is the confirmation-gated command that terminates sessions.
- **Concurrency** — Two agents can read concurrently; only one can mutate a profile at a time.

### What an agent gets

- **Bounded tool registry** — One 50-tool standard registry spans 13 user-facing domain groups across 17 literal tool-name prefixes. -> [Per-domain inventory](specs/moneybin-mcp.md)
    - 50 tools is the hard limit, and the registry now sits at it: admitting another tool means retiring one.
    - Reports run through the generic `reports` tool without consuming additional tool slots.
- **Response envelope** — `{status, summary, data, actions, error?, next_cursor?}` on every tool. -> [Architecture](architecture.md#primitives-youll-touch)
    - `summary` carries counts, sensitivity tier, and display currency; `next_cursor` is the opaque pagination token.
    - Money fields are JSON numbers (not strings).
    - Validation errors land as `invalid_arguments` envelopes with a hint listing accepted parameters.
- **Action hints** — `actions[]` suggests next-step tool calls. After a successful import, for example, a hint points at `refresh_run`.
- **Tool annotations** — Protocol-standard `readOnlyHint` / `destructiveHint` / `idempotentHint` / `openWorldHint`, so clients can render confirmation UI for destructive operations.
- **Sensitivity tiers** — Every response is classified `low` / `medium` / `high` / `critical`. -> [What the AI provider sees](guides/what-the-ai-sees.md)
    - Critical fields are always masked.
    - An AI app connected over a network gets no Medium or High data without your consent; a local app is not gated.
- **Curated schema resource** — `moneybin://schema` (and its `sql_schema` tool mirror) exposes core and select app interface tables. Each comes with column comments and example queries. -> [Data model reference](reference/data-model.md)
    - `sql_schema(table='<schema>.*')` lists one schema's live relations, curated or not, across the same five schemas `sql_query` reads.
- **Pre-v1 contract** — Tool and envelope changes are recorded in the CHANGELOG. No deprecated MCP aliases are advertised.

## CLI

Reference: [CLI](guides/cli-reference.md).

- **`moneybin demo` — try it with no real data** — One command sets up an isolated `demo` profile with synthetic data. It runs the pipeline to a clean `system doctor` and shows net worth.
    - It only ever touches the dedicated `demo` profile, so it can never write into a real one. Re-running rebuilds that profile from scratch.
    - `--persona basic|family|freelancer|international` picks the data shape. The `international` profile holds five currencies, so `demo` reports net worth per currency rather than one total.
- **Predictable command names** — Entity groups (`accounts`, `transactions`), reference-data groups (`categories`, `merchants`), `reports` for cross-domain rollups, and `system` for orientation.
- **`--output json` parity with MCP** — Read commands return the same envelope as the corresponding MCP tool. Runtime errors return one too.
    - Commands such as `accounts get` print account and routing numbers as stored; `moneybin sql query` hides them.
    - [Six commands are deliberate exceptions](guides/cli-reference.md#output-envelopes): `db query`, `db info`, `db ps`, `stats`, `logs`, and `migrate status`.
- **Field projection** — `--json-fields` narrows `--output json` to a named subset of fields on `moneybin sql query` and `moneybin sync status`. No other command declares it yet.
- **Shell completion** — `moneybin --install-completion` / `--show-completion`.
- **Version** — `moneybin --version` prints the installed MoneyBin version.

## SQL access

Guide: [SQL access](guides/sql-access.md). Schemas: [Data model reference](reference/data-model.md).

- **Masked, read-only SQL** — `sql_query` (MCP) and `moneybin sql query` (CLI) run read-only `SELECT`/`WITH`/`DESCRIBE`/`SHOW` through one enforcement primitive.
    - They read five schemas: `core`, `app`, `reports`, `raw`, and `prep`. `meta` and `seeds` are refused.
    - Writes, file-access functions, `PRAGMA`, and `EXPLAIN` are blocked. The schema limit binds catalog statements as well as `SELECT`.
    - Account and routing numbers are replaced with stand-ins before the query runs, such as `****5678~a3b54a21`. No query returns the stored number.
    - In `raw` and `prep`, 70 columns across 36 tables are declared CRITICAL by hand. Every other value there is returned as stored.
    - An AI app also needs a remembered consent before it can read `raw.pdf_*` rows.
    - Neither surface is a way around the masking the typed tools apply, but both reach importer output no typed tool exposes.
- **Direct database access** — Connect any DuckDB client to the encrypted profile file, or open it with `moneybin db shell` or DuckDB UI.
    - `moneybin db query`/`shell`/`ui` are raw, unmasked operator access.
- **App-state changes** — Notes, tags, splits, and rules change through dedicated tools, not raw SQL.

## Observability

Guide: [Observability](guides/observability.md).

- **Structured logs** — `moneybin logs cli|mcp|sqlmesh` tails one stream, filtered by `--level`, `--since`, `--until`, and `--grep`.
    - `moneybin logs --print-path` locates the log directory, and `moneybin logs --prune --older-than 30d` deletes old files.
    - Log statements are written to leave out amounts, descriptions, merchant names, and account and routing numbers. MoneyBin does not scan log output, and file paths are logged. -> [PII in logs](guides/threat-model.md#pii-in-logs)
- **Usage metrics** — How often imports, bank sync, refreshes, exports, and MCP tools ran, failed, and took, kept in your profile's database. Read them with `moneybin stats`.
- **`moneybin system doctor`** — Read-only [pipeline integrity check](guides/observability.md#moneybin-system-doctor) across transactions, transfers, dedup, categorization, currency, app state, and 13 investment checks.
    - Exits 0 on pass / warn, 1 on fail. `--verbose` lists affected IDs, `--full` scans whole tables, and `--output json` serves agents.
    - MCP exposes the same outcome through `system_status(sections=["doctor"])`.

## Extensibility

MoneyBin is built on the assumption that you'll want to track your money your way. An AI agent is a first-class way to make that happen.

The schema, the reports, and the import pipeline are stable contracts an agent can read and build against. You (or Claude Code, or Cursor) can scaffold a custom report, importer, or tracker on top of your own data.

- **Declarative reports (implemented)** — Every built-in report is an `@report` SQL runner in one shared catalog.
    - The framework derives CLI commands, the `reports` catalog entry, parameter flags, and column masking from those definitions. New reports extend the catalog without adding MCP tool slots.
- **Extension contract (in flight)** — See [What's planned](#whats-planned).

## What's planned

These are visible gaps a migrant or agent author will notice. See [Roadmap](roadmap.md) for the full milestone view.

Post-launch candidates (AI-assisted parsing of non-PDF file types, ML-powered categorization, mobile read-only viewer, expanded privacy tiers) live on the same page.

**In flight**

- **Local sync approval** — A single-owner broker can pair a device with a profile and approve key setup without a browser. [Local pairing instructions](guides/cli-reference.md#sync)
- **SimpleFIN cash/credit sync** — The client and moneybin-sync broker implementations have merged. Synthetic tests cover ingestion, corrections, replay, and partial coverage. -> [Setup and recovery](guides/data-import.md#simplefin-sync)
    - Early Access still requires deployment verification and live acceptance by a non-author.
- **Import confirmation & confidence** — One trust step across every import channel (tabular, Sheets, PDF). Nothing lands unconfirmed on first contact, and a confirmed layout replays silently.
    - Recovery from a wrong guess is one step away (`import_confirm`).
- **Extension contract** — A contributor-facing surface for adding your own **reports**, **analysis packages**, and **data providers**, with a Quality Scale (Bronze → Platinum). -> [`extension-contracts.md`](specs/extension-contracts.md)
    - It ships at v1 with two reference packages at Platinum quality as worked examples.
    - **`assets`** — Real estate, vehicles, and valuables.
    - **`us_tax`** — Locale-specific tax reporting helpers (realized gain/loss summaries, cost-basis snapshots), built on investment tracking. Not Schedule D generation.

**Planned**

- **Budgeting** — Monthly budgets, target-vs-actual, rollovers.
- **Daily valued-holdings series and net-worth integration** — A dated series of what each position was worth on each day. It also folds investment positions into net worth. Core, not a package.
- **Web UI dashboard** — Local web UI plus Streamable HTTP MCP transport, so remote clients like ChatGPT web can reach MoneyBin.
- **Hosted tier** — Same code, hosted.
- **Subscription-cancellation workflow** — A "mark cancelled / paused" tracking surface for the candidates `reports.recurring_subscriptions` finds.

**Use another tool today**

[Where MoneyBin fits](comparison.md#where-moneybin-is-not-the-best-fit) names the tools to use instead.

- **Native mobile apps** — MoneyBin is desktop and CLI; the planned web UI runs in a phone browser.
- **Household / shared budgets** — MoneyBin is single-user, with no multi-user accounts within one profile.

## Next steps

- [Try the demo](../README.md#try-it) with synthetic data.
- [Getting started](guides/getting-started.md) imports your own bank export and runs your first reports.
- [Who MoneyBin is for](audience.md) matches these capabilities to your situation.
