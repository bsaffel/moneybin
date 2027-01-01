<!-- Last reviewed: 2026-12-26 -->
# Who MoneyBin Is For

Find the persona closest to yours to see whether MoneyBin fits you today, is being built for you, or is the wrong tool. MoneyBin is built for a specific set of people. If you're not one of them, this page names what to use instead.

The lane is narrow on purpose:

- Your data stays on your machine.
- AI assists rather than runs the show.
- The code is open source.
- Every database file is encrypted at rest.

Every persona below either already lives in that intersection or is being built toward it. If none of these describe you, the [comparison page](comparison.md) names the tool that probably should.

> **MoneyBin is pre-v1.** Dates aren't committed. Where a persona is listed under "Coming later" below, the honest answer to "when?" is "we're not promising a quarter." If you need a finished product today, the "Coming later" personas should stay on the tool they're using.

**Quick navigator.** MoneyBin's strongest fit today is power users comfortable in a terminal: the four personas under "Already a good fit."

- **[Already a good fit](#personas--already-a-good-fit)**
    - [The Tiller-migrant CLI user](#the-tiller-migrant-cli-user): leaving a spreadsheet.
    - [The agent-native developer](#the-agent-native-developer): working in Claude Code or Cursor.
    - [The self-hoster](#the-self-hoster-filling-a-finance-gap): running their own apps and data.
    - [The privacy-conscious power user](#the-privacy-conscious-power-user): avoiding bank aggregators.
- **[Coming later](#personas--coming-later)**
    - [The tracker](#the-tracker-a-monarch-or-copilot-user): wanting visual dashboards.
    - [The ChatGPT or Claude finance user](#the-chatgpt-or-claude-finance-user): asking about money in plain language.
    - [The FIRE / wealth-builder](#the-fire--wealth-builder): tracking investments and cost basis.
    - [The non-USD user](#the-non-usd-user): holding several currencies.
- **[Not yet for you](#not-yet-for-you-when-to-choose-another-tool)** covers the cases where another tool is genuinely better.

## Personas — already a good fit

These are the people MoneyBin already serves well in what's shipped now. Install is currently from source with `git clone` and `uv`, the Python package manager.

[Getting started](guides/getting-started.md) has the steps. The [Homebrew formula](guides/installing-with-homebrew.md) becomes available with the first MoneyBin release. From a source checkout, type `uv run moneybin …` wherever this page shows `moneybin …`.

### The Tiller-migrant CLI user

MoneyBin reads your Tiller export directly, removes duplicates across overlapping months, and proposes category rules from your edits.

**Stack:** macOS, Tiller-in-Sheets for years, a folder of monthly CSV exports, comfortable in a terminal.

**Job to be done:** Get out of the spreadsheet. Keep the multi-account history. Stop hand-categorizing every month.

**Why MoneyBin fits today:**
- The smart tabular importer reads your Tiller export directly: column detection plus a Tiller migration profile, no field-mapping ceremony.
- Cross-source dedup means you can re-import overlapping months without double-counting. Transfer detection stops transfers from showing up as spending.
- Auto-rule learning watches your category edits and proposes rules; by the third or fourth import, the LLM is barely involved.

**Migration paths from other tools:**
- **Tiller, Mint, YNAB** — first-class migration profiles, column detection handles their export shapes directly.
- **Lunch Money, Copilot, Monarch** — no first-class migration profile yet. Export to CSV and the generic tabular importer will read it, but expect to set column mappings the first time. No automated history pull from the vendor's API.
- **Beancount / hledger** — no direct ledger importer; export postings to CSV and import that. Round-tripping back to Beancount syntax isn't supported.
- **Bank OFX/QFX/QBO** — full first-class import alongside tabular.

**Data exit:** `moneybin export bundle` writes a 13-table canonical bundle: a fixed set of MoneyBin's cleaned-up tables. It goes out as CSV, Parquet, or XLSX, to a local file or Google Sheets. The bundle covers accounts, transactions, balances, categories, merchants, securities, and investment activity.

Beyond that closed set, the database itself is portable: one encrypted file per profile, in the DuckDB database format. Any DuckDB client can [query it](guides/sql-access.md#connect-an-external-client) with your encryption key.

**What's still rough:** The install path is still `git clone` + `uv` + `make setup`. No visual UI yet — see the tracker persona below.

### The agent-native developer

MoneyBin answers money questions inside Claude Code or Cursor and shows the SQL behind the answer.

**Stack:** Claude Code or Cursor as the daily driver, comfortable curating a `~/.claude/` config, already pipes work through MCP servers. (MCP, the Model Context Protocol, is how an AI app calls tools like MoneyBin's.) Wants their financial data inside that loop without trusting a hosted vendor with it.

**Job to be done:** Ask "what did I spend on AWS last quarter?" inside the same chat window where they write code. Get back a real answer with SQL behind it, not a hosted vendor's summary. When the built-in answer isn't enough, have the agent *build* the missing piece.

**Why MoneyBin fits today:**
- A wide [MCP surface](guides/mcp-server.md) across accounts, transactions, reports, categories, merchants, system, sync, and transform — installable via `moneybin mcp install --client claude-code` ([eight clients supported](guides/mcp-clients.md#supported-clients)).
- MCP and the CLI offer the same capabilities and outcomes, though not always through matching one-to-one commands. `--output json` keeps the CLI a first-class agent surface.
- The agent answers with SQL it wrote against canonical fact and dimension tables — and you can read that SQL and verify it.
- Anthropic's own Personal Finance feature cannot be used from Claude Code, scheduled tasks, or Cowork ([Anthropic's help article](https://support.claude.com/en/articles/18185620-use-personal-finance-in-claude)). MoneyBin attaches to a Claude Code session with `make claude-mcp` and answers there, with the SQL.
- Those two commands do different jobs. `mcp install` writes the config file; `make claude-mcp` [starts a session](guides/mcp-clients.md#claude-code) that uses it.
- Built to be *extended* by the agent, not only queried. The [schema](reference/data-model.md) and the [import pipeline](guides/data-pipeline.md) are stable surfaces an agent can build against today. A declarative report contract and the broader [extension contract](features.md#whats-planned) are in flight.

**What's still rough:** Today's MCP transport requires the AI client and MoneyBin to run on the same machine. Remote-client support (so ChatGPT web or a hosted assistant can reach a MoneyBin running elsewhere) is planned.

### The self-hoster filling a finance gap

MoneyBin's core needs no hosted service, and its data is one encrypted file per profile that you can back up.

**Stack:** Synology or unRAID NAS running Vaultwarden, Immich, Jellyfin, Pi-hole. Each app owns its data, files live in directories they can `tar` and walk away with.

**Job to be done:** Close the personal-finance gap with something that follows the same rules — local data, encrypted at rest, no vendor account, AGPL.

**Why MoneyBin fits today:**
- The data plane is one encrypted DuckDB file per profile, AES-encrypted at rest. Back it up like any other file, walk away with it whenever you want.
- No hosted dependency for the core product. Bank-direct sync (when you opt in) goes through `moneybin-sync`, a server you can [also self-host](guides/threat-model.md#self-hosted-moneybin-sync-trust-delta); OFX/QFX/CSV import is fully local.

**What's still rough:** No always-on daemon yet; MoneyBin runs when you invoke it. There is no container image. macOS is the primary target. Linux is supported from source. Windows isn't on the roadmap.

### The privacy-conscious power user

MoneyBin imports your bank's OFX files without Plaid and stores the data in an encrypted database. What your AI client reads still goes to the model you chose.

**Stack:** Doesn't trust [Plaid](guides/choosing-a-bank-connection.md), a service that connects apps to bank accounts. Doesn't want Mint-style data resale, runs Little Snitch, would rather download an OFX file every month than authorize a third party.

**Job to be done:** Keep using bank-direct OFX exports, get the modern analytics layer (categorization, recurring detection, net worth) without surrendering data to an aggregator.

**Why MoneyBin fits today:**
- OFX/QFX/QBO import has full parity with tabular — re-import detection, batch revert, institution auto-resolution. No Plaid required.
- Categorization assist leaves out the amount, date, and account id fields. The model gets a [scrubbed description and memo](guides/getting-started.md#what-the-assist-tool-sends), plus fields such as the check number, so it still sees merchant names. The scrub is best-effort: an amount, a date, or a long number written inside a description can get through.
- That reduction covers [categorization assist](guides/what-the-ai-sees.md#categorization-assist-sends-a-reduced-payload) only. When you ask an assistant about your finances, the model sees the rows it reads. Only the fields MoneyBin classifies as account or routing numbers are masked.
- The [threat model](guides/threat-model.md) is documented — what encryption protects against, what it doesn't (a lost key, malware on your machine, the AI vendor's data flow).

**What's still rough:** Categorization assist still routes through whatever model your AI client is using. You choose the model, but you also accept its data-flow terms. The redaction layer narrows that exposure; it doesn't eliminate it.

[What the AI Provider Sees](guides/what-the-ai-sees.md) lists exactly what reaches the provider on every tool. It also shows how to run a fully local model so nothing leaves.

## Personas — coming later

These are the people MoneyBin is being built for but doesn't fully serve yet. No committed dates pre-v1; use the tool named at the end of each section today.

### The tracker: a Monarch or Copilot user

Not yet: the visual interface you would want is planned, not shipped.

**Stack:** Monarch or Copilot today. Likes a clean visual dashboard of net worth and spending trends. Doesn't want to think about SQL — wants charts, categories, and "where did the money go this month."

**Job to be done:** A polished visual surface for spending and net worth, with optional AI on the side. Not a chatbot pretending to be an interface.

**Why MoneyBin will fit:** A browser-based web UI is planned — dashboards, account management, balance reconciliation. It will run in a phone browser; there is no native mobile app planned for v1.

**Do you have to use AI?** No. AI is an optional layer over a deterministic SQL pipeline. Every number on the screen will exist whether or not you ever open a chat box; the AI is for asking questions about those numbers.

**Partner sharing:** MoneyBin is single-user. There's no household-shared budget on the v1 roadmap. If joint finances with a partner are a hard requirement, Monarch or Tiller is the right answer.

**What's still rough:** No production web UI yet. A CLI/MCP review queue exists for the AI-categorization workflow; there is no web surface yet. **Stay on Monarch or Copilot until the web UI ships.**

### The ChatGPT or Claude finance user

Partly today: the desktop apps already work with MoneyBin, but install needs a terminal and there is no web access.

**Stack:** ChatGPT Plus or Pro, or Claude Pro, Max, or Ultra. Tried Finances in ChatGPT or Personal Finance in Claude with a linked bank feed. Liked asking about money in plain language, and noticed the feed now lives in a vendor's database.

**Job to be done:** The same conversation about their money, with the data in a file they hold.

**What works today:** The ChatGPT desktop app and Claude Desktop already drive MoneyBin over MCP, the protocol AI apps use to call tools. Set up [Claude Desktop](guides/setting-up-claude-desktop.md) or [ChatGPT desktop](guides/mcp-clients.md#chatgpt-desktop-app). The assistant answers from an encrypted file on your machine. The model still sees the rows it asks for.

- **Who keeps the feed.** Import from OFX, QFX, or CSV and nobody but you keeps the feed. Turn on Plaid sync and Plaid keeps it too; the [threat model](guides/threat-model.md#plaid-itself-when-you-use-bank-direct-sync) says exactly what it holds.
- **How much history.** Personal Finance in Claude reads up to 16 banks and 24 months of history. MoneyBin's import has no bank cap or history window.
- **Taking it with you.** The Personal Finance in Claude dashboard is not in Claude's data export. The MoneyBin database is a file you already hold.

**What's still rough:** Install is `git clone` + `uv`, and there is no web UI. Neither ChatGPT on the web nor claude.ai can reach a local MoneyBin. Web UI and remote-client support are planned.

**If zero setup matters more than who holds the feed, [Finances in ChatGPT](https://help.openai.com/en/articles/20001222-finances-in-chatgpt) or [Personal Finance in Claude](https://support.claude.com/en/articles/18185620-use-personal-finance-in-claude) is the right answer today.**

### The FIRE / wealth-builder

Not yet: the investment ledger works, but its gains have not been tied to a real broker's 1099-B.

**Stack:** A taxable brokerage at Fidelity or Schwab, a Roth IRA, maybe a 401(k), maybe some crypto. Tracks net worth in a spreadsheet and updates it monthly. Cares about cost basis, realized/unrealized gain/loss, and short-term vs long-term classification at tax time.

**Job to be done:** One queryable warehouse holding cash + investments together. FIFO lot tracking. Numbers that tie to the 1099-B at year-end.

**Why MoneyBin will fit:** The core ledger is built and working ([Investments guide](guides/investments.md)):

- **Securities catalog.**
- **Investment transaction ledger.** Buys, sells, reinvested dividends, interest, capital-gain distributions, transfers, splits, fees, and return of capital.
- **Four cost-basis methods.** FIFO, HIFO, specific identification, and average cost.
- **Derived tax lots.**
- **Realized short-/long-term gain/loss reporting.** This is the 1099-B surface.

Plaid investment ingestion is available through `moneybin sync pull`; manual entry via `moneybin investments add` remains available. Real estate, private equity, and illiquid assets stay manual.

**What's still rough:**

- **No real-broker 1099-B tie-out yet.** A tie-out matches MoneyBin's gains to the broker's tax form. The cost-basis engine has only been proven against a synthetic fixture: hand-labeled, covering a full tax year.
- **Not ready for tax time.** The 1099-B tie-out is the one gate left before this persona can trust the numbers at tax time. Partial trust is a worse outcome than none.
- **No daily valued-holdings series yet.** You see today's value and not what a position was worth on a past date. `moneybin investments holdings` reports market value and unrealized gain/loss from one of three price sources:
    - the close a connected broker sends;
    - a Tiingo or CoinGecko feed;
    - a price you set by hand.
- **Net worth.** Investment positions don't fold into net-worth reports.
- **Tax-loss harvesting.** Lot selection for a disposal can be overridden by hand (`moneybin investments lots select`), but there's no automated tax-loss-harvesting workflow.
- **Performance.** There are no performance views for rate of return, either internal (IRR) or time-weighted (TWR).

**Use [Wealthfolio](https://wealthfolio.app/), [Beancount](https://beancount.github.io/), or [Portfolio Performance](https://www.portfolio-performance.info/) in the meantime**, and track progress on the [roadmap](roadmap.md).

### The non-USD user

Not yet if you need statement-proven FX gain/loss. Multi-currency capture and display conversion work today.

**Stack:** Lives outside the US and holds accounts in two or three currencies. Occasionally moves money across them and would like to know whether they gained or lost on the round-trip.

**Job to be done:** Import multi-currency transactions, see home-currency equivalents, get FX gain/loss on conversions.

**Why MoneyBin will fit:** Multi-currency capture and display conversion are shipped ([Multi-currency guide](guides/multi-currency.md)):

- Every transaction keeps its original currency.
- Daily rates are cached from Frankfurter, which serves the European Central Bank's reference rates.
- `moneybin profile set home_currency <CODE>` plus the report flag `--display-currency <CODE>` convert the net worth, balance drift, and large-transactions reports into one currency. `<CODE>` is a currency code such as `EUR`.

**What's still rough:** Realized FX gain/loss is computed through the shared cost-basis engine and reported for each lot of currency a conversion uses up. It has not yet been matched, within $0.01, to the figure expected from a EUR/USD bank statement. Holdings do not count toward net worth yet, in any currency.

**Use [Firefly III](https://www.firefly-iii.org/) or [Beancount](https://beancount.github.io/) in the meantime if statement-proven FX gain/loss is the deciding factor.**

## Not yet for you: when to choose another tool

If a hard requirement falls outside MoneyBin's lane, [Where MoneyBin Fits](comparison.md) names the better tool for:

- a shared household budget
- pure envelope budgeting
- plain-text double-entry ledgers
- a polished mobile app
- a battle-tested self-host stack you can deploy today
- zero-setup finance in a vendor's cloud

Four more that page does not cover:

| If you need… | Use instead |
|---|---|
| To bookkeep client books as a CPA or tax preparer | [QuickBooks](https://quickbooks.intuit.com/), [Xero](https://www.xero.com/) |
| Small-business accounting with employees and payroll | [QuickBooks](https://quickbooks.intuit.com/) |
| Crypto-heavy or DeFi-only tracking with on-chain integrations | [Rotki](https://rotki.com/) |
| Tax-form generation (Schedule D, Form 8949) | [Beancount](https://beancount.github.io/), a professional preparer |

---

If any of the "already a good fit" personas described you, the rest of the docs will feel like home:

- [Getting started](guides/getting-started.md): install MoneyBin and import your first file.
- [What Works Today](features.md): what has shipped, by area.
