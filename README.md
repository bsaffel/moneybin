<!-- Last reviewed: 2026-12-25 -->
<!-- markdownlint-disable MD033 MD041 -->
<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/moneybin-logo-on-dark.svg">
    <img src="docs/assets/moneybin-logo-on-light.svg" alt="MoneyBin" width="320">
  </picture>

  **A local data warehouse for personal finance.**

  Import financial data into an encrypted DuckDB database on your machine.
  Explore it with SQL, use built-in reports, or connect your AI assistant through MCP.

  [Try the demo](#try-it) · [Documentation](docs/README.md) · [Architecture](docs/architecture.md)

  [![CI](https://github.com/bsaffel/moneybin/actions/workflows/ci.yml/badge.svg)](https://github.com/bsaffel/moneybin/actions/workflows/ci.yml)
  [![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-8A6A1C.svg)](LICENSE)
  [![Python 3.12+](https://img.shields.io/badge/Python-3.12+-1C1A16.svg)](https://www.python.org)
  [![DuckDB](https://img.shields.io/badge/DuckDB-powered-FFF000.svg)](https://duckdb.org)
</div>
<!-- markdownlint-enable MD033 MD041 -->

Bring bank exports, linked accounts, and spreadsheets together to track spending,
find recurring charges, and follow your net worth. The CLI and 50-tool MCP server
read the same tables; the SQL behind each report is available to inspect.

<!-- markdownlint-disable MD033 -->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/moneybin-workflow-on-dark.svg">
  <img src="docs/assets/moneybin-workflow-on-light.svg" alt="Downloaded Files, Linked Accounts, and Connected Sheets flow into an Encrypted Local DuckDB database. The database serves CLI, SQL, and MCP.">
</picture>
<!-- markdownlint-enable MD033 -->

MoneyBin is pre-v1 and installs from source. I use it for my own finances.
macOS and Linux are supported; Windows is untested.

## Try it

Requires Python 3.12+, [uv](https://docs.astral.sh/uv/), Git, and GNU Make.
On Linux, it also needs a running keychain such as GNOME Keyring or KWallet, or
[one command that sets a key](docs/guides/database-security.md#linux-without-a-keyring).

```bash
git clone https://github.com/bsaffel/moneybin.git
cd moneybin
make setup
uv run moneybin demo
```

The demo loads synthetic data into a separate profile. No bank connection or AI
account is needed. It makes `demo` the active profile.

Query the largest spending categories. This example uses synthetic USD data. Your
totals may differ, because the demo's dates move forward each year:

```console
$ uv run moneybin sql query "
    SELECT category, currency_code, COUNT(*) AS txns, SUM(amount) AS total
    FROM core.fct_transactions
    WHERE amount < 0 AND category IS NOT NULL
    GROUP BY 1, 2 ORDER BY total ASC LIMIT 5"
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━━┓
┃ category            ┃ currency_code ┃ txns ┃      total ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━━┩
│ Housing & Utilities │ USD           │  144 │ −62,676.66 │
│ Food & Drink        │ USD           │  304 │ −14,353.58 │
│ Services            │ USD           │   36 │  −5,112.00 │
│ Shopping            │ USD           │   88 │  −4,889.37 │
│ Transportation      │ USD           │  113 │  −3,609.95 │
└─────────────────────┴───────────────┴──────┴────────────┘
```

Follow the [getting-started guide](docs/guides/getting-started.md) to import a bank
export and run your first reports.

## Connect your AI assistant

From the checkout, connect Claude Desktop:

```bash
uv run moneybin mcp install --client claude-desktop
```

Restart the client, then ask: *"Which merchants account for most of my spending?"*
The [MCP setup guide](docs/guides/mcp-clients.md) covers other supported clients.

## Your data stays yours

Ask the questions you would ask a built-in finance assistant. The answers come
from a database you hold.

- **You hold the file.** Your accounts live in one encrypted DuckDB file on your
  machine. File imports, the CLI, and SQL need no vendor account. MoneyBin sends
  no telemetry.
- **Account-number fields are masked.** A field that holds an account or routing
  number is masked before a tool result reaches the AI app. An account number
  reads `****1234`. A number inside a description, a note, or an import preview
  is not masked.
- **The assistant sees the rows it asks for.** Amounts, dates, and descriptions
  reach a cloud assistant's provider. See
  [what the AI provider sees](docs/guides/what-the-ai-sees.md).
- **Do more than ask.** Query every table with SQL, save a query as a report,
  and export to CSV, Excel, Parquet, or Google Sheets. Imports have no bank cap
  and no history window.
- **Network paths are opt-in.** Broker-backed sync and Google Sheets
  authorization run only when you turn them on.

[How MoneyBin compares](docs/comparison.md) covers Finances in ChatGPT and
Personal Finance in Claude.

## Documentation

- [Getting started](docs/guides/getting-started.md) — import your own data
- [Reports](docs/guides/reports.md) — spending, cash flow, net worth, and saved queries
- [Features](docs/features.md) — what works today
- [Database and security](docs/guides/database-security.md) — encryption and backups
- [Where MoneyBin fits](docs/audience.md) — who it is for and alternatives

## Contributing

Bug reports and focused pull requests are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md)
or open an [issue](https://github.com/bsaffel/moneybin/issues).
Licensed under [AGPL-3.0](LICENSE).
