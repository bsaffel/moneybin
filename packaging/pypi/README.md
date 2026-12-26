# MoneyBin

A local data warehouse for personal finance. MoneyBin imports bank exports,
linked accounts, and spreadsheets into an encrypted DuckDB database on your
machine. Read it with SQL, built-in reports, a command line, or an AI assistant
connected through MCP.

## Install

```bash
uv tool install moneybin-finance
moneybin demo
```

The package is `moneybin-finance`; the command is `moneybin`. The `moneybin`
package on PyPI belongs to an unrelated party.

Apple silicon Macs and Linux are supported, with Python 3.12 or later. The
[documentation](https://github.com/bsaffel/moneybin/blob/main/docs/README.md)
also covers installing with
[Homebrew](https://github.com/bsaffel/moneybin/blob/main/docs/guides/installing-with-homebrew.md)
or as a [one-click Claude Desktop
bundle](https://github.com/bsaffel/moneybin/blob/main/docs/guides/setting-up-claude-desktop.md#one-click-install).

Read [what the AI provider
sees](https://github.com/bsaffel/moneybin/blob/main/docs/guides/what-the-ai-sees.md)
before you connect an assistant to real data.
