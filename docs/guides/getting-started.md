<!-- Last reviewed: 2026-10-07 -->
# Getting started

From a clean machine to a first report and a first question to your AI assistant, in eight steps: install from source, try the synthetic demo, create a profile, import one bank file, check what landed, read the first reports, categorize, and wire the MCP server into a client. Budget about an hour, most of it on your bank's download page.

The table and receipt excerpts below come from a fresh profile holding one synthetic 20-transaction January statement, captured at 100 columns with color off and both streams redirected to a file, so it merges stdout and stderr and nothing pages or prompts. The affected next-step lines were refreshed separately with the current renderer, using the report actions and doctor recipe without reopening the profile; the retained tables and receipts are from the original capture. Thirteen lines remain trimmed across four blocks: nine lines of local file paths and their labels, two SQLMesh notices about reseeded tables, and a two-line dependency deprecation warning. Each block names the lines it lost. Your numbers will differ; the shape will not.

## What you need

- **Python 3.12+, [uv](https://docs.astral.sh/uv/), Git, and GNU Make.** macOS is the primary target and Linux is supported; Windows is untested.
- **One export from your bank.** OFX, QFX, or QBO from the bank's download page is the best first file: it names its own institution and account, so nothing has to be confirmed. CSV and Excel work too, with a one-time column confirmation. The [data import guide](data-import.md) covers every format and the Tiller, Mint, and YNAB migration paths.
- **Optional: an MCP client** — Claude Desktop, Claude Code, Cursor, VS Code, Codex, or Gemini CLI — for the last step.

File import, the CLI, and SQL need no vendor account and no API key. [Plaid sync](data-import.md#live-banking-sync-plaid) and [Google Sheets](connect-gsheet.md) are separate opt-ins.

## 1. Install from source

There is no published package yet; MoneyBin runs from a checkout.

```bash
git clone https://github.com/bsaffel/moneybin.git
cd moneybin
make setup
```

`make setup` checks that a `python3` is installed, creates `.venv` on the pinned interpreter, locks and syncs the dependencies with `uv`, and installs the pre-commit hooks. Every command from here on is `uv run moneybin …`, run from inside the checkout. The [CLI command tree](../reference/cli/README.md) is one generated page per command group; `--help` on any command prints the same text and never touches a database.

## 2. Try it on synthetic data

Before touching real data, build the demo profile — three years of deterministic synthetic transactions pushed through the real import, transform, dedup, and categorization pipeline:

```bash
uv run moneybin demo
```

The [top-level README](../../README.md#try-it) shows a SQL query and example output against it. Two things to know before moving on: the demo makes `demo` the active profile and, when another profile was active, prints the command to switch back, and it never touches a real profile. `--persona family`, `--persona freelancer`, and `--persona international` change its shape; the [reports guide](reports.md) runs every report against the family persona.

## 3. Create your profile

A profile is one encrypted database, one keychain entry, one audit trail. Create one for your own data:

```console
$ uv run moneybin profile create personal
Profile created
Profile:            personal (active)
Reporting timezone: UTC
› Switch back to demo: moneybin profile switch demo
```

Schema migration and the transform plan run behind that receipt: neither prints to stdout, and the only thing the run wrote to stderr is two SQLMesh notices about reseeded tables, trimmed from the block. Two more lines are trimmed above the `›` line — a `Location:` label and the path under it, naming the profile directory — `.moneybin/profiles/personal` inside the checkout when you run from it, as this guide does, and `~/.moneybin/profiles/personal` from anywhere else. The encrypted database file, its config, logs, and backups live under that directory. The import inbox is the one thing that does not: accept the prompt and `~/Documents/MoneyBin/personal/{inbox,processed,failed,pending}` is created for files you drop in — the receipt prints the path it used — so [moving the profile to another machine](profiles.md#multi-machine-workflows) is a copy plus the key, plus that directory if you use it.

The database exists and is encrypted from this moment: a random 256-bit key is generated and stored in the OS keychain under the service name `moneybin-personal`, and you never type a passphrase. On Linux the keychain is Secret Service (GNOME Keyring or KWallet); a headless box or container with no keyring takes the key from an environment variable instead — see [Headless and cron](database-security.md#headless-and-cron-deployments). `profile create` has no passphrase option, so to type a passphrase instead, decide now while the database is empty: delete its database file and run `moneybin db init --passphrase`, which records `passphrase` as the profile's key mode for `profile show` and `db info`. [Passphrase mode](database-security.md#passphrase-mode) says what the passphrase protects, and the same guide's Switching modes section wraps that sequence in a backup and a restore, because once data has landed there is no in-place conversion.

`profile create` makes the new profile active, so every command from here on runs against `personal`; the `›` line is the way back to `demo`, printed only because the demo was active before. Confirm:

```console
$ uv run moneybin profile show
Profile
Profile:  personal (active)
DB state: exists
Config (config.yaml)
database.encryption_key_mode: auto
logging.level:                INFO
logging.log_to_file:          True
Settings (database)
reporting_timezone:       UTC
home_currency:            (not set)
display_currency_targets: (not set)
```

Four lines are trimmed from `profile show`: the `Path:` and `Database:` labels and the path under each, naming the profile directory and the encrypted database file inside it.

`--profile <name>` on any single command picks a different profile for one invocation, and `profile switch <name>` changes the default. `home_currency` stays unset until you choose one — MoneyBin never assumes USD — but the three net-worth reports price their totals into it, so a profile without one reads `net-worth` as an empty total with `unpriced_currency_count` at 1 even in a single currency; the [reports guide](reports.md#one-display-currency) says when it matters. Everything else about profiles — several of them, moving one between machines, deleting one — is in the [profiles guide](profiles.md).

## 4. Import your first file

Download a statement from your bank as OFX, QFX, or QBO — most banks list it as the Quicken format — and import it by path. The transcript was run from the directory holding the file, so the argument is the bare name; from elsewhere it is `~/Downloads/checking.qfx`:

```console
$ uv run moneybin import files checking.qfx
✓ Import complete
Files:        1 of 1 imported
Saved:        checking.qfx — 20 rows loaded (import f17bfebb-1fc1-4146-b015-ad2c91e259be)
Derived data: Core tables rebuilt
! Created account: Example Bank Checking (b640f08f4bdc)
   Rename with 'moneybin accounts set <account> --account-name <name>'; if it duplicates an account you already have, 'moneybin accounts links run' proposes the merge — and if that proposes nothing, the pair shares no signal, so name it yourself with 'moneybin accounts links run <account> <candidate_account>'.
```

Behind that receipt: the file's rows landed untouched in `raw.ofx_*`; the transforms rebuilt the canonical `core.*` tables the built-in reports read (`sql query` and a saved report can also read `raw`, `prep`, and `app` directly); matching looked for an existing account the new one duplicates (none, on a first import); categorization ran with nothing to apply yet (step 7). `Saved` counts the 20 transactions; the batch total is 22 rows — those 20 plus the account and the closing balance the file carries — and `import history` prints it next to the batch id `import revert` takes, the id the `Saved` line carries in parentheses. The `!` marks attention, not failure: a new account needs a name, and the two lines saying so arrive on stderr, so `> file.txt` keeps them on screen. A two-line deprecation warning a dependency printed to stderr is trimmed from the block.

Imports are idempotent: the import log refuses a file it has already seen (`--force` overrides), and source ids plus content matching keep an overlapping month from double-counting. `import revert` undoes one batch.

Coming from Tiller, Mint, YNAB, or a bank's own CSV export, the command is the same with the CSV path, and several files import in one command (`import files ~/Downloads/*.csv`). The named exports are recognised by their column headers (`--format tiller` forces one); a CSV shape MoneyBin has not seen before gets a one-time column confirmation. Categories in the file come through verbatim in `category` and `subcategory` rather than mapped onto MoneyBin's own taxonomy, so a migrated history arrives categorized and step 7 layers rules on top. If the Tiller sheet is still live, [connect it as a Google Sheets source](connect-gsheet.md) instead of exporting. PDF statements, the watched inbox folder, and the per-tool migration profiles are in the [data import guide](data-import.md).

Take a backup now, before the history gets long. It writes an encrypted snapshot under the profile's `backups/` directory and prints the path and size; `db restore --from <path>` is the round trip:

```bash
uv run moneybin db backup
```

## 5. Check what landed

```console
$ uv run moneybin system status
System status
Accounts:             1
Transactions:         20 (2026-01-02 – 2026-01-31)
Last import:          2026-09-27
Matches pending:      0
Uncategorized:        20
Export local:exports: local; ready; read-write
```

```console
$ uv run moneybin accounts list
┏━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━┓
┃ account               ┃ handle                ┃ institution  ┃ type       ┃ ending ┃
┡━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━┩
│ Example Bank Checking │ example-bank-checking │ Example Bank │ depository │ 7890   │
└───────────────────────┴───────────────────────┴──────────────┴────────────┴────────┘
5 of 6 columns shown — --wide for all
```

The name is the institution and account type; `ending` holds the last four digits. The account-number field itself leaves the process as those four digits (`****7890`) and a routing number as `*****` in every MCP response and every `--output json` result, because masking follows a field's declared class. Two things that rule does not cover: the operator commands `moneybin db query`, `db shell`, and `db ui`, which print the raw columns behind a banner saying so, and a number that rides inside a description, a note, or an import sample, which travels under that field's own class and is not scrubbed. `sql_query` reads of the `raw` and `prep` schemas mask only the columns declared to hold an account identifier. [What the AI provider sees](what-the-ai-sees.md#not-masked-stated-plainly) states each case. `accounts set example-bank-checking --account-name "Everyday checking"` renames it. Every command and MCP tool that takes an account accepts its name, its handle, or the `account_id` that `--wide` shows, and the old name keeps working after a rename.

`system doctor` runs the integrity checks and says what to do about each warning:

```console
$ uv run moneybin system doctor
! categorization_coverage — 100% of the transactions needing a category are uncategorized
   › Suggested: Run the deterministic categorization cascade (rules + merchants) to raise coverage
above the 50% threshold. Suggested (not certain) because the cascade applies 0 rows when no active
rules or merchant mappings match the remaining uncategorized transactions — re-run the doctor after
to verify:
   moneybin transactions categorize run --methods rules,merchants
! net_worth_stale_balance — 1 account(s) in net worth have no balance observed in the last 30 days,
so their balances are carried forward — import a recent statement, sync, or record one with
`moneybin accounts balance assert` and run `moneybin refresh` <!-- cli-invocation-ok: real CLI output quoting two valid commands back to back; the fenced-block tokenizer doesn't split inline backtick spans the way prose does -->
   Affected: account:****0084

69 invariants checked across 20 transactions — 67 passing, 2 warn, 0 skipped
```

Two warnings are expected on a first import: `categorization_coverage` is step 7, and `net_worth_stale_balance` fires because this statement's balance is already more than 30 days old by the time you read this guide — importing a fresher statement later clears it. `Affected` prints the account as `account:****0084`, the last four digits of its twelve-character id `b640f08f4bdc`, not the id itself. A warn alone keeps the exit status at 0. A `›` line is a next action: the reason first, then a `moneybin` command you can paste into the shell, documented on each command's [reference page](../reference/cli/README.md). A report that masked one of its columns points at `moneybin reports explain` the same way.

## 6. First reports

```console
$ uv run moneybin reports net-worth-accounts
┏━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name          ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Example Bank Checking │ USD           │        4,317.87 │                    - │
└───────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all

› The single home-currency total: moneybin reports net-worth
› The currency-level breakdown: moneybin reports net-worth-currencies
› Converted totals; this profile has no usable home currency:
moneybin profile set home_currency '<CODE>'
```

Replace `<CODE>` with the home currency you choose. Each row is an account at the latest balance the file carried, and `--wide` adds `observation_source`, which names where that balance was observed — `ofx` is the ledger balance the statement itself reports.

```console
$ uv run moneybin transactions list --limit 5
┏━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┓
┃ date       ┃ description          ┃    amount ┃ currency ┃ category      ┃ account               ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━┩
│ 2026-01-31 │ INTEREST PAID        │     +0.42 │ USD      │ Uncategorized │ Example Bank Checking │
│ 2026-01-30 │ STATE FARM INSURANCE │   −118.00 │ USD      │ Uncategorized │ Example Bank Checking │
│ 2026-01-28 │ CHIPOTLE 1188        │    −13.20 │ USD      │ Uncategorized │ Example Bank Checking │
│ 2026-01-26 │ PARKSIDE APARTMENTS  │ −1,850.00 │ USD      │ Uncategorized │ Example Bank Checking │
│ 2026-01-24 │ WHOLE FOODS MARKET   │    −92.15 │ USD      │ Uncategorized │ Example Bank Checking │
└────────────┴──────────────────────┴───────────┴──────────┴───────────────┴───────────────────────┘
5 of 20 shown · raise --limit for more · 5 uncategorized
```

Negative is money out, positive is money in, for every transaction-level amount — the CLI, JSON, SQL, and the MCP tools all carry the same sign on a row. The reports that total outflow (`reports spending-trend`, `merchant-activity`, `recurring-subscriptions`) print it as a positive absolute figure; the [Signs bullet](reports.md#reading-the-output) in the reports guide lists which is which. `reports cash-flow` and `reports spending-trend` run too, but on one uncategorized month they show a single row with an empty category. The [reports guide](reports.md) walks all ten built-in reports on a populated profile and shows how to save your own.

## 7. Categorize

A fresh profile ships with 112 seeded categories and no rules, so on a bank file — which carries no categories of its own — rule matching and merchant matching find nothing to apply:

```console
$ uv run moneybin transactions categorize run
Categorization run complete
rules:         0
merchants:     0
Total applied: 0
```

Three ways to raise coverage, in the order most people use them:

1. **Rules.** `transactions categorize rules create` matches description text to a category and applies on the next refresh; a rule outranks every automated source.
2. **An assistant proposes, you commit.** Through MCP, `transactions_categorize_assist` hands the model, per uncategorized row, the scrubbed description and memo, the transaction id, the source and transaction types, the check number as stored, the transfer flag and pair id, the payment channel, and the sign of the amount — never the amount itself, the date, or an account id. The scrub is pattern-based and best-effort. It strips the shapes it recognizes — a leading processor prefix such as `SQ *` or `PAYPAL *`, URL-shaped tokens, emails, phone-shaped numbers, dates written `MM/DD`, `#`-prefixed numbers and starred tokens, a trailing `City, ST` or zip code, an all-caps city followed by a two-letter state code and any bare state code, the recipient after `PAYMENT`, `ZELLE`, `VENMO`, or `CASHAPP` `TO`/`FROM`, standalone runs of three to five digits, and a trailing reference number — and anything else reaches the model as written: a run of six or more digits mid-description, a title-case city mid-description, a recipient after any other provider's name. The [what the AI provider sees](what-the-ai-sees.md#not-masked-stated-plainly) guide is the full statement. `transactions_categorize_commit` writes what you approve.
3. **Auto-rule learning.** Your own edits become proposed rules; accept them and the next import categorizes itself.

The [categorization guide](categorization.md) has the precedence ladder, the bulk-commit hazard, and the migration path for categories curated in another tool.

## 8. Ask your AI assistant

One command writes MoneyBin into a client's MCP config, embedding the active profile. It asks before writing; `--print` shows the entry without writing it, and `--client` takes any of the eight supported clients.

```bash
uv run moneybin mcp install --client claude-desktop
```

Restart the client fully, then ask in your own words:

- *"What's my net worth right now?"*
- *"What did I spend at Whole Foods in January?"*
- *"Show me the SQL behind that number."*

The assistant calls the same catalog the CLI reads — `reports`, `transactions`, `accounts`, `sql_query`, and 46 other tools — over local stdio. An answer that came through `sql_query` is a query you can rerun with `moneybin sql query`. One that came through the `reports` tool carries rows and a report id, not SQL; `moneybin reports explain <id>` prints the query behind a report, with `?` where a withheld value goes. Tools that write are flagged as such to the client, and the ones that delete or merge ask for MoneyBin's own exact confirmation; read a prompt before approving it. The [Claude Desktop guide](setting-up-claude-desktop.md) is the happy path, the [MCP clients guide](mcp-clients.md) covers the other seven clients and carries the troubleshooting table, and [What the AI provider sees](what-the-ai-sees.md) states exactly what leaves the machine.

## Next

- [Data import](data-import.md) — more formats, the watched inbox, migrating from Tiller, Mint, or YNAB.
- [Reports](reports.md) — the ten built-in reports and your own.
- [Categorization](categorization.md) — rules, merchant mappings, LLM assist.
- [Database and security](database-security.md) — backups, passphrase mode, and [env-var key injection](database-security.md#headless-and-cron-deployments) for a NAS, a container, or cron.
- [Direct SQL access](sql-access.md) — the encrypted file from DuckDB's own CLI or UI.
