<!-- Last reviewed: 2026-12-26 -->
# Getting started

Go from a clean machine to a first report and a first question to your AI assistant, in eight steps. Budget about an hour, most of it on your bank's download page.

## Before you begin

- **Python 3.12+, [uv](https://docs.astral.sh/uv/), Git, and GNU Make.** macOS is the primary target and Linux is supported; Windows is untested.
- **One export from your bank.** OFX, QFX, or QBO from the bank's download page is the best first file. It names its own institution and account, so nothing has to be confirmed.
- **Or a CSV or Excel export.** These work too, with a one-time column confirmation.
- **Optional: an MCP client** for the last step — Claude Desktop, Claude Code, Cursor, VS Code, Codex, or Gemini CLI.

File import, the CLI, and SQL need no vendor account and no API key. [Plaid sync](data-import.md#live-banking-sync-plaid) and [Google Sheets](connect-gsheet.md) are separate opt-ins.

The outputs below come from a profile holding one synthetic January statement. Your numbers will differ; the shape will not.

## 1. Install from source

There is no published package yet; MoneyBin runs from a checkout.

```bash
git clone https://github.com/bsaffel/moneybin.git
cd moneybin
make setup
```

`make setup` does four things:

- checks that a `python3` is installed;
- creates `.venv` on the pinned interpreter;
- locks and syncs the dependencies with `uv`;
- installs the pre-commit hooks.

Every command from here on is `uv run moneybin …`, run from inside the checkout. The [CLI command tree](../reference/cli/README.md) is one generated page per command group. `--help` on any command prints the same text and never touches a database.

## 2. Try it on synthetic data

Before touching real data, build the demo profile. It holds three years of deterministic synthetic transactions, pushed through the real import, transform, dedup, and categorization pipeline:

```bash
uv run moneybin demo
```

The demo never touches a real profile. It does make `demo` the active profile and, when another profile was active, prints the command to switch back. The sample ends last December, so the commands it suggests name that month, and `system doctor` may warn that its balances are old.

The [top-level README](../../README.md#try-it) shows a SQL query and example output against it. `--persona family`, `--persona freelancer`, and `--persona international` change its shape; the [reports guide](reports.md) runs every report against the family persona.

## 3. Create your profile

A profile is one encrypted database, one keychain entry, one audit trail. Create one for your own data.

The command asks for your home currency. Type a three-letter code such as `USD`, or press Enter to take the one it suggests. A new account uses it when its file states no currency.

```bash
uv run moneybin profile create personal
```

```text
Profile created
Profile:            personal (active)
Reporting timezone: UTC
Home currency:      not set
› Set your home currency: moneybin profile set home_currency <CODE>
› Switch back to demo: moneybin profile switch demo
```

*Four lines trimmed; see [About these transcripts](#about-these-transcripts).*

The new profile is now active, so every command from here on runs against `personal`. The `›` line is the way back to `demo`, printed only because the demo was active before.

Confirm the active profile:

```bash
uv run moneybin profile show
```

```text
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

*Four lines trimmed; see [About these transcripts](#about-these-transcripts).*

`DB state: exists` means the encrypted database is in place. This transcript was captured without a terminal, so no home currency was asked for or set. If yours says `not set` too, set one before you import: `uv run moneybin profile set home_currency USD`.

`--profile <name>` on any single command picks a different profile for one invocation, and `profile switch <name>` changes the default. The [profiles guide](profiles.md) covers running several, moving one between machines, and deleting one.

### Where the key is stored

The database is encrypted from the moment it exists. A random 256-bit key is generated and stored in the OS keychain under the service name `moneybin-personal`, and you never type a passphrase.

On Linux the keychain is Secret Service (GNOME Keyring or KWallet). A headless box or container with no keyring takes the key from an environment variable instead. [Headless and cron](database-security.md#headless-and-cron-deployments) covers that setup for a NAS, a container, or cron.

### Use a passphrase instead

Decide now, while the database is empty. `profile create` has no passphrase option, so the switch replaces the database file:

> [!WARNING]
> Delete the file only while it is empty. Once data has landed, [no command converts it to a passphrase](database-security.md#key-mode-is-fixed-at-creation).

1. Delete the profile's database file.
2. Run `moneybin db init --passphrase`. It records `passphrase` as the profile's key mode for `profile show` and `db info`.

[Passphrase mode](database-security.md#passphrase-mode) says what the passphrase protects.

### Where the files are

The encrypted database file, its config, logs, and backups live under the profile directory:

- **Run from the checkout, as this guide does:** `.moneybin/profiles/personal` inside the checkout.
- **Run from anywhere else:** `~/.moneybin/profiles/personal`.

The import inbox is the one thing that lives elsewhere. Accept the prompt and `~/Documents/MoneyBin/personal/{inbox,processed,failed,pending}` is created for files you drop in. The receipt prints the path it used.

[Moving the profile to another machine](profiles.md#multi-machine-workflows) is a copy plus the key, plus the inbox directory if you use it.

## 4. Import your first file

Download a statement from your bank as OFX, QFX, or QBO; most banks list it as the Quicken format. Then import it by path. This example ran from the directory holding the file; from elsewhere the argument is `~/Downloads/checking.qfx`:

```bash
uv run moneybin import files checking.qfx
```

```text
✓ Import complete
Files:        1 of 1 imported
Saved:        checking.qfx — 20 rows loaded (import f17bfebb-1fc1-4146-b015-ad2c91e259be)
Account:      Example Bank Checking (b640f08f4bdc), USD
Dates:        2026-01-02 to 2026-01-31
Derived data: Core tables rebuilt
! Created account: Example Bank Checking (b640f08f4bdc), USD
   Rename with 'moneybin accounts set <account> --account-name <name>', or set its currency with 'moneybin accounts set <account> --currency <code>'; if it duplicates an account you already have, 'moneybin accounts links run' proposes the merge — and if that proposes nothing, the pair shares no signal, so name it yourself with 'moneybin accounts links run <account> <candidate_account>'.
```

*Two lines trimmed; see [About these transcripts](#about-these-transcripts).*

`Saved` counts the 20 transactions and carries the import id in parentheses. The `!` marks attention, not failure: a new account needs a name. [Step 5](#5-check-what-landed) shows how to give it one.

The receipt ends with commands to see the cash flow for those dates and to undo this import.

Imports are idempotent. The import log refuses a file it has already seen (`--force` overrides), and source ids plus content matching keep an overlapping month from double-counting. `import revert` undoes one batch, using that import id.

### Back up the database

Take a backup now, before the history gets long:

```bash
uv run moneybin db backup
```

It writes an encrypted snapshot under the profile's `backups/` directory and prints the path and size. `db restore --from <path>` is the round trip.

### Import from Tiller, Mint, YNAB, or a CSV

The command is the same with the CSV path, and several files import in one command (`import files ~/Downloads/*.csv`). The named exports are recognised by their column headers; `--format tiller` forces one. A CSV shape MoneyBin has not seen before gets a one-time column confirmation.

Category text in the file is kept as source text, not shown as a category. A term categorizes nothing until you map it to a MoneyBin category. Its transactions read as uncategorized unless a rule or merchant match covers them. [`categories`](cli-reference.md#categories) in the CLI reference explains the mapping.

If the Tiller sheet is still live, [connect it as a Google Sheets source](connect-gsheet.md) instead of exporting. PDF statements, the watched inbox folder, and the per-tool migration profiles are in the [data import guide](data-import.md).

### What ran behind the receipt

1. The file's rows landed untouched in `raw.ofx_*`.
2. The transforms rebuilt the canonical `core.*` tables the built-in reports read. `sql query` and a saved report can also read `raw`, `prep`, and `app` directly.
3. Matching looked for an existing account the new one duplicates: none, on a first import.
4. Categorization ran with nothing to apply yet; that is [step 7](#7-categorize).

The batch total is 22 rows: the 20 transactions plus the account and the closing balance the file carries. `import history` prints that total next to the batch id `import revert` takes.

The two lines about the new account arrive on stderr, so `> file.txt` keeps them on screen.

## 5. Check what landed

Start with the counts:

```bash
uv run moneybin system status
```

```text
System status
Profile:              personal (personal data)
Accounts:             1
Transactions:         20 (2026-01-02 – 2026-01-31)
Last import:          2026-09-27
Matches pending:      0
Uncategorized:        20
Export local:exports: local; ready; read-write
```

`Transactions` should match the statement's count and date range. Then list the accounts:

```bash
uv run moneybin accounts list
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━┓
┃ account               ┃ handle                ┃ institution  ┃ type       ┃ ending ┃
┡━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━┩
│ Example Bank Checking │ example-bank-checking │ Example Bank │ depository │ 7890   │
└───────────────────────┴───────────────────────┴──────────────┴────────────┴────────┘
5 of 6 columns shown — --wide for all
```

The name is the institution and account type; `ending` holds the last four digits. `accounts set example-bank-checking --account-name "Everyday checking"` renames it, and the old name keeps working after a rename.

Every command and MCP tool that takes an account accepts its name, its handle, or its `account_id`. `--wide` shows the `account_id`.

Every MCP response masks the account-number field to its last four digits (`****7890`) and a routing number to `*****`. The CLI is local output: `--output json` on a command such as `accounts get` prints both fields as stored. `moneybin sql query` hides them.

Masking covers fields declared as identifiers. It does not cover a number inside a description, a note, or an import sample. It does not cover the raw operator commands `moneybin db query`, `db shell`, and `db ui`. [What the AI provider sees](what-the-ai-sees.md#always-masked-enforced-today) states each case, including `sql_query` reads of `raw` and `prep`.

### Run the integrity checks

`system doctor` runs the integrity checks and says what to do about each warning:

```bash
uv run moneybin system doctor
```

```text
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

Two warnings are expected on a first import:

- **`categorization_coverage`** is [step 7](#7-categorize).
- **`net_worth_stale_balance`** fires because this statement's balance is already more than 30 days old by the time you read this guide. Importing a fresher statement later clears it.

A warn alone keeps the exit status at 0. `Affected` prints the account as `account:****0084`: the last four digits of its twelve-character id `b640f08f4bdc`, not the id itself.

A `›` line is a next action: the reason first, then a `moneybin` command you can paste into the shell. Each command is documented on its [reference page](../reference/cli/README.md). A report that masked one of its columns points at `moneybin reports explain` the same way.

## 6. First reports

See each account at the latest balance the file carried:

```bash
uv run moneybin reports net-worth-accounts
```

```text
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

`account_balance_home` is empty because this profile has no home currency; MoneyBin never assumes USD. If you set one in [step 3](#3-create-your-profile), yours shows the balance in it. Otherwise, run the last command shown, replacing `<CODE>` with the home currency you choose.

The three net-worth reports price their totals into that currency. Without one, `net-worth` reads as an empty total with `unpriced_currency_count` at 1, even in a single currency. The [reports guide](reports.md#one-display-currency) says when it matters.

`--wide` adds `observation_source`, which names where each balance was observed. `ofx` is the ledger balance the statement itself reports.

Now list the transactions behind the balance:

```bash
uv run moneybin transactions list --limit 5
```

```text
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

Negative is money out, positive is money in, for every transaction-level amount. The CLI, JSON, SQL, and the MCP tools all carry the same sign on a row. The reports that total outflow (`reports spending-trend`, `merchant-activity`, `recurring-subscriptions`) print it as a positive absolute figure. The [Signs bullet](reports.md#reading-the-output) in the reports guide lists which is which.

`reports cash-flow` and `reports spending-trend` run too, but on one uncategorized month they show a single row with an empty category. The [reports guide](reports.md) walks all ten built-in reports on a populated profile and shows how to save your own. To open the encrypted file from DuckDB's own CLI or UI, see [Direct SQL access](sql-access.md).

## 7. Categorize

Run the automatic categorization pass:

```bash
uv run moneybin transactions categorize run
```

```text
Categorization run complete
rules:         0
merchants:     0
Total applied: 0
```

Zero is expected here. A fresh profile ships with 112 seeded categories and no rules, and a bank file carries no categories of its own. Rule matching and merchant matching find nothing to apply.

Three ways to raise coverage, in the order most people use them:

1. **Rules.** `transactions categorize rules create` matches description text to a category and applies on the next refresh. A rule outranks every automated source.
2. **An assistant proposes, you commit.** Through MCP, `transactions_categorize_assist` hands the model a scrubbed description plus fields such as the check number and transaction id. `transactions_categorize_commit` writes what you approve.
3. **Auto-rule learning.** Your own edits become proposed rules; accept them and the next import categorizes itself.

The assist tool never sends the amount itself, the date, or an account id. Its scrub is pattern-based and best-effort; [what the assist tool sends](#what-the-assist-tool-sends) lists what it strips and what gets through.

The [categorization guide](categorization.md) has the precedence ladder, the bulk-commit hazard, and the migration path for categories curated in another tool.

## 8. Ask your AI assistant

One command writes MoneyBin into a client's MCP config, embedding the active profile:

```bash
uv run moneybin mcp install --client claude-desktop
```

It asks before writing. `--print` shows the entry without writing it, and `--client` takes any of the eight supported clients.

Restart the client fully, then ask in your own words:

- *"What's my net worth right now?"*
- *"What did I spend at Whole Foods in January?"*
- *"Show me the SQL behind that number."*

The assistant calls the same catalog the CLI reads — `reports`, `transactions`, `accounts`, `sql_query`, and 46 other tools — over local stdio. [What the AI provider sees](what-the-ai-sees.md) states exactly what leaves the machine.

Tools that write are flagged as such to the client. The ones that delete or merge ask for MoneyBin's own exact confirmation; read a prompt before approving it.

To check an answer, look at which tool it came through:

- **`sql_query`:** the answer is a query you can rerun with `moneybin sql query`.
- **`reports`:** the answer carries rows and a report id, not SQL. `moneybin reports explain <id>` prints the query behind a report, with `?` where a withheld value goes.

The [Claude Desktop guide](setting-up-claude-desktop.md) is the happy path. The [MCP clients guide](mcp-clients.md) covers the other seven clients and carries the troubleshooting table.

## What the assist tool sends

For each uncategorized row, `transactions_categorize_assist` hands the model:

- the scrubbed description and memo;
- the transaction id;
- the source and transaction types;
- the check number as stored;
- the transfer flag and pair id;
- the payment channel;
- the sign of the amount.

It never sends the amount itself, the date, or an account id.

The scrub is pattern-based and best-effort. It strips the shapes it recognizes:

- a leading processor prefix such as `SQ *` or `PAYPAL *`;
- URL-shaped tokens, emails, and phone-shaped numbers;
- dates written `MM/DD`;
- `#`-prefixed numbers and starred tokens;
- a trailing `City, ST` or zip code;
- an all-caps city followed by a two-letter state code, and any bare state code;
- the recipient after `PAYMENT`, `ZELLE`, `VENMO`, or `CASHAPP` `TO`/`FROM`;
- standalone runs of three to five digits, and a trailing reference number.

Anything else reaches the model as written, for example:

- a run of six or more digits mid-description;
- a title-case city mid-description;
- a recipient after any other provider's name.

The [what the AI provider sees](what-the-ai-sees.md#not-masked-stated-plainly) guide is the full statement.

## Next steps

- [Data import](data-import.md) — more formats, the watched inbox, migrating from Tiller, Mint, or YNAB.
- [Categorization](categorization.md) — rules, merchant mappings, LLM assist.
- [Database and security](database-security.md) — backups, passphrase mode, and running without a keychain.

## About these transcripts

The tables and receipts come from a fresh profile holding one synthetic 20-transaction January statement. They were captured at 100 columns with color off. Both streams were redirected to a file, so the capture merges stdout and stderr and nothing pages or prompts.

The affected next-step lines were refreshed separately with the current renderer, using the report actions and doctor recipe without reopening the profile. The `Profile:` line in the status table and the `Account:` and `Dates:` lines in the import receipt were added later to match the current renderer. The retained tables and receipts are from the original capture.

Ten lines are trimmed:

- **`profile create`, four lines.** Two are SQLMesh notices about reseeded tables, the only thing the run wrote to stderr. Two sit above the `›` lines: a `Location:` label and the path under it, naming the profile directory.
- **`profile show`, four lines.** The `Path:` and `Database:` labels and the path under each. They name the profile directory and the encrypted database file inside it.
- **`import files`, two lines.** A deprecation warning a dependency printed to stderr.

Schema migration and the transform plan run behind the `profile create` receipt; neither prints to stdout.
