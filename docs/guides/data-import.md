<!-- Last reviewed: 2026-12-26 -->
# Data import

Bring financial data into MoneyBin from files you already have, or from connected banks through Plaid. Files can be CSV, TSV, Excel, Parquet, Feather, OFX/QFX/QBO, or native-text PDF.

MoneyBin keeps the original rows, then rebuilds clean transaction and account tables from them. That rebuild is called a **refresh**. Every file lands in `raw.*`, then flows through the SQLMesh pipeline into `core.fct_transactions` and `core.dim_accounts`. The [data pipeline guide](data-pipeline.md) explains the layers.

The CLI, the MCP server, and any DuckDB client can query the result there. The database is encrypted, so an outside client needs the key; see [Connect an external client](sql-access.md#connect-an-external-client).

- **Leaving another finance tool?** Start with [From your previous tool](#from-your-previous-tool).
- **Holding a bank export?** Go to [By file format](#by-file-format).
- **Connecting a live source?** See [Plaid](#live-banking-sync-plaid), [SimpleFIN](#simplefin-sync), or [Google Sheets](#live-tabular-sync-google-sheets).
- **A file that would not import?** See [Find out why a file would fail](#find-out-why-a-file-would-fail).
- **Checking or undoing an import?** See [Re-importing and dedup](#re-importing-and-dedup) and [Reverting an import](#reverting-an-import).
- **Automating imports?** See [For scripts and agents](#for-scripts-and-agents).

The same account often arrives from more than one source, such as a QFX and a CSV, or history files plus Plaid. MoneyBin collapses them into one canonical account, and stops to ask when the signal is weak. [Account Matching](../reference/account-matching.md) lists each signal and what each file format provides.

The outputs below use synthetic files. [About these transcripts](#about-these-transcripts) says how they were captured.

## Before you import

You need MoneyBin [installed](getting-started.md#1-install-from-source), a profile, and an initialized database. If you have already run `moneybin profile create` and `moneybin db init`, skip ahead. Otherwise:

```bash
moneybin profile create main          # one-time per identity (work vs personal)
moneybin db init                      # one-time per profile
moneybin system doctor                # exits 0 when ready to import
```

The [Profiles guide](profiles.md) and the [Database and security guide](database-security.md) have the detail. Plaid sync needs additional setup; see [Live banking sync](#live-banking-sync-plaid).

## Back up first

Before pointing MoneyBin at real history, snapshot the profile:

```bash
moneybin db backup                       # encrypted snapshot under data/<profile>/backups/
moneybin db restore --from <backup-path> # roll back if an import goes wrong
```

Run a full `db backup` before your first real ingest of years of history. After a single import, [`import revert`](#reverting-an-import) handles batch-level rollback.

## From your previous tool

MoneyBin has three built-in format profiles: `tiller`, `mint`, and `ynab`. Every other tool's export goes through the generic tabular path and confirms its mapping once. `moneybin import formats list` reports the three with source `builtin`.

A named format is matched on first import by its **header signature**, the unique set of column headers a tool exports. Future imports of the same shape skip detection. A matching file therefore needs no mapping confirmation, and `--format` is optional for all three.

### Tiller

The `tiller` format profile matches the standard Tiller Money sheet export (Transactions tab → "Download as CSV").

```bash
moneybin import files ~/Downloads/transactions.csv --format tiller
```

The header signature is distinctive, so auto-detection picks it up without `--format`:

```bash
moneybin import files ~/Downloads/transactions.csv
```

Overlapping months are safe to re-import. Cross-source dedup (SHA-256 content hashes) collapses a row imported twice into one canonical row in `core.fct_transactions`.

### Mint (and Mint successors)

The `mint` format profile reads the standard Mint CSV export. Mint itself shut down, but every Mint-successor tool that offered a "bring your history" import path preserves the export format.

```bash
moneybin import files ~/Downloads/transactions.csv --format mint
```

If you have since moved to a different tool and have its export, see that tool's subsection below. If it has none, use the [generic CSV path](#csv--tsv--excel--parquet--feather).

### YNAB

The `ynab` format profile reads the YNAB "All Transactions" export. In YNAB, choose Budget → Export budget data, unzip the download, and use the `Register.csv` file.

```bash
moneybin import files ~/Downloads/Register.csv --format ynab
```

### Maybe / Sure

Import a Maybe Finance CSV without `--format`, and confirm the detected mapping once. The export goes through the [generic tabular path](#csv--tsv--excel--parquet--feather), and the steps are the ones under [Lunch Money](#lunch-money). There is no named format profile.

`--format maybe` is refused, naming what does exist:

```console
$ moneybin import files checking.csv --format maybe
× Import incomplete
Files:        0 of 1 imported
Failed:       checking.csv — Unknown format 'maybe'. Available: ['mint', 'tiller', 'ynab']
Import failed for one file: ValueError
```

A format you saved yourself is listed beside the built-ins.

### Lunch Money

Import the CSV and confirm its mapping once. Lunch Money exports clean CSV (Settings → Developers → "Export to CSV") that auto-detection reads correctly. There is no named format profile yet.

Choose the account option by what the file holds:

- **One new account:** `--new-account` names it, as below.
- **One account you already have:** pass `--account` with its name, handle or ID.
- **An account column:** the file names its own accounts, so neither option is needed.

1. Import the file. The first file of a layout MoneyBin hasn't seen before returns `confirmation_required` with the detected mapping. In an interactive terminal, you can [accept, edit, or cancel it](#edit-a-proposed-layout-in-the-terminal) on the spot.

    ```bash
    moneybin import files ~/Downloads/lunchmoney-export.csv --new-account "Checking"
    ```

2. If the import stopped, review the mapping, then re-run with `--confirm` to load the file.

    ```bash
    moneybin import files ~/Downloads/lunchmoney-export.csv --new-account "Checking" --confirm
    ```

The mapping is then saved, so every later file with the same header signature loads without asking.

If auto-detection picks the wrong column for date or amount, correct it directly:

```bash
moneybin import files ~/Downloads/lunchmoney-export.csv \
  --override date="Date" --override amount="Amount"
```

An explicit override resolves immediately, even on first contact. The choice is saved for next time.

### Monarch / Copilot

Import the CSV and confirm its mapping once. There is no named format profile yet, but auto-detection reads their exports. Both tools expose a "Download transactions" CSV in account settings.

As with any new layout, the first import returns `confirmation_required` for review. Re-run with `--confirm` to load it:

```bash
moneybin import files ~/Downloads/monarch-transactions.csv --new-account "Joint Checking"
moneybin import files ~/Downloads/monarch-transactions.csv --new-account "Joint Checking" --confirm
```

There is no automated API pull from Monarch or Copilot today. Migration is CSV-only: you export, you import.

### Beancount / hledger

Import the source transactions your ledger was built from, not the ledger itself:

- **Source transactions:** OFX/QFX downloads from your bank, or a CSV per account.
- **Data that exists only in the ledger**, such as manual adjustments and opening balances: use [manual transaction entry](#manual-transaction-entry) for the unique rows.

There is no direct ledger ingest. MoneyBin has no plain-text-accounting parsers: it doesn't parse `.beancount` postings or `journal` files. There is no plan to round-trip back to ledger syntax.

If round-tripping to plain-text accounting is a hard requirement, Beancount + Fava remains the better tool.

### Generic CSV from any other tool

The tabular importer directly handles CSV from any tool not listed here. Examples are Actual Budget, Firefly III, GnuCash, and a spreadsheet you maintained by hand. Skip ahead to [CSV / TSV / Excel / Parquet / Feather](#csv--tsv--excel--parquet--feather).

## What survives the trip

MoneyBin preserves the source columns each format profile knows about. Everything else is dropped at the staging layer.

- ✅ **Yes:** the field lands in `core.fct_transactions` or an adjacent core table, and is queryable post-import.
- 🟡 **Partial:** the cell says what is kept or rebuilt after import.
- ❌ **No:** the column is read off the source row but not persisted.

| Source | Categories | Notes / Memos | Tags / Labels | Splits | Transfers | Account names |
|--------|------------|---------------|---------------|--------|-----------|---------------|
| **Tiller** | 🟡 (text kept; map it to a category) | ✅ (Full Description) | ❌ No | ❌ source-side; rebuild via `transactions splits` | 🟡 detected post-load via matching | ✅ multi-account in one file |
| **Mint** | 🟡 (text kept; map it to a category) | ✅ (Original Description) | ❌ (Labels column dropped) | ❌ No | 🟡 detected post-load | ✅ multi-account in one file |
| **YNAB** | 🟡 (Category Group/Category text kept; map it to a category) | ✅ (Memo) | ❌ (Flag dropped) | ❌ source-side; rebuild via `transactions splits` | 🟡 detected post-load | ✅ multi-account in one file |
| **Generic CSV** (Maybe / Sure, Lunch Money, Monarch, Copilot) | 🟡 if a category column is detected (text kept; map it to a category) | ✅ if a memo/notes column is detected | ❌ No | ❌ No | 🟡 detected post-load | ✅ if column present, else use `--new-account` |
| **OFX / QFX / QBO** | ❌ (format carries none) | ✅ (`<MEMO>`) | ❌ No | ❌ No | 🟡 detected post-load | ✅ Yes |
| **Plaid sync** | 🟡 (Plaid's PFC taxonomy, separate from MoneyBin categories) | 🟡 (`memo` is always NULL; Plaid's raw text lands in the separate `original_description` column) | ❌ No | ❌ No | 🟡 detected post-load | ✅ Yes |

### Categories

Source category text from a file is preserved verbatim in `prep.int_transactions__merged`, not in `core.fct_transactions.category`. Until you map a term, that text categorizes nothing.

- `moneybin review list --type source-categories` lists each distinct term.
- `moneybin review decide --type source-categories` maps one to a MoneyBin category.

See the [categorization guide](categorization.md).

### Splits, transfers, tags, and envelopes

None of the four carries over from the source file. MoneyBin detects transfers itself, you rebuild splits and tags by hand, and envelope state does not survive.

- **Splits** in the source file are not parsed as separate child rows on import. The parent row's amount lands intact. To break it out, rebuild the splits with `moneybin transactions splits add`.
- **Transfers** are detected *after* import by the matching pipeline (`core.bridge_transfers`), not from any source column.
    - Two rows on opposite sides of the same transfer collapse into one logical event after refresh.
    - That holds whether they came from one file or two different sources.
- **Tags / Labels** are not yet a first-class concept on imported rows. `moneybin transactions tags add` lets you tag manually post-import.
- **YNAB envelope state** (budgeted-but-unspent, Age of Money, scheduled transactions) does not survive. MoneyBin's budgeting surface is on the [roadmap](../roadmap.md), not shipped.

### Currency

Every transaction and balance captures its own `currency_code` at import, from OFX `<CURDEF>` or Plaid. [Where a currency comes from](multi-currency.md#where-a-currency-comes-from) lists the other sources, including CSV and Excel, and how to set an account's currency.

Whether a report converts those amounts depends on its rows:

- **Five reports price their rows into one display currency:** `net-worth`, `net-worth-currencies`, `net-worth-accounts`, `large-transactions`, and `balance-drift`. Each of their rows carries one amount and one date to price it on.
- **Four reports aggregate per currency.** Display conversion of them is not supported yet. A row holds no single amount to convert, so they sub-total each currency separately.
- **The `realized_fx` report is not re-priced by display conversion.** It deliberately keeps `disposed_amount` in `currency_code`. It keeps `proceeds`, `cost_basis`, `fee_amount`, and `gain_loss` in `home_currency`. Those are audited amounts.

`--display-currency` selects the display currency, and the profile's `home_currency` is the default. Rates come from the last `moneybin refresh`, and a report read never fetches one. If any row cannot be priced, the whole report falls back to per-currency sub-totals rather than converting part of it.

Realized FX still awaits a deliberate EUR/USD statement tie-out.

## What's not supported yet

The honest gap list. Each entry links to the detail, and the [roadmap](../roadmap.md) has current sequencing.

- **[Direct Beancount / hledger ingest](#beancount--hledger).** No plain-text-accounting parsers.
- **[Automated migration from Monarch or Copilot](#monarch--copilot).** No API pull; CSV-only.
- **[Brokerage statement file import](#brokerage-and-investment-statements).** No CSV/PDF path loads trades into the investment ledger.
- **[Display conversion of the aggregate reports](#currency).** They sub-total each currency separately.
- **[Scanned / image-only PDF](#pdf-native-text).** Run OCR first.
- **[General-purpose row-level updates](#fix-one-row-without-reverting-the-batch).** No `transactions update` command.
- **[`--watch` mode for the inbox](#inbox-drain-a-watched-folder).** Schedule the drain instead.
- **[Bulk manual transaction entry on the CLI](#manual-transaction-entry).** One row at a time; for batches, import a CSV.
- **[Named format profiles](#from-your-previous-tool) for Maybe / Sure, Lunch Money, Monarch, and Copilot.** Three built-ins ship.

## Importing history, then connecting Plaid

To migrate, bring years of history in from files, then connect Plaid for ongoing sync. The recommended order is **history first, Plaid second**. Before `sync link`, complete the one-time `moneybin sync login` in [Live banking sync](#live-banking-sync-plaid):

```bash
moneybin import files ~/Downloads/tiller-export.csv     # 5 years of history
moneybin sync link --institution "Chase"                # now link live
moneybin sync pull                                       # last 18 months from Plaid overlaps history; dedup handles it
```

Cross-source dedup collapses the overlaps in `core.fct_transactions` regardless of order. It uses per-row content hashes on date + amount + description + account.

The bridge tables (`core.bridge_*`) record which source contributed each row, so provenance is preserved even after dedup. To inspect overlap, query `app.match_decisions` for `match_type = 'dedup'`.

## How long this takes

Time is a cost per batch, not per row. The refresh runs once at the end of the batch, however many rows it carried. Chaining twelve monthly files into one command costs it once rather than twelve times.

The refresh pipeline, not the file, sets the floor. In one measured run, a 3-transaction OFX imported after one 7-row CSV batch took 32.5s wall-clock, including transforms:

```console
$ moneybin import files savings.ofx
✓ Import complete
Files:        1 of 1 imported
Saved:        savings.ofx — 3 rows loaded (import 1a14bdc8-2dfc-42c0-9f38-89d7077ee408)
Account:      Example Bank Savings (a6e11269f113), USD
Dates:        2026-01-02 to 2026-01-20
Outcome:      imported, 3 transactions
Derived data: Core tables rebuilt
Outcomes:     1 imported
› See cash flow for these dates: moneybin reports cash-flow --by account --from-month 2026-01 --to-month 2026-01
› Undo this import: moneybin import revert 1a14bdc8-2dfc-42c0-9f38-89d7077ee408
```

For each file, the receipt shows:

- **`Saved`**: the rows loaded, with the import id.
- **`Account`**: where they went and the currency they count in, or that they have none and stay out of your totals.
- **`Dates`**: the first and last transaction.
- **`Skipped`**: rows MoneyBin could not read, numbered from the first row under the header, and lines after the last transaction. It appears only when a file had some.
- **`Signs`**: the sign convention saved with a PDF statement's layout, when the file was read with one.

The `›` lines are commands to run next; `--quiet` leaves them out. A profile with no home currency also gets the command that sets one. It names the currency only when every account uses the same one; otherwise you choose the code.

To defer the SQLMesh apply when chaining many imports, pass `--no-refresh`. Finish with one `moneybin transform apply`, which rebuilds the SQLMesh models but skips transaction matching and categorization. To run those too, finish with `moneybin refresh` instead.

In `--output json`, `data.transforms_duration_seconds` is how long the rebuild took, or `null` when none ran. Per-batch row counts are in `moneybin import history`.

## By file format

If you hold raw bank or institution exports rather than another tool's export, find your file type here.

### Answer an account question

Any format can stop to confirm an account. Before a file loads, MoneyBin resolves which account it belongs to:

- **Strong signal** (an account you already matched to this source, a full account number, or Plaid's persistent account ID): adopts silently.
- **Weak signal** (`institution` + last-4, or a similar display name): stops the import before a single row lands and asks which account it is.
- **No match:** only one answer is possible, so the file loads and reports the account it created instead of asking.
- **A bare Date/Description/Amount CSV:** names no account at all, so it is asked with a pick-list.

Answer the question with `import confirm`:

```bash
moneybin import confirm <file> --accept --account-binding @0=<account|new>
```

`@0` is the first account the file declares, `@1` the second. For `<account>`, give the name, handle or ID of an account you already have; `moneybin accounts list --wide` shows them. `new` mints a distinct account rather than adopting the candidate.

**Naming a new account.** The stop also shows the name MoneyBin would give a new account. In a terminal you can accept or change it. Elsewhere, pass `--account-meta '@0:account_name=Joint Checking'` next to `@0=new`.

When MoneyBin has to name an account without asking, it asks once afterwards. `moneybin review list --type account-names` lists those accounts.

[Account matching](../reference/account-matching.md) has the full ladder.

### OFX / QFX / QBO

Most US banks and credit cards offer OFX or QFX downloads in their online portals. QBO is the QuickBooks variant.

```bash
moneybin import files ~/Downloads/checking.qfx
moneybin import files ~/Downloads/*.ofx
```

Three things are extracted:

- **Accounts:** name, type, institution, account ID.
- **Transactions:** date, amount, description, type, and FITID, which is OFX's per-transaction unique-ID field.
- **Balances:** ledger and available, with the as-of date.

#### How the institution is resolved

MoneyBin tries these in order:

1. The `<FI><ORG>` element inside the OFX header.
2. The `<FI><FID>` element, matched against a static lookup of well-known FIDs. FIDs are the OFX standard's institution identifiers (Wells Fargo, Chase, etc.).
3. A filename heuristic (`wellsfargo_2025.qfx`).
4. The `--institution` flag, consulted only if steps 1–3 yield nothing.

You almost never need step 4. Use it only if your bank uses a non-standard FID the importer can't auto-resolve:

```bash
moneybin import files ~/Downloads/statement.qfx --institution "Wells Fargo"
```

#### Repeated and reused transaction IDs

OFX rows carry their own transaction IDs (FITID), so even a forced re-import contributes no new canonical transactions. Some banks reuse one FITID for two distinct same-day transactions, a real institution bug. MoneyBin disambiguates them so both survive instead of one silently dropping.

#### Description cleanup

OFX `<PAYEE>` and `<MEMO>` fields are HTML-entity-decoded at import. Banks that double-escape (Wells Fargo's `AT&amp;amp;T`) are unwound to `AT&T`.

### CSV / TSV / Excel / Parquet / Feather

One command and one pipeline handle all five, dispatched by file type. There is no column-mapping file to write.

```bash
moneybin import files ~/Downloads/chase_activity.csv --new-account "Chase Checking"
moneybin import files ~/Downloads/report.xlsx --sheet "Transactions"
moneybin import files ~/Downloads/export.parquet --new-account "Main Account"
```

| Format | Extensions | Notes |
|--------|-----------|-------|
| CSV | `.csv` | Auto-detects delimiter (comma, semicolon, pipe). |
| TSV | `.tsv`, `.tab` | Tab-delimited. |
| Excel | `.xlsx`, `.xls` | Auto-selects the largest sheet; `--sheet` overrides. |
| Parquet | `.parquet` | |
| Feather | `.feather` | |

The importer works in four stages:

1. Detect the format: encoding, delimiter, file type, preamble rows.
2. Find the header row.
3. Match headers to canonical fields through an alias table of 103 entries across 21 destination fields (`src/moneybin/extractors/tabular/field_aliases.py`).
4. Validate each guess against actual data. A column mapped as `date` is checked for date-parseable values.

The [smart-import-tabular spec](../specs/smart-import-tabular.md) has the full design. The [`moneybin import files` reference](../reference/cli/import.md#moneybin-import-files) lists every option with its type and default.

#### Confirm a new layout

Every new layout confirms once. The first file of a header shape MoneyBin hasn't saved before returns `confirmation_required` with the detected mapping and sample values. A three-tier **confidence score** (high/medium/low) changes what the proposal shows, never whether it asks.

- **In an interactive terminal**, you accept, edit, or cancel the proposal on the spot. See [Edit a proposed layout in the terminal](#edit-a-proposed-layout-in-the-terminal).
- **Elsewhere**, accept it with a second command. Use `import confirm <file> --accept`, or re-run `import files` with `--confirm`.

To correct a column in either command, use `--mapping`. On `import files`, `--override` is the same option.

Here is a real first contact with a file whose headers are `Posting Dt,Txn Detail,Debit Amt,Credit Amt,Running Bal`:

```console
$ moneybin import files checking.csv --new-account "Everyday Checking" --output json | jq 'del(.data.samples, .actions)'
{
  "status": "ok",
  "summary": {
    "total_count": 1,
    "returned_count": 1,
    "has_more": false,
    "sensitivity": "critical",
    "display_currency": null
  },
  "data": {
    "status": "confirmation_required",
    "channel": "tabular",
    "tier": "medium",
    "score": 0.85,
    "reason": "unknown_layout",
    "error_message": "",
    "proposed_mapping": {
      "debit_amount": "Debit Amt",
      "credit_amount": "Credit Amt",
      "balance": "Running Bal",
      "transaction_date": "Posting Dt",
      "description": "Txn Detail"
    },
    "flagged": [
      "transaction_date",
      "description"
    ],
    "missing_required": [],
    "unmapped_columns": [],
    "bridge_payload": null,
    "ai_assistance": null,
    "sign_convention": null,
    "sign_prior_convention": null,
    "sign_evidence": [],
    "sign_sample_rows": [],
    "sign_positive_row_count": null,
    "sign_negative_row_count": null,
    "account_proposals": [],
    "header_position_ambiguous_rows": []
  }
}
```

`jq` is a separate JSON command-line tool. The filter here drops `data.samples` and `actions` to focus on the mapping. Samples echo cell values from every mapped column, which is why `sensitivity` is `critical`.

Read the proposal before accepting it:

- **Amounts:** here the debit and credit columns hold them.
- **Balance:** `Running Bal` is the balance. A column named like a balance, or whose values accumulate another column's, is never proposed as `amount`.
- **`flagged`:** names the guesses to check first.

This proposal is right, so accept it as it stands:

```console
$ moneybin import confirm checking.csv --accept --new-account "Everyday Checking"
✓ Import complete
File:         checking.csv
Saved:        7 rows
Account:      Everyday Checking (fce9e56f433a), no currency, so not in your totals
Dates:        2026-01-02 to 2026-01-20
Outcome:      imported, 7 transactions
Import:       3b07a1b0-a63f-4d86-a007-8148fe589be0
Derived data: Refreshed
› See cash flow for these dates: moneybin reports cash-flow --by account --from-month 2026-01 --to-month 2026-01
› Undo this import: moneybin import revert 3b07a1b0-a63f-4d86-a007-8148fe589be0
› Set the currency of Everyday Checking: moneybin accounts set fce9e56f433a --currency '<CODE>'
› None of your accounts has a currency yet. Choose a home currency: moneybin profile set home_currency '<CODE>'
```

`Derived data` says the derived tables are current: `import confirm` runs the same refresh `import files` runs. When confirming several files, pass `--no-refresh` and finish with one `moneybin refresh`.

When a proposal is wrong, name the right column with `--mapping`, once per field: `--mapping description="Memo"`. A correction resolves on first contact too.

Either path saves the mapping as a user format, named `everyday-checking` above, after the account. Every later file with the same header signature then loads without a prompt.

`-y` / `--yes` is unrelated. It stops the command from asking questions, and accepts neither a column mapping nor a suggested account.

The loaded amounts carry the sign convention, not the file's raw columns:

```console
$ moneybin sql query "SELECT transaction_date, description, amount FROM raw.tabular_transactions ORDER BY transaction_date"
┏━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ transaction_date ┃ description      ┃    amount ┃
┡━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ 2026-01-04       │ COFFEE STAND     │     −4.75 │
│ 2026-01-06       │ GROCERY MARKET   │    −82.40 │
│ 2026-01-10       │ PAYROLL DEPOSIT  │  2,400.00 │
│ 2026-01-14       │ ELECTRIC UTILITY │   −118.60 │
│ 2026-01-19       │ BOOKSHOP         │    −26.10 │
│ 2026-01-23       │ PHARMACY         │    −41.05 │
│ 2026-01-28       │ RENT PAYMENT     │ −1,450.00 │
└──────────────────┴──────────────────┴───────────┘
```

#### Edit a proposed layout in the terminal

In an interactive terminal, `moneybin import files` shows the proposed columns and offers accept, edit, or cancel. Low-confidence proposals require editing.

1. Choose a destination field. Missing and flagged fields come first.
2. Choose any mapped or unmapped source column. You can remove an incorrect optional mapping. Date, description, and the amount fields remain required.
3. Answer any dependent sign and account questions.
4. Review the complete prepared import, then explicitly confirm or cancel.

Each question lists its choices with numbers. Type a number or a choice's text. Enter alone never picks one, except for a new account's name, where it keeps the suggestion.

If you cancel or press Esc once the columns are settled, nothing is imported. MoneyBin prints one `import confirm` command that repeats the answers you gave, so you can finish later.

The import applies that exact interpretation and refuses a changed source file.

JSON and redirected calls, and any call with `--yes`, keep the explicit `--confirm` / `--mapping` workflow. There, repeatable `--omit-field status` preserves an optional removal through recovery commands:

- It is available on `import files`, `import confirm`, and `import preview`, for one tabular file with a fresh mapping.
- It cannot name a required field or conflict with an override.
- MCP callers supply `omit_fields=["status"]` when creating a new `import_preview`. `import_confirm` consumes its unchanged staged plan.

#### Choose the sheet, date format, or number format from an AI app

`import_preview` names the workbook sheet it read (`sheet`) and lists the rest (`other_sheets`). It reads the sheet with the most rows unless you ask for another. Ask your AI app to preview again with any of these:

- `sheet`: the sheet's exact name.
- `date_format`: a strptime string, such as `%d/%m/%Y`.
- `number_format`: `us`, `european`, `swiss_french`, or `zero_decimal`.

They accept the same values as `--sheet`, `--date-format`, and `--number-format`. `import_confirm` then imports exactly what the preview showed.

#### Sign conventions

MoneyBin stores expenses as negative and income as positive. Institutions encode them differently. Auto-detection usually picks the right convention, and `--sign` overrides it:

| Convention | Meaning | Typical sources |
|-----------|---------|----------------|
| `negative_is_expense` | Negative = expense (most common) | Chase, Wells Fargo |
| `negative_is_income` | Negative = income (inverted) | Some credit cards |
| `split_debit_credit` | Separate debit and credit columns | Citi, many European banks |

The built-in `mint` profile uses `sign_from_type` instead, which `--sign` does not accept: Mint amounts carry no sign, so the Transaction Type column decides.

**An inferred inversion stops for a person.** On first contact with a tabular format, inferring `negative_is_income` blocks the import instead of silently flipping every amount. MoneyBin asks a person to confirm this really is a credit-card-shaped ledger. Answer in one of two ways:

- **Ratify the inversion** with `--confirm-sign`: `moneybin import confirm <file> --accept --confirm-sign`
- **Override it** with `--sign negative_is_expense`: `moneybin import confirm <file> --accept --sign negative_is_expense`

Either way the saved format remembers the choice, so later imports of the same layout replay without asking again.

**Two other checks warn without blocking.** Each prints its own line after the import, once the rows are loaded:

- **The running balance doesn't reconcile with the detected signs.** MoneyBin prints an `Attention:` line on stderr. If amounts look wrong, re-run with `--sign`.
- **Every amount in the file is positive.** The line names the assumed convention. The rows are already committed, so it says to revert that import id before re-importing with `--sign negative_is_income`.

`--output json` carries the two as `sign_correction_suggested` and `sign_assumed` per file.

#### Number formats

MoneyBin detects the number format from the file. When it gets one wrong, specify it with `--number-format`:

- `us`: `1,234.56`
- `european`: `1.234,56`
- `swiss_french`: `1'234.56`
- `zero_decimal`: `123456` cents

#### Preview a tabular file

`moneybin import preview` runs detection and column-mapping without writing to the database. It names the [outcome](#what-each-import-outcome-means) an import would report, and takes `--output json`.

```bash
moneybin import preview ~/Downloads/transactions.csv
moneybin import preview ~/Downloads/report.xlsx --sheet Sheet2
```

Use it to inspect a new layout's proposed mapping before deciding whether to `--confirm` or `--override` it.

#### Flags that take one file at a time

These per-file overrides are read only when exactly one path is supplied:

- **Account:** `--new-account`, `--account`, `--institution`
- **Mapping and signs:** `--format`, `--override` / `--mapping`, `--sign`
- **File reading:** `--date-format`, `--number-format`, `--sheet`, `--delimiter`, `--encoding`

Passing several paths with any of these set prints this warning first:

> Per-file flags only apply in single-file mode and will be ignored. Use one file per command for per-file overrides.

`--confirm`, `--confirm-sign`, and `--account-binding` are not covered by that warning. Each answers a specific file's confirmation gate, so multiple files make the answer ambiguous. The batch path rejects the combination outright with a `BadParameter` usage error (exit code 2) instead of forwarding or dropping it.

Re-run per file instead. Or import without these flags to surface `confirmation_required` envelopes, and ratify them with `moneybin import confirm <file>`.

### PDF (native-text)

Import bank-statement PDFs that have selectable text, by path or through the [watched inbox](#inbox-drain-a-watched-folder). There is no layout recipe to write.

```bash
moneybin import files ~/Downloads/chase_statement.pdf
moneybin import files ~/Downloads/*.pdf
```

PDFs without a selectable text layer (scanned pages, fax-quality images) are not supported. MoneyBin returns an explicit error naming the gap rather than importing zero rows silently. Use a document scanner with OCR to produce a native-text PDF first. Reading the page image directly (vision-capable extraction) is not yet built.

#### How a layout is learned

On first contact MoneyBin does this:

1. Read the PDF locally with `pdfplumber`.
2. Derive a recipe: column positions, header names, date format, sign convention, number format, and the start/end anchors that bound the transaction table.
3. Validate the extracted rows by reconciling their sum against the statement's reported balance delta (±1¢ tolerance).
4. Persist the recipe to `app.pdf_formats`, keyed by a fingerprint of the layout (issuer + ordered column headers + page bucket).

The next statement from the same institution skips derivation entirely. The saved recipe replays in milliseconds. The exception is a statement from an unrecognized institution with no printed column headings: it can load, but its recipe is not saved.

#### Approve a card statement's signs

A statement with credit card disclosures (minimum payment, credit limit, APR) can trigger a proposal to reverse every amount. Review the printed and proposed signs, then choose:

- **Approve the change:** `moneybin import files <path>.pdf --confirm`
- **Keep the printed signs:** `--sign negative_is_expense`

For a staged preview, see [Approving import signs over MCP](#approving-import-signs-over-mcp). To answer one question for several inbox files, see [Import the other statements waiting on a PDF layout](#import-the-other-statements-waiting-on-a-pdf-layout).

#### What each PDF becomes

| PDF | Result |
|---|---|
| Transaction-shaped statement | Rows in `core.fct_transactions` |
| Not a statement | Queryable tables |
| Statement MoneyBin can't read | Nothing imported; `needs_help` |
| No transactions and no tables | Nothing imported; `unsupported` |

**Transaction-shaped PDFs** are statements with a date / description / amount table. They land in `raw.tabular_transactions` (`source_type='pdf'`) and flow through the SQLMesh pipeline to `core.fct_transactions` like any other source. Categorization, search, and reports all work the same.

**PDFs that are not statements**, such as a holdings summary, take the seed path. The extracted tables land as queryable JSON in `raw.pdf_seeds`, with an auto-generated typed view (`raw.pdf_<alias>`). The rows do not flow to `core.fct_transactions`.

Read the view with `moneybin db query`, `db shell`, `moneybin sql query`, or, once you have given consent, the `sql_query` MCP tool. Every one shows the rows as stored, with nothing masked.

The MCP tool and saved reports run through MCP refuse these rows until you have remembered consent for that AI app to receive PDF content. Give that consent in either way:

- Answer the consent prompt with the remember choice.
- Run `moneybin privacy grant smart-import-parsing --recipient <host>` in your terminal. `<host>` is the AI app to allow: `claude-ai`, `claude-code`, or `cursor`.

See [`sql_query` rules](sql-access.md#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli).

**Statements MoneyBin can't read** import nothing, on every surface, and are never stored as tables:

- `moneybin import files` reports the file as `needs_help` with the code `import_pdf_needs_help`.
- `moneybin import inbox` moves it to `failed/` with a sidecar carrying `error_code: needs_extraction` and the `route_reason`.
- `import history` shows the attempt as `failed` with zero rows.

The hint says what can help. One option is AI help, through `moneybin import preview <file>` (with your consent) or a connected AI agent; see [Get AI help with a PDF](#get-ai-help-with-a-pdf). Where AI help can't fix it, the hint points to a CSV or OFX download from the institution.

**PDFs with no transactions and no tables** are `unsupported`, with the code `import_pdf_no_tables`. There is nothing to load or store.

#### When a statement fails

Any one of these fails the statement:

- **The totals disagree.** The statement's reported balance delta and the extracted-transaction sum differ by more than 1¢. Common causes:
    - a missed footer total row;
    - a column-header misclassification;
    - a statement that splits transactions across multiple tables MoneyBin's derivation didn't merge.
- **Low confidence.** The first-pass extraction confidence on column types is low, typically in scanned-then-OCR'd PDFs with brittle column boundaries.
- **Nothing to reconcile.** The PDF has no balance-summary metadata to reconcile against.
- **No rows.** The transaction table extracts zero rows.
- **A number format other than `us`.** The executor today only routes `us`-format statements to `raw.tabular_transactions`. The recipe level recognizes `european`, `swiss_french`, and `zero_decimal`, but they always fail until executor support lands.
- **No table found.** The PDF shows credit-card disclosures or a transaction header, but no transaction table MoneyBin can find.

In every failed case the recipe is NOT saved. MoneyBin only persists recipes that round-trip cleanly. A refused file is tried again on the next import. A PDF already in a finished import reports `already_imported` instead.

#### Preview a PDF

`moneybin import preview <path>.pdf` runs the same local parser without importing: no `raw.*` rows, no `app.import_log` entry. As for tabular files, it reports three things:

- whether the statement would extract cleanly;
- how many rows;
- any pending sign-convention confirmation.

A layout that needs AI help is `needs_help`, so the preview exits 1 even when it prints a consent request.

One exception to "no writes" is `app.audit_log`. It receives your consent decision, and the `smart_import_parse` row of any hand-off that follows it. See [Privacy posture](#privacy-posture).

#### Get AI help with a PDF

Use this when a statement comes back as `needs_help`. Read [Privacy posture](#privacy-posture) first: it says what leaves your machine.

1. Run `moneybin import preview <path>.pdf` and answer the consent request. Nothing is sent before you consent.
2. Give the text it prints to your AI app. Ask for a JSON response holding `{recipe, rows}`, and save it to a file.
3. Load the rows with `moneybin import confirm <path>.pdf --bridge-response response.json --confirm`. `--confirm` is required because the recipe may invert every amount in the statement.

A connected AI agent can drive the same steps over MCP.

#### Privacy posture

The local parser, a deterministic recipe ladder, runs entirely on your machine, with no network egress and no model call. It handles the column shapes statements typically use.

A layout the local parser can't crack is not silently stored as tables. On MCP clients that support it, the statement escalates to the LLM agent you're already driving MoneyBin with. **When an agent drives that escalation, the statement leaves your machine only after you consent:**

1. MoneyBin first sends a request that names the file and states the risk, with nothing from the document.
2. After you consent, the payload carries the document's text and the first rows of each table.
3. The payload reaches your MCP client, and from there whichever model provider that client uses.
4. A separate confirmation governs whether the extracted rows get imported.

**What is redacted.** Account numbers, routing numbers, and SSNs MoneyBin identified are redacted to their last four digits. Everything else goes as written, including a number it did not identify.

**Remembered consent.** A remembered consent for that AI app sends later PDFs without asking.

**Audit.** MoneyBin writes an `app.audit_log` row (`action: smart_import_parse`) for every hand-off. Replay them with `moneybin system audit list`.

Whether the escalation can happen depends on the command:

- **`moneybin import files` never attempts it.** A statement the local parser can't crack fails on your machine, and nothing is sent.
- **`moneybin import preview` releases the same payload**, under the same consent.
- **An inbox drain never attempts it either.** That file moves to `failed/`.

Scanned or image-only PDFs are outside what either the local parser or AI help can read.

#### Saved PDF formats

List or inspect the recipes MoneyBin has saved:

```bash
moneybin import formats list --type=pdf
moneybin import formats show chase_a1b2c3d4e5f6   # works across tabular and PDF formats
```

PDF format names are `{issuer_slug}_{12-char SHA-256 hex of the layout fingerprint}`. The exact name appears in `formats list`. Recipe version is a separate column, not part of the name.

The list view shows name, institution, routing (`transactions` / `seed`) and last-used date. `--wide` adds front-end, recipe version and times-used, which are provenance for a format that misbehaves rather than part of the answer. Every saved format reads `pdfplumber` under front-end, the only extractor wired up today.

#### PDF transaction IDs

Each transaction's `transaction_id` is a content hash over the statement period, transaction date, raw amount, description, and account. Row position is excluded, so a recipe change that shifts row order doesn't renumber later rows.

#### Statement balances

A statement that loads also records its opening and closing balances, which feed daily balances and net worth. A balance MoneyBin cannot date or sign is skipped. A typed-in, OFX, Plaid or SimpleFIN balance for the same date wins.

A statement imported before MoneyBin recorded balances has none. To add them:

1. Find its ID with `moneybin import history`.
2. [Revert it](#reverting-an-import).
3. Import the PDF again.

Your notes, tags and categories stay on its transactions. The exception: if the first import read the wrong end date, its transactions get new IDs without them.

#### When a saved PDF layout stops reconciling

MoneyBin repairs the saved recipe itself, by re-deriving it from the document on the next import. A recipe can stop reconciling, for example, after an extraction fix ships. MoneyBin keeps the repair only if the fresh recipe clears the same ±1¢ gate a first-contact recipe must clear. The repair is persisted as a new recipe version, audited and reversible.

Two cases still ask a person:

- A recipe you or an AI agent authored is never auto-rewritten this way.
- A repair that would change the sign convention (income ↔ expense) needs the same confirmation as a first-contact card detection.

Otherwise the statement fails, same as first contact.

#### Revert a PDF import

Every PDF import, transactions or seed path, is reversible by `import_id`:

```bash
# Capture import_id, then back it out:
moneybin import files ~/Downloads/chase_statement.pdf --output json | jq -r '.data.files[0].import_id'
moneybin import revert <import_id>
```

### Brokerage and investment statements

Bring positions in one of two ways:

- Plaid Investments sync (`sync pull`)
- Manual entry (`moneybin investments add`)

There is no CSV/PDF path that loads trades directly into the investment ledger.

Holdings, cost basis (FIFO/HIFO/specific-ID/average), and realized gains are tracked once positions land. Tie-out against a real broker 1099-B for a full tax year is still open.

## Inbox: drain a watched folder

Drop files into the inbox directory and `moneybin import inbox` drains them in one batch.

```bash
moneybin import inbox path                         # print the inbox path
moneybin import inbox list                         # dry-run: show what would be processed
moneybin import inbox                              # drain it
```

The inbox lives at `~/Documents/MoneyBin/<profile>/inbox/`. A drain moves files out of the inbox by outcome:

- **Successes** move to `processed/YYYY-MM/`.
    - A file you already imported is a success, with outcome `already_imported`.
    - A PDF that is not a statement is kept as tables and also moves here.
- **Failures** move to `failed/YYYY-MM/` with a YAML error sidecar describing what went wrong.
    - A statement that adds no transactions counts as a failure, including an OFX file that loads only accounts and balances.
- **Files with a question** wait in `pending/YYYY-MM/` with a `.pending.yml` that says what to answer.
    - `pending/` is a folder beside `inbox/`.
    - Any format can ask about its account: see [Answer an account question](#answer-an-account-question).
    - One answer can settle several PDFs: see [Import the other statements waiting on a PDF layout](#import-the-other-statements-waiting-on-a-pdf-layout).

For a file that needs help, the drain also gives the reason and your choices, in order: in the terminal, in the sidecar, in the JSON entry and over MCP. Nothing is picked for you, and a drain never starts AI help.

Neither a sidecar nor any other import or refresh error repeats a message that could quote your file. To check the file again without importing it, run `moneybin import diagnose <path>` on it in `failed/`.

Each JSON entry carries `outcome`, `row_count` and `row_kind`.

The drain is one batch with one closing refresh. A folder of twelve monthly OFX downloads costs the refresh pipeline once rather than twelve times.

After an import creates an account from a PDF, later inbox statements from that institution showing only its last four digits wait in `pending/` for confirmation.

A per-profile lockfile at `~/Documents/MoneyBin/<profile>/.inbox.lock` (advisory `flock`) prevents concurrent drains. A crashed drain releases the lock on process exit, so the next invocation proceeds normally.

There is no built-in `--watch` mode today. Cron or `launchd`/`systemd` against `moneybin import inbox` is the supported pattern.

## Live banking sync (Plaid)

Plaid-connected sync pulls transactions, balances, and accounts directly from supported US banks. The connection brokers through `moneybin-sync`, the Plaid integration backend you can self-host.

To choose between connections, see [Choosing a bank connection](choosing-a-bank-connection.md) for institution directories, pricing, a comparison grid, and completeness checks.

The first login needs your server's address. Pass `--server <url>` to `sync login`, or answer the terminal prompt. The address is saved to the active profile once the server answers.

One-time setup:

```bash
moneybin sync login                                # device auth flow with moneybin-sync
moneybin sync link --institution "Chase"           # opens Plaid Hosted Link in your browser
```

Pull on demand:

```bash
moneybin sync pull                                 # cursor-based incremental sync
moneybin sync pull --institution "Chase"           # one institution only
moneybin sync pull --force                         # reset cursor; re-fetch full history
```

`sync pull` runs the post-load refresh pipeline (matching, SQLMesh apply, categorization) automatically. Pass `--no-refresh` to defer it.

Check the connection:

```bash
moneybin sync status                               # connected institutions, last sync, health
```

Plaid rows land in `raw.plaid_*` and flow through SQLMesh into the same `core.fct_transactions` and `core.dim_accounts` as your file imports. Cross-source dedup runs automatically. A Plaid transaction and the same transaction from an OFX import collapse to one canonical row.

**Coverage today:**

- **Cash, credit-card, and investment accounts** flow through the canonical pipeline.
- **Plaid Investments sync** feeds securities, investment transactions, and dated holdings snapshots into the same ledger `moneybin investments` reads.
- **Loan, mortgage, and HSA accounts** load if Plaid exposes them. MoneyBin doesn't yet capture their subtype-specific fields (APR, escrow, appraisal data); see the [roadmap](../roadmap.md).

## SimpleFIN sync

SimpleFIN sync needs a running `moneybin-sync` server and your own SimpleFIN Bridge subscription. It uses the same MoneyBin sync journey as Plaid. Before subscribing, compare institution coverage, costs, and supported data in [Choosing a bank connection](choosing-a-bank-connection.md).

The SimpleFIN client and broker implementations have merged. Early Access still requires deployment verification and live acceptance by a consenting non-author.

### What the sync broker sees

The broker is the `moneybin-sync` server you connect to, not a brokerage. Your financial data crosses the broker. Self-hosting changes who operates that boundary, not the data route.

- **Setup token:** entered on the broker-hosted page, never in a CLI argument or an agent conversation.
- **Access credential:** the broker claims and encrypts it.
- **Financial data:** the broker requests it, and temporarily holds credential-free response payloads for MoneyBin to download.

### Link and pull

```bash
moneybin sync login --server <broker-url>
moneybin sync link --provider simplefin --no-pull
moneybin sync status
moneybin sync pull --connection-id <connection-id>
```

Use `--server` on first login or when changing servers. The example skips the automatic pull so you can verify the connection ID in `sync status` before requesting data.

Without `--no-pull`, text mode attempts a pull after linking. If that pull fails, the connection stays linked. Check `moneybin sync status` before retrying.

### Review accounts before relying on totals

Review each account's identity, type and subtype before trusting totals. SimpleFIN does not provide MoneyBin's account classification. Use the existing account review/settings workflow:

```bash
moneybin accounts list
moneybin accounts set <cash-account> --type depository --subtype checking
moneybin accounts set <credit-account> --type credit --subtype "credit card"
moneybin review list --type account-links
moneybin system doctor
```

Choose the cash subtype supported by the account's evidence; checking is an example. Resolve pending account links through the existing review flow before trusting cross-source totals.

Supported monetary projections cover cash and credit accounts with an explicit compatible subtype. Unresolved or unsupported scopes remain visible as incomplete coverage.

- **Credit debt** retains its negative signed balance.
- **Overpayment** retains its positive balance.
- **Available balance** is separate from current balance.

Where a file import already represents an account, review the proposed account link before accepting it. Matching then reconciles overlapping transactions through the ordinary pipeline:

- Two identical purchases with different native transaction IDs remain separate events.
- Corrected observations remain auditable in Raw.
- Repeated delivery does not duplicate an event.

### History windows and request limits

SimpleFIN uses bounded windows of at most 90 days and overlapping incremental retrieval. Each request covers complete UTC days, with five days of overlap. Older history varies by institution, and an empty result does not prove that all history exists locally.

- `--history-start YYYY-MM-DD` requests older recovery.
- `--force` repeats the standard lookback rather than retrieving unlimited history.

The two flags cannot be combined, and neither bypasses the broker's limits. The broker caps a job at four upstream data requests, and a grant at 24 requests in a rolling 24 hours. Retries and historical backfill consume that same budget.

### What stays out of the ledger

- **Unsupported currencies:** custom currency URLs, unsupported currency codes and values that cannot fit the exact supported precision are retained but withheld from monetary projections.
- **Pending transactions** do not enter the posted ledger.
- **Missing accounts or transactions** remain evidence. Provider disappearance is not a deletion instruction, and MoneyBin cannot infer provider tombstones.

### Schedule a daily pull

Use your existing cron or service timer to invoke `moneybin sync pull --provider simplefin`:

- Pick a stable minute. For example, `17 6 * * *` is 06:17 in that scheduler's timezone.
- Set the scheduler's executable path and environment explicitly.
- Respect deferred/rate-limited outcomes instead of retrying continuously.

No MoneyBin daemon is installed. The existing `sync schedule` commands remain unimplemented.

### Read connection health

Start with `moneybin sync status`. It, reports and `moneybin system doctor` distinguish connection health, provider balance age, history coverage and local processing.

- A successful fetch alone does not certify complete history or fresh provider balances.
- Reports assess local evidence without contacting the broker.
- Broker unreachability is unknown health, not evidence that a connection is healthy.

A public history/outcome `account_id` may be NULL even for a resolved account. Use its safe display name and explicit completion/recovery fields. NULL is not proof that the account disappeared or that another identity repair is needed. Report/doctor caveats retain affected-account and unresolved-scope counts while withholding unproven identifiers.

### Recover a job without another fetch

If data is committed but account setup or local refresh fails, recover the reported job without another upstream fetch. `moneybin sync status` lists each such job and its ID:

```bash
moneybin sync pull --job-id <job-id> --local-only
```

Local-only recovery does not confirm an unknown broker acknowledgement. Follow the returned action for acknowledgement recovery or a new scoped retrieval when the original payload/job can no longer be used. `sync pull --connection-id <connection-id>` is a retrieval scoped to one connection.

### Replace credentials

Reconnect the existing connection by its ID. Replacement can affect every account in that grant:

```bash
moneybin sync link --provider simplefin --connection-id <connection-id>
```

Replacing credentials does not create a new transaction merely because the credential generation changed. That holds for an unchanged broker grant, pinned protocol and native scope. Changed or ambiguous scopes require the existing account review and conservative coverage recovery.

Reconnection changes credential generation, which authenticates job receipts and checkpoint credit. Older job acknowledgements cannot silently earn new-generation coverage.

Credential generation is not part of stable account/event identity.

### Disconnect

Confirm the exact grant and its account impact, then disconnect:

```bash
moneybin sync disconnect --connection-id <connection-id>
```

Disconnect removes broker access and preserves local imported history. SimpleFIN has no standard remote-revocation operation, so separately revoke the grant in SimpleFIN Bridge using the returned guidance.

### Operate the sync broker

This part is for whoever runs the `moneybin-sync` server.

#### Match broker and client versions

Deploy the broker's additive contract-v2 support before upgrading the client. Pin compatible broker/client revisions in your deployment.

Broker contract v2 is distinct from SimpleFIN protocol 1.0.7 or 2.0.0-draft. The connection retains its negotiated SimpleFIN version and never silently switches after a malformed response.

Legacy Plaid contract-v1 handling remains guarded. A downgraded client must not ingest part of a mixed-provider job.

#### Back up the broker and its keys

Back up the broker database/result-store state. Retain its encryption key under the broker deployment's key-custody procedure. Do not put a credential or encryption key in a support transcript.

## Live tabular sync (Google Sheets)

Google Sheets connects via direct OAuth, with no aggregator and no moneybin-sync mediation. It re-pulls on every `moneybin refresh`. Two kinds of sheet work:

- **A Tiller-style ledger sheet** gets the full matching/categorization pipeline.
- **Any other sheet you maintain** lands as queryable JSON + typed views.

```bash
moneybin gsheet auth                                            # one-time OAuth (browser flow)
moneybin gsheet connect "https://docs.google.com/spreadsheets/d/.../edit#gid=0"
moneybin gsheet pull                                            # explicit pull (also runs on refresh)
moneybin gsheet list                                             # list connected sheets
```

See the [Google Sheets guide](connect-gsheet.md) for adapter choice, drift recovery, and the limitations of the read-only OAuth scope.

## Re-importing and dedup

Two layers prevent duplicates: the import log and per-row content hashes.

### The import log

Importing a file twice is safe, in every format. The import log hashes the raw file bytes, so it recognizes a copy or a renamed download. A second run opens no batch and exits 0:

```console
$ moneybin import files savings.ofx
✓ Already imported, nothing to do
Files:        0 of 1 imported, 1 already imported
Unchanged:    savings.ofx (import 1a14bdc8-2dfc-42c0-9f38-89d7077ee408)
Account:      Example Bank Savings (a6e11269f113), USD
Dates:        2026-01-02 to 2026-01-20
Outcome:      already_imported, 0 transactions
Load again:   Pass --force
Outcomes:     1 already_imported
› See cash flow for these dates: moneybin reports cash-flow --by account --from-month 2026-01 --to-month 2026-01
```

- **A failed or deferred refresh:** the repeat runs the refresh the first import missed.
- **An earlier import that never finished:** still an error, because MoneyBin cannot tell what it loaded.
- **An Excel workbook:** counts once per sheet, so `--sheet` still loads a sheet you haven't imported.
- **`--force`:** imports anyway, which creates a new batch and leaves the old one in place.

**PDFs** follow the same rule: the same bytes from any path load nothing and report `already_imported`.

- A forced repeat from the same path adds no raw rows.
- A regenerated download has different bytes, so MoneyBin reads it again and may ask which account it belongs to. Pick the existing account, and each transaction counts once in `core.fct_transactions`.

Every import records a SHA-256 of the source file's raw bytes. A second `import files` or `import confirm` of the same bytes succeeds without loading anything, whether the file is OFX, tabular, or PDF.

An older batch at the same path may have recorded no hash. MoneyBin then cannot tell whether the file is the same, so it stops and says so. Either way forward works:

- `--force` / `-F` imports it anyway as a new batch.
- Reverting the first batch also clears the way.

### Per-row content hashes

Inside the SQLMesh pipeline, cross-source dedup matches rows by content hash (date + amount + description + account) across CSV, OFX, and Plaid. Two imports of the same transaction collapse to one canonical row in `core.fct_transactions`. The bridge tables retain provenance for both sources.

This layer is what makes a forced repeat harmless. Forcing the same CSV through twice has two effects:

- `core.fct_transactions` and `raw.tabular_transactions` stay at the same rows. The raw table's `(transaction_id, source_account_key, source_file)` primary key replaces them in place.
- `moneybin import history` gains a second row.

Importing the same transaction from two different sources is likewise a no-op on the canonical row. The second source contributes its provenance without double-counting.

## Reverting an import

If a whole batch landed wrong (wrong account, wrong format, garbled file), revert it.

> [!WARNING]
> Revert deletes all transactions and accounts loaded in the specified batch, and marks the batch as reverted in the import log. `--yes` skips the confirmation prompt.

```bash
moneybin import history                            # list recent batches with their IDs
moneybin import revert abc123-...                  # delete all rows from that batch
moneybin import revert abc123-... --yes            # skip the confirmation prompt
```

The original file is untouched on disk. You can re-import after fixing whatever was wrong (different `--format`, `--new-account`, etc.). Reverts cascade through downstream `core.*` and `reports.*` tables on the next refresh.

### Fix one row without reverting the batch

You can correct notes, tags, splits and categories on a single row. There is no general `transactions update` command today, a known gap. These subcommands cover the most common corrections:

- Add or correct notes: `moneybin transactions notes add <id> "..."`
- Add or correct tags: `moneybin transactions tags add <id> ...`
- Split into child rows: `moneybin transactions splits add <id> ...`
- Re-categorize: `moneybin transactions categorize commit --input one-row.json`, where the file holds a one-element JSON array of `{transaction_id, category, subcategory}`

For anything beyond those, such as rewriting the amount or date on a single row, revert the batch, fix the source file, and re-import.

## Manual transaction entry

Record cash, gifts, reimbursements, and anything else that doesn't come from a file or sync.

```bash
moneybin transactions create --account chk_001 --date 2026-05-17 \
  -- -42.50 "Coffee with Alex"
```

- **`--account`** takes the name, handle or ID of an account from `moneybin accounts list`.
- **The amount** is signed: negative means an expense.
- **The bare `--`** lets the amount start with a minus sign.

`moneybin transactions create` adds one transaction at a time. For batches, build a small CSV and run it through `moneybin import files`. Once a transaction exists, notes, tags, and splits live on top; see the [categorization guide](categorization.md).

## Inspecting what's already imported

```bash
moneybin import status                             # per-table row counts and date ranges
moneybin import history                            # batch log with IDs, status, confidence
moneybin import history --import-id abc123        # one batch in detail
moneybin import formats list                       # built-in and user-saved formats
moneybin import formats show tiller                # field mapping and signature for one format
moneybin import formats delete my_custom_format    # remove a user-saved format (built-ins are protected)
moneybin import labels add abc123 tax-2025          # attach free-text labels to a batch
moneybin import labels list --import-id abc123     # labels on one batch
moneybin import labels list                         # every label in use, with counts
moneybin import labels remove abc123 tax-2025       # detach a label
```

Pair any read command with `--output json` for machine-readable output, in the same envelope shape the MCP server uses.

### Import history

`import history` is the batch log, newest first. Here it holds the two imports above, the CSV that went through `import confirm`, then the OFX:

```console
$ moneybin import history
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┓
┃ import                               ┃ status   ┃ imported ┃ rejected ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━┩
│ 1a14bdc8-2dfc-42c0-9f38-89d7077ee408 │ complete │        3 │        0 │
│ 86971a69-17c6-4004-bbe2-6df8705d4363 │ complete │        7 │        0 │
└──────────────────────────────────────┴──────────┴──────────┴──────────┘
4 of 5 columns shown — --wide for all
Scope: Latest 2 of 2 import(s)
Next:  Use 'moneybin import revert <import_id>' to undo one batch.
```

For an OFX file the `imported` count is its transactions. The account and balance loaded beside them are not counted. `--wide` adds the source file.

**Listed as `failed`:** a file MoneyBin tried to read and could not. `import files`, `import confirm`, the MCP import tools and the inbox all record it. A later attempt on the same file is not treated as a duplicate. The cases are:

- a corrupt file;
- an empty or header-only CSV or Excel file;
- a load that stops partway;
- a PDF with no text layer.

A CSV or Excel file listed this way has zero rows.

**Not listed:** these add no row:

- a missing or unreadable-by-permission file;
- an unsupported file type;
- a file over the row or size limit;
- a readable file that failed because of an option you passed, such as a `--sheet` the workbook lacks or an unknown `--encoding`;
- a duplicate;
- a file waiting for your answer, with one exception: a PDF statement MoneyBin offers to an AI app is logged as `failed` before it asks.

### Saved formats

`import formats list` shows what a later import will match against. The three `builtin` rows ship with MoneyBin. `user` rows are mappings your own confirmations saved:

```console
$ moneybin import formats list --type=tabular
Tabular formats: 4
┏━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━┓
┃ name              ┃ institution ┃ sign convention     ┃ date format ┃ source  ┃
┡━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━┩
│ everyday-checking │ unknown     │ split_debit_credit  │ %Y-%m-%d    │ user    │
│ mint              │ Mint        │ sign_from_type      │ %m/%d/%Y    │ builtin │
│ tiller            │ Tiller      │ negative_is_expense │ %m/%d/%Y    │ builtin │
│ ynab              │ YNAB        │ split_debit_credit  │ %m/%d/%Y    │ builtin │
└───────────────────┴─────────────┴─────────────────────┴─────────────┴─────────┘
Next: Use 'moneybin import formats show <name>' to inspect one format.
```

`--type=pdf` lists saved PDF recipes instead, and `--type=all` (the default) lists both.

### Formats and labels over MCP

- **List formats:** `import_status(sections=["formats"])`.
- **Remove a user-saved format:** `import_revert(operation="delete_saved_format", format_name="...")`. The destructive tool rejects built-ins and records the deletion in the audit log.
- **Set a batch's full label state:** `import_labels_set(import_id=..., labels=[...])`.

## Find out why a file would fail

Check a file before or after a failed import. Nothing is imported or saved, and MoneyBin makes no network request. If the database needs an upgrade first, the command stops and names `moneybin db migrate apply` rather than upgrading it.

```bash
moneybin import diagnose ~/Downloads/statement.pdf
```

A file that needs help gets the reason and what to do next. Any other file gets the [outcome](#what-each-import-outcome-means) an import would report. The command exits `1` for `needs_help` and `unsupported`.

An interactive terminal also shows up to five of the lines that could not be read. `--output json` and piped output never include them, and neither does the text output when MoneyBin detects an AI app.

## What each import outcome means

The table lists each outcome, what it means, and the exit code. Every result from `import files`, `import preview` and `import confirm` carries an outcome, a `row_count` and a `row_kind`, on the CLI and over MCP. A file has one of five outcomes. A repeat of a file the import log already holds is reported as `already_imported`.

| Outcome | Meaning | CLI exit |
|---|---|---|
| `imported` | Transactions loaded | `0` |
| `already_imported` | The import log already holds this file; nothing was loaded or logged | `0` |
| `kept_as_tables` | A PDF that is not a statement; its tables are queryable | `0` |
| `needs_decision` | The file was read; a person must answer something first | `1` from `files`; see below |
| `needs_help` | It looks like a statement or export but could not be read, or holds no transactions | `1` |
| `unsupported` | Nothing readable: an unknown file type, a scan with no text, a PDF with no tables and no statement text | `1` |

**The three fields:**

- `row_count` counts rows saved by this run. It is `0` for `already_imported`, `needs_decision`, `needs_help` and `unsupported`.
- `row_kind` is `table_rows` for `kept_as_tables` and `transactions` otherwise.
- On an error response the three fields are in `error.details`.

A batch continues past a file that fails, and ends with a count per outcome (`data.outcome_counts`). A path that does not exist is `needs_help` with the code `infra_file_not_found`.

**`import preview`** saves nothing and words its answer as a prediction ("Would import: imported, 12 transactions"). It exits `1` for `needs_help` and `unsupported`. It does not check whether the file was imported before.

OFX, QFX and QBO files have no preview step: the command is refused, and the refusal carries the prediction.

**`import confirm`** exits `0` when it imports. When it still needs an answer, it exits `1` with a text receipt and `0` with `--output json`, where the response is the next question.

## For scripts and agents

`moneybin import` is designed to drive from cron, CI, or an agent loop. Every flag and its type is in the generated reference for [`moneybin import files`](../reference/cli/import.md#moneybin-import-files) and [`moneybin import confirm`](../reference/cli/import.md#moneybin-import-confirm). This section covers what `--help` does not tell you.

### Answer the right question with the right flag

Three confirmation flags answer three different questions, and none substitutes for another. Agents get the same account stop as a person, not a pass.

- **`--confirm`** accepts a proposed column mapping (tabular) or ratifies a proposed sign inversion (PDF).
- **`--confirm-sign`** ratifies an inferred sign inversion for a tabular file.
- **`--account-binding REF=<account|new>`** answers an account-identity gate, and is repeatable. `REF` is the referent the gate printed (`@0` for the file's first account).

`--yes` / `-y` answers none of them. It only stops the command from asking, so anything that needs an answer, such as a suggested account match, still stops the import.

Four more rules apply to scripted runs:

- A brand-new layout needs `--confirm` or an explicit `--mapping` exactly once, regardless of detector confidence. A saved layout replays without either.
- On retry, re-supply every `--account-binding` you gave before. No partial answer persists between calls.
- `--force` / `-F` reaches OFX, tabular, and PDF files; see [Re-importing and dedup](#re-importing-and-dedup).
- `--output json` puts the [standard response envelope](cli-reference.md#output-envelopes) on stdout and nothing else. Diagnostics go to stderr, so redirecting stderr leaves stdout parseable as one JSON document.

### Recover with `import confirm`

`moneybin import confirm <path>` is the recovery command for a `confirmation_required` response. Pass the flag that matches what's pending: `--accept`, `--mapping <field>=<column>` (repeatable), `--confirm-sign`, or `--account-binding`. Its `--help` has the full set.

Mapping and sign proposals are tabular. An **account** confirmation reaches it from any of the three channels: tabular, OFX, or PDF.

**For a PDF sign question,** name the direction with `--sign`:

- **A credit card:** `moneybin import confirm <path>.pdf --accept --sign negative_is_income`
- **Record amounts as printed:** `moneybin import confirm <path>.pdf --accept --sign negative_is_expense`

**Carry `--institution` back** when the original `import files` call needed one. Institution resolution runs before the account gate. An OFX whose issuer is underivable never reaches the gate on a re-run without it.

**Carry the file-reading options back too.** `import files`, `import confirm`, and `import preview` accept the same eight options and read a file the same way:

- `--format`, `--date-format`, `--number-format`
- `--sheet`, `--delimiter`, `--encoding`
- `--no-row-limit`, `--no-size-limit`

The last two carry the most weight on the files that need them. A file above the row or size threshold reaches a confirmation only because the caller lifted the limit. A retry that drops the flag is refused before it reaches the confirmation it answers.

MoneyBin's own printed recovery commands always carry whichever of these the original call used. A copy-pasted retry or preview therefore agrees with the import it came from.

### Import the other statements waiting on a PDF layout

Answer one waiting PDF, and MoneyBin also retries other inbox files that answer
can settle:

- files waiting on the same layout's sign question; and
- files asking which account they belong to, when they print the same recognized
  institution and last four digits.

Each file's `.pending.yml` in `pending/` gives its question as
`reason: sign_convention` or `reason: account_confirmation`. Confirm any one file
by its path there.

**Sign question.** For a credit card statement:

```bash
moneybin import confirm <path>.pdf --accept --sign negative_is_income
```

If it is not a credit card, use `--sign negative_is_expense`, which records
amounts exactly as printed.

**Account question.** Name an account you have, or use `new` for a new card:

```bash
moneybin import confirm <path>.pdf --accept --account-binding @0=<account|new>
```

The question says how many other inbox files your answer may load.

The receipt lists each file retried and where it is now:

- **Imported** files move to `processed/`. One refresh covers them all.
- **Files with another question**, such as which account they belong to, stay in
  `pending/`. Statements of the same card skip the account question, as described
  below.
- **Failed** files move to `failed/` with an error sidecar.
- **Still waiting** files were not reached. Another inbox run was in progress, an
  MCP call ran out of time, or the retry hit an error. Import any one of them,
  with its answer if it asks a question, to retry the rest.

Files waiting for an account are retried only when you answer one of them.

Your answer also settles the account for other statements of the same card. A
waiting statement joins the confirmed file's account when both print the same
institution and last four digits. The receipt names that account beside the file.

This includes statements of that card waiting only on the account question,
whatever their layout. One waiting on a different layout's sign question keeps
waiting for that answer. A file put in `pending/` by an earlier MoneyBin version
does not record its card, so answer its account question separately.

MoneyBin still asks about the account in these cases:

- It does not recognize the institution printed on the statement.
- The statement prints more of its account number than the last four, and the
  confirmed file did not print that same number. Letters count, so `SAV-1234`
  and `JNT-1234` differ.
- The statement prints an account name that is neither on the confirmed
  statement nor the confirmed account's name.
- The statement could belong to another account you have, such as one with the
  account name it prints.
- The statement is known to be another type of account, such as savings when the
  confirmed one is a credit card. A printed type MoneyBin does not recognize also
  counts as different.

Only an answer settles accounts. If you import a waiting file and give no answer,
the files waiting on its layout's sign question are retried, but each one's
account question stays open. Answer it for one statement, and that covers the
others of its card:

- **A card you already have:** `--account <account>` or
  `--account-binding @0=<account>`.
- **A new card:** `--account-binding @0=new`. `--new-account` does not apply to
  PDFs.

If you answer `new` when an account with the same bank and last four already
exists, the other statements normally keep asking. Answer each of them
separately.

Your answer does not cover a statement with a different last four. The first one
from another card can load as its own new account, listed in the result.

Retries happen for `import confirm`, and for `import files` with one path, on the
CLI and over MCP. A multi-path call retries nothing. Files outside `pending/` are
never retried.

With `--no-save-format`, files waiting on the sign question are not retried,
because the layout is not saved. Statements of the same card waiting on the
account question still are. Their layouts are not saved either.

With `--output json`, read `data.retried_files` and `data.files_still_waiting`;
both are absent when nothing was waiting. A file that joined the confirmed file's
account carries it as `bound_account`, with its ID and name.

The exit status covers the file you named and the refresh, not the retried files.
Check each retried file's `status`.

### Answering account questions over MCP

When `import_files` returns `confirmation_required` with reason `account_confirmation`, ask the person which account each proposal belongs to. Use the full `data.files[].path` and that file's `proposal_ref` values.

For example, these two files have the same name and each has a first account called `@0`. The person chose an existing account for one and a new account for the other.

```json
{
  "paths": ["/home/example/a/jan.ofx", "/home/example/b/jan.ofx"],
  "account_bindings_by_path": {
    "/home/example/a/jan.ofx": {"@0": "ACC001"},
    "/home/example/b/jan.ofx": {"@0": "new"}
  }
}
```

**Choosing the value:**

- **An existing account:** identify it by name, handle or ID. Matching last four digits alone cannot establish identity.
- **The same account twice:** only when the person confirms both files belong to that account.
- **`"new"`:** keeps an unresolved account separate. If MoneyBin already has an accepted link for that source account, it reuses the link even with `"new"`.

**One file.** You can still use `account_bindings={"@0": "ACC001"}`. To name a new account, use `account_bindings={"@0": "new"}` with `account_metadata` for that file alone.

**Calls that stop before any file loads:**

- combining either single-file argument with the path map;
- naming a file outside `paths`;
- listing the same file twice under different paths with batch answers.

**Retrying:**

- Retry only pending files, repeating every answer for those files. If a file changed, request fresh proposals first.
- An invalid target fails that file. Other files can load, with one refresh at the end by default.
- After a lost response, check `import_status`.
- Already imported bytes return `already_imported` with the original import ID. A retry applies no new binding to those bytes.
- Use `force=true` only for an intentional reload. See [Re-importing and dedup](#re-importing-and-dedup).

**PDFs and staged previews.** On direct-input connections, handle PDFs individually with `import_preview` so a disclosure prompt cannot replay a batch. For an account question on a staged preview, use `import_confirm` with the same `preview_id` and `account_bindings`.

### Approving import signs over MCP

When a tabular file or PDF needs a sign decision, call `import_confirm` with the staged `preview_id` and any required account or bridge arguments. Leave out `confirmation_token` and `approved_sign_convention` on this first call. Approving PDF disclosure for AI assistance is a separate decision.

What happens next depends on whether a form is available.

**A form is available.** MoneyBin prompts the person directly. Declining, cancelling or leaving the form unanswered stops the import. A token cannot replace this prompt.

**No form is available.** `mutation_confirmation_required` returns `error.details.approval_request`:

1. Show that question to the person.
2. Only after an explicit yes, repeat the unchanged call with the one-use `confirmation_token`. Set `approved_sign_convention` to the returned `sign_convention`.

The token expires after `expires_in_seconds`. MoneyBin checks the exact proposal and arguments. It relies on the agent to relay the person's answer honestly.

**One approval can cover more than one PDF.** The question states how many inbox files it also covers, and names up to ten. They wait on the same layout, or on the account question for the same card. When some print the same institution and last four, it says how many, because those can join the same account.

- If the files or that count change before the import, MoneyBin refuses the approval; ask the person again.
- The result lists the retried files in `retried_files`, with `bound_account` on each one that joined the same account.
- Retries stop starting 60 seconds into the call, and `files_still_waiting` counts the rest.

See [Import the other statements waiting on a PDF layout](#import-the-other-statements-waiting-on-a-pdf-layout).

**Saving the layout.** With `save_format=true` (the default), MoneyBin tries to save the layout. Recognizing it on a later file can spare the person another sign question. Use `save_format=false` from the first call for a one-file decision.

**If something interrupts the approval:**

- If a later account question stops the import, include the account answer on the next call and request fresh sign approval.
- Never retry approval automatically.
- After a lost response, check `import_status` before starting over. A successful import consumes its preview.

### Exit codes for `moneybin import files`

- `0` — every file is `imported`, `already_imported` or `kept_as_tables` and (when refresh is enabled) the post-load refresh succeeded.
- `1` — at least one file is `needs_decision`, `needs_help` or `unsupported`, or the refresh pipeline failed.
- `2` — usage error (missing arg, bad flag).

Per-file failures and confirmation-required files do **not** abort the batch: the rest still import. The non-zero exit signals "look at the envelope."

A `confirmation_required` result makes the command exit `1` in both text and JSON/non-TTY mode. The envelope still identifies the specific file and recovery command. Scripts should use the exit status to stop, and the per-file `status` field to decide whether to confirm, retry, or inspect a failure.

The same contract applies to `moneybin import inbox`. Individual files can move to `failed/` while the drain continues, but any failed or confirmation-required file makes the completed drain exit nonzero. The JSON envelope and the `failed/` directory provide the per-file detail.

### The `--output json` envelope

This is a real partial batch: one OFX imported, one unreadable file.

```console
$ moneybin import files savings.ofx broken.txt --force --output json 2>/dev/null | jq 'del(.data.stages)'
{
  "status": "ok",
  "summary": {
    "total_count": 1,
    "returned_count": 1,
    "has_more": false,
    "sensitivity": "medium",
    "display_currency": null
  },
  "data": {
    "imported_count": 1,
    "already_imported_count": 0,
    "failed_count": 1,
    "confirmation_required_count": 0,
    "total_count": 2,
    "outcome_counts": {
      "imported": 1,
      "needs_help": 1
    },
    "transforms_applied": true,
    "transforms_duration_seconds": 8.201288791955449,
    "transfers_retired": 0,
    "files": [
      {
        "path": "savings.ofx",
        "status": "imported",
        "source_type": "ofx",
        "rows_loaded": 3,
        "import_id": "679ffc4b-b9ce-4e74-858d-21c61930ee2e",
        "outcome": "imported",
        "row_count": 3,
        "row_kind": "transactions",
        "sign_correction_suggested": false,
        "sign_assumed": null,
        "sign_override_replayed": false,
        "accounts_created": [
          {
            "account_id": "a0b2c128eb6e",
            "account_name": "Test Bank Checking",
            "currency_code": "USD"
          }
        ]
      },
      {
        "path": "broken.txt",
        "status": "failed",
        "source_type": null,
        "rows_loaded": 0,
        "import_id": null,
        "outcome": "needs_help",
        "row_count": 0,
        "row_kind": "transactions",
        "sign_correction_suggested": false,
        "sign_assumed": null,
        "sign_override_replayed": false,
        "error": "No data rows found in broken.txt",
        "error_code": "infra_invalid_input"
      }
    ],
    "identity_errors": [],
    "rate_pairs_failed": [],
    "rate_pairs_unsupported": [],
    "rate_pairs_discarded": []
  },
  "actions": []
}
```

*The `jq` filter drops the `data.stages` array; nothing else is edited.*

**Status and counts:**

- **`status`** is `"ok"` here on a batch that lost a file. The top-level field flips to `error` only when every file fails.
- **The exit code is stricter.** Any failed or confirmation-required file makes the batch exit nonzero.
- **`summary.total_count`** counts envelope payloads, not files. `data.total_count` counts files.
- **`transforms_error`** is set on the envelope when refresh failed. Non-zero exit follows.

**Each file entry** carries:

- `outcome`, `row_count` and `row_kind` (see [What each import outcome means](#what-each-import-outcome-means));
- for a file that loaded or was already imported, `accounts` (each with its `currencies` and `rows_without_currency`), `date_from`, `date_to`, `rows_rejected`, `rejected_row_numbers`, `rows_skipped_trailing`, `saved_pdf_format` and `saved_sign_convention`. `rows_without_currency` is `null` until a refresh has read the account;
- `sign_correction_suggested`, `sign_assumed`, and `sign_override_replayed` (see [Sign conventions](#sign-conventions));
- a `confirmation_payload` object when `status` is `"confirmation_required"`.

**`data.stages`**, dropped by the filter, is seven `{step, ran, counts, error}` objects, one per refresh step: `gsheet`, `match`, `investment_match`, `transform`, `categorize`, `identity`, and `rates`.

The full schema is in [cli-reference.md](cli-reference.md#output-envelopes).

### Concurrency

Do not run two `moneybin import files` commands against one profile at the same time. There is no lock around bare `moneybin import files`: two parallel invocations against the same profile race on the import log.

Two patterns are supported:

- Serialize at the caller (one cron job, one agent worker).
- Drop files in the inbox and let the inbox lock handle ordering. The inbox lockfile serializes inbox drains within a profile.

### SIGTERM mid-import

A clean rollback is not yet guaranteed. If a file is mid-load when the process dies, the import-log row may stay in `importing` state. A rerun of that file is an error while the row is stuck, and needs `--force`.

A clean partial-batch rollback contract is planned. For now, treat SIGTERM as "may need a manual `import revert` on the partial batch."

## Next steps

- [Categorization guide](categorization.md): map source categories, then add notes, tags, and splits.
- [Account matching](../reference/account-matching.md): how files from different sources resolve to one account.
- [Roadmap](../roadmap.md): current sequencing for the gaps named on this page.

## About these transcripts

The transcripts were captured against an isolated profile on 2026-12-24, using three synthetic files:

- a CSV with a non-obvious column layout, which also exercises an unknown format name;
- an "Example Bank" OFX;
- an unreadable text file.

Commands ran from the fixture directory at 100 columns, with color disabled and non-interactive input. Where both streams are shown, stdout precedes stderr. Trims are noted here or beside the transcript.

- **`import files checking.csv --format maybe`:** nothing is trimmed. The last line is the only one on stderr.
- **The first `import files savings.ofx`:** only stdout is shown. Stderr contained the created-account notice with its rename hint. The capture harness measured the elapsed time, outside the command output. The rows from `Account` down were captured again on 2026-12-29 from an equivalent synthetic file, as was the repeat import.
- **`import confirm checking.csv`:** only stdout is shown. Stderr contains the created-account notice and rename hint. It was captured again on 2026-12-29 from an equivalent synthetic file.
- **`import history`:** captured before the forced re-import under [For scripts and agents](#for-scripts-and-agents).
