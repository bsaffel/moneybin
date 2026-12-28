<!-- Last reviewed: 2026-12-26 -->
# Data Import

MoneyBin ingests financial data from files you already have (CSV, TSV, Excel, Parquet, Feather, OFX/QFX/QBO, native-text PDF) and from Plaid-connected banks. Every file lands in `raw.*`, flows through the SQLMesh pipeline into `core.fct_transactions` / `core.dim_accounts`, and is queryable by the CLI, MCP server, and any DuckDB client. This guide walks through the entry points by source tool and by file format, plus the housekeeping commands you'll reach for after the first import.

When the same account arrives from more than one source (a QFX and a CSV, history files plus Plaid), MoneyBin collapses them into one canonical account, and stops to ask when the signal is weak. The signal-by-signal breakdown — and what each file format provides — is in [Account Matching](../reference/account-matching.md).

The transcripts below were captured against an isolated profile on 2026-12-24, using three synthetic files: a CSV with a non-obvious column layout, an "Example Bank" OFX, and an unreadable text file. The CSV also exercises an unknown format name. Commands ran from the fixture directory at 100 columns with color disabled and non-interactive input. Where both streams are shown, stdout precedes stderr. Trims are noted; `import history` was captured before the forced re-import under [For scripts and agents](#for-scripts-and-agents).

## Before you import

You only need a profile and an initialized database to import. If you've already done `moneybin profile create` and `moneybin db init`, skip ahead. Otherwise:

```bash
moneybin profile create main          # one-time per identity (work vs personal)
moneybin db init                      # one-time per profile
moneybin db unlock                    # each session
moneybin system doctor                # exits 0 when ready to import
```

See the [Profiles guide](profiles.md) and [Database and security guide](database-security.md) for detail. Plaid sync needs additional setup — see [Live banking sync](#live-banking-sync-plaid).

## Back up first

Before pointing MoneyBin at real history, snapshot the profile:

```bash
moneybin db backup                       # encrypted snapshot under data/<profile>/backups/
moneybin db restore --from <backup-path> # roll back if an import goes wrong
```

`import revert` (below) handles batch-level rollback after a single import, but a full `db backup` is the right thing to do before your first real ingest of years of history.

## From your previous tool

If you're migrating from another personal-finance tool, start here. The named formats below are matched by **header signature** — the unique set of column headers each tool exports — on first import; future imports of the same shape skip detection.

### Tiller

The `tiller` format profile matches the standard Tiller Money sheet export (Transactions tab → "Download as CSV"). It is one of three built-in format profiles — `tiller`, `mint`, `ynab` — that `moneybin import formats list` reports with source `builtin`.

```bash
moneybin import files ~/Downloads/transactions.csv --format tiller
```

Auto-detection picks it up without `--format` — the header signature is distinctive:

```bash
moneybin import files ~/Downloads/transactions.csv
```

Overlapping months are safe to re-import. Cross-source dedup (SHA-256 content hashes) collapses a row imported twice into one canonical row in `core.fct_transactions`.

### Mint (and Mint successors)

The `mint` format profile reads the standard Mint CSV export. Even though Mint itself shut down, the export format is preserved by every Mint-successor tool that offered a "bring your history" import path.

```bash
moneybin import files ~/Downloads/transactions.csv --format mint
```

If you've since moved to a different tool and have that tool's export, see the relevant subsection below or fall back to the [generic CSV path](#csv--tsv--excel--parquet--feather).

### YNAB

The `ynab` format profile reads the YNAB "All Transactions" export (Budget → Export budget data → unzip → the `Register.csv` file).

```bash
moneybin import files ~/Downloads/Register.csv --format ynab
```

### Maybe / Sure

No named format profile. `--format maybe` is refused, naming what does exist:

```console
$ moneybin import files checking.csv --format maybe
× Import incomplete
Files:        0 of 1 imported
Failed:       checking.csv — Unknown format 'maybe'. Available: ['mint', 'tiller', 'ynab']
Import failed for one file: ValueError
```

Nothing is trimmed. A format you saved yourself is listed beside the built-ins. The last line is the only one on stderr. Maybe Finance's CSV export goes through the generic tabular path below — omit `--format` and confirm the detected mapping once.

### Lunch Money

No first-class profile yet. Lunch Money exports clean CSV (Settings → Developers → "Export to CSV") that auto-detection reads correctly:

```bash
moneybin import files ~/Downloads/lunchmoney-export.csv --new-account "Checking"
```

The first file of a layout MoneyBin hasn't seen before returns `confirmation_required` with the detected mapping — review it, then re-run with `--confirm` to load it (the mapping is then saved, so every later file with the same header signature loads without asking):

```bash
moneybin import files ~/Downloads/lunchmoney-export.csv --new-account "Checking" --confirm
```

If auto-detection picks the wrong column for date or amount, correct it directly — an explicit override resolves immediately, even on first contact, and the choice is saved for next time:

```bash
moneybin import files ~/Downloads/lunchmoney-export.csv \
  --override date="Date" --override amount="Amount"
```

### Monarch / Copilot

Same shape as Lunch Money: no named migration profile yet, but auto-detection reads their exports. Both tools expose a "Download transactions" CSV in account settings. As with any new layout, the first import returns `confirmation_required` for review; re-run with `--confirm` to load it:

```bash
moneybin import files ~/Downloads/monarch-transactions.csv --new-account "Joint Checking"
moneybin import files ~/Downloads/monarch-transactions.csv --new-account "Joint Checking" --confirm
```

There is no automated API pull from Monarch or Copilot today — you export, you import.

### Beancount / hledger

No direct ledger ingest. MoneyBin doesn't parse `.beancount` postings or `journal` files, and there's no plan to round-trip back to ledger syntax.

The working path: export the same source transactions your ledger was built from — OFX/QFX downloads from your bank, or a CSV per account — and import those. If your ledger has data that doesn't exist anywhere else (manual adjustments, opening balances), use [manual transaction entry](#manual-transaction-entry) for the unique rows. If round-tripping to plain-text accounting is a hard requirement, Beancount + Fava remains the better tool.

### Generic CSV from any other tool

If your previous tool isn't listed and exports CSV (Actual Budget, Firefly III, GnuCash, a spreadsheet you maintained by hand), the tabular importer handles it directly. Skip ahead to [CSV / TSV / Excel / Parquet / Feather](#csv--tsv--excel--parquet--feather).

## What survives the trip

The migration question that matters: **what carries over from your old tool, and what doesn't?** MoneyBin preserves the source columns each format profile knows about; everything else is dropped at the staging layer. The table below summarizes by source class. A ✅ means the field lands in `core.fct_transactions` (or an adjacent core table) and is queryable post-import; 🟡 means partial; ❌ means the column is read off the source row but not persisted.

| Source | Categories | Notes / Memos | Tags / Labels | Splits | Transfers | Account names |
|--------|------------|---------------|---------------|--------|-----------|---------------|
| **Tiller** | 🟡 (text kept; map it to a category) | ✅ (Full Description) | ❌ | ❌ source-side; rebuild via `transactions splits` | 🟡 detected post-load via matching | ✅ multi-account in one file |
| **Mint** | 🟡 (text kept; map it to a category) | ✅ (Original Description) | ❌ (Labels column dropped) | ❌ | 🟡 detected post-load | ✅ multi-account in one file |
| **YNAB** | 🟡 (Category Group/Category text kept; map it to a category) | ✅ (Memo) | ❌ (Flag dropped) | ❌ source-side; rebuild via `transactions splits` | 🟡 detected post-load | ✅ |
| **Generic CSV** (Maybe / Sure, Lunch Money, Monarch, Copilot) | 🟡 if a category column is detected (text kept; map it to a category) | ✅ if a memo/notes column is detected | ❌ | ❌ | 🟡 detected post-load | ✅ if column present, else use `--new-account` |
| **OFX / QFX / QBO** | ❌ (format carries none) | ✅ (`<MEMO>`) | ❌ | ❌ | 🟡 detected post-load | ✅ |
| **Plaid sync** | 🟡 (Plaid's PFC taxonomy, separate from MoneyBin categories) | 🟡 (`memo` is always NULL; Plaid's raw text lands in the separate `original_description` column) | ❌ | ❌ | 🟡 detected post-load | ✅ |

**A few specifics to set expectations:**

- **Source category text from a file is preserved verbatim** in `prep.int_transactions__merged`, not in `core.fct_transactions.category`. Until you map a term, that text categorizes nothing. `moneybin review list --type source-categories` lists each distinct term, and `moneybin review decide --type source-categories` maps one to a MoneyBin category. See the [categorization guide](categorization.md).
- **YNAB envelope state** (budgeted-but-unspent, Age of Money, scheduled transactions) does not survive — MoneyBin's budgeting surface is on the roadmap, not shipped.
- **Splits** in the source file are not parsed as separate child rows on import. The parent row's amount lands intact; you rebuild splits via `moneybin transactions splits add` if you want them broken out.
- **Transfers** are detected *after* import by the matching pipeline (`core.bridge_transfers`), not from any source column. Two rows on opposite sides of the same transfer collapse into one logical event after refresh, whether they came from one file or two different sources.
- **Tags / Labels** are not yet a first-class concept on imported rows — `moneybin transactions tags add` lets you tag manually post-import.

## Importing history, then connecting Plaid

A common migration pattern: bring years of history in from files, then connect Plaid for ongoing sync. The recommended order is **history first, Plaid second**, because cross-source dedup (per-row content hashes on date + amount + description + account) collapses overlaps in `core.fct_transactions` regardless of order.

```bash
moneybin import files ~/Downloads/tiller-export.csv     # 5 years of history
moneybin sync link --institution "Chase"                # now link live
moneybin sync pull                                       # last 18 months from Plaid overlaps history; dedup handles it
```

The bridge tables (`core.bridge_*`) record which source contributed each row, so provenance is preserved even after dedup. If you ever need to inspect overlap, query `app.match_decisions` for `match_type = 'dedup'`.

## How long this takes

The refresh pipeline, not the file, sets the floor. In this capture, a 3-transaction OFX imported after one 7-row CSV batch took 32.5s wall-clock, including transforms:

```console
$ moneybin import files savings.ofx
✓ Import complete
Files:        1 of 1 imported
Saved:        savings.ofx — 3 rows loaded (import 1a14bdc8-2dfc-42c0-9f38-89d7077ee408)
Derived data: Core tables rebuilt
```

Only stdout is shown above. Stderr contained the created-account notice with its rename hint. The elapsed time was measured by the capture harness, outside the command output.

Read that as a cost per batch, not per row: the refresh runs once at the end of the batch however many rows it carried, so chaining twelve monthly files into one command costs it once rather than twelve times. Pass `--no-refresh` to defer the SQLMesh apply when chaining many imports, and finish with one `moneybin transform apply`.

The text receipt summarizes how many of the batch's files imported, the rows each saved with its import id, and whether derived data was rebuilt. In `--output json`, `data.transforms_duration_seconds` is how long that rebuild took, or `null` when none ran. Per-batch row counts are in `moneybin import history`.

## By file format

If you're working from raw bank or institution exports rather than another personal-finance tool, organize by file type.

**Any format can stop to confirm an account.** Before a file loads, MoneyBin resolves which account it belongs to. A strong signal — a remembered binding, a full account number, a persistent token — adopts silently. A weak one (`institution` + last-4, or a similar display name) stops the import before a single row lands and asks which account it is:

```bash
moneybin import confirm <file> --accept --account-binding @0=<account|new>
```

`@0` is the first account the file declares, `@1` the second; `new` mints a distinct account rather than adopting the candidate. The stop also shows the name MoneyBin would give a new account. In a terminal you can accept or change it; elsewhere pass `--account-meta '@0:account_name=Joint Checking'` next to `@0=new`. When MoneyBin has to name an account without asking, it asks once afterwards: `moneybin review list --type account-names` lists those accounts. Agents get the same stop, not a pass. A file matching nothing has only one possible answer, so it loads and reports the account it created instead of asking — except a bare Date/Description/Amount CSV, which names no account at all and is asked with a pick-list. Full ladder: [account matching](../reference/account-matching.md).

### OFX / QFX / QBO

Most US banks and credit cards expose OFX or QFX downloads in their online portals; QBO is the QuickBooks variant.

```bash
moneybin import files ~/Downloads/checking.qfx
moneybin import files ~/Downloads/*.ofx
```

**What gets extracted:** accounts (name, type, institution, account ID), transactions (date, amount, description, type, FITID — OFX's per-transaction unique-ID field), and balances (ledger and available, as-of date).

**Institution resolution** runs in order:

1. The `<FI><ORG>` element inside the OFX header.
2. The `<FI><FID>` element matched against a static lookup of well-known FIDs (the OFX standard's institution identifiers — Wells Fargo, Chase, etc.).
3. A filename heuristic (`wellsfargo_2025.qfx`).
4. The `--institution` flag, consulted only if steps 1–3 yield nothing.

```bash
moneybin import files ~/Downloads/statement.qfx --institution "Wells Fargo"
```

You almost never need step 4 — only if your bank uses a non-standard FID the importer can't auto-resolve.

**Re-import safety.** Importing a file twice is safe, in every format. The import log hashes the raw file bytes, so it recognizes a copy or a renamed download, and a second run opens no batch. An Excel workbook counts once per sheet, so `--sheet` still loads a sheet you haven't imported:

```console
$ moneybin import files savings.ofx
✓ Already imported, nothing to do
Files:        0 of 1 imported, 1 already imported
Unchanged:    savings.ofx (import 1a14bdc8-2dfc-42c0-9f38-89d7077ee408)
Load again:   Pass --force
```

That exits 0. If the first import's refresh failed or was deferred, the repeat runs it. An earlier import that never finished is still an error, because MoneyBin cannot tell what it loaded. Pass `--force` to import anyway, which creates a new batch and leaves the old one in place. OFX rows also carry their own transaction IDs (FITID), so even a forced re-import contributes no new canonical transactions. If a bank reuses one FITID for two distinct same-day transactions (a real institution bug), MoneyBin disambiguates them so both survive instead of one silently dropping.

**Description cleanup.** OFX `<PAYEE>` and `<MEMO>` fields are HTML-entity-decoded at import; banks that double-escape (Wells Fargo's `AT&amp;amp;T`) are unwound to `AT&T`.

### CSV / TSV / Excel / Parquet / Feather

One pipeline handles all five. Same command, file-type-driven dispatch.

```bash
moneybin import files ~/Downloads/chase_activity.csv --new-account "Chase Checking"
moneybin import files ~/Downloads/report.xlsx --sheet "Transactions"
moneybin import files ~/Downloads/export.parquet --new-account "Main Account"
```

**No column-mapping file to write.** The importer detects format (encoding, delimiter, file type, preamble rows), finds the header row, matches headers to canonical fields via an alias table of 103 entries across 21 destination fields (`src/moneybin/extractors/tabular/field_aliases.py`), and validates each guess against actual data (a column mapped as `date` is checked for date-parseable values). Full design: [smart-import-tabular spec](../specs/smart-import-tabular.md).

**Every new layout confirms once.** The first file of a header shape MoneyBin hasn't saved before returns `confirmation_required` with the detected mapping and sample values — a three-tier **confidence score** (high/medium/low) changes what the proposal shows, never whether it asks. Here is a real first contact with a file whose headers are `Posting Dt,Txn Detail,Debit Amt,Credit Amt,Running Bal`. The `jq` filter drops `data.samples` and `actions` to focus on the mapping. Samples echo cell values from every mapped column, which is why `sensitivity` is `critical`.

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

Read the proposal before accepting it. Here the debit and credit columns hold the amounts and `Running Bal` is the balance: a column that is named like a balance, or whose values accumulate another column's, is never proposed as `amount`. `flagged` names the guesses to check first. This proposal is right, so accept it as it stands:

```console
$ moneybin import confirm checking.csv --accept --new-account "Everyday Checking"
✓ Import complete
File:         checking.csv
Saved:        7 rows
Import:       86971a69-17c6-4004-bbe2-6df8705d4363
Derived data: Refreshed
```

Only stdout is shown; stderr contains the created-account notice and rename hint. The last line says the derived tables are current: `import confirm` runs the same refresh `import files` runs. Pass `--no-refresh` when confirming several files, and finish with one `moneybin refresh`.

When a proposal is wrong, name the right column with `--mapping`, once per field: `--mapping description="Memo"`. A correction resolves on first contact too.

Either path saves the mapping as a user format — named `everyday-checking` above, after the account — so every later file with the same header signature loads without a prompt. `-y` / `--yes` is unrelated: it stops the command from asking questions, and accepts neither a column mapping nor a suggested account.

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

**Supported formats:**

| Format | Extensions | Notes |
|--------|-----------|-------|
| CSV | `.csv` | Auto-detects delimiter (comma, semicolon, pipe). |
| TSV | `.tsv`, `.tab` | Tab-delimited. |
| Excel | `.xlsx` | Auto-selects the largest sheet; `--sheet` overrides. |
| Parquet | `.parquet` | |
| Feather | `.feather` | |

**Review a new layout.** In an interactive terminal, `moneybin import files` shows the proposed columns and offers accept, edit, or cancel. Low-confidence proposals require editing. Choose a destination field (missing and flagged fields come first), then any mapped or unmapped source column. You can remove an incorrect optional mapping; date, description, and the amount fields remain required. After correcting the mapping, answer any dependent sign and account questions, then review the complete prepared import and explicitly confirm or cancel. The import applies that exact interpretation and refuses a changed source file. JSON and redirected calls, and any call with `--yes`, keep the explicit `--confirm` / `--mapping` workflow; repeatable `--omit-field status` preserves an optional removal through recovery commands. The omission option is available on `import files`, `import confirm`, and `import preview` for one tabular file with a fresh mapping, and cannot name a required field or conflict with an override. MCP callers supply `omit_fields=["status"]` when creating a new `import_preview`; `import_confirm` consumes its unchanged staged plan.

**Sign conventions.** Different institutions encode expenses and income differently. Auto-detection usually picks the right one; `--sign` overrides:

| Convention | Meaning | Typical sources |
|-----------|---------|----------------|
| `negative_is_expense` | Negative = expense (most common) | Chase, Wells Fargo |
| `negative_is_income` | Negative = income (inverted) | Some credit cards |
| `split_debit_credit` | Separate debit and credit columns | Citi, many European banks |

On first contact with a tabular format, an inference of `negative_is_income` blocks the import instead of silently flipping every amount — MoneyBin asks a person to confirm this really is a credit-card-shaped ledger. Re-run with `--confirm-sign` to ratify, or `--sign negative_is_expense` to override; either way the saved format remembers the choice, so later imports of the same layout replay without asking again. Separately, if the running balance in the file doesn't reconcile with the detected signs, MoneyBin prints an `Attention:` line on stderr after the import rather than blocking — re-run with `--sign` if amounts look wrong. A file whose amounts are all positive gets the same treatment under a different line: the assumed convention is named, and because the rows are already committed the line says to revert that import id before re-importing with `--sign negative_is_income`. `--output json` carries both as `sign_correction_suggested` and `sign_assumed` per file.

**Number formats.** Specify with `--number-format` when needed: `us` (`1,234.56`), `european` (`1.234,56`), `swiss_french` (`1'234.56`), `zero_decimal` (`123456` cents).

**Preview before committing.** `moneybin import preview` runs detection and column-mapping without writing to the database, names the [outcome](#outcomes) an import would report, and takes `--output json` — use it to inspect a new layout's proposed mapping before deciding whether to `--confirm` or `--override` it:

```bash
moneybin import preview ~/Downloads/transactions.csv
moneybin import preview ~/Downloads/report.xlsx --sheet Sheet2
```

**Per-file overrides are single-file mode only.** `--new-account`, `--format`, `--override` / `--mapping`, `--sign`, `--date-format`, `--number-format`, `--sheet`, `--delimiter`, `--encoding`, `--institution` and `--account` are all read only when exactly one path is supplied; passing several paths with any of these set prints this warning first:

> Per-file flags only apply in single-file mode and will be ignored. Use one file per command for per-file overrides.

`--confirm`, `--confirm-sign`, and `--account-binding` are not covered by that warning: each answers a specific file's confirmation gate, so multiple files make the answer ambiguous, and the batch path rejects the combination outright with a `BadParameter` usage error (exit code 2) instead of forwarding or dropping it. Re-run per file, or import without these flags to surface `confirmation_required` envelopes and ratify them with `moneybin import confirm <file>`.

Every option, with its type and default: [`moneybin import files` reference](../reference/cli/import.md#moneybin-import-files).

### PDF (native-text)

Bank-statement PDFs with selectable text. Drop them into `moneybin import files` or the watched inbox.

```bash
moneybin import files ~/Downloads/chase_statement.pdf
moneybin import files ~/Downloads/*.pdf
```

**No layout recipe to write.** On first contact MoneyBin reads the PDF locally with `pdfplumber`, derives a recipe (column positions, header names, date format, sign convention, number format, and the start/end anchors that bound the transaction table), validates the extracted rows by reconciling their sum against the statement's reported balance delta (±1¢ tolerance), and persists the recipe to `app.pdf_formats` keyed by a fingerprint of the layout (issuer + ordered column headers + page bucket). The next statement from the same institution skips derivation entirely — the saved recipe replays in milliseconds. The exception is a statement from an unrecognized institution with no printed column headings: it can load, but its recipe is not saved.

A statement with credit card disclosures (minimum payment, credit limit, APR) can trigger a proposal to reverse every amount. Review the printed and proposed signs. Use `moneybin import files <path>.pdf --confirm` to approve the change or `--sign negative_is_expense` to keep the printed signs. For a staged preview, see [Approving import signs over MCP](#approving-import-signs-over-mcp).

**What happens to your data:**

- **Transaction-shaped PDFs** (statements with a date / description / amount table) land in `raw.tabular_transactions` (`source_type='pdf'`) and flow through the SQLMesh pipeline to `core.fct_transactions` like any other source. Categorization, search, reports — all work the same.
- **PDFs that are not statements**, such as a holdings summary, take the seed path: the extracted tables land as queryable JSON in `raw.pdf_seeds` with an auto-generated typed view (`raw.pdf_<alias>`). The rows do not flow to `core.fct_transactions`. Read the view with `moneybin db query`, `db shell`, `moneybin sql query`, or the `sql_query` MCP tool — every one shows the rows as stored, with nothing masked. The MCP tool, and a saved report run through MCP, refuse these rows until you have remembered consent for that AI app to receive PDF content: answer the consent prompt with the remember choice, or run `moneybin privacy grant smart-import-parsing --recipient <host>` in your terminal. See [`sql_query` rules](sql-access.md#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli).
- **Statements MoneyBin can't read** import nothing, on every surface, and are never stored as tables. `moneybin import files` reports the file as `needs_help` with the code `import_pdf_needs_help`; `moneybin import inbox` moves it to `failed/` with a sidecar carrying `error_code: needs_extraction` and the `route_reason`. `import history` shows the attempt as `failed` with zero rows. The hint says what can help: AI help with `moneybin import preview <file>` (with your consent) or a connected AI agent, or a CSV or OFX download from the institution where AI help can't fix it.
- **PDFs with no transactions and no tables** are `unsupported`, with the code `import_pdf_no_tables`: there is nothing to load or store.

**When a statement fails** (any one of):

- The statement's reported balance delta and the extracted-transaction sum disagree by more than 1¢ (often a missed footer total row, a column-header misclassification, or a statement that splits transactions across multiple tables MoneyBin's derivation didn't merge).
- The first-pass extraction confidence on column types is low (typically scanned-then-OCR'd PDFs with brittle column boundaries).
- The PDF has no balance-summary metadata to reconcile against.
- The transaction table extracts zero rows.
- The PDF's number format is anything other than `us`. The executor today only routes `us`-format statements to `raw.tabular_transactions`; `european`, `swiss_french`, and `zero_decimal` are recognized at the recipe level but always fail until executor support lands.
- The PDF shows credit-card disclosures or a transaction header, but no transaction table MoneyBin can find.

In every failed case the recipe is NOT saved — MoneyBin only persists recipes that round-trip cleanly. A refused file is tried again on the next import. A PDF already in a finished import reports `already_imported` instead.

**Preview before committing.** `moneybin import preview <path>.pdf` runs the same deterministic-recipe rung without importing — no `raw.*` rows, no `app.import_log` entry — and reports whether the statement would extract cleanly, how many rows, and any pending sign-convention confirmation, the same way `import preview` does for tabular files. A layout that needs AI help is `needs_help`, so the preview exits 1 even when it prints a consent request. One exception to "no writes": your consent decision, and the `smart_import_parse` row of any hand-off that follows it, are written to `app.audit_log`. See [Privacy posture](#pdf-native-text) below.

**Privacy posture.** The deterministic recipe ladder runs entirely on your machine — no network egress, no model call — and handles the column shapes statements typically use. A layout it can't crack escalates to the LLM agent you're already driving MoneyBin with, on MCP clients that support it, rather than silently storing the statement as tables.

**When an agent drives that escalation, the statement leaves your machine only after you consent.** MoneyBin first sends a request that names the file and states the risk, with nothing from the document. After you consent, the bridge payload carries the document's text and the first rows of each table. It reaches your MCP client, and from there whichever model provider that client uses. Account numbers, routing numbers, and SSNs MoneyBin identified are redacted to their last four digits. Everything else goes as written, including a number it did not identify. A remembered consent for that AI app sends later PDFs without asking. A separate confirmation governs whether the extracted rows get imported. MoneyBin writes an `app.audit_log` row (`action: smart_import_parse`) for every hand-off; replay them with `moneybin system audit list`. `moneybin import files` never attempts the escalation: a statement the deterministic ladder can't crack fails on your machine, and nothing is sent. `moneybin import preview` releases the same payload, under the same consent. An inbox drain never attempts it either: that file moves to `failed/`. Scanned or image-only PDFs are outside what either rung can read — see [What's not supported yet](#whats-not-supported-yet).

**Listing saved PDF formats:**

```bash
moneybin import formats list --type=pdf
moneybin import formats show chase_a1b2c3d4e5f6   # works across tabular and PDF formats
```

PDF format names are `{issuer_slug}_{12-char SHA-256 hex of the layout fingerprint}` — the exact name appears in `formats list`. Recipe version is a separate column, not part of the name. The list view shows name, institution, routing (`transactions` / `seed`) and last-used date; `--wide` adds front-end, recipe version and times-used, which are provenance for a format that misbehaves rather than part of the answer. Every saved format reads `pdfplumber` under front-end — it is the only extractor wired up today.

**Re-import safety.** After a finished import, the same PDF bytes from any path load nothing and report `already_imported`. See [Re-importing and dedup](#re-importing-and-dedup).

- `--force` / `-F` opens a new batch anyway. A forced repeat from the same path adds no raw rows.
- A regenerated download has different bytes, so MoneyBin reads it again and may ask which account it belongs to. Pick the existing account, and each transaction counts once in `core.fct_transactions`.

Each transaction's `transaction_id` is a content hash over the statement period, transaction date, raw amount, description, and account. Row position is excluded, so a recipe change that shifts row order doesn't renumber later rows.

**Statement balances.** A statement that loads also records its opening and closing balances, which feed daily balances and net worth. A balance MoneyBin cannot date or sign is skipped. A typed-in, OFX, Plaid or SimpleFIN balance for the same date wins.

A statement imported before MoneyBin recorded balances has none. To add them, find its ID with `moneybin import history`, [revert it](#reverting-an-import), and import the PDF again. Your notes, tags and categories stay on its transactions. The exception: if the first import read the wrong end date, its transactions get new IDs without them.

**Self-healing recipes.** If a saved recipe stops reconciling (for example, after an extraction fix ships), MoneyBin re-derives it from the document on the next import and keeps the repair only if the fresh recipe clears the same ±1¢ gate a first-contact recipe must clear — persisted as a new recipe version, audited and reversible. Two cases still ask a person: a recipe you or the agent bridge authored is never auto-rewritten this way, and a repair that would change the sign convention (income ↔ expense) needs the same confirmation as a first-contact card detection. Otherwise the statement fails, same as first contact.

**Reverting.** Every PDF import — transactions or seed path — is reversible by `import_id`:

```bash
# Capture import_id, then back it out:
moneybin import files ~/Downloads/chase_statement.pdf --output json | jq -r '.data.files[0].import_id'
moneybin import revert <import_id>
```

## Live banking sync (Plaid)

Choosing between connections? See [Choosing a bank connection](choosing-a-bank-connection.md)
for institution directories, pricing, a comparison grid, and completeness checks.

Plaid-connected sync pulls transactions, balances, and accounts directly from supported US banks. The connection brokers through `moneybin-sync` (the Plaid integration backend you can self-host).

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

Plaid rows land in `raw.plaid_*` and flow through SQLMesh into the same `core.fct_transactions` and `core.dim_accounts` as your file imports. Cross-source dedup runs automatically, so a Plaid transaction and the same transaction from an OFX import collapse to one canonical row.

**Coverage today:** cash, credit-card, and investment accounts flow through the canonical pipeline — Plaid Investments sync feeds securities, investment transactions, and dated holdings snapshots into the same ledger `moneybin investments` reads. Loan, mortgage, and HSA accounts load if Plaid exposes them, but MoneyBin doesn't yet capture their subtype-specific fields (APR, escrow, appraisal data) — see the [roadmap](../roadmap.md).

`sync pull` runs the post-load refresh pipeline (matching, SQLMesh apply, categorization) automatically; pass `--no-refresh` to defer.

```bash
moneybin sync status                               # connected institutions, last sync, health
```

## SimpleFIN sync

See [Choosing a bank connection](choosing-a-bank-connection.md) to compare
institution coverage, costs, and supported data before subscribing.

The SimpleFIN client and broker implementations have merged. Early Access
still requires deployment verification and live acceptance by a consenting
non-author.

SimpleFIN sync uses the same MoneyBin sync journey through `moneybin-sync`.
You provide your own SimpleFIN Bridge subscription. The setup token is entered
on the broker-hosted page, never in a CLI argument or an agent conversation.
The broker claims and encrypts the resulting access credential, requests your
financial data, and temporarily holds credential-free response payloads for
MoneyBin to download. Your financial data therefore crosses the broker;
self-hosting changes who operates that boundary, not the data route.

Deploy the broker's additive contract-v2 support before upgrading the client.
Pin compatible broker/client revisions in your deployment. Broker contract v2
is distinct from SimpleFIN protocol 1.0.7 or 2.0.0-draft: the connection retains
its negotiated SimpleFIN version and never silently switches after a malformed
response. Legacy Plaid contract-v1 handling remains guarded; a downgraded client
must not ingest part of a mixed-provider job.

```bash
moneybin sync login --server <broker-url>
moneybin sync link --provider simplefin --no-pull
moneybin sync status
moneybin sync pull --connection-id <connection-id>
```

Use `--server` on first login or when changing servers. The example skips
the automatic pull so you can verify the connection ID in `sync status` before
requesting data. Without `--no-pull`, text mode attempts a pull after linking.
If that pull fails, the connection stays linked. Check `moneybin sync status`
before retrying.

Review each account's identity, type and subtype using the existing account
review/settings workflow before relying on totals. SimpleFIN does not provide
MoneyBin's account classification. Supported monetary projections cover cash
and credit accounts with an explicit compatible subtype; unresolved or
unsupported scopes remain visible as incomplete coverage. Credit debt retains
its negative signed balance, and overpayment retains its positive balance.
Available balance is separate from current balance.

```bash
moneybin accounts list
moneybin accounts set <cash-account> --type depository --subtype checking
moneybin accounts set <credit-account> --type credit --subtype "credit card"
moneybin review list --type account-links
moneybin system doctor
```

Choose the cash subtype supported by the account's evidence; checking is an
example. Resolve pending account links through the existing review flow before
trusting cross-source totals.

Where a file import already represents an account, review the proposed account
link before accepting it. Matching then reconciles overlapping transactions
through the ordinary pipeline. Two identical purchases with different native
transaction IDs remain separate events. Corrected observations remain auditable
in Raw, and repeated delivery does not duplicate an event.

SimpleFIN uses bounded windows of at most 90 days and overlapping incremental
retrieval. Older history varies by institution; an empty result does not prove
that all history exists locally. Use `--history-start YYYY-MM-DD` to request
older recovery; `--force` repeats the standard lookback rather than retrieving
unlimited history. Each request covers complete UTC days, with five days of
overlap. The broker caps a job at four upstream data requests and a grant at
24 requests in a rolling 24 hours; retries and historical backfill consume that
same budget. `--force` and `--history-start` cannot be combined and neither
bypasses those limits.

Custom currency URLs, unsupported currency codes and values that cannot fit
the exact supported precision are retained but withheld from monetary projections. Pending transactions do not enter the posted ledger.
Provider disappearance is not a deletion instruction: missing accounts or
transactions remain evidence, and MoneyBin cannot infer provider tombstones.

For daily operation, use your existing cron or service timer at a stable minute
of your choosing, for example `17 6 * * *` for 06:17 in that scheduler's timezone,
invoking `moneybin sync pull --provider simplefin`. Set the scheduler's executable
path and environment explicitly. No MoneyBin daemon is installed; the existing
`sync schedule` commands remain unimplemented. Respect deferred/rate-limited
outcomes instead of retrying continuously.

`sync status`, reports and `moneybin system doctor` distinguish connection health,
provider balance age, history coverage and local processing. A successful fetch
alone does not certify complete history or fresh provider balances. Reports
assess local evidence without contacting the broker. Broker unreachability is
unknown health, not evidence that a connection is healthy.

A public history/outcome `account_id` may be NULL even for a resolved account.
Use its safe display name and explicit completion/recovery fields; NULL is not
proof that the account disappeared or that another identity repair is needed.
Report/doctor caveats retain affected-account and unresolved-scope counts while
withholding unproven identifiers.

If data is committed but account setup or local refresh fails, recover the
reported job without another upstream fetch:

```bash
moneybin sync pull --job-id <job-id> --local-only
```

Local-only recovery does not confirm an unknown broker acknowledgement. Follow
the returned action for acknowledgement recovery or a new scoped retrieval when
the original payload/job can no longer be used. Reconnection changes credential
generation; older job acknowledgements cannot silently earn new-generation
coverage.

Credential generation authenticates job receipts and checkpoint credit. It is
not part of stable account/event identity: replacing credentials for an unchanged
broker grant, pinned protocol and native scope does not create a new transaction
merely because the generation changed. Changed or ambiguous scopes require the
existing account review and conservative coverage recovery.

```bash
moneybin sync disconnect --connection-id <connection-id>
```

Confirm the exact grant and its account impact. Disconnect removes broker
access and preserves local imported history, but SimpleFIN has no standard
remote-revocation operation: separately revoke the grant in SimpleFIN Bridge
using the returned guidance. Back up the broker database/result-store
state and retain its encryption key under the broker deployment's key-custody
procedure; do not put a credential or encryption key in a support transcript.

## Live tabular sync (Google Sheets)

Google Sheets connects via direct OAuth — no aggregator, no moneybin-sync mediation — and re-pulls on every `moneybin refresh`. Use for a Tiller-style ledger sheet (full matching/categorization pipeline) or any other sheet you maintain (lands as queryable JSON + typed views).

```bash
moneybin gsheet auth                                            # one-time OAuth (browser flow)
moneybin gsheet connect "https://docs.google.com/spreadsheets/d/.../edit#gid=0"
moneybin gsheet pull                                            # explicit pull (also runs on refresh)
moneybin gsheet list                                             # list connected sheets
```

See the [Google Sheets guide](connect-gsheet.md) for adapter choice, drift recovery, and the limitations of the read-only OAuth scope.

## Inbox: drain a watched folder

Drop files into the inbox directory and `moneybin import inbox` drains them in one batch.

```bash
moneybin import inbox path                         # print the inbox path
moneybin import inbox list                         # dry-run: show what would be processed
moneybin import inbox                              # drain it
```

The inbox lives at `~/Documents/MoneyBin/<profile>/inbox/`. Successes move to `processed/YYYY-MM/`; failures move to `failed/YYYY-MM/` with a YAML error sidecar describing what went wrong. A statement that adds no transactions counts as a failure, including an OFX file that loads only accounts and balances. A file you already imported is a success: it moves to `processed/` with outcome `already_imported`. A PDF that is not a statement is kept as tables and moves to `processed/`. Each JSON entry carries `outcome`, `row_count` and `row_kind`. A per-profile lockfile at `~/Documents/MoneyBin/<profile>/.inbox.lock` (advisory `flock`) prevents concurrent drains; a crashed drain releases the lock on process exit, so the next invocation proceeds normally.

There is no built-in `--watch` mode today — cron or `launchd`/`systemd` against `moneybin import inbox` is the supported pattern.

The drain is one batch with one closing refresh, so a folder of twelve monthly OFX downloads costs the refresh pipeline once rather than twelve times.

## Re-importing and dedup

Two layers prevent duplicates:

1. **The import log.** Every import records a SHA-256 of the source file's raw bytes. A second `import files` or `import confirm` of the same bytes succeeds without loading anything, whether the file is OFX, tabular, or PDF. If an older batch at the same path recorded no hash, MoneyBin cannot tell whether the file is the same, so it stops and says so. `--force` / `-F` imports it anyway as a new batch; reverting the first batch also clears the way.
2. **Per-row content hashes.** Inside the SQLMesh pipeline, cross-source dedup matches rows by content hash (date + amount + description + account) across CSV, OFX, and Plaid. Two imports of the same transaction collapse to one canonical row in `core.fct_transactions`; the bridge tables retain provenance for both sources.

Layer 2 is what makes a forced repeat harmless. Forcing the same CSV through twice leaves `core.fct_transactions` and `raw.tabular_transactions` at the same rows — the raw table's `(transaction_id, source_account_key, source_file)` primary key replaces them in place — and adds a second row to `moneybin import history`. Importing the same transaction from two different sources is likewise a no-op on the canonical row; the second source contributes its provenance without double-counting.

## Reverting an import

If a whole batch landed wrong (wrong account, wrong format, garbled file), revert it.

```bash
moneybin import history                            # list recent batches with their IDs
moneybin import revert abc123-...                  # delete all rows from that batch
moneybin import revert abc123-... --yes            # skip the confirmation prompt
```

Revert deletes all transactions and accounts loaded in the specified batch and marks the batch as reverted in the import log. The original file is untouched on disk — you can re-import after fixing whatever was wrong (different `--format`, `--new-account`, etc.). Reverts cascade through downstream `core.*` and `reports.*` tables on the next refresh.

**Fixing one row without nuking the batch.** There's no general `transactions update` command today (a known gap). The shipped subcommands cover the most common corrections:

- Add or correct notes: `moneybin transactions notes add <id> "..."`
- Add or correct tags: `moneybin transactions tags add <id> ...`
- Split into child rows: `moneybin transactions splits add <id> ...`
- Re-categorize: `moneybin transactions categorize commit --input one-row.json`, where the file holds a one-element JSON array of `{transaction_id, category, subcategory}`

For anything beyond those (rewriting the amount or date on a single row), the current path is revert the batch, fix the source file, and re-import.

## Manual transaction entry

For cash, gifts, reimbursements, and anything else that doesn't come from a file or sync.

```bash
moneybin transactions create --account chk_001 --date 2026-05-17 \
  -- -42.50 "Coffee with Alex"
```

One transaction at a time. For bulk paste, build a small CSV and run it through `moneybin import files`. Once a transaction exists, notes, tags, and splits live on top — see the [categorization guide](categorization.md).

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

`import history` is the batch log, newest first. After the two imports above — the CSV that went through `import confirm`, then the OFX:

```console
$ moneybin import history
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┓
┃ import                               ┃ status   ┃ imported ┃ rejected ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━┩
│ 1a14bdc8-2dfc-42c0-9f38-89d7077ee408 │ complete │        3 │        0 │
│ 86971a69-17c6-4004-bbe2-6df8705d4363 │ complete │        7 │        0 │
└──────────────────────────────────────┴──────────┴──────────┴──────────┘
4 of 5 columns shown — --wide for all
Scope: Latest 2 import(s); total beyond --limit is unknown
Next:  Use 'moneybin import revert <import_id>' to undo one batch.
```

For an OFX file the `imported` count is its transactions; the account and balance loaded beside them are not counted. `--wide` adds the source file.

A file MoneyBin tried to read and could not is listed as `failed`: a corrupt file, an empty or header-only CSV or Excel file, a load that stops partway, or a PDF with no text layer. A CSV or Excel file listed this way has zero rows. `import files`, `import confirm`, the MCP import tools and the inbox all record it, and a later attempt on the same file is not treated as a duplicate. These add no row: a missing or unreadable-by-permission file, an unsupported file type, a file over the row or size limit, a readable file that failed because of an option you passed (such as a `--sheet` the workbook lacks or an unknown `--encoding`), a duplicate, and a file waiting for your answer. One exception to the last: a PDF statement MoneyBin offers to an AI app is logged as `failed` before it asks.

`import formats list` shows what a later import will match against. The three `builtin` rows ship with MoneyBin; `user` rows are mappings your own confirmations saved:

```console
$ moneybin import formats list --type=tabular
Tabular formats: 4
┏━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━┓
┃ name              ┃ institution ┃ sign convention     ┃ date format ┃ source  ┃
┡━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━┩
│ everyday-checking │ unknown     │ split_debit_credit  │ %Y-%m-%d    │ user    │
│ mint              │ Mint        │ negative_is_expense │ %m/%d/%Y    │ builtin │
│ tiller            │ Tiller      │ negative_is_expense │ %m/%d/%Y    │ builtin │
│ ynab              │ YNAB        │ split_debit_credit  │ %m/%d/%Y    │ builtin │
└───────────────────┴─────────────┴─────────────────────┴─────────────┴─────────┘
Next: Use 'moneybin import formats show <name>' to inspect one format.
```

`--type=pdf` lists saved PDF recipes instead, and `--type=all` (the default) lists both.

Pair any read command with `--output json` for machine-readable output — the same envelope shape the MCP server uses.
On MCP, list formats with `import_status(sections=["formats"])` and remove a
user-saved format with
`import_revert(operation="delete_saved_format", format_name="...")`. The
destructive tool rejects built-ins and records the deletion in the audit log.
Set a batch's full label state with `import_labels_set(import_id=..., labels=[...])`.

## Outcomes

Every result from `import files`, `import preview` and `import confirm`, on the CLI and over MCP, carries an outcome, a `row_count` and a `row_kind`. A file has one of five outcomes; a repeat of a file the import log already holds is reported as `already_imported`.

| Outcome | Meaning | CLI exit |
|---|---|---|
| `imported` | Transactions loaded | `0` |
| `already_imported` | The import log already holds this file; nothing was loaded or logged | `0` |
| `kept_as_tables` | A PDF that is not a statement; its tables are queryable | `0` |
| `needs_decision` | The file was read; a person must answer something first | `1` from `files`; see below |
| `needs_help` | It looks like a statement or export but could not be read, or holds no transactions | `1` |
| `unsupported` | Nothing readable: an unknown file type, a scan with no text, a PDF with no tables and no statement text | `1` |

`row_count` counts rows saved by this run, so it is `0` for `already_imported`, `needs_decision`, `needs_help` and `unsupported`. `row_kind` is `table_rows` for `kept_as_tables` and `transactions` otherwise. A batch continues past a file that fails and ends with a count per outcome (`data.outcome_counts`). On an error response the three fields are in `error.details`. A path that does not exist is `needs_help` with the code `infra_file_not_found`.

`import preview` saves nothing and words its answer as a prediction ("Would import: imported, 12 transactions"). It exits `1` for `needs_help` and `unsupported`. It does not check whether the file was imported before. OFX, QFX and QBO files have no preview step: the command is refused, and the refusal carries the prediction.

`import confirm` exits `0` when it imports. When it still needs an answer, it exits `1` with a text receipt and `0` with `--output json`, where the response is the next question.

## For scripts and agents

`moneybin import` is designed to drive from cron, CI, or an agent loop. The contract:

**Non-interactive flags.** Every flag and its type: [`moneybin import files` reference](../reference/cli/import.md#moneybin-import-files) and [`moneybin import confirm`](../reference/cli/import.md#moneybin-import-confirm). What `--help` does not tell you:

- Three confirmation flags answer three different questions and none substitutes for another. `--yes` / `-y` answers none of them: it only stops the command from asking, so anything that needs an answer, such as a suggested account match, still stops the import. `--confirm` accepts a proposed column mapping (tabular) or ratifies a proposed sign inversion (PDF). `--confirm-sign` ratifies an inferred sign inversion for a tabular file. `--account-binding REF=<account|new>` answers an account-identity gate, repeatable, where `REF` is the referent the gate printed (`@0` for the file's first account).
- A brand-new layout needs `--confirm` or an explicit `--mapping` exactly once, regardless of detector confidence. A saved layout replays without either.
- On retry, re-supply every `--account-binding` you gave before. No partial answer persists between calls.
- `--force` / `-F` reaches OFX, tabular, and PDF files; see [Re-importing and dedup](#re-importing-and-dedup).
- `--output json` puts the [standard response envelope](cli-reference.md#output-envelopes) on stdout and nothing else; diagnostics go to stderr, so redirecting stderr leaves stdout parseable as one JSON document.

`moneybin import confirm <path>` is the recovery command for a `confirmation_required` response — pass `--accept`, `--mapping <field>=<column>` (repeatable), `--confirm-sign`, or `--account-binding` depending on what's pending; see its `--help` for the full set. Mapping and sign proposals are tabular; an **account** confirmation reaches it from any of the three channels — tabular, OFX, or PDF. Carry `--institution` back when the original `import files` call needed one: institution resolution runs before the account gate, so an OFX whose issuer is underivable never reaches the gate on a re-run without it. `import confirm` also accepts the same eight file-reading options as `import files` — `--format`, `--date-format`, `--number-format`, `--sheet`, `--delimiter`, `--encoding`, `--no-row-limit`, `--no-size-limit` — and so does `import preview`, so all three read a file the same way. The last two carry the most weight on the files that need them: a file above the row or size threshold reaches a confirmation only because the caller lifted the limit, so a retry that drops the flag is refused before it reaches the confirmation it answers. MoneyBin's own printed recovery commands always carry whichever of these the original call used, which is what makes a copy-pasted retry — or a copy-pasted preview — agree with the import it came from. For a **PDF** sign question, name the direction with `--sign`: `moneybin import confirm <path>.pdf --accept --sign negative_is_income` for a credit card, or `--sign negative_is_expense` to record amounts as printed.

### Import the other statements waiting on a PDF layout

Answer a PDF layout's sign question once, and MoneyBin also retries the inbox
files waiting on the same question. Confirm any one of them by its path in
`pending/`. For a credit card statement:

```bash
moneybin import confirm <path>.pdf --accept --sign negative_is_income
```

If it is not a credit card, use `--sign negative_is_expense`, which records
amounts exactly as printed.

The receipt lists each file retried and where it is now:

- **Imported** files move to `processed/`. One refresh covers them all.
- **Files with another question**, such as which account they belong to, stay in
  `pending/`. Statements of the same card skip the account question, as described
  below.
- **Failed** files move to `failed/` with an error sidecar.
- **Still waiting** files were not reached, because another inbox run was in
  progress, an MCP call ran out of time, or the retry hit an error. Import any one
  of them to retry the rest.

Your answer also settles the account for other statements of the same card. A
waiting statement joins the confirmed file's account when both print the same
institution and last four digits. The receipt names that account beside the file.
MoneyBin still asks in these cases:

- It does not recognize the institution printed on the statement.
- The statement prints more of its account number than the last four, and the
  confirmed file did not print that same number. Letters count, so `SAV-1234`
  and `JNT-1234` differ.
- The statement prints an account name that is neither on the confirmed
  statement nor the confirmed account's name.
- The statement could belong to another account you have, such as one with the
  account name it prints.

Only an answer settles accounts. If you import a waiting file and give no answer,
the rest are retried, but each one's account question stays open. Answer it for
one statement with `--account <account>`, and that covers the others of its card.

Your answer does not cover a statement with a different last four. The first one
from another card can load as its own new account, listed in the result.

This works for `import confirm`, for `import files` with one path, and for the
same two tools over MCP. It needs the layout to be saved, so `--no-save-format`
retries nothing. Files outside `pending/` are never retried.

With `--output json`, read `data.retried_files` and `data.files_still_waiting`;
both are absent when nothing was waiting. A file that joined the confirmed file's
account carries it as `bound_account`, with its ID and name.

The exit status covers the file you named and the refresh, not the retried files.
Check each retried file's `status`.

### Answering account questions over MCP

When `import_files` returns `confirmation_required` with reason
`account_confirmation`, ask the person which account each proposal belongs to.
Use the full `data.files[].path` and that file's `proposal_ref` values.
For example, these two files have the same name and each has a first account
called `@0`. The person chose an existing account for one and a new account
for the other.

```json
{
  "paths": ["/home/example/a/jan.ofx", "/home/example/b/jan.ofx"],
  "account_bindings_by_path": {
    "/home/example/a/jan.ofx": {"@0": "ACC001"},
    "/home/example/b/jan.ofx": {"@0": "new"}
  }
}
```

Identify an existing account by name, handle or ID. Matching last four digits
alone cannot establish identity. Use the same account twice only when the
person confirms both files belong to that account. Use `"new"` to keep
an unresolved account separate. If MoneyBin
already has an accepted link for that source account, it reuses the link
even with `"new"`. For one file you can still use
`account_bindings={"@0": "ACC001"}`. To name a new account, use
`account_bindings={"@0": "new"}` with `account_metadata` for that file alone.
Combining either single-file argument with the path map, naming a file
outside `paths`, or listing the same file twice under different paths with
batch answers stops the call before any file loads.

Retry only pending files, repeating every answer for those files. If a file
changed, request fresh proposals first. An invalid target fails that file.
Other files can load, with one refresh at the end by default. Check
`import_status` after a lost response. Already imported bytes return
`already_imported` with the original import ID. A retry applies no new
binding to those bytes. Use `force=true` only for an intentional reload.
See [Re-importing and dedup](#re-importing-and-dedup).
On direct-input connections, handle PDFs individually with `import_preview`
so a disclosure prompt cannot replay a batch.
For an account question on a staged preview, use `import_confirm` with the
same `preview_id` and `account_bindings`.

### Approving import signs over MCP

When a tabular file or PDF needs a sign decision, call `import_confirm` with
the staged `preview_id` and any required account or bridge arguments. Leave
out `confirmation_token` and `approved_sign_convention` on this first call.
Approving PDF disclosure for AI assistance is a separate decision.

- **A form is available.** MoneyBin prompts the person directly. Declining,
  cancelling or leaving the form unanswered stops the import. A token cannot
  replace this prompt.
- **No form is available.** `mutation_confirmation_required` returns
  `error.details.approval_request`. Show that question to the person. Only
  after an explicit yes, repeat the unchanged call with the one-use
  `confirmation_token` and set `approved_sign_convention` to the returned
  `sign_convention`. The token expires after `expires_in_seconds`. MoneyBin
  checks the exact proposal and arguments. It relies on the agent to relay
  the person's answer honestly.

For a PDF, one approval can cover more than one file. The question states how
many inbox files are waiting on the same layout and names up to ten. When some
print the same institution and last four, it says how many, because those can
join the same account. If the files or that count change before the import,
MoneyBin refuses the approval; ask the person again.

The result lists the retried files in `retried_files`, with `bound_account` on
each one that joined the same account. Retries stop starting 60 seconds into the
call, and `files_still_waiting` counts the rest. See
[Import the other statements waiting on a PDF layout](#import-the-other-statements-waiting-on-a-pdf-layout).

With `save_format=true` (the default), MoneyBin tries to save the layout.
Recognizing it on a later file can spare the person another sign question.
Use `save_format=false` from the first call for a one-file decision. If a
later account question stops the import, include the account answer on the
next call and request fresh sign approval. Never retry approval automatically.
After a lost response, check `import_status` before starting over. A successful
import consumes its preview.

### Exit codes for `moneybin import files`

- `0` — every file is `imported`, `already_imported` or `kept_as_tables` and (when refresh is enabled) the post-load refresh succeeded.
- `1` — at least one file is `needs_decision`, `needs_help` or `unsupported`, or the refresh pipeline failed. Per-file failures and confirmation-required files do **not** abort the batch (the rest still import); the non-zero exit signals "look at the envelope."
- `2` — usage error (missing arg, bad flag).

A `confirmation_required` result makes the command exit `1` in both text and
JSON/non-TTY mode. The envelope still identifies the specific file and recovery
command. Scripts should use the exit status to stop and the per-file `status`
field to decide whether to confirm, retry, or inspect a failure.

The same contract applies to `moneybin import inbox`: individual files can move
to `failed/` while the drain continues, but any failed or confirmation-required
file makes the completed drain exit nonzero. The JSON envelope and the
`failed/` directory provide the per-file detail.

**`--output json` envelope shape.** A real partial batch — one OFX imported, one unreadable file. The `jq` filter drops the `data.stages` array; nothing else is edited:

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
            "account_name": "Test Bank Checking"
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

`data.stages`, dropped by the filter, is seven `{step, ran, counts, error}` objects, one per refresh step (`gsheet`, `match`, `investment_match`, `transform`, `categorize`, `identity`, `rates`). Note `"status": "ok"` on a batch that lost a file — top-level `status` flips to `error` only when every file fails. The exit code is stricter: any failed or confirmation-required file makes the batch exit nonzero. `summary.total_count` counts envelope payloads, not files; `data.total_count` counts files.

`transforms_error` is set on the envelope when refresh failed; non-zero exit follows. Each file entry carries `outcome`, `row_count` and `row_kind` (see [Outcomes](#outcomes)), `sign_correction_suggested`, `sign_assumed`, and `sign_override_replayed` (see [Sign conventions](#csv--tsv--excel--parquet--feather)), and a `confirmation_payload` object when `status` is `"confirmation_required"`. Full schema: [cli-reference.md](cli-reference.md#output-envelopes).

**Concurrency.** The inbox lockfile serializes inbox drains within a profile. There is no equivalent lock around bare `moneybin import files` — two parallel invocations against the same profile race on the import log. The supported pattern is: serialize at the caller (one cron job, one agent worker), or drop files in the inbox and let the inbox lock handle ordering.

**SIGTERM mid-import.** Not yet a guaranteed clean rollback. If a file is mid-load when the process dies, the import-log row may stay in `importing` state. A rerun of that file is an error while the row is stuck, and needs `--force`. A clean partial-batch rollback contract is planned — for now, treat SIGTERM as "may need a manual `import revert` on the partial batch."

## What's not supported yet

The honest gap list. See the [roadmap](../roadmap.md) for current sequencing.

- **Direct Beancount / hledger ingest.** No plain-text-accounting parsers; export to OFX or CSV instead.
- **Automated migration from Monarch or Copilot.** No API pull; CSV-only.
- **Broker / investment statement file import.** No CSV/PDF path loads trades directly into the investment ledger — bring positions in via Plaid Investments sync (`sync pull`) or manual entry (`moneybin investments add`). Holdings, cost basis (FIFO/HIFO/specific-ID/average), and realized gains are tracked once positions land; tie-out against a real broker 1099-B for a full tax year is still open.
- **Display conversion of the aggregate reports.** Every transaction and balance captures its own `currency_code` at import (from OFX `<CURDEF>` or Plaid). Five reports price their rows into one display currency — the three net-worth reports (`net-worth`, `net-worth-currencies`, `net-worth-accounts`), `large-transactions`, `balance-drift` — because each row carries one amount and one date to price it on; `--display-currency` selects it, and the profile's `home_currency` is the default. Four aggregate per currency, so a row holds no single amount to convert and they sub-total each currency separately. Rates come from the last `moneybin refresh`: a report read never fetches one, and any row that cannot be priced falls the whole report back to per-currency sub-totals rather than converting part of it. The `realized_fx` report deliberately keeps `disposed_amount` in `currency_code` and `proceeds`, `cost_basis`, `fee_amount`, and `gain_loss` in `home_currency`; display conversion does not re-price those audited amounts. Realized FX still awaits a deliberate EUR/USD statement tie-out.
- **Scanned / image-only PDF.** PDFs without a selectable text layer (scanned pages, fax-quality images) are not supported — MoneyBin returns an explicit error naming the gap rather than importing zero rows silently. Use a document scanner with OCR to produce a native-text PDF first; reading the page image directly (vision-capable extraction) is not yet built.
- **General-purpose row-level updates.** No `transactions update` command; use notes, tags, splits, categorize subcommands or revert and re-import.
- **`--watch` mode for the inbox.** Cron or `launchd`/`systemd` is the supported pattern today.
- **Bulk manual transaction entry.** One row at a time via `moneybin transactions create`; for batches, build a CSV and import it.
- **Named format profiles for Maybe / Sure, Lunch Money, Monarch, and Copilot.** Three built-ins ship — `tiller`, `mint`, `ynab`. Every other tool's export goes through the generic tabular path and confirms its mapping once.
