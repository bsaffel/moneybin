<!-- Last reviewed: 2026-12-26 -->
# Data Sources

The file formats and API integrations MoneyBin can ingest: what fields each one preserves and where the data lands. Google Sheets and SimpleFIN are [covered in their own guides](#google-sheets-and-simplefin). This page is for engineers wiring automation against the import path and for migrants evaluating what MoneyBin can eat.

To run an import, use the [data import guide](../guides/data-import.md). Every claim below is verified against current source:

- extractors in `src/moneybin/extractors/`
- import services in `src/moneybin/services/`
- format profiles in `src/moneybin/data/tabular_formats/`
- raw schema in `src/moneybin/sql/schema/`

## Source-type identifiers

`source_type` is the canonical provenance discriminator on every row in `core.fct_transactions` and on every `raw.*` transaction, account, and balance table. Use it for filtering, dedup scope, and audit.

| Source | `source_type` value | Raw landing tables |
|--------|---------------------|--------------------|
| Tabular files (CSV/TSV/Excel/Parquet/Feather) | `csv`, `tsv`, `excel`, `parquet`, `feather` | `raw.tabular_transactions`, `raw.tabular_accounts` |
| OFX / QFX / QBO | `ofx` | `raw.ofx_transactions`, `raw.ofx_accounts`, `raw.ofx_balances` |
| PDF statements | `pdf` | `raw.tabular_transactions` (transaction-shaped documents); `raw.pdf_balances` (their opening and closing balances) |
| PDF documents that are not statements | No `source_type` column; see [Seed tables](#seed-tables-have-no-source_type) | `raw.pdf_seeds` + generated `raw.pdf_<alias>` views |
| Plaid sync | `plaid` | `raw.plaid_transactions`, `raw.plaid_accounts`, `raw.plaid_balances`; investments: `raw.plaid_securities`, `raw.plaid_investment_transactions`, `raw.plaid_investment_holdings`, `raw.plaid_investment_holding_lots`, `raw.plaid_investment_holdings_snapshots` |
| Manual entry | `manual` | `raw.manual_transactions`; investments: `raw.manual_investment_transactions` |

### Filter by source type

To select tabular files, filter on all five file-format values. Tabular `source_type` is one of those five; there is no single "tabular" family tag in core.

- **Every tabular file row, regardless of file type:** filter with `source_type IN ('csv','tsv','excel','parquet','feather')`.
- **Every row that went through the tabular pipeline:** include `source_type='pdf'` explicitly. PDF transaction-shaped rows share `raw.tabular_transactions` with the five file formats.

### Seed tables have no `source_type`

`raw.pdf_seeds`, `raw.gsheet_seeds`, and the internal `raw.import_preview_snapshots` carry no `source_type` column. Filtering them by `source_type = '...'` fails with a binder error rather than returning zero rows. Branch on the table, not on a value.

A seed row's provenance is its `alias` or `connection_id`, not a family tag. The seed path accepts shapes that have no source family.

### `import_id` and `source_origin`

Every batch, regardless of source, registers an `import_id` in `app.import_log` and stamps it on every row it produced. That id is the unit of `moneybin import revert`.

`source_origin` is a finer-grained tag scoped beneath `source_type`:

| Source | `source_origin` value |
|---|---|
| OFX | Institution slug (`wells_fargo`, `chase`) |
| Plaid | Plaid item id |
| Tabular | Format name (`tiller`, `mint`) |
| Manual | The literal `'user'` |

## Sign conventions across sources

The canonical rule in `core.fct_transactions` is **negative = expense, positive = income**. Each source arrives with its own convention. The transform that lands it in `core` enforces the canonical sign. Do not flip anywhere else.

| Source | Source-side convention | Where the canonical sign is enforced |
|---|---|---|
| `tiller` | `negative_is_expense` (already canonical) | No flip; pass-through in `prep.stg_tabular__transactions` |
| `mint` | `sign_from_type` (unsigned `Amount`; `Transaction Type` says `debit` or `credit`) | Signed in tabular transforms (`src/moneybin/extractors/tabular/transforms.py`) |
| `ynab` | `split_debit_credit` (separate Outflow + Inflow columns) | Merged into one signed `amount` in tabular transforms (`src/moneybin/extractors/tabular/transforms.py`) |
| OFX | `negative_is_expense` (OFX native) | No flip |
| PDF | Derived per document: `negative_is_expense` (bank statements) or `negative_is_income` (credit-card charges post positive, payments negative) | Detected during recipe derivation. A `negative_is_income` recipe requires human ratification before it writes, never applied silently; see [PDF sign convention](#pdf-sign-convention) |
| Plaid | `positive_is_expense` (Plaid native) | Flipped in `prep.stg_plaid__transactions` |
| Manual | `negative_is_expense` (enforced at write) | No flip |

## Currency across sources

Every source (tabular, OFX `<CURDEF>`, Plaid, manual) captures its own currency end-to-end rather than defaulting the unknown case to USD.

- **Parsing.** The tabular `currency` column is parsed when present. Header aliases such as `currency` and `ccy` map it into `raw.tabular_transactions.currency`.
- **Core.** The value is carried through to `core.fct_transactions.currency_code`. A row without one inherits `core.dim_accounts.currency_code`, which starts as the profile's home currency, if one is set, when the file names none.
- **Reports** sub-total each currency separately rather than adding the raw numbers.
- **Diagnostics.** `moneybin system doctor` reports a [MoneyBin profile](../guides/profiles.md) holding more than one currency.

### Display conversion

Conversion is a presentation step, not a change to the stored data. No converted amount is written anywhere; `raw.*` and `core.*` keep the currency the source stated.

To convert, set `moneybin profile set home_currency <ISO 4217>`, or pass `--display-currency` per call. Five reports then return converted figures, because their rows each carry one date to price on:

- the three net-worth reports
- balance drift
- large transactions

Most other reports stay segmented per currency. Realized FX instead retains disposed amounts in their foreign currency. Alongside them it shows historical proceeds, basis, fees, and gain/loss in Home currency.

`moneybin refresh` caches direct rates for the home currency and declared display targets. An undeclared target falls back to per-currency segmentation until its own rates are stored.

### No conversion inside `core.*`

`core.fct_balances_daily` drops a transaction denominated in anything but the balance's own currency rather than converting it. That movement resurfaces as `reconciliation_delta` drift instead.

## Account-type normalization

`core.dim_accounts.account_type` normalizes every source's native spelling to one five-value vocabulary: `depository`, `credit`, `loan`, `investment`, `other`. The mapping is `seeds.account_type_map` (`src/moneybin/sqlmesh/models/seeds/account_type_map.csv`, 19 rows).

- **Raw tables keep the source's own spelling.** Examples are OFX `CHECKING`/`CREDITLINE`, Plaid `depository`/`credit`, and the PDF importer's `credit`.
- **Staging normalizes.** The three `stg_*__accounts` staging views apply the shared map before `core` sees a value.
- **An unrecognized spelling resolves to `NULL`,** never a guessed type. A later, stronger source can still supply the real value on merge.

Finer detail survives in `account_subtype`. Its values include `checking`, `savings`, `money market`, `cd`, `cash management`, `line of credit`, `credit card`, `mortgage`, `student`, and `brokerage`. Plaid's own subtype wins over the registry's when both are present.

## Tabular formats

One pipeline with file-type-driven dispatch handles CSV, TSV, Excel (`.xlsx`/`.xls`), Parquet, and Feather. All land in `raw.tabular_transactions` via the smart importer. `.txt` and `.dat` are accepted as CSV.

### Format detection: order of operations

An explicit `--format` wins, then a header match against a known format, then column mapping. Each step short-circuits on success.

1. **Explicit `--format <name>` lookup.** If supplied, the name is resolved against the merged format set (built-ins + user-saved). An unknown name raises `ValueError`. This step skips header detection entirely.
2. **File-format detection** (`src/moneybin/extractors/tabular/format_detector.py`).
    - **File type** comes from extension + magic bytes (CSV / TSV / Excel / Parquet / Feather).
    - **Encoding** is detected from BOM, then UTF-8 try, then `charset-normalizer` fallback.
    - **Delimiter** for text formats is detected by per-line counting of `,`, `\t`, `|`, `;`. The highest mean / lowest variance wins.
3. **Header-signature match.** Once the file is read, headers are matched against every format in `merge_formats(builtins, user_formats)` (`src/moneybin/extractors/tabular/formats.py`).
    - **First match wins.** Iteration order is `dict` insertion order: built-ins first (sorted alphabetically by filename), then user-saved formats.
    - **User-saved formats override built-ins** on name collision (`merge_formats`).
    - **Matching is case-insensitive subset** (`matches_headers`). Every header in the profile's signature must appear in the file's headers; extra columns are tolerated.
4. **Column-mapper fallback.** When no format matched, `map_columns()` runs (`src/moneybin/extractors/tabular/column_mapper.py`).
    - It first attempts header-alias matching against a ~100-entry alias dictionary (`field_aliases.py`).
    - It then tries content-based discovery, using sample-row analysis, for any unmapped required field (date, amount, description).
5. **Confidence assignment** (`_assign_confidence`):
    - `high` — `transaction_date`, `amount` (or `debit_amount`+`credit_amount`), and `description` all matched via header alias, with a detected date format.
    - `medium` — all three required fields mapped, but at least one came from content-based discovery, or date format is unresolved.
    - `low` — any required field is missing. Raises `ValueError`; the import does not proceed.
6. **Format persistence.** An accepted detected mapping is saved as a user format in `app.tabular_formats`, keyed by header signature. Subsequent files of the same shape skip to step 3 (first-match success).

`ImportService._import_tabular_file` executes this order (`src/moneybin/services/import_service.py`).

### Unattended imports and `--yes`

`--yes` means "do not ask". It accepts no column mapping or account match on your behalf. These still stop the import and wait for you:

- a first-time column mapping
- an account in the file that resembles one you already have
- an inferred sign convention that would invert every amount

To automate against an unknown export shape:

1. Run one interactive import to save the format profile and settle the account.
2. Re-run with `--yes` against subsequent files.

### Adding a format profile

A format profile describes one file layout: its headers, column mapping, date and number formats, and sign convention. Add one in either of two ways:

- **Built-in format profiles** require a YAML file in `src/moneybin/data/tabular_formats/`.
- **User formats** are populated only by interactive smart-import acceptance. Manage them with `moneybin import formats list / show / delete`.

There is no public API to register a format from outside the repo.

### Locale and encoding

| Knob | Default | Override flag | Behavior |
|---|---|---|---|
| Encoding | Auto: BOM (`utf-8-sig`, `utf-16-le`, `utf-16-be`) → UTF-8 try → `charset-normalizer` best guess → fall back to `utf-8` | `--encoding <name>` | Accepts any Python codec name (`utf-8`, `latin-1`, `cp1252`, `utf-16`, …). |
| Delimiter | Auto: scan first 20 lines, pick highest mean / lowest variance from `,`, `\t`, `|`, `;` | `--delimiter <char>` | Forces the delimiter; `file_type` is re-mapped (`\t` → `tsv`, etc.). |
| Date format | Per-format `date_format` (strptime pattern); for smart-detected formats, inferred from sample values | `--date-format <strptime>` | Single explicit format for the whole file. |
| Number format | Per-format `number_format`; smart-detected from amount samples | `--number-format {us\|european\|swiss_french\|zero_decimal}` | `us` = `.` decimal, `,` thousands. `european` = `,` decimal, `.` thousands. `swiss_french` = `.` decimal, `'` thousands. `zero_decimal` = integer-only (no decimal separator). |
| Sign convention | Per-format or inferred | `--sign {negative_is_expense\|negative_is_income\|split_debit_credit}` | Overrides detection. |
| Excel sheet | Largest sheet | `--sheet <name>` | Explicit sheet by name. |

### Built-in format profiles

Three named format profiles ship: `tiller`, `mint`, and `ynab`. Each is a file at `src/moneybin/data/tabular_formats/<name>.yaml` and matches first-import autodetection without needing `--format`.

Each profile lists `field_mapping` (source-column → canonical field). Anything in `header_signature` but **not** in `field_mapping` is read off the row but not persisted. Those are the "fields dropped" entries.

Every other layout, including Maybe / Sure, goes through the column-mapper fallback above.

#### `tiller`

- **Required columns:** `Date`, `Description`, `Category`, `Amount`, `Account`, `Account #`, `Institution`, `Transaction ID`.
- **Fields preserved → `raw.tabular_transactions`:**

  | Source column | Canonical field |
  |---|---|
  | `Date` | `transaction_date` |
  | `Description` | `description` |
  | `Full Description` | `memo` |
  | `Category` | `category` |
  | `Amount` | `amount` |
  | `Account` | account name (matched to `dim_accounts`) |
  | `Account #` | account number (masked) |
  | `Institution` | institution name |
  | `Transaction ID` | `source_transaction_id` |

  `Full Description` is not a required column; it fills `memo` when present.
- **Fields dropped:** none — every column in the signature is mapped.
- **Notes:** Date `%m/%d/%Y`, US number format, sign `negative_is_expense`. Multi-account file (`multi_account: true`) — one file carries rows for every account on the sheet.

#### `mint`

- **Required columns:** `Date`, `Description`, `Original Description`, `Amount`, `Transaction Type`, `Category`, `Account Name`, `Labels`, `Notes`.
- **Fields preserved → `raw.tabular_transactions`:**

  | Source column | Canonical field |
  |---|---|
  | `Date` | `transaction_date` |
  | `Description` | `description` |
  | `Original Description` | `memo` |
  | `Amount` | `amount` |
  | `Transaction Type` | `transaction_type` |
  | `Category` | `category` |
  | `Account Name` | account name |
- **Fields dropped:** `Labels`, `Notes` — Mint's user-applied labels and the Notes column are read but not persisted on this profile. To preserve them, post-import use `moneybin transactions tags add` / `transactions notes add`.
- **Notes:** Date `%m/%d/%Y`, US number format, sign `sign_from_type`: debit rows land negative, credit rows positive, and a row with any other type is rejected. Multi-account. Format is preserved by every Mint-successor tool that offered a "bring your history" path.

#### `ynab`

- **Required columns:** `Account`, `Flag`, `Date`, `Payee`, `Category Group/Category`, `Category Group`, `Category`, `Memo`, `Outflow`, `Inflow`, `Cleared`.
- **Fields preserved → `raw.tabular_transactions`:**

  | Source column | Canonical field |
  |---|---|
  | `Date` | `transaction_date` |
  | `Payee` | `description` |
  | `Account` | account name |
  | `Category Group/Category` | `category` |
  | `Outflow` | debit side (merged via `split_debit_credit`) |
  | `Inflow` | credit side |
  | `Memo` | `memo` |
  | `Cleared` | `status` |
- **Fields dropped:** `Flag`, `Category Group`, `Category` (the un-prefixed columns are dropped in favor of the combined `Category Group/Category` field).
- **Notes:** Date `%m/%d/%Y`, sign `split_debit_credit`. Multi-account. YNAB envelope state — budgeted-but-unspent, Age of Money, scheduled transactions — does NOT survive; only posted-transaction history lands. Export path: Budget → Export budget data → unzip → `Register.csv`.

### Per-file overrides

These flags apply to tabular files; `--account` and `--sign` also work on PDF statements. On tabular files they combine with named format profiles (override only the named flag) or with smart-detected files:

- **Account:** `--new-account`, `--account`
- **Mapping:** `--format`, `--override field=column` (repeatable)
- **Parsing:** `--sign`, `--number-format`, `--date-format`, `--sheet`, `--encoding`, `--delimiter`
- **Limits:** `--no-row-limit`, `--no-size-limit`

For example, `--override transaction_date=Date --override amount=Amount` maps two columns. For every flag, see the generated [`moneybin import` reference](cli/import.md).

## OFX / QFX / QBO

One extractor covers three formats: Open Financial Exchange and its Quicken (QFX) and QuickBooks (QBO) variants. The OFX extractor reads both SGML and XML payloads and tolerates single-line headers. Implementation: `src/moneybin/extractors/ofx/extractor.py`.

**Fields parsed from each `<STMTTRN>`:**

| OFX element | Canonical field on `raw.ofx_transactions` |
|---|---|
| `<FITID>` | `source_transaction_id` |
| `<TRNTYPE>` | `transaction_type` (e.g. `DEBIT`, `CREDIT`, `CHECK`, `XFER`) |
| `<DTPOSTED>` | `date_posted` |
| `<TRNAMT>` | `amount` (signed; OFX uses negative-is-expense natively) |
| `<NAME>` / `<PAYEE>` | `payee` |
| `<MEMO>` | `memo` |
| `<CHECKNUM>` | `check_number` |

**Account-level fields parsed**, landed in `raw.ofx_accounts`:

- `source_account_key`
- `routing_number`
- `account_type` — raw OFX spelling (e.g. `CHECKING`, `SAVINGS`, `CREDITCARD`), normalized in `core.dim_accounts` per [Account-type normalization](#account-type-normalization)
- `currency_code` (from `<CURDEF>`)
- `institution_org` / `institution_fid` (from the institution fields `<FI><ORG>` / `<FI><FID>`)

**Balance fields**, landed in `raw.ofx_balances`: statement `start_date` / `end_date`, `ledger_balance`, `available_balance`, `balance_date`, `currency_code`.

**Description cleanup.** `<NAME>` and `<MEMO>` are HTML-entity-decoded at extraction. Banks that double-escape are unwound via a bounded triple-pass `html.unescape` loop.

### Institution resolution

Each OFX file yields both an institution slug, used for identity, and a display name. The two resolve independently (`src/moneybin/extractors/institution_resolution.py`).

**The slug** becomes `source_origin`, an input to the transaction-id content hash. It resolves through a chain:

1. `<FI><ORG>`, snake-cased.
2. `<FI><FID>` lookup in `seeds.institutions` (5 rows: Chase, Citi, Bank of America, Wells Fargo, U.S. Bank).
3. Filename regex (`wells_fargo`, `chase`, `bank_of_america`, `citi`, `us_bank`, `capital_one`, `discover`, `amex`).
4. `--institution` override, consulted only when steps 1–3 yield nothing.
5. Interactive prompt.
6. `InstitutionResolutionError`.

`<ORG>` wins whenever a bank publishes one, so most banks' slugs never reach the registry step. Chase resolves to `b1`, not `chase`, since Chase's `<ORG>` is `B1`.

**The display name** is `core.dim_accounts.institution_name`. It joins `seeds.institutions` on `<FI><FID>` directly, independent of which step produced the slug. This join turns Chase's opaque `<ORG>` code `B1` into "Chase" for display. It does not touch `source_origin` or transaction-id identity.

## PDF statements

PDF ingestion is generic, not a per-institution parser. One extractor drives every PDF through a three-rung ladder and reuses the tabular pipeline once a document becomes rows. Implementation: `src/moneybin/extractors/pdf/`.

### How a PDF is extracted

MoneyBin tries a saved recipe first, then derives one itself, then asks the driving agent for one.

- **Recipe:** the extraction rules for one statement layout, such as where the transaction table starts, the pattern for each field, date format, and sign convention.
- **Driving agent:** the AI client running the import.

The three rungs:

1. **Deterministic replay.** A layout-fingerprint match against `app.pdf_formats` replays its saved recipe, with no LLM involvement.
2. **Deterministic auto-derive.** When no fingerprint matches, `derive_recipe` reconstructs the transaction table.
    - It reads pdfplumber's ruled tables. When the statement draws no ruling lines, it falls back to whitespace-column reconstruction from raw text lines.
    - A confidence threshold gates whether the derived recipe saves and runs, or escalates.
3. **Bridge escalation.** The deterministic rung can fail on a transaction-shaped document (`transaction_table_underivable`). That document is surfaced to the driving agent, which proposes a recipe. A `smart_import_parse` audit-log row records the hand-off every time.

The rungs live in `routing.py`, `auto_derive.py`, and `bridge.py`.

`front_end` records which extractor produced the recipe. Every row written today reads `pdfplumber`, the only front end wired up. No camelot or vision path writes this field yet.

**Scanned PDFs are declined.** A scanned or image-only PDF with no text layer returns `import_pdf_no_text_layer` instead of attempting extraction. No vision/OCR backend runs today.

### Routing outcomes

Transactions are gated by a ±1¢ reconciliation check (statement balance math, row count) before they load. Each document takes one of three outcomes:

| Outcome | Condition | Where it lands |
|---|---|---|
| [Transactions](#transaction-shaped-documents) | Transaction-shaped, reconciles | `raw.tabular_transactions`, `source_type='pdf'` |
| [Seed](#documents-that-are-not-statements) | Not a statement, and has at least one table | `raw.pdf_seeds` (JSON) + auto-generated `raw.pdf_<alias>` typed view |
| [Failure](#statements-moneybin-cannot-read) | A statement MoneyBin cannot read | Nowhere. Zero rows, and one `failed` row in `app.import_log` |

The opening and closing balances that check uses keep their printed sign:

- A minus sign or parentheses means negative.
- `CR` is negative under `negative_is_income` and positive otherwise; `DR` is the reverse.
- A balance whose sign cannot be read is treated as missing, not as positive.

#### Transaction-shaped documents

These rows use the same categorization / reports pipeline as every other tabular source. The statement's opening and closing balances land in `raw.pdf_balances`.

A complete account number with a validated routing number can match an account automatically. Weaker evidence is shown for review. [Account matching](account-matching.md#full-account-numbers) explains the mechanism.

The account resolver uses an opaque document-content native key under an issuer-independent origin. It treats three kinds of evidence differently:

- **A complete identifier.** An identifier proven complete is retained only as a validated-routing-scoped encrypted `full_number` ref. It may auto-adopt. Partial or unscoped statements never become strong keys.
- **Supporting evidence.** Issuer, last four, labelled name/product, and incoming-ledger overlap support candidate review. Currency constrains that overlap, while balances remain reconciliation evidence.
- **Legacy links.** Existing links made under the legacy issuer-plus-last-four derivation are shown alongside current candidates, not silently adopted.

#### Documents that are not statements

A PDF that is not a statement lands in `raw.pdf_seeds` with a typed view, and adds no transactions. This outcome is the catch-all. It applies on `no_transaction_table`, with no credit-card disclosures, no transaction header, and at least one table.

- **View name.** The alias is derived from the file stem (`extractors.pdf.fingerprint.file_alias`). There is no `--alias` flag on `import files`; rename the file to change the view name.
- **Scope.** The data does not participate in matching, categorization, or `reports.*`.
- **Reading it.** Use `moneybin db query` / `db shell`, `moneybin sql query`, or the `sql_query` MCP tool.
- **Privacy.** Nothing in the view is masked. The MCP tool refuses it until the person has remembered PDF consent for that AI app. See [`sql_query` rules](../guides/sql-access.md#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli).

Out of scope today:

- **Brokerage positions/holdings PDFs** route to seed. No core investments table reads `raw.pdf_seeds`.
- **Tax forms** are not extracted: no W-2, 1040, 1099-INT/DIV/B, K-1, or state-form parser exists. A text-layer tax PDF lands in `raw.pdf_seeds` rather than a tax-shaped table.

#### Statements MoneyBin cannot read

A statement that reaches any other routing reason fails with `import_pdf_needs_help`, or `needs_extraction` in the inbox. It is never stored as tables.

Other PDF failures carry their own codes, listed under [Failure modes](#failure-modes):

- `import_pdf_no_text_layer`: a scanned or image-only PDF.
- `import_pdf_no_tables`: not a statement, and no table to store.
- `ai_assistance_required`: an agent-driven import of a layout AI help could read.

### PDF sign convention

A bank statement usually uses `negative_is_expense`. On a card statement with `negative_is_income`, charges print positive and payments negative.

Review the proposed inversion before approving it through [MCP](../guides/data-import.md#approving-import-signs-over-mcp) or the CLI. The CLI command depends on who proposed the recipe:

- **Deterministic recipe:** `moneybin import files <file> --confirm`.
- **Recipe proposed by the driving agent:** `moneybin import confirm <file> --bridge-response <response>.json --confirm`. The JSON file holds the agent's `{recipe, rows}` response; see [`import confirm`](cli/import.md#moneybin-import-confirm).

Only a person can override the proposal with `--sign` on the CLI.

A PDF sign question can also be answered with `moneybin import confirm <file> --accept --sign <convention>`. Once the layout is saved, MoneyBin [retries the other inbox files waiting on it](../guides/data-import.md#import-the-other-statements-waiting-on-a-pdf-layout).

### Reverting and re-importing a PDF

Every PDF import gets an `import_id` in `app.import_log`, identical to tabular and OFX. `moneybin import revert` undoes it.

Re-importing the same bytes loads nothing and opens no batch, as for tabular and OFX files. With `--force`, a repeat from the same path opens a second batch and adds no transaction rows.

The two outcomes that load rows identify them differently:

- **A transaction-shaped row hashes its content:** statement period, date, raw amount or debit/credit, description, and account.
    - The hash deliberately excludes page and row position, so re-running a recipe that reorders rows does not change transaction IDs.
    - Two genuinely identical rows survive because a collision appends an occurrence index.
- **A seed row is position-aware.** It hashes `alias|<doc_key>|p<page>r<row_index>|content`, which preserves duplicate cells within a page.

## Plaid sync

Link an institution before the first pull: see [Live banking sync](../guides/data-import.md#live-banking-sync-plaid).

Live banking sync is brokered through `moneybin-sync`. The client never talks to Plaid directly. It talks to the moneybin-sync API, which holds the Plaid integration as an implementation detail.

Implementation: `src/moneybin/extractors/plaid/extractor.py`, `src/moneybin/services/sync_service.py`, `src/moneybin/connectors/sync_client.py`.

### What each sync pulls

#### Accounts

`raw.plaid_accounts` holds `source_account_key`, `persistent_account_id`, `account_type`, `account_subtype`, `institution_name`, `name`, `official_name`, and `mask` (last-4).

`persistent_account_id` is the id that survives a relink where Plaid's `account_id` does not. Plaid populates it only for depository accounts at institutions using tokenized account numbers (Chase, PNC, US Bank). It is NULL elsewhere, and on every row synced before MoneyBin captured it.

#### Transactions

`raw.plaid_transactions` holds `transaction_id`, `source_account_key`, `transaction_date`, `amount`, `description`, `merchant_name`, `category`, `pending`, and `iso_currency_code`.

- **Currency.** Transactions carry the ISO field only. `unofficial_currency_code` is captured for balances, securities, investment transactions, and holdings, but not here.
- **Sign.** `raw.plaid_transactions.amount` preserves Plaid's native convention (positive = expense). The flip happens exactly once, in `prep.stg_plaid__transactions`, so downstream `core.*` rows match the canonical MoneyBin convention (negative = expense).
- **Removals.** Plaid's incremental sync emits a separate `removed_transactions` list. Corresponding rows are deleted from `raw.plaid_transactions` and surfaced as `transactions_removed` in the `PullResult`.

#### Balances

`raw.plaid_balances` holds `source_account_key`, `balance_date`, `current_balance`, `available_balance`, `balance_limit`, `margin_loan_amount`, `iso_currency_code` / `unofficial_currency_code`, and `last_updated_datetime`.

- **`balance_limit`** is the wire's `limit`, a SQL reserved word. It holds the institution-reported credit or overdraft limit, distinct from the user-asserted `app.account_settings.credit_limit`.
- **`margin_loan_amount`** is populated on investment accounts only. `core.fct_balances` subtracts it because Plaid reports `current_balance` as the gross value of assets.

### Account-type coverage

| Plaid account type | Status in core pipeline |
|---|---|
| Cash (`depository`: checking, savings) | First-class — flows into `core.fct_transactions` and `core.dim_accounts` |
| Credit cards (`credit`) | First-class |
| Investments (`investment`, `brokerage`) | First-class — see [Investments](#investments) |
| Loans / mortgages (`loan`) | Rows land if exposed; no first-class treatment |
| HSA (`depository.hsa`) | Rows land if exposed; no first-class treatment |

### Incremental sync

Plaid uses cursor-based incremental sync. Each `sync pull` resumes from the last cursor stored server-side. `--force` resets the cursor and re-fetches full history; cross-source dedup collapses the overlap downstream.

The cursor covers transactions only. Balances are point-in-time snapshots with no cursor, so a pull writes the current `balance_date` and never revises an earlier one.

### Investments

A Plaid investment/brokerage account pulls six entities beyond the depository/credit set above, all captured through the same `sync pull`. Each one has a raw table:

| Entity | Raw table |
|---|---|
| [Securities](#securities) | `raw.plaid_securities` |
| [Security prices](#security-prices) | `raw.security_prices` |
| [Investment transactions](#investment-transactions) | `raw.plaid_investment_transactions` |
| [Holdings](#holdings) | `raw.plaid_investment_holdings` |
| [Holding lots](#holding-lots) | `raw.plaid_investment_holding_lots` |
| [Holdings snapshots](#holdings-snapshots) | `raw.plaid_investment_holdings_snapshots` |

Landing tables: `core.dim_securities`, `core.fct_investment_transactions`, `core.fct_investment_lots`, `core.fct_realized_gains`, `core.dim_holdings`. Cost basis is implemented with four methods: FIFO, HIFO, specific-identification, and average-cost.

Securities resolve to canonical identity through `app.security_links`, with the same accept/decide pattern as account linking. An unresolved security's rows carry `NULL` `security_id` rather than the raw provider id. An unbound security can't silently masquerade as canonical.

#### Securities

`raw.plaid_securities` holds `security_id`, `ticker_symbol`, `market_identifier_code`, `security_name`, `security_type`, `close_price`, `close_price_as_of`, and `iso_currency_code` / `unofficial_currency_code`.

Rows are upserted in place, keyed `(security_id, source_origin)`. There is one row per security **per connected institution**, each overwritten on that connection's next pull.

Count securities in `core.dim_securities`, not here. A security you hold at two connected brokerages is two raw rows; `SecurityResolver` merges them when resolving `core.dim_securities`.

#### Security prices

`raw.security_prices` holds the security-level close captured alongside every securities upsert. It is append-only.

Its key is `(source_type, source_origin, provider_security_key, price_date, quote_currency)`. The currency is part of the key, so the same security and date can carry one close per quote currency.

`core.fct_security_prices` resolves one close per security/date/currency. `core.dim_holdings` uses it to price a position through three columns:

- `market_value`
- `unrealized_gain`
- `valuation_status` — `valued` / `carried_forward` / `unpriced` / `withheld`

Values are null rather than zero when a price can't be trusted.

#### Investment transactions

`raw.plaid_investment_transactions` holds:

- `investment_transaction_id`, `source_account_key`, `security_id`, `transaction_date`
- `quantity`, `amount`, `price`, `fees`, `iso_currency_code` / `unofficial_currency_code`
- Plaid's own `investment_transaction_type` / `investment_transaction_subtype`

`prep.stg_plaid__investment_transactions` does two things:

- **Maps the taxonomy.** Plaid's ~6 types × ~48 subtypes map onto MoneyBin's closed 14-value ledger vocabulary (`buy`, `sell`, `dividend`, `fee`, `split`, `transfer_in`, …).
- **Flips the amount sign** (Plaid: positive = cash out). This is the only place that flip happens.

A row the taxonomy can't map lands with `ledger_include=FALSE` and a `review_reason` instead of guessing.

#### Holdings

`raw.plaid_investment_holdings` holds:

- `source_account_key`, `security_id`, `holdings_date`
- `institution_price`, `institution_price_as_of`, `institution_value`
- `cost_basis`, `quantity`, `iso_currency_code` / `unofficial_currency_code`
- `vested_quantity`, `vested_value`

Aggregating this table across pulls double-counts positions, because every pull retains its own full snapshot rather than overwriting the previous one. Read `core.dim_holdings` for current holdings, or restrict to the newest `source_file` per `source_origin`.

The key is `(source_account_key, security_id, source_origin, source_file)`: one row per position per connection **per snapshot**. `source_file` (`sync_{job_id}`) is the snapshot identity.

#### Holding lots

`raw.plaid_investment_holding_lots` holds per-lot detail inside a holding when the institution reports lot-level tax data. Its fields are `institution_lot_id`, `original_purchase_datetime`, `quantity`, `purchase_price`, `cost_basis`, `current_value`, and `position_type`.

The key is `(source_account_key, security_id, source_origin, lot_index, source_file)`. Lots are snapshot-retained on the same terms as holdings, so the same newest-snapshot restriction applies.

#### Holdings snapshots

`raw.plaid_investment_holdings_snapshots` holds one row per (item, holdings pull). The row is the receipt that the pull happened and what it returned (`holdings_date`, `holdings_count`). It is written whether or not any holdings rows were.

`core.dim_holdings` reads the newest snapshot, not the presence of holdings rows, to decide "as of when." A fully liquidated brokerage account writes zero holdings but still writes its snapshot. The newest-snapshot join (not a row scan) is what correctly shows an emptied account holding nothing.

## Google Sheets and SimpleFIN

Both connections are documented in their guides, not on this page:

- **Google Sheets** re-pulls connected sheets on every full `moneybin refresh`, except connections that need your action, such as an expired sign-in. Setup, adapters, and landing tables: [Connect a Google Sheet](../guides/connect-gsheet.md).
- **SimpleFIN** syncs through `moneybin-sync` with your own SimpleFIN Bridge subscription. Setup, account review, and what Early Access still requires: [SimpleFIN sync](../guides/data-import.md#simplefin-sync).

## Manual entry

Use `moneybin transactions create` for cash, gifts, reimbursements, and anything else that doesn't come from a file or sync. Each call creates one row. For bulk entry, build a CSV and run it through `moneybin import files` instead.

The command is backed by `src/moneybin/services/transaction_service.py` and lands in `raw.manual_transactions` (`src/moneybin/sql/schema/raw_manual_transactions.sql`).

**Accepted fields:**

| Field | Required | Notes |
|---|---|---|
| `transaction_date` | yes | ISO date or any parseable form. |
| `amount` | yes | Signed `Decimal`; negative = expense. Non-zero. |
| `description` | yes | Free text; non-empty. |
| `account_name` (or `account_id`) | yes | Must resolve to an existing `core.dim_accounts` row. |
| `merchant_name` | no | Resolved against `core.dim_merchants` on the next pipeline pass. |
| `memo` | no | Free text. |
| `category`, `subcategory` | no | If supplied, written to `app.transaction_categories` (NOT to the raw row — categories live on the app layer for every source). |
| `payment_channel` | no | `in_store` / `online` / `other`. |
| `transaction_type` | no | Free-text type code. |
| `check_number` | no | Free text. |
| `currency_code` | no | Written only when `--currency` is passed. Omitted, the row inherits `core.dim_accounts.currency_code` in `core.fct_transactions`; no literal default is applied. |

**Resulting raw row** (`raw.manual_transactions`):

```text
source_transaction_id = 'manual_' || <12-hex UUID4>
source_type           = 'manual'
source_origin         = 'user'
import_id             = <new app.import_log row>
account_id            = <resolved from dim_accounts>
transaction_date, amount, description, merchant_name, memo,
payment_channel, transaction_type, check_number,
currency_code         = <as supplied, else NULL>
category, subcategory = NULL  -- categories always live in app.transaction_categories
created_by            = 'cli' | 'mcp'
```

`created_by` is hardcoded per surface: `'cli'` for `moneybin transactions create`, `'mcp'` for the `transactions_create` MCP tool. No other values are written today. The column is `VARCHAR NOT NULL` to leave room for multi-user identity later.

In `core.fct_transactions` the row appears with `source_type = 'manual'`. It is treated identically to any imported row: same dedup, same matching pipeline, same MCP / CLI access. One CLI call = one batch = one `app.import_log` row.

## Inbox: watched folder

Drop files into the per-profile inbox; `moneybin import inbox` drains them in one batch. Implementation: `src/moneybin/services/inbox_service.py`.

**Layout** (per profile, under `MoneyBinSettings.import_.inbox_root`, default `~/Documents/MoneyBin`):

```text
~/Documents/MoneyBin/<profile>/
├── inbox/             # drop files here
├── processed/YYYY-MM/ # successes move here, dated by drain month
├── failed/YYYY-MM/    # failures move here with a .error.yml sidecar
├── pending/           # files waiting on an answer, with a .pending.yml sidecar
└── .inbox.lock        # advisory flock — prevents concurrent drains per profile
```

**Commands:**

- `moneybin import inbox` (no subcommand) drains pending files via the default callback.
- `moneybin import inbox list` is a dry-run preview of pending files.
- `moneybin import inbox path` prints the active inbox directory.

A file that needs an answer waits in `pending/`. `moneybin import confirm` moves any file type to `processed/` once it imports. `import files` does that only for a PDF imported on its own.

There is no built-in `--watch` mode; cron, `launchd`, or `systemd` is the supported scheduling pattern.

### Drain failures

The drain exits 1 in any of these cases:

- a file failed
- a file awaits confirmation
- the closing refresh failed
- another drain holds the lock

To see which files failed, parse `data.failed` in the `--output json` envelope or check the `failed/` directory.

Each failed file lands in `failed/YYYY-MM/` alongside a `<filename>.error.yml` describing what went wrong. Exception text is length-capped to keep unbounded library messages from leaking sensitive content.

`.inbox.lock` is an advisory `flock`; a crashed drain releases it on process exit.

## JSON output (`--output json`)

Every read-only and write-shaped CLI command supports `--output json` and emits the cross-transport response envelope (`src/moneybin/protocol/envelope.py`):

```json
{
  "status": "ok",
  "summary": {
    "total_count": 1,
    "returned_count": 1,
    "has_more": false,
    "sensitivity": "low",
    "display_currency": "USD"
  },
  "data": { ... },
  "actions": []
}
```

- **`status`** flips to `"error"` and an `error` block is added on classified failure.
- **`summary.degraded` + `summary.degraded_reason`** appear when the response is less than what was asked for. `degraded_reason` names which of two cases applies:
    - a `system status` section could not be read
    - a report's stored column classification is stale
- **`summary.display_currency`** is always emitted. It is `null` when the rows span more than one currency or none is known. In that case, read each row's `currency_code`.

### `import files` data shape

`moneybin import files --output json` returns this `data` block (`src/moneybin/cli/commands/import_cmd.py`):

```json
{
  "total_count": 1,
  "outcome_counts": { "imported": 1 },
  "transforms_applied": true,
  "transforms_duration_seconds": 3.7,
  "files": [
    {
      "path": "/abs/path/statement.ofx",
      "source_type": "ofx",
      "import_id": "8f3a...",
      "outcome": "imported",
      "row_count": 142,
      "row_kind": "transactions",
      "error": null
    }
  ]
}
```

On extractor failure (single-file path), the same envelope shape is emitted with `files[0].outcome` set to the reason the file did not load, and `files[0].error` set to the exception class name (e.g. `"ValueError"`, `"PermissionError"`).

### `sync pull` data shape

`moneybin sync pull --output json` returns the `SyncPullPayload` that the `sync_pull` MCP tool also returns (`src/moneybin/privacy/payloads/sync.py`). It is projected from the internal `PullResult` model:

```json
{
  "job_id": "...",
  "transactions_loaded": 87,
  "accounts_loaded": 4,
  "balances_loaded": 4,
  "transactions_removed": 1,
  "securities_loaded": 12,
  "investment_transactions_loaded": 9,
  "holdings_loaded": 12,
  "holding_lots_loaded": 0,
  "security_prices_loaded": 12,
  "institutions": [
    {
      "provider_item_id": "...",
      "institution_name": "Chase",
      "status": "completed",
      "transaction_count": 87,
      "error": null,
      "error_code": null
    }
  ],
  "transforms_applied": true,
  "transforms_duration_seconds": 2.1,
  "transforms_error": null
}
```

Every `sync` command that emits JSON goes through the same `render_or_json` path as `import files`. The shape above is the `data` block of the envelope, not a bare payload.

**What the counts mean.** The investments fields default to `0` for a non-investment account.

- **New or changed rows:** `accounts_loaded`, `balances_loaded`, `securities_loaded`, and `investment_transactions_loaded` count rows that are new or whose content changed.
- **Snapshot differences:** `holdings_loaded` and `holding_lots_loaded` count positions and lots added, removed, or revalued since that institution's previous snapshot.

Pulling again with nothing new upstream reports `0` for each. A pull on a later day can still count changes when nothing was bought or sold. Each day adds a new balance date per account, and market prices revalue positions.

**Fields omitted above for brevity.** `PullResult` also carries:

- `opening_bootstrap_rows`.
- `investment_source_overlap_accounts` — accounts with both manual and Plaid investment rows. Lots and gains double-count until one source is chosen per account.
- `security_resolution` / `security_resolution_error` — the `app.security_links` resolution sweep run after load.

## Idempotency across sources

Re-importing the same file bytes loads nothing unless you pass `--force`. Every raw table also dedupes on a stable per-row key, so re-importing the same content produces no duplicates, within these limits:

- **Same content, different filename:** forcing it in can add a second raw row, which cross-source dedup in `core` collapses.
- **Manual entries:** each `transactions create` call adds a row, even with identical fields.

Re-importing a corrected file (different content) produces new rows under a new `import_id`.

### Repeated files

Before parsing, every file import looks up the SHA-256 of the raw bytes in `app.import_log`. Bytes a finished batch already holds load nothing and report `already_imported`. An Excel workbook is checked per sheet.

`--force` skips the check: the file is parsed and upserted again under a new batch.

### Dedup keys

| Source | Dedup key on raw table | Mechanism | Notes |
|---|---|---|---|
| Tabular | `(transaction_id, source_account_key, source_file)` | When the source carries a transaction ID column (e.g., Tiller's `Transaction ID`), `transaction_id` is `<source_account_key>:<source_id>`. Otherwise, content hash: `<source_type>_<sha256-of "date\|amount\|description\|source_account_key">[:16]` (`src/moneybin/extractors/tabular/transforms.py`). Loader uses `on_conflict="upsert"`. | Primary key includes `source_file`, so forcing the same content in under a different filename produces a second raw row. Cross-source dedup in `core` collapses these. |
| OFX | `(source_transaction_id, source_account_key, source_file)` | Source-provided `<FITID>`. Loader uses `on_conflict="upsert"`. | Same `source_file` caveat as tabular. |
| PDF (transactions) | Same as Tabular — `(transaction_id, source_account_key, source_file)` | Content hash, `pdf_` prefix (`services/import_service.py::_import_pdf_transactions`), same occurrence-suffix rule as tabular. | Lands in `raw.tabular_transactions` alongside every other tabular source. |
| PDF (seeds) | `(alias, row_hash)` | Position-aware content hash: `pdf_<sha256-of "alias\|<doc_key>\|p<page>r<row_idx>\|json(row)">[:16]` (`extractors/pdf/seed_store.py`). Loader uses `INSERT OR IGNORE`. | Re-imports keep the first import's `import_id`. See [PDF seed row identity](#pdf-seed-row-identity). |
| Plaid | `transaction_id` | Source-provided. Loader upserts in place; Plaid's `removed_transactions` list triggers deletes. | Cursor-driven — incremental by default; `--force` resets and re-fetches. |
| Manual | `source_transaction_id` (`manual_<uuid4>[:12]`) | New ID per `transactions create` call. | A second create call with identical fields creates a new row — there is no content-hash collapse for manual entries. |

### PDF seed row identity

Two components of the seed hash prevent different rows from collapsing to one:

- **Page and row index.** Two genuinely identical rows (same-day, same-amount charges) at different physical positions both survive. A pure content hash would collapse them to one.
- **`<doc_key>`.** This is `_document_key(doc)`, a hash of the document's extracted content. An alias is only a filename stem, so two statements can share one. The document key keeps a row identical in both content and position across them from colliding.

## Failure modes

The CLI exits 1 on a per-source error, with the exception class name visible in `--output json` at `data.files[].error`.

| Source | Exception | Trigger |
|---|---|---|
| Tabular | `ValueError` | Smart-import confidence `low` (date / amount / description not all mapped) |
| Tabular | `ValueError` | Unknown `--format` name |
| Tabular | `ValueError` | Zero data rows |
| Tabular | `ValueError` | Single-account format profile with no `--new-account` / `--account` |
| Tabular | `ValueError` | Unsupported extension |
| Tabular | `ValueError` | Size-limit trip (use `--no-size-limit`) |
| OFX | `ValueError` | Malformed OFX payload or read error (wraps the underlying parser exception). |
| OFX | `InstitutionResolutionError` | Institution chain exhausted with no match and no `--institution` override (non-interactive only). |
| PDF | `UserError` (code `import_pdf_no_text_layer`) | Scanned / image-only PDF with no selectable text layer; no vision backend to fall back to. |
| PDF | `UserError` (code `import_pdf_needs_help`) | A statement MoneyBin could not read. Nothing is imported. An agent-driven import of a layout AI help could read returns `ai_assistance_required` instead. |
| PDF | `UserError` (code `import_pdf_no_tables`) | Not a statement, and no table in the text layer to store. |
| PDF | `typer.BadParameter` (exit 2, `moneybin import confirm`) | `--bridge-response` combined with `--accept`/`--mapping`; or supplied without `--confirm`, since its recipe may invert every amount in the statement. |
| Plaid | `httpx`-shaped errors via `sync_client` | Auth / network / rate-limit failures from moneybin-sync. |
| All | `DatabaseKeyError`, `DatabaseLockError`, `DatabaseNotInitializedError` | Database lifecycle; surfaced with key-recovery guidance. |

## What MoneyBin doesn't ingest today

These sources and conversions are unsupported. See the [roadmap](../roadmap.md) for current sequencing.

- **Beancount / hledger ledger files.** No plain-text-accounting parsers. Workaround: export the source transactions your ledger was built from and import those.
- **Broker / investment statements outside Plaid.** There are no eTrade, Schwab, Fidelity, or Vanguard CSV parsers and no investments-aware PDF routing. A Plaid-linked brokerage account is first-class; see [Investments](#investments).
- **HSA / 401(k) transaction history outside Plaid.** If Plaid exposes the account, raw rows land; otherwise unsupported.
- **FX conversion inside `core.*`.** Every stored amount keeps the currency its source stated. See [Currency across sources](#currency-across-sources).
- **Scanned / image-only PDFs.** A PDF with no text layer is declined outright. Text-layer bank and credit-card statements extract deterministically or through agent-assisted recipe derivation; see [PDF statements](#pdf-statements).
- **Tax forms.** No parsers, including from a text-layer PDF. See [Documents that are not statements](#documents-that-are-not-statements).
- **Direct Monarch / Copilot API pulls.** CSV-only — export from the tool, import the file.
- **Programmatic format-profile registration.** No external registration API. See [Adding a format profile](#adding-a-format-profile).
- **Bulk manual entry.** `moneybin transactions create` is one row per call. For batches, build a CSV.

## Next steps

- [Data import guide](../guides/data-import.md) — import a file with `moneybin import files <path>`, or connect a bank.
- [Data model](data-model.md) — the schema these sources resolve into.
- [Account matching](account-matching.md#full-account-numbers) — how these sources resolve to one canonical account, and which identity signal each format provides.
