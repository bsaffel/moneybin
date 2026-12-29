<!-- Last reviewed: 2026-12-26 -->
# Multi-currency

Set a home currency, and MoneyBin reports your net worth in it once the rates it
needs are stored. Every transaction, balance, and investment event keeps the
currency it arrived in. No report adds currencies into one figure without a
stored rate behind it.

- **Set a home currency** to price the reports whose rows are single dated
  events at read time. Aggregated reports retain a subtotal for each currency.
- **Provider rates** come from Frankfurter's ECB reference series. Your own
  corrections outrank them.
- **Source amounts** are not altered by report-time conversions.

## Where a currency comes from

MoneyBin uses the currency the source states. A tabular file or manual entry
that states none takes the account's currency. A new account from a CSV, Excel, PDF
or Google Sheets import takes your home currency when the source states none, and
the import names it.

| Source | Currency read from |
|---|---|
| OFX / QFX / QBO | the file's `CURDEF` |
| Plaid transactions | `iso_currency_code` |
| Plaid balances and investments | `iso_currency_code`, then the unofficial code when needed |
| CSV, Excel, Parquet, Google Sheets | a `currency` column, else the account's currency |
| Manual transactions or investments | `--currency`, else the account's currency |
| The account | `accounts set <id> --currency`, else what its source reported, else your home currency at the time of the import |

Changing the home currency later leaves existing accounts alone. One with no
currency takes it at its next import.

An account with no currency in that chain is unknown. `moneybin system doctor`
reports it rather than guessing, and lists the affected account ids. Match an id
to its account with `moneybin accounts list --wide`, then set the currency:

```bash
moneybin accounts set '<ACCOUNT>' --currency EUR
```

Replace `<ACCOUNT>` with the account's name, handle, or id, and `EUR` with its
currency. Then run `moneybin refresh` (or `moneybin transform apply`) to rebuild
the canonical account table.

Two currencies on one account are drift. A transaction whose currency differs
from its account stays out of that account's carried balance.

## Follow along with a synthetic profile (optional)

The transcripts in this guide were captured from a fresh, isolated profile with
the `international` persona and seed 42. To build one like it, start with
[MoneyBin installed](getting-started.md#1-install-from-source). Commands use
`uv run` from a source checkout; with
[Homebrew](installing-with-homebrew.md), leave out `uv run`.

Create the profile before generating into it:

```bash
uv run moneybin profile create cli-ux-international --no-init-inbox
uv run moneybin --profile cli-ux-international synthetic generate --persona international --profile cli-ux-international --seed 42
```

The profile contains five accounts in AED, CAD, EUR, GBP, and USD. The capture
generated history from 2024-01-01 through 2025-12-31. The range ends at the
calendar year before the current one, so a run in a later year gives
[different dates](synthetic-data.md#date-range-and-volume) and balances.

The profile started with no home currency, so net worth stayed split by
currency. `reports net-worth-currencies` prints one row per currency and
`reports net-worth-accounts` one row per account:

```console
$ uv run moneybin --profile cli-ux-international reports net-worth-currencies --no-pager
┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
┃ currency_code ┃ balance_date ┃ net_worth ┃ net_worth_home ┃
┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
│ AED           │ 2025-12-27   │ 40,748.33 │              - │
│ CAD           │ 2025-12-27   │ 14,035.34 │              - │
│ EUR           │ 2025-12-27   │ 61,072.11 │              - │
│ GBP           │ 2025-12-27   │  8,786.52 │              - │
│ USD           │ 2025-12-27   │  6,294.20 │              - │
└───────────────┴──────────────┴───────────┴────────────────┘
4 of 13 columns shown — --wide for all

› The single home-currency total: moneybin --profile cli-ux-international reports net-worth
› The account-level breakdown: moneybin --profile cli-ux-international reports net-worth-accounts
› Converted totals; this profile has no usable home currency:
moneybin --profile cli-ux-international profile set home_currency '<CODE>'
$ uv run moneybin --profile cli-ux-international reports net-worth-accounts --no-pager
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name                  ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Barclays checking             │ GBP           │        8,786.52 │                    - │
│ Chase Bank checking …0005     │ USD           │        6,294.20 │                    - │
│ Emirates NBD checking         │ AED           │       40,748.33 │                    - │
│ ING checking …0001            │ EUR           │       61,072.11 │                    - │
│ RBC Royal Bank checking …0003 │ CAD           │       14,035.34 │                    - │
└───────────────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all

› The single home-currency total: moneybin --profile cli-ux-international reports net-worth
› The currency-level breakdown: moneybin --profile cli-ux-international reports net-worth-currencies
› Converted totals; this profile has no usable home currency:
moneybin --profile cli-ux-international profile set home_currency '<CODE>'
```

The `*_home` columns stay `-` until a home currency is set. Replace `<CODE>`
with the home currency you choose. Each hint repeats the
`--profile cli-ux-international` the command was run with.

`moneybin system doctor` reports this state as a warning. The profile is
internally coherent, but it cannot produce one combined figure until it has
rates for the requested conversion. Set a home currency first, then record the
rates; the sections below do both.

## Choose a home currency

Set `home_currency`, which is stored in the profile database:

```console
$ uv run moneybin --profile cli-ux-international profile set home_currency USD
Profile setting saved
Profile:       cli-ux-international
home_currency: USD
```

- **What stays the same:** raw and core amounts are not rewritten.
- **What changes:** the derived FX-accounting tables whose meaning depends on
  the selected home currency are restated.
- **What it defaults:** it becomes the default target for read-time conversion.

Each setting write has an audit row. `moneybin system audit undo <operation_id>`
can reverse one subject to the normal later-write guard: it refuses when a later
operation modified the same rows. `moneybin system audit history` lists recent
operations.

### Request another currency for one report

`--display-currency <CODE>` prices one run of a
[report that converts](#which-reports-convert) into that currency. Omit it, and
the target is the home currency. For refresh to gather rates into a currency
other than home, declare it as a display target first:

```bash
moneybin profile set display_currency_targets EUR,GBP
```

The [reports guide](reports.md#one-display-currency) covers the option in full.

## Get and correct exchange rates

Rates are stored by a refresh, an `fx rate` lookup, or your own corrections.
Reports only read stored rates. `moneybin refresh --step rates` fetches rate series during a write
operation, and the normal refresh command contacts Frankfurter. It fetches one
span for each foreign currency used by the profile, into the home currency and
any declared display-currency target.

An unsupported pair or a missing date remains visible to the report as
incomplete coverage. Coverage is checked at span edges; checking inside a span
is not built yet. A missing interior provider weekday can surface only when a
report needs that date.

The synthetic profile needs no rates refresh until
[When the market was closed](#when-the-market-was-closed). Its figures before
that section use overrides only.

### Correct a rate

`moneybin fx set` records an audited correction for one pair and date. It
outranks a provider value for that date. The following captured value is a
synthetic fixture override, not a provider rate:

```console
$ uv run moneybin --profile cli-ux-international fx set AED USD 2025-12-27 0.27200000 --note 'synthetic transcript fixture'
FX override recorded
Pair:    AED/USD
Date:    2025-12-27
Rate:    0.27200000
Outcome: Recorded 1 AED = 0.27200000 USD on 2025-12-27

$ uv run moneybin --profile cli-ux-international fx list AED USD --since 2025-12-27 --no-pager
Exchange rates
Scope:        AED/USD since 2025-12-27
Stored rates: 1
┏━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━┓
┃ date       ┃       rate ┃ source   ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━┩
│ 2025-12-27 │ 0.27200000 │ override │
└────────────┴────────────┴──────────┘
```

### Look up or withdraw a rate

`fx rate` and `fx list` look up rates. `fx delete` withdraws an override you
recorded with `fx set`.

- **`fx rate`** answers a single pair and date. Its precedence is an override,
  then a cached provider rate, then a live provider fetch that it caches.
- **`fx list`** never fetches.
- **`fx delete <from> <to> <date>`** withdraws one override.

## Read a report in one currency

With every needed rate stored, net worth collapses into one USD figure, and
each currency's row keeps its source currency beside it. The fixture uses four
explicit overrides at its latest report date:

| Pair | Rate |
|---|---|
| EUR/USD | 1.10000000 |
| GBP/USD | 1.25000000 |
| CAD/USD | 0.75000000 |
| AED/USD | 0.27200000 |

[Correct a rate](#correct-a-rate) recorded AED/USD. To follow along, record the
other three:

```bash
uv run moneybin --profile cli-ux-international fx set EUR USD 2025-12-27 1.10000000
uv run moneybin --profile cli-ux-international fx set GBP USD 2025-12-27 1.25000000
uv run moneybin --profile cli-ux-international fx set CAD USD 2025-12-27 0.75000000
```

Net worth is then one USD row, and the currency report has five:

```console
$ uv run moneybin --profile cli-ux-international reports net-worth --from-date 2025-12-27 --to-date 2025-12-27 --no-pager
┏━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ home_currency_code ┃ balance_date ┃ unpriced_currency_count ┃  net_worth ┃
┡━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ USD                │ 2025-12-27   │                       0 │ 106,066.73 │
└────────────────────┴──────────────┴─────────────────────────┴────────────┘
4 of 10 columns shown — --wide for all

› Period-over-period change:
moneybin --profile cli-ux-international reports net-worth --interval monthly
› The currency-level breakdown: moneybin --profile cli-ux-international reports net-worth-currencies
$ uv run moneybin --profile cli-ux-international reports net-worth-currencies --from-date 2025-12-27 --to-date 2025-12-27 --no-pager
┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
┃ currency_code ┃ original_currency_code ┃ balance_date ┃ net_worth ┃ net_worth_home ┃
┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
│ USD           │ AED                    │ 2025-12-27   │ 11,083.55 │      11,083.55 │
│ USD           │ CAD                    │ 2025-12-27   │ 10,526.51 │      10,526.51 │
│ USD           │ EUR                    │ 2025-12-27   │ 67,179.32 │      67,179.32 │
│ USD           │ GBP                    │ 2025-12-27   │ 10,983.15 │      10,983.15 │
│ USD           │ USD                    │ 2025-12-27   │  6,294.20 │       6,294.20 │
└───────────────┴────────────────────────┴──────────────┴───────────┴────────────────┘
5 of 14 columns shown — --wide for all

› The single home-currency total: moneybin --profile cli-ux-international reports net-worth
› The account-level breakdown: moneybin --profile cli-ux-international reports net-worth-accounts
```

The currency report's two-line closing disclosure is trimmed above. It reads
"Converted from AED, CAD, EUR, GBP using 4 stored rates". It points to
`moneybin --profile cli-ux-international fx rate AED USD 2025-12-27` for any one
of them, or `--output json` for all.

`reports net-worth-accounts` takes the same dates and prices each account the
same way.

Investment positions do not count toward net worth; including them is not built
yet. `investments holdings` values them; `reports net-worth` reads balances only.

### Which reports convert

Five reports convert because their rows are dated events:

- the three net-worth reports: `net-worth`, `net-worth-currencies`, and
  `net-worth-accounts`;
- `large-transactions`;
- `balance-drift`.

`cash-flow`, `spending-trend`, `recurring-subscriptions`, and
`merchant-activity` retain `currency_code` in their grouping key. Their totals
remain per currency whatever home currency is set.

### When a rate is missing

If any required rate is missing, a converting report falls back to
per-currency subtotals rather than mixing converted and original values. An
explicitly requested display currency discloses the degradation in text and
`summary.degraded_reason` in JSON.

In `net-worth-currencies`, `net_worth_home` is still filled for each row that has
a rate and stays `-` for the rest. `net_worth` stays in the row's own currency.
[Fix a pair that cannot be priced](#fix-a-pair-that-cannot-be-priced) shows AED
in that state.

### Trace the rates in JSON

`--output json` carries `summary.applied_rates`, including each requested date,
the date actually priced, rate, and source. Every converted row retains
`original_currency_code`. A row of the currency or account report names the
`rate_source` that priced it.

A row on the three net-worth reports carries two units: its own currency, and a
home-currency column beside it (`net_worth_home` and its siblings).
`applied_rates` names each rate's own pair, never which of the two it priced.

`summary.home_currency` closes that. It names the home currency actually priced
into a home-basis column on this response. It is absent when no conversion put
a value in one.

### Net worth over time

`net-worth --interval` gives one home-currency total per period. Net worth over
time is not per currency: the command buckets the single home-currency total.
A bucket whose last day holds an unpriced currency reports no figure. Here the
four overrides cover 2025-12-27 only:

```console
$ uv run moneybin --profile cli-ux-international reports net-worth --interval monthly --from-date 2025-10-01 --to-date 2025-12-31 --no-pager
┏━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ home_currency_code ┃ balance_date ┃ unpriced_currency_count ┃  net_worth ┃ change_abs ┃
┡━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ USD                │ 2025-10-31   │                       4 │          - │          - │
│ USD                │ 2025-11-30   │                       4 │          - │          - │
│ USD                │ 2025-12-27   │                       0 │ 106,066.73 │          - │
└────────────────────┴──────────────┴─────────────────────────┴────────────┴────────────┘
5 of 12 columns shown — --wide for all

! No complete net worth total for 2 of 3 dates shown. On the latest of them, no exchange rate into
USD for AED, CAD, EUR, GBP
Known balances on 2025-11-30, not a total: 39,831.39 AED; 13,572.79 CAD; 58,558.25 EUR; 8,512.59
GBP; 6,056.77 USD
› The missing exchange rates: moneybin --profile cli-ux-international refresh
› The single latest-day total: moneybin --profile cli-ux-international reports net-worth
› The account-level breakdown: moneybin --profile cli-ux-international reports net-worth-accounts
› A recent window — rows return oldest-first, so a row limit keeps the earliest buckets, not the
most recent:
moneybin --profile cli-ux-international reports net-worth --interval monthly --from-date '<YYYY-MM-DD>'
```

Replace `<YYYY-MM-DD>` with the start date of the window you want.

## When the market was closed

A date inside a closure prices at the last rate published before it. ECB
publishes no rate on a weekend or on its holidays. Over Christmas 2025 it
published on Wednesday the 24th and next on Monday the 29th.

Two conditions apply:

- **The provider was asked.** The refresh, or an `fx rate` lookup, must have
  asked about that date and got no rate back for it. The missing day is then a
  closure rather than a day nobody fetched.
- **Stored rates bracket the date.** They must sit on both sides, no more
  than a week apart. They must come from the same provider that answered.

Past the newest stored rate a date stays unpriced.

The transcripts in this section continue the same profile after a live rates
refresh, so the CAD, EUR, and GBP rates are Frankfurter's own. To follow along,
run that refresh first:

```bash
uv run moneybin --profile cli-ux-international refresh --step rates
```

For a date inside a closure, `fx rate` names both days: the one requested and
the earlier one whose rate applied:

```console
$ uv run moneybin --profile cli-ux-international fx rate EUR USD 2025-12-26
FX rate
Pair:           EUR/USD
Applied date:   2025-12-24
Rate:           1.17870000
Source:         frankfurter
Requested date: 2025-12-26
```

### Fix a pair that cannot be priced

A report that still cannot price a pair names it, says whether it is
unsupported or unfetched, and gives the command that fixes it. AED has no ECB
series, so refresh named it unsupported. Boxing Day has no AED override yet:

```console
$ uv run moneybin --profile cli-ux-international reports net-worth-currencies --from-date 2025-12-26 --to-date 2025-12-26 --display-currency USD --no-pager
┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
┃ currency_code ┃ balance_date ┃ net_worth ┃ net_worth_home ┃
┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
│ AED           │ 2025-12-26   │ 40,789.57 │              - │
│ CAD           │ 2025-12-26   │ 14,035.34 │      10,257.59 │
│ EUR           │ 2025-12-26   │ 61,085.01 │      72,000.90 │
│ GBP           │ 2025-12-26   │  8,786.52 │      11,864.44 │
│ USD           │ 2025-12-26   │  6,294.20 │       6,294.20 │
└───────────────┴──────────────┴───────────┴────────────────┘
4 of 13 columns shown — --wide for all

! AED->USD is unsupported: the rate provider publishes no AED rates, so refresh cannot fetch it;
record the rate with 'moneybin fx set AED USD <date> <rate>'

› The single home-currency total: moneybin --profile cli-ux-international reports net-worth
› The account-level breakdown: moneybin --profile cli-ux-international reports net-worth-accounts
```

The command depends on the cause:

- **Unsupported pair:** record the rate with `moneybin fx set`.
- **Unfetched pair:** run `moneybin refresh`. If the display currency is neither
  the home currency nor a declared display target, first add it. The report names
  the `profile set display_currency_targets` command that does.

With the AED rate recorded, every row converts. The closing note counts the
rates that were published before the date they price:

```console
$ uv run moneybin --profile cli-ux-international fx set AED USD 2025-12-26 0.27200000 --note 'synthetic transcript fixture'
FX override recorded
Pair:    AED/USD
Date:    2025-12-26
Rate:    0.27200000
Outcome: Recorded 1 AED = 0.27200000 USD on 2025-12-26
$ uv run moneybin --profile cli-ux-international reports net-worth-currencies --from-date 2025-12-26 --to-date 2025-12-26 --display-currency USD --no-pager
┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
┃ currency_code ┃ original_currency_code ┃ balance_date ┃ net_worth ┃ net_worth_home ┃
┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
│ USD           │ AED                    │ 2025-12-26   │ 11,094.76 │      11,094.76 │
│ USD           │ CAD                    │ 2025-12-26   │ 10,257.59 │      10,257.59 │
│ USD           │ EUR                    │ 2025-12-26   │ 72,000.90 │      72,000.90 │
│ USD           │ GBP                    │ 2025-12-26   │ 11,864.44 │      11,864.44 │
│ USD           │ USD                    │ 2025-12-26   │  6,294.20 │       6,294.20 │
└───────────────┴────────────────────────┴──────────────┴───────────┴────────────────┘
5 of 14 columns shown — --wide for all

Converted from AED, CAD, EUR, GBP using 4 stored rates, 3 published on an earlier day than the date
they price; run 'moneybin --profile cli-ux-international fx rate CAD USD 2025-12-26' for one of
them, or --output json for all

› The single home-currency total: moneybin --profile cli-ux-international reports net-worth
› The account-level breakdown: moneybin --profile cli-ux-international reports net-worth-accounts
```

Under `--output json`, each entry in `summary.applied_rates` carries both
`requested_date` and `rate_date`. The `--wide` column `rate_published_date`
names the publication behind each row's `net_worth_home`.

## Realized FX gain or loss

`moneybin reports realized-fx` shows what gain or loss a deliberate currency
conversion realized. It reports per consumed lot: acquiring a foreign currency
opens a lot, and converting it away consumes from the lots you hold. The
[reports guide](reports.md#realized-fx) covers its columns and filters.

A deliberate statement tie-out is not built yet. The report still needs a
bank-statement expectation checked within $0.01.

## From an AI client

- **Read the home currency** with the `profile` tool.
- **Set it** with `profile_set(home_currency="EUR")`, which writes an audit row.
- **Read a converted report** with
  `reports(report_id="core:net_worth", display_currency="EUR")`. It returns
  applied rates and any degraded reason.

FX writes and provider refresh are CLI-only. The
[MCP tool reference](../reference/mcp-tools.md) lists the agent-facing report
parameters.

## Next steps

- **On your own profile,** run `moneybin profile set home_currency <CODE>`, then
  `moneybin refresh`, then `moneybin reports net-worth`.
- [Reports](reports.md) covers every built-in report and its columns.
- The [multi-currency spec](../specs/multi-currency.md) holds the design and
  the shipped-record boundary.

## About these transcripts

The transcripts were captured from the synthetic profile above. Retained table
and receipt excerpts are from the original captures.
The affected next-step lines were refreshed separately at 100 columns with the
current renderer and report actions, without reopening the profile.

Because the normal refresh command contacts Frankfurter, this guide does not
present a fixture run as a live-provider transcript.

The transcripts in [When the market was closed](#when-the-market-was-closed)
continue the same profile after a live `moneybin refresh --step rates`, captured
2026-10-07. Their CAD, EUR, and GBP rates are Frankfurter's own. The refresh
receipt is omitted.
