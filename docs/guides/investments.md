<!-- Last reviewed: 2026-12-26 -->
# Investments

Record a brokerage account's events once, and MoneyBin works out tax lots, positions, and realized gain or loss from them. The ledger of events is the source of truth. Everything else is derived from it on every refresh, under one of four cost-basis methods. Nothing derived is ever stored as authoritative.

Prices come from five sources:

- the broker's own closes;
- Tiingo;
- CoinGecko;
- the trades you recorded;
- a mark you set by hand.

A position with no usable price says so rather than reporting zero.

This guide adds a brokerage account by hand and records seven events into it, so every number is traceable to a command above it. A brokerage connected through [Plaid sync](data-import.md#live-banking-sync-plaid) lands in the same ledger with no manual step. Everything from [Positions and lots](#positions-and-lots) down applies to both.

## Before you begin

[Install MoneyBin](getting-started.md#1-install-from-source) first. Then, to follow along, build the family demo persona:

```bash
uv run moneybin demo --persona family
```

The demo never touches a real profile. It makes `demo` the active profile and, when another profile was active, prints the command to switch back.

The build ends with a `Demo profile ready` receipt:

| Field | Value |
|---|---|
| Profile and persona | `demo`, `family` |
| Seed | 42 |
| History | 2023-01-01 through 2025-12-31 |
| Accounts saved | 4: two bank accounts and two credit cards, no investments |
| Transactions saved | 2886, of which 2473 categorized |
| Net worth | 420,080.77 |
| Doctor | one warning, because the balances are more than 30 days old |

## Get a brokerage account

An account comes from an import or a sync; there is no `accounts create`. A brokerage you keep by hand starts from its cash-activity export, which every broker offers as a CSV. This one is two deposits:

```text
Date,Description,Amount
2024-01-05,ACH deposit from checking,10000.00
2024-07-01,ACH deposit from checking,5000.00
```

A bare Date, Description, Amount file names no account, so the import stops twice. The first stop confirms the column mapping. The second asks which account the rows belong to. The command below answers both, so you can run it first:

- `--accept` accepts the column mapping.
- `--new-account` names the new account.
- `@0=new` mints it rather than adopting one of the four the demo already has.
- `--account-meta '@0:account_subtype=brokerage'` sets the new account's subtype.

```console
$ uv run moneybin import confirm brokerage-cash.csv --accept --new-account Brokerage --account-binding '@0=new' --account-meta '@0:account_subtype=brokerage'
✓ Import complete
File:         brokerage-cash.csv
Saved:        2 rows
Account:      Brokerage (ec363a17c16f), no currency, so not in your totals
Dates:        2024-01-05 to 2024-07-01
Outcome:      imported, 2 transactions
Import:       7f595b80-31cd-4a33-937e-e854a5910be3
Derived data: Refreshed
› See cash flow for these dates: moneybin reports cash-flow --by account --from-month 2024-01 --to-month 2024-07
› Undo this import: moneybin import revert 7f595b80-31cd-4a33-937e-e854a5910be3
› Set the currency of Brokerage: moneybin accounts set ec363a17c16f --currency '<CODE>'
› Your accounts use USD, and some have none, so totals stay separate. Choose a home currency to convert to: moneybin profile set home_currency '<CODE>'
! Created account: Brokerage (ec363a17c16f), no currency, so not in your totals
   Rename with 'moneybin accounts set <account> --account-name <name>', or set its currency with 'moneybin accounts set <account> --currency <code>'; if it duplicates an account you already have, 'moneybin accounts links run' proposes the merge — and if that proposes nothing, the pair shares no signal, so name it yourself with 'moneybin accounts links run <account> <candidate_account>'.
! Sign convention assumed: negative_is_expense (all amounts appear positive). If expense amounts look wrong, revert it with 'moneybin import revert 7f595b80-31cd-4a33-937e-e854a5910be3' and re-import the file with --sign negative_is_income.
```

The closing `!` line records the assumption the file forced. With no negative amount to read, MoneyBin took `negative_is_expense`. The line names the revert command for the other reading.

Two earlier commands are cut above: the first `import files brokerage-cash.csv`, and the `import confirm brokerage-cash.csv --accept --new-account Brokerage` that raised the account question. Each stops on a confirmation, names the next command, and exits 1. The [data import guide](data-import.md#by-file-format) has the whole ladder.

### Assign the currency

This file carries no currency column and this profile has no home currency, so the account has no currency. `moneybin system doctor` fails `currency_integrity` naming the account rather than assuming USD. Every event recorded into the account would inherit that unknown, and its amounts would sit outside every total.

The confirm already refreshed the derived tables, so assign the currency once. Replace each id in this guide's commands with the one your own run prints. An account's name works in place of its id:

```console
$ uv run moneybin accounts set ec363a17c16f --currency USD
Account settings updated
Account ID:     ec363a17c16f
Updated fields: currency_code
! Reports read this after a rebuild: moneybin refresh --step transform
```

A brokerage that arrives through OFX or Plaid states its currency and skips this. The [multi-currency guide](multi-currency.md#where-a-currency-comes-from) has the resolution order.

## Catalog the securities

For an account you keep by hand, add each security you hold to the catalog. The catalog is yours to maintain by hand; a Plaid sync mints entries into it as it meets new securities.

```console
$ uv run moneybin investments securities add --name "Northwind Industries" --type equity --ticker NWND --exchange NYSE
Security added
Security: 78a2a9e9fc16
$ uv run moneybin investments securities add --name "Broad Market Index ETF" --type etf --ticker BMKT --method average
Security added
Security: 04745acccc8a
$ uv run moneybin investments securities list
Securities
Scope: the catalog
┏━━━━━━━━━━━━━━┳━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━┓
┃ security id  ┃ ticker ┃ name                   ┃ type   ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━┩
│ 04745acccc8a │ BMKT   │ Broad Market Index ETF │ etf    │
│ 78a2a9e9fc16 │ NWND   │ Northwind Industries   │ equity │
└──────────────┴────────┴────────────────────────┴────────┘
```

An entry is keyed on a stable id. Ticker, CUSIP, ISIN, FIGI, and CoinGecko id are attributes, because tickers get reused and crypto has none of the others.

Seven types are accepted: `equity`, `etf`, `mutual_fund`, `bond`, `crypto`, `cash`, `other`.

### Elect a cost-basis method

`--method` elects a cost-basis method for one security. When it is omitted, the account's default applies. The account's default is FIFO until `accounts set --default-cost-basis-method` says otherwise.

`average` cost is accepted for `mutual_fund` and `etf` only, which is where the IRS allows it. [Choose which lots a sale consumes](#choose-which-lots-a-sale-consumes) compares the four methods.

### Change a catalog entry

`securities set <id>` changes any attribute except the type and cash-equivalent status. `--cash-equivalent` exists only on `securities add`, so that flag is fixed at creation.

The required `SECURITY_ID` argument is the literal catalog id only, since this command never invokes the resolver. Every other command below that asks for a security accepts a ticker, CUSIP, ISIN, name, or id.

## Record the ledger

`investments add` writes one event. Seven events, in trade-date order:

```bash
uv run moneybin investments add --account Brokerage --type buy --date 2024-01-08 --security NWND --quantity 100 --price 42.00 --amount -4200.00
uv run moneybin investments add --account Brokerage --type buy --date 2024-03-15 --security NWND --quantity 50 --price 50.00 --amount -2500.00
uv run moneybin investments add --account Brokerage --type buy --date 2024-06-20 --security BMKT --quantity 40 --price 210.00 --amount -8400.00
uv run moneybin investments add --account Brokerage --type dividend --date 2024-09-30 --security NWND --amount 60.00 --subtype qualified
uv run moneybin investments add --account Brokerage --type reinvest --date 2024-12-16 --security BMKT --quantity 1.5 --price 220.00 --amount -330.00 --subtype dividend
uv run moneybin investments add --account Brokerage --type sell --date 2025-02-10 --security NWND --quantity -120 --price 55.00 --amount 6595.00 --fees 5.00
uv run moneybin investments add --account Brokerage --type buy --date 2025-08-01 --security NWND --quantity 30 --price 48.00 --amount -1440.00
```

Each prints `✓ Recorded <id>` with the event's id. The sale's, `62a1c3dd74758bc6`, is used below.

Signs follow the position and the cash:

- **Quantity** is signed with the position: positive for an acquisition, negative for a disposal.
- **Amount** is signed with the cash: negative leaving the account, positive arriving. It includes fees.

### Event types

Fourteen types cover a brokerage statement:

- **Trades:** `buy`, `sell`, `reinvest`.
- **Income:** `dividend`, `interest`, `capital_gain_distribution`.
- **Transfers and cash:** `transfer_in`, `transfer_out`, `deposit`, `withdrawal`.
- **Everything else:** `split`, `fee`, `return_of_capital`, and `other`.

Some events need more than a quantity and an amount:

- **`reinvest`** is the one event that writes two rows, the acquisition and its paired income, so it prints two ids. Income reports sum only income-typed rows, and a reinvested dividend is never counted twice.
- **`transfer_in`** takes the original date in `--acquired` and the original cost in `--basis`, so the holding period travels with the shares.
- **`split`** takes the multiplier in `--quantity`: `2` for 2-for-1, `0.5` for a 1-for-2 reverse.
- **An event in another currency** takes `--currency`, which denominates it in something other than the account's currency.

A merger or spin-off is recorded as a `transfer_out` and `transfer_in` pair carrying the basis; there is no single command for either. Options, margin, short positions, and derivatives are outside the ledger. So are unvested employer shares ([Employer stock](#employer-stock)).

### Rebuild the derived tables

Run `moneybin refresh` after recording events to rebuild lots, holdings, and gains. All three are derived from the ledger, the only authored surface:

```console
$ uv run moneybin refresh --step transform
Applying reports
✓ Refresh complete
Outcome:          Requested refresh steps completed
investment_match: Investment matching: 0 unique, 0 competing, 0 stale, 0 suppressed
transform:        Transforms: rebuilt
$ uv run moneybin investments list
┏━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━┓
┃ date       ┃ type     ┃ security ┃        quantity ┃    amount ┃ currency ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━┩
│ 2024-01-08 │ buy      │ NWND     │  100.0000000000 │ −4,200.00 │ USD      │
│ 2024-03-15 │ buy      │ NWND     │   50.0000000000 │ −2,500.00 │ USD      │
│ 2024-06-20 │ buy      │ BMKT     │   40.0000000000 │ −8,400.00 │ USD      │
│ 2024-09-30 │ dividend │ NWND     │                 │    +60.00 │ USD      │
│ 2024-12-16 │ reinvest │ BMKT     │    1.5000000000 │   −330.00 │ USD      │
│ 2024-12-16 │ dividend │ BMKT     │                 │   +330.00 │ USD      │
│ 2025-02-10 │ sell     │ NWND     │ -120.0000000000 │ +6,595.00 │ USD      │
│ 2025-08-01 │ buy      │ NWND     │   30.0000000000 │ −1,440.00 │ USD      │
└────────────┴──────────┴──────────┴─────────────────┴───────────┴──────────┘
6 of 7 columns shown — --wide for all
```

A `--step transform` request always runs `investment_match` first, because the transforms read the matched events. That is why the receipt lists both steps.

### Undo a recorded event

To undo a recorded event, revert its import batch with `import revert <import_id>`. Each write is its own batch. There is no edit and no delete for a recorded event.

[`moneybin import history`](data-import.md#import-history) lists recent batches with their import ids. The id that `investments add` prints is the event's, not the batch's.

A batch used by an accepted [Match](#review-potential-duplicates) must have that acceptance undone first.

To correct a wrong `--currency`:

1. Revert the batch.
2. Re-record the event with the correct value.
3. Run `moneybin refresh`.

Revert retires standalone membership with the Raw deletion and rebuilds derived data. If rebuilding fails, financial reads remain blocked until refresh succeeds.

### Read the tables

Every table on this page names a security by its ticker, or by its catalog name when it has none. `--wide` adds the catalog id as `security id`, and `securities list` maps one to the other. A ticker two catalog entries share is written with its exchange (`UMAX.AX`), the same form `securities set` accepts.

Quantities are stored with ten decimal places, because a mutual fund or a crypto position is fractional. `--output json` returns all ten. The text tables trim the trailing zeros, so a whole-share position prints as `100` and a fractional one as `0.0513`. Most tables on this page come from an [older capture](#about-these-transcripts) and still show the zeros.

## Positions and lots

Each acquisition opens a lot. Each disposal consumes lots in the order the elected method dictates:

```console
$ uv run moneybin investments lots list
┏━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━┓
┃ lot                  ┃ security ┃ acquired   ┃     remaining ┃    basis ┃ note ┃
┡━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━┩
│ lot_344a7999c6fa82c3 │ NWND     │ 2024-03-15 │ 30.0000000000 │ 1,500.00 │      │
│ lot_29322ad18225adc0 │ BMKT     │ 2024-06-20 │ 40.0000000000 │ 8,414.46 │      │
│ lot_468545eaacf19dec │ BMKT     │ 2024-12-16 │  1.5000000000 │   315.54 │      │
│ lot_e22ca09c2f5e3dff │ NWND     │ 2025-08-01 │ 30.0000000000 │ 1,440.00 │      │
└──────────────────────┴──────────┴────────────┴───────────────┴──────────┴──────┘
6 of 10 columns shown — --wide for all
```

What to notice:

- **FIFO on NWND.** The February sale of 120 shares consumed the whole January lot of 100 and 20 of the March 50. One lot is closed and 30 of the March lot remain.
- **Average cost on BMKT.** Each ETF lot carries its share of the pool rather than its own price.
- **`note`** marks a lot whose basis is incomplete.

The two ETF lots were bought at 210.00 and 220.00, but the pool is 8,730.00 over 41.5 shares, 210.36 a share. That gives 8,414.46 for 40 shares and 315.54 for 1.5.

A basis is incomplete when a `transfer_in` arrives with no `--basis`. The lot opens at zero basis and flagged, never rejected, because the basis genuinely may be unknown at transfer time.

`--all` adds the closed January lot and a `state` column. `--wide` adds the catalog id, the currency, and the method each lot was derived under.

### See current holdings

Holdings are the open lots summed per position, valued at the most recent close on or before today:

```console
$ uv run moneybin investments holdings
┏━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┓
┃ security ┃      quantity ┃ market value ┃ unrealized ┃ currency ┃ status          ┃
┡━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━┩
│ BMKT     │ 41.5000000000 │     9,130.00 │    +400.00 │ USD      │ carried_forward │
│ NWND     │ 60.0000000000 │     2,880.00 │     −60.00 │ USD      │ carried_forward │
└──────────┴───────────────┴──────────────┴────────────┴──────────┴─────────────────┘
6 of 10 columns shown — --wide for all
portfolio market_value=12,010.00 USD max_days_since_observed=660
```

No price has been fetched or set, yet both positions carry a value, because an executed trade is itself a price observation. The 60 shares are valued at the 48.00 paid on 2025-08-01, the ETF at the 220.00 of the December reinvestment. The closing line says how stale that is: 660 days for the ETF.

The `status` column says how each value was reached:

| Status | Meaning | Value shown |
|---|---|---|
| `valued` | The close used is dated today | Market value |
| `carried_forward` | The close used predates today | Market value |
| `unpriced` | The position has no observation at all | `-` |
| `withheld` | A known-wrong share count, or lots that disagree on currency | `-` |

`unpriced` and `withheld` show `-` and never zero, since zero and unknown would otherwise be the same figure in every total.

## Prices

Five sources compete for each date, in precedence order:

1. A mark you set by hand.
2. The close a connected broker sent.
3. Tiingo.
4. CoinGecko.
5. The trade-implied price above.

### Pull provider prices

`investments prices pull` refreshes Tiingo and CoinGecko for every open position. Tiingo needs a free token stored with `investments prices token`; CoinGecko needs none.

A symbol the provider might resolve to a different security is not bound to a guess. It is queued under `moneybin review list --type security-links`. Decide each one with [`moneybin review decide --type security-links`](../reference/cli/review.md#moneybin-review-decide).

Store the token, then pull:

```bash
uv run moneybin investments prices token
uv run moneybin investments prices pull
```

### Set a price by hand

A mark records the number on a statement, or a valuation no feed will ever carry. It outranks every provider close for its own date:

```console
$ uv run moneybin investments prices set NWND 2026-09-10 52.25 --note "closing price from the broker statement"
Price mark saved
Security: 78a2a9e9fc16
Price:    52.25 USD
Date:     2026-09-10
$ uv run moneybin investments prices set BMKT 2026-09-10 231.40 --note "closing price from the broker statement"
Price mark saved
Security: 04745acccc8a
Price:    231.40 USD
Date:     2026-09-10
$ uv run moneybin investments holdings
┏━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┓
┃ security ┃      quantity ┃ market value ┃ unrealized ┃ currency ┃ status          ┃
┡━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━┩
│ BMKT     │ 41.5000000000 │     9,603.10 │    +873.10 │ USD      │ carried_forward │
│ NWND     │ 60.0000000000 │     3,135.00 │    +195.00 │ USD      │ carried_forward │
└──────────┴───────────────┴──────────────┴────────────┴──────────┴─────────────────┘
6 of 10 columns shown — --wide for all
portfolio market_value=12,738.10 USD max_days_since_observed=27
```

A non-positive mark is refused, because a worthless position is a ledger event, not a price.

### Trace a price to its source

`prices list` shows the resolved series, one winner per date with its source. It ties a figure on the holdings page back to the observation behind it:

```console
$ uv run moneybin investments prices list NWND
Prices
Security: 78a2a9e9fc16
┏━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━┓
┃ date       ┃         close ┃ currency ┃ source        ┃ basis ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━┩
│ 2026-09-10 │ 52.2500000000 │ USD      │ override      │ raw   │
│ 2025-08-01 │ 48.0000000000 │ USD      │ trade_implied │ raw   │
│ 2025-02-10 │ 55.0000000000 │ USD      │ trade_implied │ raw   │
│ 2024-03-15 │ 50.0000000000 │ USD      │ trade_implied │ raw   │
│ 2024-01-08 │ 42.0000000000 │ USD      │ trade_implied │ raw   │
└────────────┴───────────────┴──────────┴───────────────┴───────┘
```

`basis` is the adjustment basis the source declared. Only raw closes value a position. An adjusted series restates itself after every later split, so it cannot stand as a historical fact. The ledger already carries splits as quantity.

### Withdraw a mark

`prices delete <security> <date>` withdraws a mark. A provider observation reappears for that date only if one exists for the same date and currency. `core.fct_security_prices` has no row for a date with neither a provider close nor a trade.

NWND's 2026-09-10 mark is one such date: no Tiingo pull covers it and no trade fell on it. `prices delete NWND 2026-09-10` would leave the position priced from the 2025-08-01 trade-implied close instead. That close is over a year stale for an equity's four-day window, and `moneybin system doctor` flags it. The window is the age limit in the [next section](#check-the-price-series).

### Check the price series

`moneybin system doctor` runs four checks over the series:

- two sources more than 2% apart on one date;
- a position still valued from a close older than its security type allows, four days for an equity;
- a held position with no usable price;
- a price row whose source it cannot resolve.

## Realized gain and loss

`investments gains` is the 1099-B surface, with one row per consumed lot. A sale that drew on two lots is two rows, each with its own holding term. Held one year or less is `short`; longer is `long`.

```console
$ uv run moneybin investments gains
┏━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━┓
┃ disposed   ┃ security ┃ proceeds ┃      gain ┃ currency ┃ term  ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━┩
│ 2025-02-10 │ NWND     │ 1,099.17 │    +99.17 │ USD      │ short │
│ 2025-02-10 │ NWND     │ 5,495.83 │ +1,295.83 │ USD      │ long  │
└────────────┴──────────┴──────────┴───────────┴──────────┴───────┘
6 of 10 columns shown — --wide for all
```

The 5.00 fee on the sale came off the proceeds before they were split across the lots.

`--term`, `--security`, `--account`, `--from`, and `--to` narrow the table to one tax year or one position. `--wide` adds the catalog id, the quantity and basis each row was computed from, and a `note` marking an incomplete basis. It drops the columns a narrow terminal cannot hold and names them beneath the table.

### Check gains against your tax form

Treat `investments gains` as a number to check against your broker's 1099-B, not a replacement for it. The four methods reconcile against a hand-labeled full-tax-year fixture. They do not yet tie to a real broker's 1099-B.

- **Missing history.** A disposal can exceed the lots on record when history before the first import is missing. The excess is realized at zero basis, the worst case for the taxpayer. The command says so on stderr even under `-q`.
- **No IRS enforcement.** MoneyBin mirrors whatever method your broker reports. It enforces no IRS election lock-in, average-cost switching rule, or wash-sale adjustment.
- **No wash-sale detection, Schedule D, or Form 8949.** Lot selection is the tax-loss-harvesting primitive. The workflow around it is planned as a reference package on top of this ledger.

### Choose which lots a sale consumes

To name the lots a sale consumes, elect `specific` for the security, then run `investments lots select`. Specific identification is one of four methods, all computations over the same lots:

| Method | Lots consumed |
|---|---|
| FIFO | Oldest first |
| HIFO | Highest basis first |
| Average cost | Pools the basis |
| Specific identification | The lots you name, then FIFO for any remainder |

Only specific identification reads a lot selection. The selection is refused until the security elects it, and the refusal names the command.

`investments lots list --all` prints the lot ids, closed lots included. Here `lot_344a7999c6fa82c3` is the March lot and `lot_f926ec921b3ab897` the closed January lot:

```console
$ uv run moneybin investments lots select 62a1c3dd74758bc6 --lot lot_344a7999c6fa82c3:50 --lot lot_f926ec921b3ab897:70
× This disposal replays under 'fifo' cost basis, which ignores lot selections; only 'specific' identification consumes them.
Elect specific identification first — 'moneybin investments securities set 78a2a9e9fc16 --method specific' — then retry the selection.
$ uv run moneybin investments securities set 78a2a9e9fc16 --method specific
Security updated
Security: 78a2a9e9fc16
$ uv run moneybin investments lots select 62a1c3dd74758bc6 --lot lot_344a7999c6fa82c3:50 --lot lot_f926ec921b3ab897:70
Lot selection saved for 62a1c3dd74758bc6: 2 lots.
$ uv run moneybin refresh --step transform
Applying reports
✓ Refresh complete
Outcome:          Requested refresh steps completed
investment_match: Investment matching: 0 unique, 0 competing, 0 stale, 0 suppressed
transform:        Transforms: rebuilt
$ uv run moneybin investments gains
┏━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━┓
┃ disposed   ┃ security ┃ proceeds ┃    gain ┃ currency ┃ term  ┃
┡━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━┩
│ 2025-02-10 │ NWND     │ 2,747.92 │ +247.92 │ USD      │ short │
│ 2025-02-10 │ NWND     │ 3,847.08 │ +907.08 │ USD      │ long  │
└────────────┴──────────┴──────────┴─────────┴──────────┴───────┘
6 of 10 columns shown — --wide for all
```

The same sale now draws all 50 March shares and 70 of the January 100. The change moves gain between realized and unrealized:

| Figure | Under FIFO | Under this selection | Change |
|---|---|---|---|
| Short-term realized gain | 99.17 | 247.92 | rises 148.75 |
| Long-term realized gain | 1,295.83 | 907.08 | falls 388.75 |
| Total realized gain | 1,395.00 | 1,155.00 | falls 240.00 |
| Lot that stays open | 30 March shares at 50.00 | 30 January shares at 42.00 | |
| Position's basis | 2,940.00 | 2,700.00 | falls 240.00 |
| Unrealized gain | 195.00 | 435.00 | rises 240.00 |
| Realized plus unrealized | 1,590.00 | 1,590.00 | none |

The selection is declarative. The listed pairs replace any earlier selection, and an omitted lot is dropped. `--clear` submits the empty set and returns the sale to FIFO.

A method change is retroactive too. `securities set --method` and `accounts set --default-cost-basis-method` re-derive every past disposal on the next refresh.

## Include the account in net worth

An account you keep by hand does not reach net worth until you assert its balance and rebuild. `reports net-worth` reads balance observations, not positions. `investments holdings` is the only place market value appears.

- **A brokerage synced through Plaid** reports a balance that already is its total position value, so it counts once at that figure.
- **A brokerage you keep by hand** has no balance until you assert one, and the report reads the assertion only after a rebuild.

Until both, a hand-kept brokerage appears on `reports net-worth-accounts` with an empty balance, and `reports net-worth` prints no total. The total also needs a home currency, which the demo has not set. The [reports guide](reports.md#net-worth-needs-a-home-currency) shows how to set one.

Assert the balance and rebuild:

```console
$ uv run moneybin accounts balance assert ec363a17c16f 2025-12-31 17125.00 --notes "year-end statement: cash plus positions" --yes
Balance asserted
Account: ec363a17c16f
Date:    2025-12-31
Balance: 17,125.00 USD
! Reports read this after a rebuild: moneybin refresh --step transform
$ uv run moneybin refresh --step transform
Applying reports
✓ Refresh complete
Outcome:          Requested refresh steps completed
investment_match: Investment matching: 0 unique, 0 competing, 0 stale, 0 suppressed
transform:        Transforms: rebuilt
$ uv run moneybin reports net-worth-accounts
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name              ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Ally Bank savings …0002   │ USD           │       33,000.00 │                    - │
│ Brokerage                 │ USD           │       17,125.00 │                    - │
│ Chase Bank checking …0001 │ USD           │      387,080.77 │                    - │
│ Chase Bank credit card    │ USD           │            0.00 │                    - │
│ Citi credit card          │ USD           │            0.00 │                    - │
└───────────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all

› The single home-currency total: moneybin reports net-worth
› The currency-level breakdown: moneybin reports net-worth-currencies
› Converted totals; this profile has no usable home currency:
moneybin profile set home_currency '<CODE>'
```

The brokerage row carries the asserted 17,125.00 on and after 2025-12-31. The other four rows are the demo's own accounts. Replace `<CODE>` in the hint with the home currency you choose.

The asserted figure is what the statement says the account is worth on that date, cash and positions together. MoneyBin does not derive it from the ledger.

Folding market value into net worth without counting a brokerage twice is designed and not built. There is no daily series of what a position was worth on a past date.

### Why balance drift is empty

An empty drift is deliberate for this account. `reports balance-drift` has nothing to reconcile the asserted figure against. The ledger's cash legs are not transactions, and valuing the positions on 2025-12-31 needs a price history nothing keeps. It says so rather than reporting the shares as drift:

```console
$ uv run moneybin reports balance-drift
┏━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━┓
┃ account_name ┃ currency_code ┃ assertion_date ┃ drift_pct ┃ drift ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━┩
│ Brokerage    │ USD           │ 2025-12-31     │           │     - │
└──────────────┴───────────────┴────────────────┴───────────┴───────┘
5 of 11 columns shown — --wide for all

› Filtering to one account: moneybin reports balance-drift --account '<name or id>'
› Showing drift rows: moneybin reports balance-drift --status drift
```

The row's `status`, under `--wide` or `--output json`, is `investment-ledger`, and its `computed_balance` is empty too. `--status investment-ledger` lists every account in that state.

## Employer stock

If your broker does not share your stock plan, shares you own may be missing from holdings. [Record vested shares by hand](#record-vested-shares-by-hand) in a separate account.

Employer stock often sits with a plan administrator that shares little or nothing over a bank connection. That covers restricted stock units (RSUs), employee stock purchase plan (ESPP) shares, and stock options. `investments holdings` warns on two signs of that in your broker's newest data:

- **The broker lists the security with 0 shares.** Shares you own may be missing from the list. If you sold them all before you connected the account, ignore the warning.
- **The broker reports fewer vested shares than shares.** The row's quantity and value can include shares you do not own yet.

The first looks like this, from a separate demo build with made-up broker data added:

```console
$ uv run moneybin investments holdings
Try: moneybin accounts list
Holdings: No positions match this scope.
Your broker lists NWND with 0 shares. That can mean it does not share your stock plan (RSUs, ESPP,
options), so shares you own may be missing from this list and its total. If you hold none, ignore
this. Otherwise record your vested shares in a separate manual account:
docs/guides/investments.md#employer-stock
```

### Record vested shares by hand

Record vested shares in a separate manual account, so they appear in holdings and the warning clears. Recording into the synced account gives it two histories, which double-count and fail the `investment_source_overlap` check.

#### 1. Create the account

An account starts from an import, so make a one-row file with a zero amount, `stock-plan.csv`:

```text
Date,Description,Amount
2025-03-15,Stock plan account opened,0.00
```

Import it, rebuild, and set the account's type and currency. `stock-plan` is the new account's handle; commands accept an account's name, handle, or id:

```bash
uv run moneybin import confirm stock-plan.csv --accept --new-account "Stock plan" --account-binding '@0=new'
uv run moneybin transform apply
uv run moneybin accounts set stock-plan --type investment --currency USD
```

#### 2. Record each vest or purchase

Record one `transfer_in` for each vest or purchase. Count only the shares you received, after any that were withheld for tax. Name the security by the ticker the warning shows, so the shares attach to the same catalog entry and the warning can clear:

```bash
uv run moneybin investments add --account stock-plan --type transfer_in --date 2025-03-15 --security NWND --quantity 40 --acquired 2025-03-15 --basis 1920.00
uv run moneybin investments add --account stock-plan --type transfer_in --date 2025-06-30 --security NWND --quantity 25 --acquired 2025-06-30 --basis 1020.00
```

`--acquired` and `--basis` come from your plan's statement:

| Shares from | `--acquired` | `--basis` for the whole lot |
|---|---|---|
| RSU vest | Vest date | Their value on the vest date, the amount taxed as income |
| ESPP purchase | Purchase date | What you paid, at the discounted price |
| Option exercise | Exercise date | What you paid, plus any amount taxed as income at exercise |

These are the usual United States rules. Your plan's tax statement wins where it differs.

Use `transfer_in` rather than `buy` for an ESPP purchase. MoneyBin also reads a `buy` as a price, and the discounted price would undervalue the position.

#### 3. Set a price and a balance

Set a price, state what the account is worth, and rebuild. MoneyBin withholds the net-worth total until the new account has a balance:

```console
$ uv run moneybin investments prices set NWND 2025-12-31 52.25
$ uv run moneybin accounts balance assert stock-plan 2025-12-31 3396.25 --yes
$ uv run moneybin refresh --step transform
$ uv run moneybin investments holdings
┏━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┓
┃ security ┃ quantity ┃ market value ┃ unrealized ┃ currency ┃ status          ┃
┡━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━┩
│ NWND     │       65 │     3,396.25 │    +456.25 │ USD      │ carried_forward │
└──────────┴──────────┴──────────────┴────────────┴──────────┴─────────────────┘
6 of 10 columns shown — --wide for all
portfolio market_value=3,396.25 USD max_days_since_observed=358
```

The warning is gone because the shares are now on record. The output lists only this account's shares. If you recorded the events earlier in this guide, your list includes those positions too.

Add a `transfer_in` after each vest and a new balance when the value moves.

### When the broker counts unvested shares

First [record the vested shares by hand](#record-vested-shares-by-hand), including the balance. The synced account already lists the stock, so the shares count twice until you stop using the synced history:

```bash
uv run moneybin accounts set <synced account> --investment-source-type manual
uv run moneybin accounts set <synced account> --exclude
uv run moneybin refresh --step transform
```

- **`--investment-source-type manual`** drops the synced account's positions from holdings without deleting them, so also record anything else that account holds.
- **`--exclude`** keeps its balance, which may include unvested shares, out of net worth.

`system doctor` keeps an `investment_unreported_holdings` warning for the account, because the broker still reports shares there. `--clear-investment-source-type` and `--include` undo both.

### What MoneyBin cannot represent yet

- **Unvested shares** have no place in the ledger. Do not record them as holdings, or net worth counts shares you can still lose.
- **Stock options** you have not exercised, with their strike price and expiry, cannot be recorded. Record the shares once you exercise.
- **Vesting schedules** are not tracked, so nothing reminds you to record the next vest.
- **ESPP tax treatment** depends on the offering date and prices, which MoneyBin does not store. `investments gains` shows the gain over the basis you entered.

[Employer equity](../specs/investments-employer-equity.md) records how each of these is meant to work.

## Review potential duplicates

When you record by hand into an account that also syncs, the same event can exist twice. Plan matches between the two histories, then review the evidence:

```sh
moneybin investments matches run
moneybin review list --type investment-matches
moneybin review list --type investment-matches --history --output json
```

These terms appear in the output and below:

- **Proposal:** two or more recorded events that may be the same one, offered for your decision and not applied.
- **Match:** rows judged to be the same real-world event. An accepted Match collapses its events to one source.
- **Leg:** one investment-transaction row of an event. A `reinvest` you record by hand has two.
- **Golden ledger:** the canonical events the core tables expose. A Golden ID names one of these events, or one leg of it.

The planner compares complete source events and saves review evidence. Pending Proposals show corresponding legs, confidence, material field choices, competing alternatives, and downstream effects. Repeated planning retains an unchanged Proposal; changed evidence moves the old Proposal to history.

These commands do not accept matches or change the Golden ledger. The existing source-overlap guard remains in place. If comparison inputs are unavailable, run `moneybin refresh` to build them before planning again.

### Accept a Proposal

Decide Proposals one at a time with `moneybin review --interactive --type investment-matches`. To accept one directly, run `moneybin review decide <review-id> accept --type investment-matches`. For material conflicts, add `--field-choice <conflict-id>=<choice-id>` to that command and repeat it for each conflict.

Acceptance consolidates exact reviewed evidence under stable Golden IDs. It preserves complete lot selections or refuses atomically. Undo reconstructs current successors; it never copies old membership rows back into service.

If rebuilding fails after saving a decision, refresh before reading investment-dependent data.

### Reject a Proposal

Reject a complete Proposal with `moneybin review decide <review-id> reject --type investment-matches`. Its exact relationship stays excluded after replanning, including unchanged supersets.

`moneybin system audit undo <operation-id>` removes that exclusion and invalidates affected pending evidence so the next run can plan again. That undo cannot itself be undone. `moneybin system audit history` lists recent operations. To reject the relationship again, rerun matching and review the current Proposal.

### Choose which history counts

If you record by hand into an account Plaid also syncs, choose one source: `moneybin accounts set <account> --investment-source-type manual|plaid` (or `accounts_set`). Recording into both makes every unmatched event exist twice. An accepted Match collapses its events to one source, but unmatched overlapping histories still require the choice.

Until you choose, every derived row for that account still publishes its figures but carries `reconciliation_status = unreconciled`. That covers holdings, lots, realized gains, and the currency lots and FX gains its foreign-currency sales open. Each surface says so:

- **`investments holdings`, `lots` and `gains`** add a `reconciliation` column and a warning naming the remedy.
- **`--output json` and MCP** set `summary.degraded_reason`.
- **The bundle export's manifest** reports `unreconciled_row_count` per table.
- **`system doctor`** fails until you choose.

Nothing is deleted, and every row reads `reconciled` once the setting's rebuild finishes. While `plaid` is chosen, recording a trade into that account is refused. `--clear-investment-source-type` uses both histories again.

### Switch the source later

You can switch between `manual` and `plaid` later. Switching preserves accepted Matches and existing Golden IDs. Review the source-switch preview, including changed values and lot selections, then confirm once. An unsafe selection blocks the switch without writes. Clearing the setting restores eligible evidence and retained field choices.

## From an AI client

One read tool and three write tools cover the surface:

| Tool | What it does |
|---|---|
| `investments(view=...)` | Returns `events`, `holdings`, `lots`, `gains`, or `securities`, with the same filters as the commands above |
| `investments_record(events=[...])` | Records ledger events in a batch |
| `investments_securities_set` | Creates or updates a catalog entry, including its method |
| `investments_lots_select` | Makes the [lot selection](#choose-which-lots-a-sale-consumes) above |

The per-account default method is a field on `accounts_set`. Pulling prices and storing the Tiingo token are CLI-only, the token because a credential must not travel through a model. The [MCP tool reference](../reference/mcp-tools.md#investments) lists every parameter.

### Read holdings

The holdings payload carries `total_market_value`, `market_value_by_currency`, `max_days_since_observed`, and a `warnings` list. The list holds:

- a count of the unpriced and withheld rows;
- a second warning naming the unreconciled rows;
- the [employer stock](#employer-stock) warnings when they apply.

`summary.degraded_reason` also names the unreconciled rows.

### Record events in a batch

`investments_record` rebuilds once per batch and returns the Golden leg IDs ready for reads or lot selection. The two failure modes need different retries:

- **A bad account ref** is a hard failure. Every account is validated and resolved before any row is written, so the whole batch aborts with nothing written. Resubmitting as-is is safe.
- **An unresolved security** is a soft, per-event failure. That one event is skipped and named by index in `data.error_details`, while every other event in the same call still commits.

After fixing an unresolved security, resubmit only the events named in `error_details`. Resubmitting the original batch double-inserts the events that already committed.

If a batch was saved but rebuilding failed, run `moneybin refresh --step transform`, then look up the saved events. Do not record that batch again.

### Decide matches

An AI client can use `refresh_run(steps=["investment_match"])` and then `reviews(kind="investment_matches")` to inspect the same durable evidence. It submits a rejection with:

```text
reviews_decide(decisions=[{"kind":"investment_match", "decision_id":"<review-id>","decision":"reject"}])
```

Every batch containing an investment decision requires your response to a human prompt. Clients that cannot show that prompt must use the CLI. No confirmation token can substitute for the prompt.

## Next steps

Switch back to your own profile, [add your brokerage account](#get-a-brokerage-account), and record its events. Then check `investments gains` against your broker's 1099-B.

For background, the [investments overview](../specs/investments-overview.md) and its [data-model spec](../specs/investments-data-model.md) hold the design, the shipped decisions, and what each unbuilt part above waits on.

## About these transcripts

The table and receipt excerpts come from the family demo persona, trimmed only by whole lines. The net-worth report's next-step lines were refreshed separately at 100 columns with the current renderer and report actions. That refresh did not reopen the profile. The brokerage import's receipt was captured again on 2026-12-29; its ids are the original ones. Other retained tables and receipts are from the original capture.
