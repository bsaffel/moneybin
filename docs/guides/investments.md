<!-- Last reviewed: 2026-12-24 -->
# Investments

One ledger of investment events is the source of truth. Tax lots, positions, and realized gain or loss are derived from it on every refresh, under one of four cost-basis methods, and nothing derived is ever stored as authoritative. Prices come from the broker's own closes, from Tiingo and CoinGecko, from the trades you recorded, or from a mark you set by hand, and a position with no usable price says so rather than reporting zero.

The table and receipt excerpts below come from the family demo persona, trimmed only by whole lines. The net-worth report's next-step lines were refreshed separately at 100 columns with the current renderer and report actions without reopening the profile; retained tables and receipts are from the original capture:

```bash
uv run moneybin demo --persona family
```

That build ends with a `Demo profile ready` receipt: profile `demo`, persona `family`, seed 42, history 2023-01-01 through 2025-12-31, 4 accounts saved, 2886 transactions saved, 2473 categorized, net worth 420,080.77, one doctor warning because the balances are more than 30 days old — two bank accounts and two credit cards, no investments. The guide adds a brokerage account by hand and records seven events into it, so every number on this page is traceable to a command above it. A brokerage connected through [Plaid sync](data-import.md#live-banking-sync-plaid) lands in the same ledger with no manual step; everything from [Positions and lots](#positions-and-lots) down applies to both.

## Get a brokerage account

There is no `accounts create`. An account comes from an import or a sync, so a brokerage you keep by hand starts from its cash-activity export, which every broker offers as a CSV. This one is two deposits:

```text
Date,Description,Amount
2024-01-05,ACH deposit from checking,10000.00
2024-07-01,ACH deposit from checking,5000.00
```

A bare Date, Description, Amount file names no account, so the import stops twice: once to confirm the column mapping, then to ask which account the rows belong to. `--new-account` names the new account and `@0=new` mints it rather than adopting one of the four the demo already has:

```console
$ uv run moneybin import confirm brokerage-cash.csv --accept --new-account Brokerage --account-binding '@0=new' --account-meta '@0:account_subtype=brokerage'
✓ Import complete
File:         brokerage-cash.csv
Saved:        2 rows
Import:       7f595b80-31cd-4a33-937e-e854a5910be3
Derived data: Run 'moneybin transform apply' to rebuild derived tables
! Created account: Brokerage (ec363a17c16f)
   Rename with 'moneybin accounts set <account> --account-name <name>'; if it duplicates an account you already have, 'moneybin accounts links run' proposes the merge — and if that proposes nothing, the pair shares no signal, so name it yourself with 'moneybin accounts links run <account> <candidate_account>'.
! Sign convention assumed: negative_is_expense (all amounts appear positive). If expense amounts look wrong, revert it with 'moneybin import revert 7f595b80-31cd-4a33-937e-e854a5910be3' and re-import the file with --sign negative_is_income.
```

The first `import files brokerage-cash.csv` and the `import confirm brokerage-cash.csv --accept --new-account Brokerage` that raised the account question are cut above; each stops on a confirmation, names the next command, and exits 1. The [data import guide](data-import.md#by-file-format) has the whole ladder. The closing `!` line records the assumption the file forced: with no negative amount to read, MoneyBin took `negative_is_expense` and names the revert command for the other reading.

One more step this file forces. It carries no currency column, so the account has no currency, and `moneybin system doctor` fails `currency_integrity` naming it rather than assuming USD: every event recorded into the account would inherit that unknown, and its amounts would sit outside every total. The import left the derived tables stale, so rebuild them first — `accounts set` resolves the account id from `core.dim_accounts` and reports `Account not found` until it does — then assign the currency once:

```console
$ uv run moneybin transform apply
Applying transforms
Transforms applied
Outcome: Derived tables rebuilt
$ uv run moneybin accounts set ec363a17c16f --currency USD
Account settings updated
Account ID:     ec363a17c16f
Updated fields: currency_code
! Reports read this after a rebuild: moneybin refresh --step transform
```

A brokerage that arrives through OFX or Plaid states its currency and skips this. The [multi-currency guide](multi-currency.md#where-a-currency-comes-from) has the resolution order.

## Catalog the securities

The catalog is yours to maintain by hand; a Plaid sync mints entries into it as it meets new securities. An entry is keyed on a stable id, and ticker, CUSIP, ISIN, FIGI, and CoinGecko id are attributes, because tickers get reused and crypto has none of the others. `--method` elects a cost-basis method for one security; omitted, the account's default applies, and the account's default is FIFO until `accounts set --default-cost-basis-method` says otherwise:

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

Seven types are accepted: `equity`, `etf`, `mutual_fund`, `bond`, `crypto`, `cash`, `other`. `average` cost is accepted for `mutual_fund` and `etf` only, which is where the IRS allows it. `securities set <id>` changes any attribute except the type and cash-equivalent status — `--cash-equivalent` exists only on `securities add`, so that flag is fixed at creation. Its required `SECURITY_ID` argument is the literal catalog id only, since this command never invokes the resolver. Every other command below that asks for a security accepts a ticker, CUSIP, ISIN, name, or id.

## Record the ledger

`investments add` writes one event. Fourteen types cover a brokerage statement: `buy`, `sell`, `reinvest`, `dividend`, `interest`, `capital_gain_distribution`, `transfer_in`, `transfer_out`, `deposit`, `withdrawal`, `split`, `fee`, `return_of_capital`, and `other`. Quantity is signed with the position, positive for an acquisition and negative for a disposal; amount is signed with the cash, negative leaving the account and positive arriving, and includes fees. Seven events, in trade-date order:

```bash
uv run moneybin investments add --account Brokerage --type buy --date 2024-01-08 --security NWND --quantity 100 --price 42.00 --amount -4200.00
uv run moneybin investments add --account Brokerage --type buy --date 2024-03-15 --security NWND --quantity 50 --price 50.00 --amount -2500.00
uv run moneybin investments add --account Brokerage --type buy --date 2024-06-20 --security BMKT --quantity 40 --price 210.00 --amount -8400.00
uv run moneybin investments add --account Brokerage --type dividend --date 2024-09-30 --security NWND --amount 60.00 --subtype qualified
uv run moneybin investments add --account Brokerage --type reinvest --date 2024-12-16 --security BMKT --quantity 1.5 --price 220.00 --amount -330.00 --subtype dividend
uv run moneybin investments add --account Brokerage --type sell --date 2025-02-10 --security NWND --quantity -120 --price 55.00 --amount 6595.00 --fees 5.00
uv run moneybin investments add --account Brokerage --type buy --date 2025-08-01 --security NWND --quantity 30 --price 48.00 --amount -1440.00
```

Each prints `✓ Recorded <id>` with the event's id; the sale's, `62a1c3dd74758bc6`, is used below. A `reinvest` is the one event that writes two rows, the acquisition and its paired income, so it prints two ids, income reports sum only income-typed rows, and a reinvested dividend is never counted twice. `--currency` denominates an event in something other than the account's currency, `--acquired` and `--basis` carry the original date and cost on a `transfer_in` so the holding period travels with the shares, and `split` takes the multiplier in `--quantity`: `2` for 2-for-1, `0.5` for a 1-for-2 reverse. There is no edit and no delete for a recorded event; each write is its own import batch, so `import revert <import_id>` is the undo.

The ledger is the only authored surface; lots, holdings, and gains are rebuilt from it by `moneybin refresh`. A `--step transform` request always runs `investment_match` first, because the transforms read the matched events, so the receipt lists both steps:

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

Every table on this page names a security by its ticker, or by its catalog name when it has none; `--wide` adds the catalog id as `security id`, and `securities list` maps one to the other. A ticker two catalog entries share is written with its exchange (`UMAX.AX`), the same form `securities set` accepts. Quantities are stored, and returned by `--output json`, with ten decimal places because a mutual fund or a crypto position is fractional; the text tables trim the trailing zeros, so a whole-share position prints as `100` and a fractional one as `0.0513`.

## Positions and lots

Each acquisition opens a lot; each disposal consumes lots in the order the elected method dictates. Under FIFO the February sale of 120 shares consumed the whole January lot of 100 and 20 of the March 50, which is why one lot is closed and 30 of the March lot remain:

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

The two ETF lots show average cost at work. They were bought at 210.00 and 220.00, but the pool is 8,730.00 over 41.5 shares, 210.36 a share, and each lot carries its share of the pool rather than its own price: 8,414.46 for 40 shares, 315.54 for 1.5. `--all` adds the closed January lot and a `state` column; `--wide` adds the catalog id, the currency, and the method each lot was derived under. The `note` column marks a lot whose basis is incomplete, which happens when a `transfer_in` arrives with no `--basis`: the lot opens at zero basis and flagged, never rejected, because the basis genuinely may be unknown at transfer time.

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

No price has been fetched or set, yet both positions carry a value, because an executed trade is itself a price observation: the 60 shares are valued at the 48.00 paid on 2025-08-01, the ETF at the 220.00 of the December reinvestment. The closing line says how stale that is, 660 days for the ETF, and the `status` column says `carried_forward` because the close used predates today. A position with no observation at all reads `-` with status `unpriced`; a known-wrong share count or lots that disagree on currency read `withheld`. Both are `-` and never zero, since zero and unknown would otherwise be the same figure in every total.

## Prices

Five sources compete for each date, in precedence order: a mark you set by hand, the close a connected broker sent, Tiingo, CoinGecko, and the trade-implied price above. `investments prices pull` refreshes Tiingo and CoinGecko for every open position; Tiingo needs a free token stored with `investments prices token`, CoinGecko needs none, and a symbol the provider might resolve to a different security is queued under `investments securities links pending` rather than bound to a guess. A mark records the number on a statement, or a valuation no feed will ever carry, and outranks every provider close for its own date:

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

`prices list` shows the resolved series, one winner per date with its source, which is how a figure on the holdings page is tied back to the observation behind it:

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

`basis` is the adjustment basis the source declared. Only raw closes value a position: an adjusted series restates itself after every later split, so it cannot stand as a historical fact, and the ledger already carries splits as quantity. `prices delete <security> <date>` withdraws a mark; a non-positive mark is refused, because a worthless position is a ledger event, not a price. A provider observation reappears for that date only if one exists for the same date and currency — `core.fct_security_prices` has no row for a date with neither a provider close nor a trade. NWND's 2026-09-10 mark is one such date: no Tiingo pull covers it and no trade fell on it, so `prices delete NWND 2026-09-10` would leave the position priced from the 2025-08-01 trade-implied close instead, over a year stale for an equity's four-day window and flagged by `moneybin system doctor`. `moneybin system doctor` runs four checks over the series: two sources more than 2% apart on one date, a position still valued from a close older than its security type allows, a held position with no usable price, and a price row whose source it cannot resolve.

## Realized gain and loss

`investments gains` is the 1099-B surface: one row per consumed lot, so a sale that drew on two lots is two rows, each with its own holding term. Held one year or less is `short`; longer is `long`. The 5.00 fee on the sale came off the proceeds before they were split across the lots:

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

`--wide` adds the catalog id, the quantity and basis each row was computed from, and a `note` marking an incomplete basis, dropping the ones a narrow terminal cannot hold and naming them beneath the table; `--term`, `--security`, `--account`, `--from`, and `--to` narrow the table to one tax year or one position. A disposal that exceeds the lots on record, because history before the first import is missing, realizes the excess at zero basis, the worst case for the taxpayer, and says so on stderr even under `-q`.

### Choosing lots

Four methods are computations over the same lots: FIFO consumes oldest first, HIFO highest basis first, average cost pools the basis, and specific identification consumes the lots you name and falls back to FIFO for any remainder. Only specific identification reads a lot selection, so the selection is refused until the security elects it, and the refusal names the command:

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

The same sale now draws all 50 March shares and 70 of the January 100. Total realized gain falls from 1,395.00 under FIFO to 1,155.00 under this selection — short-term rises 148.75 (99.17 to 247.92) while long-term falls 388.75 (1,295.83 to 907.08), a net 240.00 decrease — and the lot that stays open is now 30 January shares at 42.00 rather than 30 March shares at 50.00, so the position's basis fell from 2,940.00 to 2,700.00 and its unrealized gain rises the same 240.00, from 195.00 to 435.00: realized plus unrealized is 1,590.00 either way. The selection is declarative: the listed pairs replace any earlier selection, an omitted lot is dropped, and `--clear` submits the empty set and returns the sale to FIFO. A method change is retroactive too. `securities set --method` and `accounts set --default-cost-basis-method` re-derive every past disposal on the next refresh; MoneyBin mirrors whatever method your broker reports and enforces no IRS election lock-in, average-cost switching rule, or wash-sale adjustment.

## Net worth

`reports net-worth` reads balance observations, not positions. A brokerage synced through Plaid reports a balance that already is its total position value, so it counts once at that figure. A brokerage you keep by hand has no balance until you assert one, and the report reads the assertion only after a rebuild; until both, it appears on `reports net-worth-accounts` with an empty balance and `reports net-worth` prints no total:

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

The brokerage row carries the asserted 17,125.00 on and after 2025-12-31; the other four rows are the demo's own accounts. Replace `<CODE>` in the hint with the home currency you choose. The asserted figure is what the statement says the account is worth on that date, cash and positions together. MoneyBin does not derive it from the ledger, so `reports balance-drift` has nothing to reconcile it against: the ledger's cash legs are not transactions, and valuing the positions on 2025-12-31 needs a price history nothing keeps. It says so rather than reporting the shares as drift:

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

The empty drift is deliberate. The row's `status`, under `--wide` or `--output json`, is `investment-ledger`, and its `computed_balance` is empty too; `--status investment-ledger` lists every account in that state. Folding market value into net worth without counting a brokerage twice is designed and not built; see below.

## Employer stock

Restricted stock units (RSUs), employee stock purchase plan (ESPP) shares, and stock options often sit with a plan administrator that shares little or nothing over a bank connection. `investments holdings` warns on two signs of that in your broker's newest data:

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

Use a separate account. Recording into the synced account gives it two histories, which double-count and fail the `investment_source_overlap` check.

An account starts from an import, so make a one-row file with a zero amount, `stock-plan.csv`:

```text
Date,Description,Amount
2025-03-15,Stock plan account opened,0.00
```

```bash
uv run moneybin import confirm stock-plan.csv --accept --new-account "Stock plan" --account-binding '@0=new'
uv run moneybin transform apply
uv run moneybin accounts set stock-plan --type investment --currency USD
```

Then record one `transfer_in` for each vest or purchase. Count only the shares you received, after any that were withheld for tax. Name the security by the ticker the warning shows, so the shares attach to the same catalog entry and the warning can clear:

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

These are the usual United States rules. Your plan's tax statement wins where it differs. Use `transfer_in` rather than `buy` for an ESPP purchase, because MoneyBin also reads a `buy` as a price, and the discounted price would undervalue the position.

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

The warning is gone because the shares are now on record. Add a `transfer_in` after each vest and a new balance when the value moves.

### When the broker counts unvested shares

Here the synced account already lists the stock, so recording the vested shares elsewhere counts them twice until you stop using the synced history:

```bash
uv run moneybin accounts set <synced account> --investment-source-type manual
uv run moneybin accounts set <synced account> --exclude
uv run moneybin refresh --step transform
```

The first command drops the synced account's positions from holdings without deleting them, so also record anything else that account holds. The second keeps its balance, which may include unvested shares, out of net worth. `system doctor` keeps an `investment_unreported_holdings` warning for the account, because the broker still reports shares there. `--clear-investment-source-type` and `--include` undo both.

### What MoneyBin cannot represent yet

- **Unvested shares** have no place in the ledger. Do not record them as holdings, or net worth counts shares you can still lose.
- **Stock options** you have not exercised, with their strike price and expiry, cannot be recorded. Record the shares once you exercise.
- **Vesting schedules** are not tracked, so nothing reminds you to record the next vest.
- **ESPP tax treatment** depends on the offering date and prices, which MoneyBin does not store. `investments gains` shows the gain over the basis you entered.

[Employer equity](../specs/investments-employer-equity.md) records how each of these is meant to work.

## From an AI client

### Review potential duplicates

```sh
moneybin investments matches run
moneybin investments matches pending
moneybin investments matches history --output json
```

The planner compares complete source events and saves review evidence. Pending
Proposals show corresponding legs, confidence, material field choices, competing
alternatives, and downstream effects. Repeated planning retains an unchanged
Proposal; changed evidence moves the old Proposal to history.

These commands do not accept matches or change the Golden ledger. The existing
source-overlap guard remains in place. If comparison inputs are unavailable,
run `moneybin refresh` to build them before planning again. An AI client can use
`refresh_run(steps=["investment_match"])` and then
`reviews(kind="investment_matches")` to inspect the same durable evidence.

Reject a complete Proposal with
`moneybin review --type investment-matches --reject <review-id>`. Its exact
relationship stays excluded after replanning, including unchanged supersets.
`moneybin system audit undo <operation-id>` removes that exclusion and invalidates
affected pending evidence so the next run can plan again.
That undo cannot itself be undone. To reject the relationship again, rerun
matching and review the current Proposal.

An AI client submits `reviews_decide(decisions=[{"kind":"investment_match",
"decision_id":"<review-id>","decision":"reject"}])`. Every batch containing an
investment decision requires your response to a human prompt; clients without
that capability must use the CLI. No confirmation token can substitute for the
prompt. Decide Proposals one at a time with `moneybin review --interactive --type
investment-matches`, or accept one with `moneybin review --type investment-matches
--confirm <review-id>` and repeat `--field-choice <conflict-id>=<choice-id>` for
material conflicts. Acceptance consolidates exact reviewed evidence under stable
Golden IDs, preserving complete lot selections or refusing atomically. Undo
reconstructs current successors; it never copies old membership rows back into
service. If rebuilding fails after saving a decision, refresh before reading
investment-dependent data.

One read tool and three write tools cover the surface. `investments(view=...)` returns `events`, `holdings`, `lots`, `gains`, or `securities` with the same filters as the commands above, and its holdings payload carries `total_market_value`, `market_value_by_currency`, `max_days_since_observed`, and a `warnings` list that counts the unpriced and withheld rows, plus a second warning and `summary.degraded_reason` naming the unreconciled rows, and the [employer stock](#employer-stock) warnings when they apply. `investments_record(events=[...])` validates and resolves every account before any row is written, so a bad account ref is a hard failure that aborts the whole batch with nothing written — that failure mode is safe to retry by resubmitting as-is. An unresolved security is a soft, per-event failure instead: that one event is skipped and named by index in `data.error_details`, while every other event in the same call still commits. Retrying by resubmitting the original batch after fixing the security therefore double-inserts the events that already committed; resubmit only the events named in `error_details`; `investments_securities_set` creates or updates a catalog entry including its method; `investments_lots_select` is the selection above. The per-account default method is a field on `accounts_set`. Pulling prices and storing the Tiingo token are CLI-only, the token because a credential must not travel through a model. The [MCP tool reference](../reference/mcp-tools.md#investments) lists every parameter.

Recording rebuilds once per batch and returns the Golden leg IDs ready for
reads or lot selection. If a batch was saved but rebuilding failed, run
`moneybin refresh --step transform`, then look up the saved events. Do not
record that batch again.

Switching `manual`/`plaid` preserves accepted Matches and existing Golden IDs.
Review the source-switch preview, including changed values and lot selections,
then confirm once. An unsafe selection blocks the switch without writes.
Clearing the setting restores eligible evidence and retained field choices.

## What is not built yet

- **No real-broker 1099-B tie-out.** The four methods reconcile against a hand-labeled full-tax-year fixture. Until they tie to a real broker's 1099-B, treat `investments gains` as a number to check against the form, not a replacement for it.
- **Positions do not fold into net worth.** `reports net-worth` reads balances; a brokerage counts at its reported or asserted balance, and `investments holdings` is the only place market value appears. There is no daily series of what a position was worth on a past date.
- **No wash-sale detection, Schedule D, or Form 8949.** Lot selection is the tax-loss-harvesting primitive; the workflow around it is planned as a reference package on top of this ledger.
- **Options, margin, short positions, and derivatives** are outside the ledger, and so are unvested employer shares ([Employer stock](#employer-stock)). A merger or spin-off is recorded as a `transfer_out` and `transfer_in` pair carrying the basis; there is no single command for either.
- **A recorded event has no edit or delete.** `import revert` on the event's batch is the undo — including a wrong `--currency`: revert the batch, re-record with the correct value, then `moneybin refresh`. A batch used by an accepted Match must have that acceptance undone first. Revert retires standalone membership with the Raw deletion and rebuilds derived data; if rebuilding fails, financial reads remain blocked until refresh succeeds.
- **Unmatched overlapping histories still require a source choice.** Recording by hand into an account Plaid also syncs makes every unmatched event exist twice; an accepted Match collapses its events to one source. Every derived row for that account — holdings, lots, realized gains, and the currency lots and FX gains its foreign-currency sales open — still publishes its figures but carries `reconciliation_status = unreconciled`; `investments holdings`, `lots` and `gains` add a `reconciliation` column and a warning naming the remedy, `--output json` and MCP set `summary.degraded_reason`, the bundle export's manifest reports `unreconciled_row_count` per table, and `system doctor` fails until you choose which history counts: `moneybin accounts set <account> --investment-source-type manual|plaid` (or `accounts_set`). Nothing is deleted, every row reads `reconciled` once the setting's rebuild finishes, and `--clear-investment-source-type` uses both histories again. While `plaid` is chosen, recording a trade into that account is refused.

The design, the shipped decisions, and what each of the above waits on are in the [investments overview](../specs/investments-overview.md) and its [data-model spec](../specs/investments-data-model.md).
