<!-- Last reviewed: 2026-12-26 -->
# Reports

Ten built-in reports answer the standing questions: what am I worth, where does the money go, what recurs, and what is unusual. The last one answers what you gained or lost converting currency. All of them read the canonical tables, and you can save your own SQL beside them.

One catalog serves every surface: `moneybin reports …` on the CLI, the `reports` MCP tool, and `moneybin export report`. Same report ids, same parameters, same masking.

## The ten built-in reports

| Command | Report id | Answers |
|---|---|---|
| [`reports net-worth`](../reference/cli/reports.md#moneybin-reports-net-worth) | `core:net_worth` | What am I worth in my home currency, and how has it moved? |
| [`reports net-worth-currencies`](../reference/cli/reports.md#moneybin-reports-net-worth-currencies) | `core:net_worth_currencies` | What am I worth per currency? |
| [`reports net-worth-accounts`](../reference/cli/reports.md#moneybin-reports-net-worth-accounts) | `core:net_worth_accounts` | What is each account's balance? |
| [`reports spending-trend`](../reference/cli/reports.md#moneybin-reports-spending-trend) | `core:spending_trend` | What goes out, by category and month, against last month, last year, and the trailing quarter? |
| [`reports cash-flow`](../reference/cli/reports.md#moneybin-reports-cash-flow) | `core:cash_flow` | In, out, and net, by month and account or category? |
| [`reports recurring-subscriptions`](../reference/cli/reports.md#moneybin-reports-recurring-subscriptions) | `core:recurring_subscriptions` | What recurs, how often, and what does it cost a year? |
| [`reports merchant-activity`](../reference/cli/reports.md#moneybin-reports-merchant-activity) | `core:merchant_activity` | Who gets paid, how much, how often, how recently? |
| [`reports large-transactions`](../reference/cli/reports.md#moneybin-reports-large-transactions) | `core:large_transactions` | What is large, and what is large *for this account or category*? |
| [`reports balance-drift`](../reference/cli/reports.md#moneybin-reports-balance-drift) | `core:balance_drift` | Where does a balance I asserted disagree with the transactions? |
| [`reports realized-fx`](../reference/cli/reports.md#moneybin-reports-realized-fx) | `core:realized_fx` | What gain or loss did a deliberate currency conversion realize? |

Each command's reference page lists every flag with its type and default. The flow reports exclude transfers between your own accounts and archived accounts.

### Net worth

Read each account's balance:

```bash
uv run moneybin reports net-worth-accounts
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name              ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Ally Bank savings …0002   │ USD           │       33,000.00 │                    - │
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

What to notice:

- **Date.** With no range the report reads the latest balance date. `--from-date 2025-06-30 --to-date 2025-06-30` reads that day instead, carrying each balance forward from the last one on or before it.
- **Home currency.** `account_balance_home` is empty here because this profile has no home currency yet. In the last hint, replace `<CODE>` with the home currency you choose.
- **Totals.** `net-worth-currencies` sums the same rows per currency, and `net-worth` into one home-currency total. None of the three takes an account filter.
- **Holdings.** Net worth is not valued from holdings yet: an account counts through its recorded balance. Read positions with `moneybin investments holdings`.

#### Leave an account out of net worth

Run `accounts set <id> --exclude`, then `moneybin refresh` or `moneybin transform apply`. The account drops out of both the per-currency and home-currency totals only after that second command. The exclusion is a setting the canonical account table picks up when it is rebuilt.

#### When a missing balance blanks the total

An account in net worth that holds value but has no balance at all blanks the `net-worth` total. Holding value means holdings, or any transaction.

`net-worth` says so under the table, and names the accounts. It also gives the balances it does know, per currency:

```text
! No complete net worth total: 1 account has no recorded balance
Without a balance: Brokerage
Known balances on 2025-12-31, not a total: 420,080.77 USD (4 of 5 accounts)
```

The same note explains the other gaps: no home currency, no exchange rate, or an account with no known currency. On a report with several dates it covers the latest date without a total. In JSON it is `summary.withheld_total`.

Two other places show the accounts:

- `net-worth-accounts` lists each one with an empty balance.
- `moneybin system doctor` names them under `net_worth_unanchored_accounts`.

To bring the total back:

1. Record a balance with `accounts balance assert`, or leave the account out with `accounts set <id> --exclude`.
2. Run `moneybin refresh`. The total returns once the rebuild picks the change up.

### Net worth over time

See how the total has moved. `net-worth` is a home-currency total, so it reports no total until the profile has a home currency. Set one first (output trimmed):

```bash
uv run moneybin profile set home_currency USD
```

Then bucket a year by month:

```bash
uv run moneybin reports net-worth --interval monthly --from-date 2025-01-01 --to-date 2025-12-31
```

```text
┏━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ home_currency_code ┃ balance_date ┃ unpriced_currency_count ┃  net_worth ┃ change_abs ┃
┡━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ USD                │ 2025-01-31   │                       0 │ 300,133.10 │          - │
│ USD                │ 2025-02-28   │                       0 │ 310,383.89 │ +10,250.79 │
│ USD                │ 2025-03-31   │                       0 │ 320,763.38 │ +10,379.49 │
│ USD                │ 2025-04-30   │                       0 │ 331,318.81 │ +10,555.43 │
│ USD                │ 2025-05-31   │                       0 │ 342,064.37 │ +10,745.56 │
│ USD                │ 2025-06-30   │                       0 │ 352,756.07 │ +10,691.70 │
│ USD                │ 2025-07-31   │                       0 │ 362,791.60 │ +10,035.53 │
│ USD                │ 2025-08-31   │                       0 │ 381,166.67 │ +18,375.07 │
│ USD                │ 2025-09-30   │                       0 │ 390,621.39 │  +9,454.72 │
│ USD                │ 2025-10-31   │                       0 │ 400,767.89 │ +10,146.50 │
│ USD                │ 2025-11-30   │                       0 │ 410,775.08 │ +10,007.19 │
│ USD                │ 2025-12-31   │                       0 │ 420,080.77 │  +9,305.69 │
└────────────────────┴──────────────┴─────────────────────────┴────────────┴────────────┘
5 of 12 columns shown — --wide for all

› The single latest-day total: moneybin reports net-worth
› The account-level breakdown: moneybin reports net-worth-accounts
› A recent window — rows return oldest-first, so a row limit keeps the earliest buckets, not the
most recent:
moneybin reports net-worth --interval monthly --from-date '<YYYY-MM-DD>'
```

What to notice:

- **Rows.** Each row is the bucket's last available balance date.
- **Change.** `change_abs` (with `change_pct` under `--wide`) compares a bucket to the one before it.
- **Currency.** `home_currency_code` names the currency the total is priced in.
- **Interval.** `--interval` is `daily`, `weekly` (ISO weeks starting Monday), or `monthly`.
- **Range.** Both bounds are optional. In the last hint, replace `<YYYY-MM-DD>` with the start date of the window you want.

### Spending

See what goes out, by category and month:

```bash
uv run moneybin reports spending-trend --from-month 2025-01 --to-month 2025-12
```

```text
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ category            ┃ currency_code ┃ year_month ┃ total_spend ┃                yoy_pct ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━┩
│                     │ USD           │ 2025-12    │    3,151.16 │  -0.050429258914392296 │
│ Housing & Utilities │ USD           │ 2025-12    │    2,641.06 │ -0.0016783216783216785 │
│ Shopping            │ USD           │ 2025-12    │    1,659.53 │     0.4079444128651299 │
│ Food & Drink        │ USD           │ 2025-12    │      967.39 │    0.05113383242967197 │
│ Other               │ USD           │ 2025-12    │      451.23 │      0.321820898145707 │
│ Services            │ USD           │ 2025-12    │      250.00 │                    0.0 │
│ Transportation      │ USD           │ 2025-12    │      241.04 │    -0.3999950215318746 │
│ Entertainment       │ USD           │ 2025-12    │      112.04 │   -0.27076282218172354 │
│ Healthcare          │ USD           │ 2025-12    │       66.92 │    -0.6928302579638299 │
│ Personal Care       │ USD           │ 2025-12    │        0.00 │                   -1.0 │
└─────────────────────┴───────────────┴────────────┴─────────────┴────────────────────────┘
5 of 12 columns shown — --wide for all

› Filtering to one category: moneybin reports spending-trend --category '<name>'
› Inflow, outflow, and net: moneybin reports cash-flow
› Recurring charge patterns: moneybin reports recurring-subscriptions
```

The full year is 120 rows; the eleven earlier months are trimmed here. What to notice:

- **Amounts.** `total_spend` is a positive absolute outflow, biggest category first within each month.
- **The blank category** is money nobody has categorized yet, which on this persona is the largest line. The [categorization guide](categorization.md) is how it shrinks.
- **Year over year.** `yoy_pct` is a fraction: `-0.05` is 5% less than the same month a year earlier. `-1.0` means the category spent nothing this month.
- **Window.** Omit both bounds for the last 12 calendar months. The comparison columns are computed over all history, so narrowing the window never blanks them.

#### Follow one category

`--category` keeps one line. `--compare mom` or `--compare trailing` swaps the comparison column shown:

```bash
uv run moneybin reports spending-trend --from-month 2025-01 --to-month 2025-12 --category "Food & Drink" --compare mom
```

```text
┏━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┓
┃ category     ┃ currency_code ┃ year_month ┃ total_spend ┃               mom_pct ┃
┡━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━┩
│ Food & Drink │ USD           │ 2025-01    │      876.71 │ -0.047396042723805584 │
│ Food & Drink │ USD           │ 2025-02    │    1,390.84 │      0.58643108895758 │
│ Food & Drink │ USD           │ 2025-03    │      814.71 │  -0.41423168732564497 │
│ Food & Drink │ USD           │ 2025-04    │    1,154.29 │     0.416810889764456 │
│ Food & Drink │ USD           │ 2025-05    │      800.06 │   -0.3068812863318577 │
│ Food & Drink │ USD           │ 2025-06    │      885.48 │   0.10676699247556434 │
│ Food & Drink │ USD           │ 2025-07    │      670.95 │  -0.24227537606721777 │
│ Food & Drink │ USD           │ 2025-08    │      940.29 │    0.4014308070646098 │
│ Food & Drink │ USD           │ 2025-09    │    1,140.32 │   0.21273224218060385 │
│ Food & Drink │ USD           │ 2025-10    │    1,058.10 │  -0.07210256770029466 │
│ Food & Drink │ USD           │ 2025-11    │      991.80 │  -0.06265948398072016 │
│ Food & Drink │ USD           │ 2025-12    │      967.39 │  -0.02461181689856826 │
└──────────────┴───────────────┴────────────┴─────────────┴───────────────────────┘
5 of 12 columns shown — --wide for all

› Filtering to one category: moneybin reports spending-trend --category '<name>'
› Inflow, outflow, and net: moneybin reports cash-flow
› Recurring charge patterns: moneybin reports recurring-subscriptions
```

### Cash flow

See money in, out, and net by month:

```bash
uv run moneybin reports cash-flow --from-month 2025-07 --to-month 2025-12 --by category
```

```text
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━┓
┃ category            ┃ currency_code ┃ year_month ┃        net ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━┩
│ Income              │ USD           │ 2025-12    │ +16,055.80 │
│ Housing & Utilities │ USD           │ 2025-12    │  −2,641.06 │
│ Shopping            │ USD           │ 2025-12    │  −1,659.53 │
│ Food & Drink        │ USD           │ 2025-12    │    −967.39 │
│ Other               │ USD           │ 2025-12    │    −451.23 │
│                     │ USD           │ 2025-12    │    −360.90 │
│ Services            │ USD           │ 2025-12    │    −250.00 │
│ Transportation      │ USD           │ 2025-12    │    −241.04 │
│ Entertainment       │ USD           │ 2025-12    │    −112.04 │
│ Healthcare          │ USD           │ 2025-12    │     −66.92 │
└─────────────────────┴───────────────┴────────────┴────────────┘
4 of 7 columns shown — --wide for all

› Regrouping by category: moneybin reports cash-flow --by category
› Outflow-only MoM and YoY trends: moneybin reports spending-trend
```

Six months is 64 rows; July through November are trimmed here. What to notice:

- **Signs.** Cash flow is signed: income positive, spending negative. `spending-trend` is outflow only and unsigned.
- **Grouping.** `--by account` groups by account instead, and the default `account-and-category` gives one row per pair.
- **More columns.** `inflow` and `outflow` are among the `--wide` columns.

### Recurring

Find what recurs, how often, and what it costs a year:

```bash
uv run moneybin reports recurring-subscriptions
```

```text
recurring_subscriptions has no rows with its defaults (min_confidence=0.5, status=active).
```

No rows, and the command names the defaults it searched with. The default lists active streams only, and on live data that is what you want. The demo's data ends on the last December 31, and this transcript was captured in December, when every stream had lapsed. Rerun the demo in January and the same command lists them as active.

Here, ask for everything:

```bash
uv run moneybin reports recurring-subscriptions --status all
```

```text
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┓
┃ merchant_normalized ┃ currency_code ┃ cadence ┃ status   ┃ annualized_cost ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━┩
│ Mortgage Payment    │ USD           │ monthly │ inactive │       25,200.00 │
│ (uncategorized)     │ USD           │ monthly │ inactive │        6,000.00 │
│ Auto Insurance      │ USD           │ monthly │ inactive │        2,220.00 │
│ Phone Plan          │ USD           │ monthly │ inactive │        1,740.00 │
│ Internet Service    │ USD           │ monthly │ inactive │        1,068.00 │
│ Life Insurance      │ USD           │ monthly │ inactive │          780.00 │
│ Netflix             │ USD           │ monthly │ inactive │          239.88 │
│ Spotify             │ USD           │ monthly │ inactive │          203.88 │
│ Disney+             │ USD           │ monthly │ inactive │          167.88 │
└─────────────────────┴───────────────┴─────────┴──────────┴─────────────────┘
5 of 13 columns shown — --wide for all
```

What to notice:

- **Rows.** A row is a merchant whose charges land at a steady interval; `cadence` names the interval.
- **Cost.** `annualized_cost` is the average charge scaled to a year.
- **Confidence.** `confidence` (a `--wide` column, 0 to 1) says how steady the interval is. `--min-confidence` filters on it, `0.5` by default.
- **No merchant.** `(uncategorized)` collects recurring charges with no merchant match.

#### Active, inactive, and cancelled

A stream counts as active while its last charge is within 60 days or two cadence intervals, whichever is longer. `--status` defaults to `active`.

There is no "mark as cancelled" yet. A cancelled subscription goes inactive on its own once its last charge is older than that window.

### Merchants

See who gets paid, how much, how often, and how recently:

```bash
uv run moneybin reports merchant-activity --top 10
```

```text
┏━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━┓
┃ merchant_normalized ┃ currency_code ┃ last_seen  ┃ txn_count ┃ total_spend ┃
┡━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━┩
│ (uncategorized)     │ USD           │ 2025-12-30 │       413 │   89,334.18 │
│ Mortgage Payment    │ USD           │ 2025-12-01 │        36 │   75,600.00 │
│ Auto Insurance      │ USD           │ 2025-12-05 │        36 │    6,660.00 │
│ Costco              │ USD           │ 2025-12-10 │        45 │    6,441.18 │
│ Electric Company    │ USD           │ 2025-12-15 │        36 │    5,492.22 │
│ Phone Plan          │ USD           │ 2025-12-08 │        36 │    5,220.00 │
│ Trader Joe's        │ USD           │ 2025-12-29 │        54 │    3,260.58 │
│ Internet Service    │ USD           │ 2025-12-10 │        36 │    3,204.00 │
│ Apple Store         │ USD           │ 2025-12-11 │        21 │    3,147.23 │
│ Gas Utility         │ USD           │ 2025-12-18 │        36 │    3,110.78 │
└─────────────────────┴───────────────┴────────────┴───────────┴─────────────┘
5 of 14 columns shown — --wide for all
```

What to notice:

- **Scope.** These are lifetime totals, `--top 25` by default, sorted by `spend` or by `count` or `recent`.
- **Amounts.** `total_spend` is absolute outflow. `--wide` adds the signed decomposition: `total_inflow`, `total_outflow`, `avg_amount`, and `median_amount`.
- **More columns.** `--wide` also adds first seen, active months, account count, and the modal category.
- **No merchant.** The `(uncategorized)` row is every transaction with no merchant resolved. It leads here because this persona has had no merchant curation.

### Large transactions

Rank transactions by absolute amount:

```bash
uv run moneybin reports large-transactions --top 10
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ account_name              ┃ description          ┃ currency_code ┃ txn_date   ┃    amount ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-02-28 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-09-26 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-12-19 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-07-04 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-07-18 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-11-21 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-04-25 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-09-12 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-01-03 │ +4,455.78 │
│ Chase Bank checking …0001 │ DIRECT DEP Acme Corp │ USD           │ 2025-01-31 │ +4,455.78 │
└───────────────────────────┴──────────────────────┴───────────────┴────────────┴───────────┘
5 of 13 columns shown — --wide for all
```

On a salaried persona the top ten are ten paychecks.

#### Find what is large for its account or category

The useful lens is `--anomaly`. It keeps only rows more than 2.5 robust standard deviations above the typical size in their own account or category:

```bash
uv run moneybin reports large-transactions --anomaly category
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━┓
┃ account_name              ┃ description      ┃ currency_code ┃ txn_date   ┃    amount ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━┩
│ Chase Bank checking …0001 │ Mortgage Payment │ USD           │ 2025-08-01 │ −2,100.00 │
│ Chase Bank checking …0001 │ Mortgage Payment │ USD           │ 2025-04-01 │ −2,100.00 │
│ Chase Bank checking …0001 │ Mortgage Payment │ USD           │ 2023-07-01 │ −2,100.00 │
│ Chase Bank checking …0001 │ Mortgage Payment │ USD           │ 2024-05-01 │ −2,100.00 │
│ Chase Bank checking …0001 │ Mortgage Payment │ USD           │ 2023-11-01 │ −2,100.00 │
└───────────────────────────┴──────────────────┴───────────────┴────────────┴───────────┘
5 of 13 columns shown — --wide for all
```

Twenty-five rows come back on this persona (the default `--top`); twenty are trimmed here. Every one is the mortgage: in the `Housing & Utilities` category, a 2,100 payment is an outlier next to the utility bills. That is exactly the question this lens answers.

The two z-scores and `is_top_100` are `--wide` columns.

### Balance drift

Check a balance you typed from a statement against the transactions. It is the report that tells you an import is missing rows.

```bash
uv run moneybin reports balance-drift
```

```text
balance_drift has no rows with its defaults (status=all).
› Recording a balance to check against:
moneybin accounts balance assert '<account>' '<YYYY-MM-DD>' '<amount>'
```

No rows on the demo, because drift needs an assertion: a statement balance recorded with `accounts balance assert`. Once you have recorded one:

- **Rows.** Each assertion becomes one row comparing the asserted figure to the balance the transactions imply on that date.
- **Status.** Each row has one of six: `clean`, `warning`, `drift`, `no-data`, `currency-mismatch`, or `investment-ledger`.
- **Freshness.** An assertion shows up on the next run. The computed balance it is compared against comes from the last rebuild, so run `moneybin refresh` or `moneybin transform apply` after an import.

### Realized FX

See what gain or loss a deliberate currency conversion realized:

```bash
uv run moneybin reports realized-fx --currency EUR --coverage complete
```

```text
No rows matched realized_fx (currency=EUR, coverage=complete).
```

No rows on the demo: the family persona holds only USD accounts and never converts currency, so no Currency lot is ever consumed. On a profile that does convert:

- **Rows.** Each complete row is one consumed Currency lot from a deliberate conversion. One disposal can produce several rows with different acquisition dates and bases.
- **Row identity.** `realized_fx_gain_id` is the row's own stable identifier. It distinguishes the several rows of a multi-lot disposal even when two lots land on the same gain or loss.
- **Incomplete rows** stay visible by default and carry a closed `coverage_reason` in the wide output.
- **Unmatched inventory.** An unmatched-inventory placeholder has no `currency_lot_id`. It remains visible as an incomplete row instead of disappearing from the total.

#### Units

The row is deliberately mixed-unit:

| Column | Unit |
|---|---|
| `disposed_amount` | `currency_code` |
| `proceeds`, `cost_basis`, `fee_amount`, `gain_loss` | `home_currency` |

`--display-currency` does not re-price these historical accounting amounts.

#### Columns and filters

- **Default columns:** `realized_fx_gain_id`, `currency_code`, `home_currency`, `coverage_status`, `disposal_date`, and `gain_loss`.
- **`--wide`** adds `disposed_amount` plus the conversion, lot, account, source, rate, and transfer lineage.
- **Filters:** `--from-date`, `--to-date`, `--currency`, and `--coverage complete|incomplete|all`.

Whole-conversion leg totals remain in `core.bridge_currency_conversions` rather than repeating on these per-lot rows. The same report is available to an agent as `reports(report_id='core:realized_fx')`.

## Reading the output

- **Default columns.** A text table shows the columns that answer the question; the footer (`5 of 12 columns shown — --wide for all`) counts the rest.
- **All columns.** `--wide` renders every column on every report command and on `reports run`. JSON always carries all of them.
- **Signs.** `spending-trend`, `merchant-activity`, and `recurring-subscriptions` report outflow as positive absolute amounts. `cash-flow`, `large-transactions`, and every transaction listing are signed: negative is money out.
- **The `›` lines.** Each one is a reason followed by the CLI command that acts on it. The line ends in something you can paste into the shell.

A hint that names an argument writes it as a placeholder (`--category '<name>'`). A report that masked one of its columns adds the hint `moneybin reports explain <id>`. The same hints reach an assistant as the envelope's `actions`.

### Several currencies in one table

Every ordinary built-in row carries a `currency_code`, and a built-in never blends two known currencies into one figure. `realized-fx` additionally names `home_currency` because its row is deliberately mixed-unit. A saved report inherits whatever its own SQL does.

A multi-currency profile gets its rows interleaved per currency, best-ranked first within each. A capped result therefore holds every currency that fits inside the cap; a `--limit` smaller than the number of currencies still drops some.

To price every row into one currency, see [One display currency](#one-display-currency).

### Rows with no currency

Rows with no currency at all pool into one unknown segment and are summed together, because nothing can tell two unknowns apart. `system doctor` fails on any such account.

Set the currency before trusting a total: run `accounts set --currency`, then `moneybin refresh` or `moneybin transform apply`. The second command is needed because the account table is rebuilt rather than read live.

### Results cut by a limit

`summary.has_more` in the JSON output says the cap cut the result. A report has no page after the first, so raise `--limit` to see the rest.

### Freshness

Every built-in reads views over the canonical tables, so it reflects the last import or `moneybin refresh` the moment that finishes. Nothing is cached between runs. Three cases differ:

- **An import run with `--no-refresh`.** Its rows reach the canonical tables only after `moneybin refresh` or `moneybin transform apply`.
- **`balance-drift`.** The assertion is live; the computed balance is not. See [Balance drift](#balance-drift).
- **A saved report** is as fresh as what it reads. Over `raw.*` or the `prep.*` views it sees an import at once. Over `core.*` or `reports.*` it waits for that same transform.

### Listing transactions instead

When the question is "show me the transactions", use one of these:

- `moneybin transactions list` filters by `--account`, `--from`/`--to`, `--merchant`, `--category`, `--amount-min`/`--amount-max`, and `--description`.
- `moneybin sql query` takes a `SELECT`, `WITH`, `DESCRIBE`, or `SHOW` over the `core`, `app`, `reports`, `raw`, and `prep` schemas.

## One display currency

`--display-currency EUR` prices a report into one currency at read time; the MCP tool's parameter is `display_currency`. Omit the flag and the target is the profile's home currency (`profile set home_currency EUR`). Nothing converted is ever stored: the original amount and currency stay in every table.

The [multi-currency guide](multi-currency.md) covers where a row's currency comes from. It also shows what a mixed-currency profile reads like before it has a home currency set.

### Which reports convert

Five reports convert, because each of their rows is one event on one date:

| Report | Priced at |
|---|---|
| `net-worth`, `net-worth-currencies`, `net-worth-accounts` | Balance date |
| `large-transactions` | Transaction date |
| `balance-drift` | Assertion date |

The other five never convert:

- **`spending-trend`, `cash-flow`, `recurring-subscriptions`, and `merchant-activity`** aggregate with the currency in their grouping key. A row is already a per-currency subtotal and stays one.
- **`realized-fx`** stays mixed-unit by design; see [its units](#units).

[Features](../features.md#reading-a-report-in-one-currency) has the full rule set. The [`large-transactions` reference](../reference/cli/reports.md#moneybin-reports-large-transactions) says which anomaly columns a converted read blanks and why.

### Default currency and fallbacks

- **With a home currency,** the five converting reports are priced into it whenever the rates are on disk. They fall back quietly when the rates are not.
- **With no home currency,** each row reads in its own currency.
- **When a rate is missing,** a converting report also reads each row in its own currency.

The three net-worth reports are the exception to that last case: their home-currency columns come back NULL. The view computes those columns, and a missing rate leaves nothing to show.

### Net worth needs a home currency

The three net-worth reports get no total on a profile that has never set a home currency. `net_worth`, `net_worth_home`, and `account_balance_home` are NULL and `unpriced_currency_count` is at least 1, in a single currency as much as in five. `net-worth` says the home currency is missing and lists the balances it knows. Set one with `profile set home_currency <CODE>`.

The view itself builds those columns, by joining each balance to the profile's home currency. A display currency re-prices them afterwards, from the home currency rather than from each row's own. It cannot stand in for a home currency that was never set.

### Get the rates

Rates come from `moneybin refresh`. It caches the direct provider pairs your own rows imply for the home currency and declared display targets (`profile set display_currency_targets EUR,GBP`).

A target with no stored rates falls back, and the report says so instead of guessing:

```bash
uv run moneybin reports net-worth-accounts --display-currency EUR
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name              ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Ally Bank savings …0002   │ USD           │       33,000.00 │            33,000.00 │
│ Chase Bank checking …0001 │ USD           │      387,080.77 │           387,080.77 │
│ Chase Bank credit card    │ USD           │            0.00 │                 0.00 │
│ Citi credit card          │ USD           │            0.00 │                 0.00 │
└───────────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all

› The single home-currency total: moneybin reports net-worth
› The currency-level breakdown: moneybin reports net-worth-currencies
```

Between the table and the hints the command prints the reason, two lines trimmed from the transcript above: `! USD->EUR is unfetched: refresh gathers rates only into the home currency and declared display currencies; run 'moneybin profile set display_currency_targets EUR', then 'moneybin refresh'`. In JSON the same sentence is `summary.degraded_reason`.

The reason names the pair and what is wrong with it:

- **Unfetched:** a refresh fills it.
- **Unsupported:** only `moneybin fx set` can fill it, because the rate provider never publishes that currency.

Here EUR is neither the home currency nor a declared target, so a refresh alone does not fetch it. Pick one fix:

- **Declare EUR as a target,** as the message says. Refresh then gathers the direct USD→EUR pair for currencies your rows hold.
- **Make EUR the home currency:** `profile set home_currency EUR`, then `moneybin refresh`.
- **Record the pair yourself** with `moneybin fx set`.

### Read the unconverted amounts

`home_currency` takes an ISO code and has no unset. On a home-currency profile, the unconverted read is therefore `moneybin sql query` over the report's view:

- `reports.net_worth`
- `reports.net_worth_currencies`
- `reports.net_worth_accounts`
- `reports.large_transactions`
- `reports.balance_drift`

## Run any report by id

`reports list` prints the whole catalog: name, id, tier, parameters, description. `--tier` filters, and `--include-archived` adds saved reports you have archived.

Reports come in three tiers:

- **`builtin`:** the ten above, ids prefixed `core:`.
- **`extension`:** reports a MoneyBin extension package registers.
- **`user`:** yours, ids prefixed `user:`.

`reports run HANDLE` executes any of them by id or name:

```bash
uv run moneybin reports run core:net_worth_accounts
```

```text
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━┓
┃ account_name              ┃ currency_code ┃ account_balance ┃ account_balance_home ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━┩
│ Ally Bank savings …0002   │ USD           │       33,000.00 │            33,000.00 │
│ Chase Bank checking …0001 │ USD           │      387,080.77 │           387,080.77 │
│ Chase Bank credit card    │ USD           │            0.00 │                 0.00 │
│ Citi credit card          │ USD           │            0.00 │                 0.00 │
└───────────────────────────┴───────────────┴─────────────────┴──────────────────────┘
4 of 14 columns shown — --wide for all

› The single home-currency total: moneybin reports net-worth
› The currency-level breakdown: moneybin reports net-worth-currencies
```

Pass `--param key=value` for each parameter and `--limit` for a row cap. When a report has a dedicated command, that command is the better read. `reports run` prints default columns, the footer, and the `›` hints without the dedicated layout, such as `spending-trend`'s chosen comparison column.

### See the SQL and privacy classes

`reports explain HANDLE` runs nothing. It prints:

- the report's description
- every output column, with its privacy class and where it comes from
- the tables the report reads
- the SQL in bound and template form, for a report that is a `SELECT`

```bash
uv run moneybin reports explain core:spending_trend
```

```text
Report explanation
Report:      core:spending_trend
Tier:        builtin
Description: Monthly spending trend with MoM, YoY, and 3-month-trailing deltas.
Reads:       reports.spending_trend
Graduation:  already_materialized
Updated:     -
┏━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━┓
┃ column           ┃ class      ┃ origin   ┃ upstream ┃
┡━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━┩
│ year_month       │ txn_date   │ upstream │ -        │
│ category         │ category   │ upstream │ -        │
│ currency_code    │ currency   │ upstream │ -        │
│ total_spend      │ txn_amount │ upstream │ -        │
│ txn_count        │ aggregate  │ upstream │ -        │
│ prev_month_spend │ txn_amount │ upstream │ -        │
│ mom_delta        │ txn_amount │ upstream │ -        │
│ mom_pct          │ aggregate  │ upstream │ -        │
│ prev_year_spend  │ txn_amount │ upstream │ -        │
│ yoy_delta        │ txn_amount │ upstream │ -        │
│ yoy_pct          │ aggregate  │ upstream │ -        │
│ trailing_3mo_avg │ txn_amount │ upstream │ -        │
└──────────────────┴────────────┴──────────┴──────────┘
```

Trimmed here:

- the description's second paragraph and the blank line before it, which wraps at this width
- the `SQL:` and `Template:` blocks that follow the table
- the closing `Withheld from the rendered SQL (classed above the lowest tier): ?1, ?2` line

What to notice:

- **`class`** decides masking when the report leaves the machine through MCP or an export.
- **`Graduation`** says whether the report could be materialized as a view of its own.
- **`Updated`** prints `-` because a built-in has no edit date.

To run the SQL yourself with `moneybin sql query`, first replace each `?` with a literal, because `sql query` binds nothing. The date bounds stay withheld as `?` because their values carry a privacy class. This query reads the `reports.spending_trend` view, which the [data model](../reference/data-model.md) documents column by column.

## Save your own report

A saved report is a read-only `SELECT` stored in the profile, with typed parameters. It runs and exports through the same catalog as the built-ins.

1. Save the query. Write `$name` where a value goes and declare it with `--param name:type`:

    ```bash
    uv run moneybin reports create coffee --sql "SELECT merchant_name, currency_code, SUM(amount) AS spend FROM core.fct_transactions WHERE category = \$category GROUP BY merchant_name, currency_code QUALIFY ROW_NUMBER() OVER (PARTITION BY currency_code ORDER BY spend) BETWEEN 1 AND 5 ORDER BY currency_code, spend" --param category:str --description "Top merchants in one category"
    ```

    ```text
    Report saved
    Report:    coffee
    Report ID: user:r4e8db8ea2568
    ```

2. Run it by name:

    ```bash
    uv run moneybin reports run coffee --param "category=Food & Drink"
    ```

    ```text
    ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━┓
    ┃ merchant_name ┃ currency_code ┃     spend ┃
    ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━┩
    │ Costco        │ USD           │ −6,441.18 │
    │ Trader Joe's  │ USD           │ −3,260.58 │
    │ Kroger        │ USD           │ −2,842.24 │
    │ Instacart     │ USD           │ −2,391.18 │
    │ Whole Foods   │ USD           │ −2,329.06 │
    └───────────────┴───────────────┴───────────┘
    ```

3. Check each column's privacy class and where it comes from:

    ```bash
    uv run moneybin reports explain coffee --param "category=Food & Drink"
    ```

    ```text
    Report explanation
    Report:      user:r4e8db8ea2568
    Tier:        user
    Description: Top merchants in one category
    Reads:       core.fct_transactions
    Graduation:  eligible
    Updated:     2026-09-27 12:01:40.543148
    ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
    ┃ column        ┃ class         ┃ origin   ┃ upstream                            ┃
    ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
    │ merchant_name │ merchant_name │ upstream │ core.fct_transactions.merchant_name │
    │ currency_code │ currency      │ upstream │ core.fct_transactions.currency_code │
    │ spend         │ txn_amount    │ computed │ -                                   │
    └───────────────┴───────────────┴──────────┴─────────────────────────────────────┘
    ```

The `SQL:` and `Template:` lines under the last table are trimmed. They print the saved query in bound and template form, each on one line that is never wrapped or cropped however long the query is.

### Query and parameter options

- **Types** are `str`, `int`, `float`, `bool`, `date`, or `decimal`.
- **Defaults** are written `name:type=value`; a parameter with no default is required.
- **`--sql-file`** takes the query from a file instead.

### Keep currencies apart

Saving a report checks that the query runs and nothing about its arithmetic, so keeping currencies apart in your own SQL is on you.

The query above shows how. `currency_code` sits in the grouping key and the rank is taken within it. A profile holding two currencies gets a top five per currency rather than one sum across both. The built-ins do it this same way.

### What a saved report masks

You never declare anything about privacy. A saved report runs against views that already hide account and routing numbers, the way [`moneybin sql query`](sql-access.md) does. A full number reads as a stand-in such as `****5678~a3b54a21`, and every count, sum and score is the real answer. `reports create` names the hidden columns your query reads.

- **A filter on a full number finds nothing.** Use `moneybin accounts resolve` to find an account by its number, then filter on its account ID.
- **The part after `~` changes from one run to the next,** so don't store it.
- **Redacted exports go further,** because a saved report's column names, parameter names, and SQL are your own text. [Export a report](#export-a-report) says what is withheld.
- **`raw.*` and `prep.*`** declare few columns, so everything else a report reads there is returned as stored. An AI app needs your remembered PDF consent to run a report over `raw.pdf_*`.

Keep saved reports on `core.*` and `reports.*` unless you have read [what the AI provider sees](what-the-ai-sees.md).

### List, archive, and delete

List your saved reports:

```bash
uv run moneybin reports list --tier user
```

```text
┏━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ name   ┃ report_id          ┃ tier ┃ parameters ┃ description                   ┃
┡━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ coffee │ user:r4e8db8ea2568 │ user │ category   │ Top merchants in one category │
└────────┴────────────────────┴──────┴────────────┴───────────────────────────────┘
```

Archive one to hide it from that list; `--restore` unarchives it:

```bash
uv run moneybin reports set coffee --archive
```

```text
Report updated
Report:    coffee
Report ID: user:r4e8db8ea2568
```

Include archived reports in the list:

```bash
uv run moneybin reports list --include-archived --tier user
```

```text
┏━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ name   ┃ report_id          ┃ tier            ┃ parameters ┃ description                   ┃
┡━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ coffee │ user:r4e8db8ea2568 │ user [archived] │ category   │ Top merchants in one category │
└────────┴────────────────────┴─────────────────┴────────────┴───────────────────────────────┘
```

Delete one. A delete is audited, and `system audit undo` brings the report back:

```bash
uv run moneybin reports delete coffee --yes
```

```text
Report deleted
Report:    coffee
Report ID: user:r4e8db8ea2568
```

`reports set` also renames (`--name`), re-describes, and replaces the SQL or the parameters, checking the query again when it does.

## Export a report

`moneybin export report REPORT_ID` writes any catalog report, built-in or saved, with `--param` bound the same way. It writes to a named local destination as CSV, Parquet, or XLSX, or to a Google Sheet in the sheet's own format.

Masking applies on the way out; `--unredacted` is an explicit per-run choice. A redacted export of a saved report also withholds what you authored:

| In a redacted export | Built-in report | Saved report |
|---|---|---|
| Column names | Real names | `redacted_column_1`, `redacted_column_2`, and so on |
| Parameter names | Real names | `redacted_parameter_*` |
| Parameter values | Kept | `*****` in the receipt |
| SQL | Kept | Left out of the receipt |
| Rows | As the report returns them | As the report returns them |

The rows are not edited. A column you wrote to return a parameter or a fixed value, such as `$account AS echoed` or `'checking' AS kind`, appears in the file as written. Remove that column from the report before you share a redacted export of it.

The [export section of the CLI reference](cli-reference.md#export) and the [Google Sheets guide](connect-gsheet.md) cover destinations.

## JSON output

`--output json` on any report returns the standard envelope with every column, not the default set:

```bash
uv run moneybin reports run core:recurring_subscriptions --param status=all --limit 2 --output json | jq .
```

```json
{
  "status": "ok",
  "summary": {
    "total_count": 9,
    "returned_count": 2,
    "has_more": true,
    "sensitivity": "high",
    "display_currency": "USD"
  },
  "data": [
    {
      "merchant_id": "08120b42996c",
      "merchant_normalized": "Mortgage Payment",
      "currency_code": "USD",
      "cadence": "monthly",
      "status": "inactive",
      "first_seen": "2025-07-01",
      "last_seen": "2025-12-01",
      "interval_days_avg": 30.6,
      "interval_days_stddev": 0.5477225575051665,
      "confidence": 0.9608769601782023,
      "occurrence_count": 6,
      "avg_amount": 2100.0,
      "annualized_cost": 25200.0
    },
    {
      "merchant_id": null,
      "merchant_normalized": "(uncategorized)",
      "currency_code": "USD",
      "cadence": "monthly",
      "status": "inactive",
      "first_seen": "2025-07-05",
      "last_seen": "2025-12-05",
      "interval_days_avg": 30.6,
      "interval_days_stddev": 0.5477225575051665,
      "confidence": 0.9608769601782023,
      "occurrence_count": 6,
      "avg_amount": 500.0,
      "annualized_cost": 6000.0
    }
  ],
  "actions": []
}
```

What to notice:

- **`has_more`** says the `--limit` cut the result.
- **`total_count`** is every row the report matches: `9` here. The uncapped `--status all` run [earlier on this page](#recurring) shows the same nine.
- **`sensitivity`** is the highest privacy class among the returned columns. The [MCP server guide](mcp-server.md) says what the server does with it.
- **`display_currency`** names the currency the amounts are in. A converted read adds `applied_rates` and, when a row could not be priced, `degraded_reason`.
- **`withheld_total`** appears when `net-worth` returns a date with no total. It names what is missing and the known balances per currency.
- **`actions`** carries the `›` lines.

A column's privacy class says what it reveals: a merchant, an amount, an account id. It decides what is masked when the value leaves the machine through MCP or an export. The envelope's full contract is in the [CLI reference](cli-reference.md#output-envelopes).

`reports run` caps at 1,000,000 rows even with no flag.

## From an AI client

The `reports` MCP tool is the same catalog. Called with no `report_id` it returns the catalog; with one it runs the report:

```text
reports(report_id='core:spending_trend', parameters={'category': 'Food & Drink', 'from_month': '2025-01'})
```

- **`parameters`** is a dictionary keyed by the names `reports explain` lists.
- **`display_currency`** works as [described above](#one-display-currency).
- **Row cap.** The tool also takes a row cap (`MONEYBIN_MCP__MAX_ROWS`, 1,000 by default).
- **Response.** It is the [JSON envelope](#json-output) above.

Saving, editing, and deleting reports is CLI-only; the tool reads the catalog and runs it. It never takes SQL. `sql_query` does, read-only, over `core`, `reports`, and `app`, plus `raw` and `prep`, where few columns are declared.

The [MCP server guide](mcp-server.md) covers the envelope and sensitivity tiers, and the [tool reference](../reference/mcp-tools.md#reports) lists every parameter.

## Next steps

- [`moneybin reports` reference](../reference/cli/reports.md): every flag, type, and default.
- [Multi-currency guide](multi-currency.md): a worked profile holding several currencies.
- [What the AI provider sees](what-the-ai-sees.md): what reaches the model when an assistant runs a report.

## About the transcripts

The table and receipt excerpts come from the family demo persona at a 100-column width, trimmed only by whole lines:

```bash
uv run moneybin demo --persona family
```

That build ends with a `Demo profile ready` receipt: 4 accounts saved, 2886 transactions saved, 2473 categorized, net worth 420,080.77, one doctor warning. The warning fires because the balances are more than 30 days old. It covers three calendar years ending on the last complete one, with two bank accounts and two credit cards, seed 42.

The seed fixes the figures within one calendar year. The window ends on the last complete year and `demo` has no option to pin it. A rerun after January 1 therefore shifts every date-bound number a year forward while the shapes hold.

The affected next-step lines were refreshed separately with the current renderer and report actions without reopening the profile. Retained tables and receipts are from the original capture.
