# Sync: Plaid Investments Provider

## Status
<!-- draft | ready | in-progress | implemented -->
implemented

## Goal

Second Plaid product child: Plaid Investments. Pull securities, investment
transactions, and holdings snapshots for connected brokerage/retirement accounts
through moneybin-sync, land them in provider-specific raw tables, resolve
security identity to the canonical catalog, and flow investment events into
`core.fct_investment_transactions` — where the shipped cost-basis engine derives
lots, realized gains, and holdings with **no engine changes**. Once Plaid rows
reach the ledger, everything downstream is existing machinery.

## Background

- [`sync-overview.md`](sync-overview.md) — umbrella spec: interaction model,
  `SyncClient`, CLI/MCP surface, provider contract. This spec adds no new
  commands or tools; investments ride the existing surface.
- [`sync-plaid.md`](sync-plaid.md) — sibling: Plaid Transactions (M1G Phase 1,
  shipped). This spec mirrors its raw/staging/core pattern, its metadata-column
  conventions, and its `sync pull` job flow.
- [`investments-data-model.md`](investments-data-model.md) — the M1J.1
  foundation child (shipped PR #300). Its **Plaid Investments Readiness**
  section pressure-tested every contract this spec builds on against
  `plaid/plaid-openapi` `2020-09-14.yml` @ `6abd747c` (2026-07-04); the
  taxonomy mapping below is restated from there verbatim.
- [`investments-overview.md`](investments-overview.md) — the M1J umbrella; this
  spec is the first "already-carved child" to land.
- [`merchant-entity-resolution.md`](merchant-entity-resolution.md) (M1T) — the
  provider-id binding + review-queue pattern security identity mirrors, per
  `investments-data-model.md` Requirement 3's explicit anticipation.
- [`account-identity-resolution.md`](account-identity-resolution.md) (M1S) —
  the `app.account_links` resolution staging views join through.
- [ADR-007: JSON over Parquet](../decisions/007-json-over-parquet-for-sync.md).
- Addresses: **M1G.4** (Plaid product breadth) in service of **M1J**
  (investments milestone; gated child). Sequenced before M1X (account subtype
  detail + Plaid Liabilities) per the post-release wave in
  [`roadmap.md`](../roadmap.md).

## Requirements

1. **Unified pull.** Investments data arrives through the existing
   `moneybin sync pull` job — no new CLI command, MCP tool, or job type. The
   `/sync/data` response is extended with three optional arrays (below); a
   payload without them loads exactly as today. Plaid-side mechanics (holdings
   are always a full snapshot; investment transactions are date-range queries
   with a server-owned watermark; there is no cursor) are server-internal per
   the "sync server is opaque" design principle.
   MCP callers use `sync_pull`; `sync_status` remains the single status read
   for connection health and link-session inspection.
2. **Max-capture raw.** Four new tables — `raw.plaid_securities`,
   `raw.plaid_investment_transactions`, `raw.plaid_investment_holdings`, and
   `raw.plaid_investment_holding_lots` (the per-lot `tax_lots[]` detail) —
   preserve Plaid's native shape faithfully, keyed for idempotent re-load
   (`INSERT OR REPLACE`). The **transactional** pair (`raw.plaid_securities`,
   `raw.plaid_investment_transactions`) keys like the shipped cash tables —
   provider id scoped by `source_origin`, **not** by `source_file` — so a later
   sync job that re-delivers the same row **replaces** it rather than
   duplicating it (overlapping date-range pulls are Plaid's normal investments
   behavior), with `source_file = sync_{job_id}` kept only as lineage. The
   [M1J.7 raw-observation amendment](#m1j7-raw-observation-amendment)
   supersedes that transaction-table replacement rule with append-only content
   revisions and separate delivery receipts.
   **snapshot** pair (`raw.plaid_investment_holdings`,
   `raw.plaid_investment_holding_lots`) still scopes by `source_origin` (like all
   Plaid raw tables) **and** additionally makes `source_file` *part of the PK*:
   each sync writes a distinct point-in-time snapshot that is deliberately
   retained, not replaced (see the snapshot-identity note under those tables).
   No data loss, no duplicate rows on re-sync, and two items that share a
   provider-local `(account_id, security_id)` never collide.
3. **Sign faithfulness.** Plaid investment `amount` is **positive = cash out**
   — the exact opposite of the ledger convention (negative = cash out). Raw
   preserves Plaid's convention; the flip happens exclusively in
   `prep.stg_plaid__investment_transactions`. Plaid `quantity` already matches
   the ledger convention (signed: + acquire, − dispose) and is not flipped.
4. **Taxonomy mapping in staging.** Plaid's 6 types × 48 subtypes map onto the
   closed 14-value ledger `type` (+ `subtype` refinement) per the table locked
   in `investments-data-model.md` — restated below. Lifecycle rows (`cancel`,
   `cash/pending credit`, `cash/pending debit`, `transfer/request`) are
   captured in raw but excluded at staging.
5. **Provider fidelity to core.** Plaid's original type/subtype strings are
   preserved end-to-end as two new nullable columns on
   `core.fct_investment_transactions`: `provider_type`, `provider_subtype` —
   the same promotion `original_description` received on
   `core.fct_transactions`. NULL for manual entry; the future OFX child
   populates them from `<INVTRANLIST>` types. This is an additive column
   migration and supersedes the foundation spec's "no core migration" note.
6. **Security identity mirrors M1T.** Two new tables — `app.security_links`
   (provider-ref → canonical `security_id` binding) +
   `app.security_link_decisions` (fuzzy-match review queue) — with a
   `SecurityResolver` running adopt-or-mint before transforms: adopt bound →
   auto-bind strong identifier → **provisional-mint + propose merge** on a
   fuzzy match or an ambiguous identifier tie (never auto-pick between tied
   candidates) → mint into `app.securities` with `created_by = 'plaid'`.
   Every rung ends with an accepted binding, so **every security-bearing row
   reaches the ledger on the sync that delivered it** — the cost-basis engine
   skips NULL-`security_id` events, so a held-out-pending-review row would
   silently understate lots and gains. `core.dim_securities` **remains a
   catalog view** (the merchant precedent); the foundation model's "Future:
   UNION ALL from staging" comment is superseded by this spec.
7. **Holdings are store-don't-trust for *valuation*.** Broker-reported holdings
   land as dated snapshots and surface as clearly-labeled, non-authoritative
   `provider_reported_*` reconciliation columns on `core.dim_holdings`; those
   columns never overwrite ledger-derived numbers. **The one authoritative use
   of holdings is the opening-lot bootstrap** (Requirement 13): a position held
   before Plaid's transaction window has no acquiring transaction, so its
   holdings row is the *only* evidence the lot exists — used to seed the ledger,
   not to value it.
8. **Plaid grouping stays source-shaped.** Plaid supplies no trustworthy
   shared identifier for reinvest or corporate-action legs, so the shipped
   staging model leaves `event_group_id` NULL. An unpaired reinvest row still
   opens its lot and the income row still counts as income; only the linkage is
   absent. [`investment-event-matching.md`](investment-event-matching.md)
   supersedes the unimplemented content-hash proposal with a validated
   two-leg reinvest comparison shape and a MoneyBin-owned Golden
   `event_group_id`. Ordinary transfers remain one-leg Source events;
   compound internal transfers, mergers, spin-offs, and trades are not
   constructed in M1J.7.
9. **Derived models untouched.** `core.fct_investment_lots`,
   `core.fct_realized_gains`, and `core.dim_holdings`'s ledger-derived columns
   need no changes — they rebuild from the unioned ledger automatically. After
   a successful load, `SyncService.pull()` runs the standard post-load refresh
   (same semantics, soft-fail behavior, and opt-outs as `sync-plaid.md`
   Requirement 10).
10. **Connection status.** moneybin-sync owns connection health. The client
    reads `GET /institutions` through `SyncService.list_connections()` and
    maps error codes to actionable guidance. `GET /sync/data` exposes one
    `status`, `error`, and `error_code` per institution at
    `metadata.institutions`; product-specific error detail is unimplemented.
11. **No PII or financial data in logs.** Record counts, institution names,
    and masked identifiers only — no tickers-with-quantities, no amounts.
12. **Registration.** Provider-owned raw DDL lands in
    `src/moneybin/extractors/plaid/schema/` where `src/moneybin/schema.py`
    **auto-discovers** it by glob over `_PROVIDER_SCHEMA_DIRS` (no manual
    registration — that is the "provider owns its schema dir" invariant);
    cross-cutting `app.security_link*` DDL is added to
    `_NON_PROVIDER_SCHEMA_FILES` in the same module. `app.*` tables and the
    additive core columns are delivered via `database-migration.md`'s dual-path
    pattern.
13. **Opening-lot bootstrap.** A position held before Plaid's ≤24-month
    transaction window has no acquiring transaction; on first sync, the
    holdings snapshot's unexplained quantity is seeded into the ledger as
    synthetic `opening_bootstrap` `transfer_in`s — per-lot basis and
    acquisition date drawn from the pre-window `Holding.tax_lots[]` (relative to
    the server-supplied `transactions_window_start`), else `basis_incomplete`.
    The holdings snapshot stays authoritative for the held position; realized
    gains on shares bought pre-window and sold in-window are best-effort and
    flagged. Without this, a long-held position never opens a lot and a later
    Plaid sale realizes an oversold zero-basis phantom gain. See
    [Opening-lot bootstrap](#opening-lot-bootstrap).

### M1J.7 raw-observation and Core-projection amendment

Requirement 2 describes the implemented ingestion contract. Within Raw, M1J.7
supersedes only the `raw.plaid_investment_transactions` current-row behavior
when investment event matching begins; the holdings and holding-lot tables
remain immutable point-in-time snapshots under their existing keys.

M1J.7 also supersedes this spec's direct `UNION ALL` into
`core.fct_investment_transactions`. Plaid staging becomes normalized comparison
and membership-registration input. The final Core ledger instead starts from
active Golden membership, joins the exact Plaid observation or opening-lot
reconstruction revision named there, and collapses corresponding source legs
under the matching spec's field-selection rules. The provider columns and
downstream cost-basis contract remain unchanged.

M1J.7 slice 1 migrates each existing investment transaction row into its first
append-only observation revision and first delivery receipt. The revision grain becomes
`(investment_transaction_id, source_origin, observation_version)`, where
`observation_version` is `plaid_` plus a SHA-256 digest truncated to 16 hex
characters over every captured transaction value that can affect matching or
Golden projection.
Job id, `source_file`, extraction time, and load time are lineage rather than
version inputs. An identical overlapping-window delivery reuses the existing
revision; a changed date, description, quantity, amount, price, fee, currency,
type, or subtype appends a new revision instead of replacing reviewed evidence.

Every delivered row also writes an idempotent Raw receipt at
`(investment_transaction_id, source_origin, source_file)` that names its
`observation_version`, `extracted_at`, `loaded_at`, and a local monotonic
`ingestion_sequence`, in the same database transaction as any new revision. The
sequence is allocated only on first insertion; replaying the same `source_file`
preserves it. Staging selects the version named by the latest receipt under
`extracted_at DESC, ingestion_sequence DESC`. Thus A→B→A across three pulls
reuses the immutable A revision but the third receipt makes A current again,
including when extraction timestamps tie; B remains historical. Reprocessing
one job reuses its receipt without making an old job current, and an absent row
writes no receipt and does not imply retraction. Accepted Golden membership and
field provenance bind the exact historical revision reviewed by the person, so
a later aggregator correction makes the Match stale without silently changing
its fields. The full lifecycle and atomic replacement contract lives in
[`investment-event-matching.md`](investment-event-matching.md).

---

## Server contract

Restated inline per project convention (public MoneyBin docs never link
sibling-repo paths). This is the contract moneybin-sync must implement; the
client treats everything Plaid-side as opaque.

`GET /sync/data` gains three **optional** top-level arrays alongside the
existing `accounts` / `transactions` / `balances` / `removed_transactions`:

```json
{
  "securities": [
    {
      "security_id": "kqzLDp...",
      "provider_item_id": "item_9Bd...",
      "institution_security_id": null,
      "institution_id": null,
      "ticker_symbol": "AAPL",
      "market_identifier_code": "XNAS",
      "name": "Apple Inc.",
      "type": "equity",
      "close_price": 214.55,
      "close_price_as_of": "2026-07-08",
      "iso_currency_code": "USD",
      "unofficial_currency_code": null,
      "cusip": null,
      "isin": null,
      "is_cash_equivalent": false
    }
  ],
  "investment_transactions": [
    {
      "investment_transaction_id": "vNzRqk...",
      "account_id": "eJbKw3...",
      "provider_item_id": "item_9Bd...",
      "security_id": "kqzLDp...",
      "date": "2026-07-06",
      "transaction_datetime": "2026-07-05T14:30:00Z",
      "name": "BUY AAPL",
      "quantity": 10.0,
      "amount": 2145.50,
      "price": 214.55,
      "fees": 0.0,
      "iso_currency_code": "USD",
      "unofficial_currency_code": null,
      "type": "buy",
      "subtype": "buy"
    }
  ],
  "investment_holdings": [
    {
      "account_id": "eJbKw3...",
      "provider_item_id": "item_9Bd...",
      "security_id": "kqzLDp...",
      "institution_price": 214.55,
      "institution_price_as_of": "2026-07-08",
      "institution_value": 2145.50,
      "cost_basis": 1980.00,
      "quantity": 10.0,
      "iso_currency_code": "USD",
      "unofficial_currency_code": null,
      "vested_quantity": null,
      "vested_value": null,
      "tax_lots": [
        {
          "institution_lot_id": "lot_7f...",
          "original_purchase_datetime": "2021-03-11T00:00:00Z",
          "quantity": 6.0,
          "purchase_price": 121.00,
          "cost_basis": 726.00,
          "current_value": 1287.30,
          "position_type": "long"
        }
      ]
    }
  ]
}
```

`tax_lots` is Plaid's `Holding.tax_lots[]` (`HoldingTaxLot`), passed through
verbatim. It is an **empty array** when the institution provides no lot-level
data; the server must forward it as-is (empty, not omitted) so the client can
distinguish "no lots reported" from "lots not requested." It is the sole wire
source for `raw.plaid_investment_holding_lots` and the per-lot opening-lot
bootstrap — see the SDK-floor note under that table.

Field names and semantics track Plaid's Investments objects one-to-one
(`Security`, `InvestmentTransaction`, `Holding`); the server passes them
through without reshaping. `metadata`'s **per-institution results** gain one
field: `transactions_window_start` — the ISO date the server used as the
`/investments/transactions/get` start boundary **for that item** (its watermark,
or the first-sync floor). Watermarks are per-`item_id` state, so this is
**per-item, not a single top-level value**: an unscoped sync can return several
items with different windows, and a bootstrap that classified one item's lots
against another item's window would drop or duplicate basis. The server owns the
watermark, so the client cannot derive it; the opening-lot bootstrap needs it to
tell pre-window lots from in-window ones, and it must be present even for an item
whose securities returned zero in-window transactions. The client stamps each
item's value onto that item's `raw.plaid_investment_holdings` rows, matched by
`source_origin` (= `provider_item_id`) (§ that table).

**Every investment object carries item scope.** The server calls Plaid **per
item**, so it stamps each `securities`, `investment_transactions`, and
`investment_holdings` object with the `provider_item_id` it came from (nested
`tax_lots` inherit their parent holding's). That id lands as `source_origin` on
every raw Plaid table. This is what makes an **unscoped multi-item pull**
correct: the wire objects are otherwise flat (`account_id`/`security_id` only),
so without a per-row item id the client could not tell which item a holding
belongs to — it could not populate the `source_origin` PK column, could not stamp
that item's `transactions_window_start`, and two items sharing a provider-local
`(account_id, security_id)` would be indistinguishable and collide. With it,
each item's securities/transactions/holdings stay distinct, the resolver binds
under the right connection, and the opening-lot bootstrap classifies each item's
lots against **that item's** window.

### No removals or cancels in v1 (documented limitation)

Plaid Investments has no cursor/removed-list mechanism analogous to
`/transactions/sync`: holdings are always a full snapshot, and investment
transactions are date-range queries the server re-runs each sync. Consequence:
there is **no `removed_investment_transactions` array**, and a transaction
Plaid retracts after delivery is not detected as a removal — only as absence
from future date-range windows.

Plaid's `type='cancel'` rows are the same class of signal: a cancel reverses a
previously-delivered (usually pending) buy/sell. Staging **excludes** cancel
rows from the ledger (per the taxonomy table), but v1 does **not** reverse the
referenced original transaction — so a canceled trade's lot/proceeds can
persist until the original also drops out of the date-range window. This is the
disposal-side twin of the no-removals gap, called out explicitly so the
exclusion isn't mistaken for full cancellation handling. Both are the known,
accepted v1 boundary (the cash pipeline's `removed_transactions` handling does
not extend here); revisit together if Plaid ships a sync-style investments
endpoint (its update webhook already reports canceled investment transactions),
or if real drift shows up in reconciliation.

[Plaid documents cancellation transactions and webhook counts](https://plaid.com/docs/api/products/investments/),
but their frequency in MoneyBin feeds is unmeasured. Generic reversal machinery
remains deferred until actual source evidence establishes the relationship
contract. Revisit this gap when cancellation rows or webhook counts accompany
an original trade that remains in the ledger, reconciliation exposes
unexplained lots or proceeds, or a supported source supplies a usable link to
the original transaction. Preserve exact Raw evidence and validate that
relationship before changing the ledger; similarity alone cannot establish a
reversal. The legacy `cancel_transaction_id` field is deprecated in
[Plaid's OpenAPI schema](https://github.com/plaid/plaid-openapi/blob/master/2020-09-14.yml)
and cannot supply that contract.

---

## Data model

### Raw tables

Column comments follow `.claude/rules/database.md`. Metadata columns
(`source_file`, `source_type`, `source_origin`, `extracted_at`, `loaded_at`)
are client-generated exactly as in `sync-plaid.md` (§ Client-side metadata
generation): `source_file = f"sync_{job_id}"`, `source_origin` = Plaid
`item_id`, `extracted_at` = `metadata.synced_at`.

#### `raw.plaid_securities`

```sql
/* Securities referenced by Plaid holdings/investment transactions; one record per security per sync payload */
CREATE TABLE IF NOT EXISTS raw.plaid_securities (
    security_id VARCHAR NOT NULL,             -- Plaid security_id; adopt-quality (churns on corporate actions), not immutable
    institution_security_id VARCHAR,          -- Institution's own identifier; unique only per institution; often NULL
    institution_id VARCHAR,                   -- Plaid institution_id; scopes institution_security_id
    ticker_symbol VARCHAR,                    -- Ticker as reported; may carry exchange suffix
    market_identifier_code VARCHAR,           -- ISO-10383 MIC of the listing exchange/market; the exchange signal for ticker+exchange resolution
    security_name VARCHAR,                    -- Plaid name
    security_type VARCHAR,                    -- Plaid Security.type; prose enum, not schema-enforced — staging maps defensively
    close_price DECIMAL(28, 10),              -- Plaid close_price; point-in-time convenience, NOT the Pillar C price history
    close_price_as_of DATE,                   -- Date of close_price
    iso_currency_code VARCHAR,                -- ISO 4217; mutually exclusive with unofficial_currency_code
    unofficial_currency_code VARCHAR,         -- Non-ISO (crypto) currency; staging COALESCEs the pair
    cusip VARCHAR,                            -- License-gated; NULL in practice since 2024-03
    isin VARCHAR,                             -- License-gated; NULL in practice
    is_cash_equivalent BOOLEAN,               -- Pairs with security_type = 'cash' (money-market/sweep)
    source_file VARCHAR NOT NULL,             -- Logical identifier: sync_{job_id}
    source_type VARCHAR NOT NULL              -- Always 'plaid' for this table
        DEFAULT 'plaid',
    source_origin VARCHAR NOT NULL,           -- Plaid item_id; scopes dedup to the institution connection; part of the PK
    extracted_at TIMESTAMPTZ                    -- When the server fetched this data from Plaid (metadata.synced_at)
        DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMPTZ                       -- When this record was inserted into the local database
        DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (security_id, source_origin)
);
```

#### `raw.plaid_investment_transactions`

```sql
/* Immutable Plaid investment transaction content revisions. */
CREATE TABLE IF NOT EXISTS raw.plaid_investment_transactions (
    investment_transaction_id VARCHAR NOT NULL, -- Plaid investment_transaction_id; stable unique identifier
    observation_version VARCHAR NOT NULL,        -- plaid_ plus a 16-hex SHA-256 content digest
    source_account_key VARCHAR NOT NULL,                -- Plaid account_id; foreign key to raw.plaid_accounts
    security_id VARCHAR,                        -- Plaid security_id; NULL for cash-only events (deposit, withdrawal, account fee)
    transaction_date DATE NOT NULL,             -- Plaid date; POSTING date ("typically the settlement date" per Plaid docs) — NOT the trade date; staging derives trade_date
    transaction_datetime TIMESTAMPTZ,             -- Plaid transaction_datetime; trade-initiation timestamp (select institutions only); preferred trade-date source
    transaction_name VARCHAR,                   -- Plaid name; broker's description of the event
    quantity DECIMAL(28, 10),                   -- Plaid quantity; already signed per ledger convention (+ acquire, − dispose)
    amount DECIMAL(18, 2) NOT NULL,             -- Plaid amount (required field → NOT NULL faithful); CAUTION: positive = cash out (opposite of ledger); staging flips sign and maps basis-unknown transfers (amount 0) to a NULL ledger amount
    price DECIMAL(28, 10),                      -- Per-unit price
    fees DECIMAL(18, 2),                        -- Fee/commission component
    iso_currency_code VARCHAR,                  -- ISO 4217; mutually exclusive with unofficial_currency_code
    unofficial_currency_code VARCHAR,           -- Non-ISO (crypto) currency
    investment_transaction_type VARCHAR,        -- Plaid type (6-value: buy, sell, cash, fee, transfer, cancel)
    investment_transaction_subtype VARCHAR,     -- Plaid subtype (48-value); preserved to core as provider_subtype
    source_type VARCHAR NOT NULL                -- Always 'plaid' for this table
        DEFAULT 'plaid',
    source_origin VARCHAR NOT NULL,             -- Plaid item_id; part of the PK
    PRIMARY KEY (investment_transaction_id, source_origin, observation_version)
);
```

This is the revision grain declared in the
[raw-observation amendment](#m1j7-raw-observation-amendment). Delivery-only
`source_file`, `extracted_at`, and `loaded_at` move to the per-delivery receipt
below and are excluded from `observation_version`. The migration backfills one
revision and receipt for each legacy current row using its existing delivery
metadata.

```sql
CREATE SEQUENCE IF NOT EXISTS raw.plaid_investment_transaction_receipt_sequence
    START 1;

/* One idempotent occurrence per delivered Plaid transaction and sync job. */
CREATE TABLE IF NOT EXISTS raw.plaid_investment_transaction_receipts (
    investment_transaction_id VARCHAR NOT NULL, -- Plaid investment_transaction_id; stable row identity and PK
    source_origin VARCHAR NOT NULL,              -- Plaid item_id; stable connection identity and PK
    source_file VARCHAR NOT NULL,                -- Logical sync_{job_id}; idempotent delivery identity and PK
    observation_version VARCHAR NOT NULL,        -- Exact immutable transaction revision delivered by this job
    source_type VARCHAR NOT NULL DEFAULT 'plaid', -- Always 'plaid' for this table
    extracted_at TIMESTAMPTZ NOT NULL,             -- Server metadata.synced_at for this delivery
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, -- Local receipt insertion time
    ingestion_sequence BIGINT NOT NULL DEFAULT nextval(
        'raw.plaid_investment_transaction_receipt_sequence'
    ),                                           -- Local monotonic tie-breaker, preserved on replay
    PRIMARY KEY (investment_transaction_id, source_origin, source_file)
);
```

The loader writes the revision and receipt in one database transaction. A new
`source_file` appends a receipt; replaying that source file replaces only its
same-grain receipt, preserves its original `ingestion_sequence`, and cannot
create a new occurrence or make an old job current. Sequence gaps are harmless;
the column supplies a unique final tie-breaker, not a contiguous count. Revision
rows never change when an old content version reappears.

#### `raw.plaid_investment_holdings`

```sql
/* Broker-reported holdings, one row per (position, snapshot) — store-don't-trust reconciliation reference, never authoritative.
   Each pull is a full snapshot keyed by source_file (the snapshot identity), NOT by date: two pulls on the same UTC day
   are distinct snapshots, so a position dropped from the newer full snapshot is correctly absent from it (not masked by a
   same-day survivor). Idempotent — re-loading the same job replaces its own rows. */
CREATE TABLE IF NOT EXISTS raw.plaid_investment_holdings (
    source_account_key VARCHAR NOT NULL,              -- Plaid account_id
    security_id VARCHAR NOT NULL,             -- Plaid security_id
    holdings_date DATE,                       -- Snapshot calendar date = extracted_at::DATE; informational (Plaid holdings carry no as-of date of their own)
    institution_price DECIMAL(28, 10),        -- Broker-reported price
    institution_price_as_of DATE,             -- Date of institution_price
    institution_value DECIMAL(18, 2),         -- Broker-reported market value
    cost_basis DECIMAL(18, 2),                -- Broker-reported cost basis; reconciliation reference ONLY — never overwrites ledger-derived basis
    quantity DECIMAL(28, 10),                 -- Broker-reported open quantity
    iso_currency_code VARCHAR,                -- ISO 4217; mutually exclusive with unofficial_currency_code
    unofficial_currency_code VARCHAR,         -- Non-ISO (crypto) currency
    vested_quantity DECIMAL(28, 10),          -- Vested units (equity compensation); NULL otherwise
    vested_value DECIMAL(18, 2),              -- Vested value (equity compensation); NULL otherwise
    transactions_window_start DATE NOT NULL,  -- Per-item metadata.transactions_window_start; this item's /investments/transactions/get start boundary; opening-lot bootstrap's pre-window/in-window discriminant; constant per source_origin within a snapshot
    source_file VARCHAR NOT NULL,             -- Logical identifier: sync_{job_id}; the SNAPSHOT identity (part of the PK)
    source_type VARCHAR NOT NULL              -- Always 'plaid' for this table
        DEFAULT 'plaid',
    source_origin VARCHAR NOT NULL,           -- Plaid item_id; scopes the snapshot to the institution connection; part of the PK
    extracted_at TIMESTAMPTZ                    -- When the server fetched this snapshot from Plaid; orders snapshots for the newest-snapshot join
        DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMPTZ                       -- When this record was inserted into the local database
        DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_account_key, security_id, source_origin, source_file)
);
```

#### `raw.plaid_investment_holdings_snapshots`

The **receipt** that an item's holdings were fetched, written on every pull —
**including the pull that returns zero positions**. `raw.plaid_investment_holdings`
records holding *rows*, so it cannot distinguish "this item reported nothing
(every position sold)" from "this item never reported / the pull didn't cover
it": an item whose holdings array comes back empty writes no rows at all, and a
newest-snapshot join keyed on those rows silently keeps the last **non-empty**
snapshot from an earlier pull. The fully-liquidated broker — MoneyBin claiming
every position while the broker claims none, the largest possible net-worth
overstatement — is then exactly the case that evades reconciliation: `dim_holdings`
reports the stale quantity as the broker's current claim, and the doctor's
phantom-holdings check reads that non-NULL claim as "still held" and passes.

Every consumer that needs *"the newest holdings snapshot for this item"*
(`core.dim_holdings`, the doctor's holdings checks) derives it from **here**, never
from the presence of holdings rows. An item that reported nothing then has an
**empty** newest snapshot (no holdings row joins to it → `provider_reported_*` NULL
→ its lots surface as phantoms); an item that never reported has **no** newest
snapshot (its positions stay out of scope, so a disconnected broker is not read as
liquidated). Absence of evidence stops being read as evidence of absence.

An item counts as having reported iff the server declared an investments window
for it (`metadata.institutions[].transactions_window_start`, its
`/investments/transactions/get` start boundary) on a `completed` result — the only
wire signal that the server ran that item's investments flow. A **failed** item and
a **cash-only** item (no window) get no receipt: claiming either "was asked and
answered nothing" would flag every lot at that institution as a phantom. Items that
*did* deliver holdings are included unconditionally, which holds the invariant every
newest-snapshot consumer depends on: **no holdings row exists whose
`(source_origin, source_file)` has no receipt.**

```sql
CREATE SEQUENCE IF NOT EXISTS raw.plaid_investment_holdings_snapshot_receipt_sequence
    START 1;

/* Receipt that an item's holdings were FETCHED, one row per (item, pull) — written even when the item returns ZERO positions. */
CREATE TABLE IF NOT EXISTS raw.plaid_investment_holdings_snapshots (
    source_origin VARCHAR NOT NULL,           -- Plaid item_id; the item that reported (part of the PK)
    source_file VARCHAR NOT NULL,             -- Logical identifier: sync_{job_id}; the SNAPSHOT identity (part of the PK), same as the holdings rows it accounts for
    holdings_date DATE,                       -- Snapshot calendar date = extracted_at::DATE (UTC); same derivation as raw.plaid_investment_holdings.holdings_date
    holdings_count INTEGER NOT NULL,          -- Positions this item returned in this snapshot; 0 = the item reported and holds NOTHING (the case this table exists to record)
    transactions_window_start DATE NOT NULL,  -- Per-item metadata.transactions_window_start, mirrored from the holdings rows this accounts for. Also stored on raw.plaid_investment_holdings, but that table is EMPTY for exactly the item that reported nothing — so a consumer asking "when did this item's window open" for a liquidated broker has nowhere else to read it. NOT NULL holds because the receipt is written iff the server declared a window.
    source_type VARCHAR NOT NULL              -- Always 'plaid' for this table
        DEFAULT 'plaid',
    extracted_at TIMESTAMPTZ                    -- When the server fetched this snapshot from Plaid; orders snapshots for the newest-snapshot join
        DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMPTZ                       -- When this record was inserted into the local database
        DEFAULT CURRENT_TIMESTAMP,
    ingestion_sequence BIGINT NOT NULL DEFAULT nextval(
        'raw.plaid_investment_holdings_snapshot_receipt_sequence'
    ),                                        -- Local monotonic tie-breaker, preserved on replay
    PRIMARY KEY (source_origin, source_file)
);
```

Staged as `prep.stg_plaid__investment_holdings_snapshots` (passthrough — the grain
is the item and the snapshot, so there is no account or security id to resolve).
A new receipt receives `ingestion_sequence` only on first insertion; replaying
the same `(source_origin, source_file)` preserves it. Snapshot order is always
`(extracted_at, ingestion_sequence)`, ascending for first and descending for
newest. Item-level consumers apply that order per `source_origin`.
Account-scoped consumers first join receipts to the holdings they account for
and apply it per `(source_account_key, source_origin)`, considering only snapshots that
contain that account. The local sequence is the final chronological tie-breaker
when distinct pulls share `metadata.synced_at`; job-id lexical order never
chooses a snapshot.

M1J.7 backfills existing receipts once in deterministic
`(source_origin, extracted_at, source_file)` order and starts the sequence above
the assigned maximum. This preserves the shipped deterministic first-snapshot
choice where history lacks a monotonic order; it does not pretend to recover an
unknowable delivery order for old equal timestamps. After the cut, the stored
sequence is authoritative and immutable.

#### `raw.plaid_investment_holding_lots`

Plaid's `Holding.tax_lots[]` is a per-lot array — one `HoldingTaxLot` entry per
broker-tracked lot within a position, carrying `institution_lot_id`,
`original_purchase_datetime`, `quantity`, `purchase_price`, `cost_basis`,
`current_value`, and `position_type`. It is captured as a normalized child of
the holdings snapshot (not a JSON blob) because it is the **basis +
acquisition-date source for the opening-lot bootstrap** (below), not just
reconciliation reference. Plaid returns an **empty array** when the institution
supplies no lot-level data, so the bootstrap's position-level fallback (below)
is the common case, not the exception.

> **SDK floor.** `Holding.tax_lots[]` shipped in `plaid-python` **40.0.0**
> (released 2026-06-10) and is absent from the currently-locked 39.2.0. The
> project dependency floor (`plaid-python>=36.0.0`) already permits it, but
> implementation must raise the floor to `>=40.0.0` so a fresh resolve cannot
> select a `tax_lots`-less build. Correctness never depends on the upgrade: the
> position-level fallback uses only `Holding.cost_basis`/`quantity` (present
> long before 40.0.0); only the per-lot basis/date refinement does.

```sql
/* Per-lot detail within a Plaid holdings snapshot (Holding.tax_lots[], HoldingTaxLot); basis/acquisition-date source for opening-lot bootstrap. One row per broker lot per snapshot. */
CREATE TABLE IF NOT EXISTS raw.plaid_investment_holding_lots (
    source_account_key VARCHAR NOT NULL,              -- Plaid account_id
    security_id VARCHAR NOT NULL,             -- Plaid security_id
    lot_index INTEGER NOT NULL,               -- Loader-assigned position within Holding.tax_lots[]; PK disambiguator (institution_lot_id is nullable)
    institution_lot_id VARCHAR,               -- Broker's lot identifier; NULL where the institution does not provide one
    original_purchase_datetime TIMESTAMPTZ,     -- HoldingTaxLot.original_purchase_datetime; acquisition timestamp, NULL where absent
    quantity DECIMAL(28, 10),                 -- Units in this lot
    purchase_price DECIMAL(28, 10),           -- Per-unit acquisition price for this lot (matches the schema-wide price precision)
    cost_basis DECIMAL(18, 2),                -- Broker-reported total cost basis of this lot (Plaid documents it fee-inclusive)
    current_value DECIMAL(18, 2),             -- Broker-reported current market value of this lot
    position_type VARCHAR,                    -- HoldingTaxLotPositionType (e.g. 'long' / 'short')
    source_file VARCHAR NOT NULL,             -- Snapshot identity (part of the PK), same as the parent holdings table
    source_type VARCHAR NOT NULL DEFAULT 'plaid',
    source_origin VARCHAR NOT NULL,           -- Plaid item_id; part of the PK
    extracted_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (source_account_key, security_id, source_origin, lot_index, source_file)
);
```

---

## Security identity resolution

Mirrors M1T (`merchant-entity-resolution.md`) structurally — binding table +
review queue + adopt-or-mint resolver — as `investments-data-model.md`
Requirement 3 anticipates. Mint-into-catalog follows the shipped merchant
precedent (`core.dim_merchants` is a thin view over `app.user_merchants`;
minted rows carry `created_by='plaid'`).

### `app.security_links` — provider-ref → canonical-security binding

```sql
-- app.security_links
link_id      TEXT     PRIMARY KEY,   -- uuid4[:12]
security_id  TEXT     NOT NULL,      -- canonical app.securities entry this provider ref maps to
ref_kind     TEXT     NOT NULL,      -- CHECK (ref_kind IN ('plaid_security_id', 'institution_security_id'))  [closed, extensible]
ref_value    TEXT     NOT NULL,      -- the provider ref (see ref_kind semantics below)
source_type  TEXT     NOT NULL,      -- issuing provider: plaid (future: ofx institutions, ...)
status       TEXT     NOT NULL,      -- CHECK (status IN ('accepted', 'reversed'))
decided_by   TEXT     NOT NULL,      -- CHECK (decided_by IN ('auto', 'user', 'system'))
decided_at   TIMESTAMPTZ NOT NULL,
reversed_at  TIMESTAMPTZ,
reversed_by  TEXT
```

**`ref_kind` semantics:**

- `plaid_security_id` — the primary strong rung. Plaid's `security_id` is
  always present and globally unique per provider, but **adopt-quality**: it
  can churn on corporate actions. Churn is absorbed by the binding model — a
  new provider id simply resolves through the chain and binds to the *same*
  canonical security (N:1 is allowed, exactly as merchant variant ids are).
- `institution_security_id` — secondary; unique only per institution, so
  `ref_value` stores the composite `{institution_id}:{institution_security_id}`.
  Frequently NULL in Plaid data; used when present.

Contracts mirror `merchant_links` (repo-enforced guards): one
`(source_type, ref_kind, ref_value)` → one canonical security among `accepted`
rows; no uniqueness on `security_id` (one security holds many provider refs).

### `app.security_link_decisions` — fuzzy-match review queue

```sql
-- app.security_link_decisions
decision_id            TEXT  PRIMARY KEY,  -- uuid4[:12]
ref_kind               TEXT  NOT NULL,
ref_value              TEXT  NOT NULL,     -- the unbound provider ref under review
source_type            TEXT  NOT NULL,
provider_ticker        TEXT,               -- Plaid ticker_symbol (reviewer display + match basis)
provider_name          TEXT,               -- Plaid security name
candidate_security_id  TEXT  NOT NULL,     -- existing app.securities entry proposed as the binding target
confidence_score       DECIMAL(5, 4),
match_signals          TEXT,               -- JSON: which signal fired + value (match_decisions convention)
status                 TEXT  NOT NULL,     -- CHECK (status IN ('pending', 'accepted', 'rejected', 'reversed'))
decided_by             TEXT  NOT NULL,     -- CHECK (decided_by IN ('auto', 'user'))
match_reason           TEXT,
decided_at             TIMESTAMPTZ NOT NULL,
reversed_at            TIMESTAMPTZ,
reversed_by            TEXT
```

Decision resolution follows `merchant_link_decisions` Decision 6 in shape,
with **merge semantics** (the provisional security already exists by the time
the decision is reviewed — see ladder rung 3): **accept** rebinds the provider
ref's `security_links` row to `candidate_security_id` and deletes the
provisional `created_by='plaid'` catalog row through the repo (audited,
undoable per Invariant 10/11); core rebuilds deterministically, so lots and
gains re-key onto the surviving security on the next transform. **Reject**
keeps the minted security — the reviewer is asserting it genuinely is a
distinct instrument — and records the declined pairing so the resolver never
re-proposes it. **Undo** reverses. Sibling decisions for the same ref
auto-reject on accept. Pending decisions surface through the domain-neutral CLI
`moneybin review` sweep and MCP `reviews(kind="summary")` as
`security_links_pending`, mirroring `merchant_links_pending`.

**Accept must migrate specific-ID lot selections.** `app.lot_selections`
references lots by `lot_id`, a content hash that **includes `security_id`**
(`cost_basis.py`). Changing a disposal's resolved `security_id` on merge
therefore re-hashes every affected `lot_id`, and the engine silently drops a
selection whose `lot_id` no longer resolves — turning a deliberate specific-ID
sale into FIFO on the next rebuild, unnoticed. So merge-accept, in the same
audited repo transaction that rebinds and deletes the provisional security,
**re-points `app.lot_selections` rows from the provisional `security_id` to the
survivor** (recomputing `lot_id`); if any affected selection can't be
deterministically remapped, the merge is **blocked** and surfaced for review
rather than silently downgrading the election. This is the security twin of the
account/merchant merge's app-state cascade.

### `SecurityResolver` — adopt-or-mint ladder

Python service, mirroring the merchant resolver's blocking → score →
accept/review/mint. Runs in `SyncService.pull()` **after raw load, before
transforms** — bindings must exist before the staging views' resolution joins
are materialized into core. Resolution is a **distinct, reviewable stage** of
the pull: per-outcome counts (adopted / auto-bound / proposed / minted /
pending) are reported in the sync envelope and CLI output, so identity
failures surface separately from row-level staging rejects (the two-stage
shape shipped brokerage importers converge on). Ladder, per incoming raw
security:

| Rung | Condition | Action | Visibility |
|---|---|---|---|
| 1 | provider ref already in `security_links` (`accepted`) | **adopt** that `security_id` | silent — near-certain |
| 2 | unbound; **strong identifier** matches exactly one catalog entry: CUSIP or ISIN equality (when present) auto-binds outright — exchange is irrelevant at this rung. Absent CUSIP/ISIN, an **exact** ticker match auto-binds only with **exchange agreement on normalized MIC** (see below). A ticker match whose normalized exchanges *contradict* (both resolve to different MICs) → **falls to rung 3** rather than silently binding a possibly-wrong `security_id`. **Only an exact ticker binds here** — a hit found by stripping a suffix (`VOD.L` → `VOD`) falls to rung 3, never auto-binds (see below). **Refuse-to-merge on ambiguity:** one identifier (CUSIP, ISIN, or ticker) matching **more than one** catalog entry is a genuine ambiguity — typically a catalog duplicate — and **falls to rung 3 with every tied candidate**; the resolver never auto-picks among ties (a wrong silent merge corrupts cost basis irreversibly) | **auto-bind** (`decided_by='auto'`) | silent, reversible |
| 3 | unbound; flagged candidate(s) from rung 2 (identifier tie, exchange contradiction, **stripped-ticker hit**) or a name-fuzzy match (no contradicting strong identifier — Guard 2) | **provisional-mint + propose merge**: mint into `app.securities` (`created_by='plaid'`) and bind — then file a pending `security_link_decisions` row **per flagged candidate** (`match_reason` = `identifier_tie` / `exchange_contradiction` / `ticker_suffix_strip` / `fuzzy_name`) proposing a **merge** of the minted security into that candidate. Sibling decisions for one ref auto-reject on accept, so a tie resolves with a single review action | **surfaced** for review |
| 4 | no candidate | **mint** into `app.securities` (`created_by='plaid'`, defensive type mapping below) + bind | silent; visible via `created_by` |

**Exchange agreement is on normalized MIC, never raw strings.** `app.securities.exchange`
is free-text (its DDL example is `"NASDAQ"`), while Plaid's
`market_identifier_code` is an ISO-10383 MIC (`"XNAS"`). Comparing the raw
strings would read every real match as a contradiction (`'NASDAQ' != 'XNAS'`)
and wrongly route it to review. So both sides are first **normalized to a
canonical MIC** through a small seeded MIC↔common-name registry (a `seeds`
table, ~the few dozen exchanges a personal portfolio touches, extensible — the
one shape a surveyed field of shipped brokerage-sync implementations settled on;
most don't model exchange at all, and the lone one that normalizes uses the same
static-registry approach, never fuzzy name matching). One deliberate divergence
from that reference implementation: it normalizes to a MIC **at write time**,
storing a canonical MIC column on the security; this spec normalizes **at
resolver compare-time** and leaves `app.securities.exchange` free-text.
Functionally equivalent for the resolver (same registry, no fuzzy matching), and
compare-time avoids forcing a normalized value onto every user-authored row —
at the cost of not exposing a queryable canonical exchange. Promoting exchange
to a stored normalized MIC column on `app.securities` is a clean future
refinement if a queryable canonical exchange is wanted; the resolver contract is
unchanged either way. Comparison rules on the normalized value:
- both normalize to the **same MIC** → agreement → auto-bind;
- both **absent** (bare catalog ticker vs Plaid security with no MIC) → no
  exchange signal → auto-bind on the unique ticker (the common manual case);
- one side **unnormalizable** (a free-text exchange not in the registry) →
  treated as *absent on that side*, **not** a contradiction → auto-bind on the
  unique ticker rather than punishing an incomplete seed with review noise;
- both present and normalize to **different MICs** → genuine contradiction →
  rung 3.
This is the whole fix for the round-4/round-5 exchange tension: the signal is
compared in one vocabulary, so real matches agree and only true cross-listing
ambiguity falls to review.

**A stripped ticker is a proposal, never a bind** (`match_reason =
'ticker_suffix_strip'`). Stripping cannot distinguish an exchange suffix
(`VOD.L`) from a share-class (`HEI.A`) or preferred-series (`BAC-PL`) one, and
those list on the *same* exchange as their stem — so MIC agreement confirms
rather than discriminates, and Plaid's license-gated CUSIP/ISIN (NULL in
practice) leave no stronger signal to catch the error. Worse than a tie: the
strip *manufactures* a unique hit, so refuse-to-merge-on-ambiguity never engages
and the row auto-binds — fusing two instruments' tax lots irreversibly. Every
stem hit is flagged instead. The cost is bounded: the user confirms `VOD.L` →
`VOD` once, and rung 1 adopts that binding silently on every later sync.

Rung 3 mints *before* review (the account-identity precedent: mint-now,
merge-later) because holding rows out of the ledger until review is a silent
correctness bug — the cost-basis engine skips events with NULL `security_id`,
so a pending-review buy/sell would load into core yet never open or consume a
lot, understating holdings and gains with no visible signal. The cost is a
possible temporary duplicate security (minted + fuzzy candidate) — visible in
the review queue, cheap to merge, and exactly the never-auto-merge-on-fuzzy
posture the account and merchant ladders already take.

**Attribute refresh:** on subsequent syncs the resolver may update catalog
rows it minted (`created_by='plaid'`) with fresher name/ticker/type from
Plaid; it never modifies user-authored rows (`created_by='user'`). Same
posture as merchant minting.

### Modified table: `app.securities` — add `created_by`

Additive migration: `created_by VARCHAR NOT NULL DEFAULT 'user'`
(`CHECK (created_by IN ('user', 'plaid'))` — extensible for `ofx`), mirroring
`app.user_merchants.created_by`. Distinguishes minted from user-authored
entries; gates the resolver's attribute-refresh rule.

---

## Staging views

SQLMesh views in `prep`. All three resolve Plaid-native identifiers to
canonical ids at the staging boundary, so core never sees a provider id.

### `prep.stg_plaid__securities`

Thin resolution + normalization view (the resolver's enrichment input, **not**
a `dim_securities` union branch — see Key Decisions):

- Canonical `security_id` via `app.security_links` (`ref_kind =
  'plaid_security_id'`, `status = 'accepted'`), keeping the Plaid id as
  `source_security_key` for audit.
- `COALESCE(iso_currency_code, unofficial_currency_code) AS currency_code`
  (mutually exclusive by Plaid contract — lossless).
- `market_identifier_code AS exchange` — Plaid delivers the exchange already as
  an ISO-10383 MIC, so it needs no normalization here; the resolver normalizes
  the *catalog* side (free-text `app.securities.exchange`) to a MIC through the
  seeded registry before comparing (see the ladder's exchange-agreement rule).
- Defensive `security_type` mapping (Plaid's type is a prose enum, not
  schema-enforced): `fixed income` → `bond`, `cash` → `cash`, `cryptocurrency`
  → `crypto`, `derivative`/`loan` → `other`, `equity`/`etf`/`mutual fund` →
  their obvious counterparts, unrecognized → `other`.

### `prep.stg_plaid__investment_transactions`

The heaviest view in this spec. In order:

1. **Resolve** canonical `security_id` via `security_links` (NULL passthrough
   for cash-only events) and canonical `account_id` via `app.account_links`
   (same accepted/source_native join as `stg_plaid__balances`). Because the
   resolver binds on every rung (adopt / auto-bind / provisional-mint / mint),
   every security-bearing row resolves — NULL reaches core only for cash-only
   events, which is exactly the set the cost-basis engine is designed to skip.
   **Deliberately asymmetric with `account_id`.** `account_id` falls back to
   the unresolved source-native id when no binding exists (the
   `stg_plaid__balances` precedent) — an unresolved account is still a valid
   identifier for downstream account-scoped joins. `security_id` carries no
   equivalent fallback: a Plaid provider id sitting in the canonical column
   would sail straight past `cost_basis.py`'s `if security_id is None:
   continue` guard, get treated as a real canonical security, and silently
   corrupt basis. Since the resolver binds on every rung this fallback is
   unreachable in practice, so NULL-passthrough costs nothing — it just keeps
   the one path that matters (a genuinely cash-only event) honest and
   detectable instead of masked.
2. **Exclude** lifecycle rows: `cancel` (any subtype), `cash/pending credit`,
   `cash/pending debit`, `transfer/request`. (`cancel_transaction_id` is a
   deprecated dead field — never build on it.)
3. **Map taxonomy** (restated from `investments-data-model.md`
   § Plaid Investments Readiness — with one addition, `stock distribution`,
   that the foundation's "48 subtypes, no residue" enumeration missed;
   see the foundation amendment. Implemented as an explicit `CASE` over
   `(investment_transaction_type, investment_transaction_subtype)`):

   | Plaid (type/subtype) | → `type` | → `subtype` / notes |
   |---|---|---|
   | buy/{buy, contribution} | `buy` | |
   | buy/{dividend, interest, LT/ST capital gain} reinvestment | `reinvest` | subtype records funding source (`dividend`/`interest`/`capital_gain`); the separately delivered Plaid income row maps to its own income type, while M1J.7 later proposes their whole-event relationship for review |
   | buy/assignment, sell/exercise, transfer/{assignment, exercise, expire} | `other` | options out of scope |
   | sell/sell | `sell` | |
   | buy/buy to cover, sell/sell short | `other`, `quantity` NULLed | short-position legs — the engine models only long lots, so mapping to `buy`/`sell` would open a spurious long lot or realize an oversold phantom gain; routed to `other` (recorded, kept out of the lot engine) with a `system doctor` surface until short accounting is modeled (future work). A deliberate route to `other`, not the accidental security-bearing default the guard forbids. MoneyBin models no short positions, so the share count is not a ledger quantity — see the `other`-quantity guard below |
   | sell/distribution | `transfer_out` | in-kind outflow from tax-advantaged account |
   | transfer/stock distribution | `transfer_in` | in-kind **inflow** of shares (stock dividend / distribution) — opens a lot carrying supplied basis, or a `basis_incomplete` lot when none is given. **Must not fall to `other`**: `other` is not an acquisition type, so the engine would skip it and the shares would never enter holdings |
   | cash-or-fee/{account, legal, management, transfer, trust, fund, miscellaneous} fee, margin expense | `fee` | |
   | cash-or-fee/{tax, tax withheld, non-resident tax} | `fee` | subtype `tax_withheld` |
   | cash-or-fee/{dividend, qualified dividend, non-qualified dividend} | `dividend` | subtype `qualified`/`non_qualified` |
   | cash-or-fee/{interest, interest receivable} | `interest` | |
   | cash-or-fee/{LT/ST capital gain, unqualified gain} | `capital_gain_distribution` | subtype `long_term`/`short_term` |
   | fee/return of principal | `return_of_capital` | |
   | cash/{contribution, deposit} | `deposit` | NULL security |
   | cash/withdrawal | `withdrawal` | NULL security |
   | transfer/{transfer, send} | `transfer_in`/`transfer_out` (security present) or `deposit`/`withdrawal` (cash-only) | direction by sign — `quantity` when a security is present (falling back to the amount sign only when `quantity = 0`, since Plaid never sends NULL for that field), the Plaid `amount` sign alone for cash-only. A cash-only transfer is a cash movement, not a share movement, so it takes the cash vocabulary instead of leaving a NULL-security `transfer_in`/`transfer_out` |
   | transfer/split | `split` | **quantity must be converted to a multiplier** — see the split-normalization note below; a raw passthrough corrupts every lot |
   | transfer/{merger, spin off, trade} | decomposed leg observations | Plaid delivers each leg as its own row; staging never fabricates or groups a leg, and M1J.7 marks the unsupported compound shape ineligible so it cannot match partially |
   | transfer/{adjustment}, fee/adjustment, loan payment, rebalance | `other` | |

   **`other`-quantity guard.** Every row explicitly mapped to `other` (option
   legs, short legs, adjustment/loan payment/rebalance) carries a NULL
   `quantity` — `other` is excluded from the lot engine by construction, so a
   raw share count must never masquerade as a ledger-affecting one (mirrors
   the ledger's own `_QTY_NULL` invariant in `investment_service.py`). A row
   that instead falls to `other` via the unlisted-subtype default below keeps
   its raw quantity, since that value is exactly what routes it to review.

   **Unlisted-subtype guard.** Plaid may add subtype enum values over time.
   A subtype with no explicit branch defaults to `other` **only when it is
   cash-only or non-position-affecting**; any **security-bearing** row
   (`security_id` present, nonzero `quantity`) that hits no branch is routed
   to a review state (a `security_link_decisions`-style pending row or a
   staging reject surfaced by `system doctor`), never silently mapped to
   `other` — because `other` is not an acquisition/disposal type, so the
   engine skips it and the shares would vanish from holdings. This is the
   generalized form of the `stock distribution` fix.

   **Split-quantity normalization.** The two systems encode a split
   differently: the cost-basis engine reads a `split` event's `quantity` as the
   **multiplier** `M` (`2` for 2:1, `0.5` for a 1:2 reverse — `cost_basis.py`
   `_apply_split` scales every open lot by it), whereas Plaid's
   `transfer/split` `quantity` is **believed to be a share delta** (units
   added/removed) — see the caveat below, which is why v1 derives nothing.
   Passing Plaid's value straight through would multiply every open lot by a
   raw share count and destroy basis. The conversion a future slice would apply
   is `M = (pre_split_qty + delta) / pre_split_qty`, where `pre_split_qty` is
   the security's open quantity immediately before the ex-date (derivable from
   the running ledger position, since splits apply at the ex-date before
   same-day trades per the foundation's same-day ordering). **When the pre-split
   quantity can't be reconstructed** (e.g. the split predates the transaction
   window — see Opening-lot bootstrap), the split row is **routed to review**,
   never silently applied — a wrong multiplier is worse than a surfaced gap.

   **The delta reading is unverified, and Plaid Sandbox cannot verify it.** An
   earlier revision of this note deferred the question to "Sandbox-golden
   validation." That gate cannot open, for two independently sufficient reasons
   (both verified 2026-09-06): Plaid's default Sandbox investments payload
   contains no `transfer/split` row at all, and the custom-Sandbox-user schema
   (`override_accounts[].investment_transactions`) exposes only `type`
   (`buy`/`sell`/`cash`/`fee`/`transfer`) with **no `subtype` key**, so a split
   cannot be synthesized there either. Nor does the provider contract settle it:
   the pinned `plaid-python` `InvestmentTransaction` model carries no
   split-ratio field, and documents `quantity` only as "positive for buy
   transactions; negative for sell transactions" — nothing subtype-specific.
   Treat "Plaid's split quantity is a delta" as an assumption awaiting evidence,
   never as a settled fact, and do not build a silent derivation on it alone.
   The open question below records what evidence would actually settle it.

4. **Map dates:** `trade_date = COALESCE((transaction_datetime AT TIME ZONE 'UTC')::DATE,
   transaction_date)`; `settlement_date = transaction_date`; and
   `trade_date_basis = CASE WHEN transaction_datetime IS NOT NULL THEN
   'explicit' ELSE 'posting_fallback' END`. Plaid's `date`
   is the **posting date** ("typically the settlement date"), not the trade
   date; `transaction_datetime` (trade-initiation timestamp, returned by
   select institutions) is preferred when present. Field names verified against
   the Plaid Python SDK's generated `InvestmentTransaction` model (`date`,
   `transaction_datetime`) 2026-07-10 — note current Plaid web docs render the
   trade-initiation field as `datetime`; the server reads whichever the pinned
   SDK version exposes, so implementation pins the exact wire name then, not the
   spec. Where only the posting date exists it proxies the trade
   date — a buy or sell near the one-year holding boundary can misclassify
   ST/LT by the settlement lag. Named limitation; the real-broker 1099-B
   tie-out (the M1J close gate) is the corrective that catches it on affected
   accounts.

   Optional provider date-times require an explicit offset and normalize to aware
   UTC. Posting and settlement DATEs retain their source meaning under
   [Warehouse UTC](warehouse-utc.md).

   **No original-acquisition-date on the transaction (named limitation + the
   differentiation lever).** Plaid's `InvestmentTransaction` carries no
   original-acquisition-date field (SDK-confirmed 2026-07-10: its only date
   fields are `date` and `transaction_datetime`). So a Plaid `transfer_in` —
   including the new `stock distribution` row — sets
   `original_acquisition_date = NULL`, and the lot's
   `COALESCE(original_acquisition_date, trade_date)` falls back to the transfer
   date, **resetting the holding-period clock** and potentially misclassifying
   a long-held transferred position as short-term. Manual entry avoids this via
   `--acquired DATE`; a transaction-only Plaid feed cannot. The per-lot
   acquisition date is available on the **holdings** side:
   `Holding.tax_lots[]` exposes a per-lot `original_purchase_datetime`, nullable
   where the institution does not provide it. v1 captures it in
   `raw.plaid_investment_holding_lots`, and the opening-lot bootstrap uses it so
   pre-window lots retain their original acquisition date where the source
   supplies one. The residual gap is narrower: an in-window `transfer_in`
   *transaction* still has no acquisition date on the transaction itself, so
   unless a matching `tax_lots[]` entry exists it falls back to `trade_date`.
   That limitation is accepted, documented, and caught by the 1099-B tie-out on
   affected accounts.
5. **Flip sign, normalize fee inclusion:** `-1 * amount AS amount` (Plaid
   positive = cash out → ledger negative = cash out); `quantity` passes
   through unflipped. The ledger contract requires `amount` fee-**inclusive**
   (foundation Requirement 6: a buy's basis is `|amount|`, a sell's net
   proceeds is `amount`) — but Plaid does not document whether its
   investment `amount` includes `fees` (verified against the API reference
   2026-07-10; no worked sample either). The convention is **validated
   against Sandbox golden payloads before implementation** (Open Questions):
   if goldens show fee-exclusive amounts, staging maps
   `-(amount + fees) AS amount` for every fee-bearing row (fees always
   increase cash out / reduce cash in, so one expression covers buys and
   sells); if fee-inclusive, the plain flip stands. Either way a drift guard
   flags rows where `|amount|` reconciles against `quantity × price ± fees`
   under neither convention (log + metric, never a load failure).

   **Basis-unknown transfers map to `amount = NULL`, never `0`.** The
   cost-basis engine flags an acquisition `basis_incomplete` on exactly one
   condition — `event.amount is None` (`cost_basis.py`). A `transfer_in` /
   `stock distribution` that Plaid reports with **`amount = 0`** — an in-kind
   share movement with no cash consideration (Plaid's `amount` is a *required*
   field, never absent, so the raw column is faithfully `NOT NULL`) — must
   therefore emit `amount = NULL`, not the literal `-1 * 0 = 0` — otherwise it
   opens a *false* zero-basis lot that looks complete, and a later sale realizes
   a fully-taxed phantom gain with no `basis_incomplete` warning. Staging does
   **not** borrow a basis from `Holding.tax_lots[]` for this in-window transfer
   row: the snapshot's lots describe the *whole current position*, and Plaid
   exposes no link from a lot to the transaction that created it, so pinning a
   lot's `cost_basis` onto a specific transfer would attribute unrelated basis
   the engine then treats as authoritative. Per-lot basis from `tax_lots[]` is
   consumed **only** by the opening-lot bootstrap (§ below), which reconciles it
   against the position-level pre-window quantity gap — never against an
   individual transaction. This is the acquisition-side twin of the foundation's
   oversold-disposal rule.
6. **Preserve provider strings:** `investment_transaction_type AS
   provider_type`, `investment_transaction_subtype AS provider_subtype`.
7. **Leave Plaid `event_group_id` NULL.** Plaid exposes no reliable shared
   identifier for its separately delivered reinvest or corporate-action legs.
   The rows retain their effects independently: the acquisition opens its lot,
   income counts once, and an unmatched `transfer_in` opens a
   `basis_incomplete` lot under the established incomplete-basis machinery.
   M1J.7 constructs only the validated reinvest pair. Ordinary transfer rows
   remain one-leg Source events eligible only for same-direction cross-source
   comparison; merger, spin-off, and trade legs remain ineligible so they
   cannot match partially. Accepted events project the MoneyBin-owned Golden
   `event_group_id` downstream.

### `prep.stg_plaid__investment_holdings`

Resolves **both** canonical ids — `account_id` via `app.account_links` and
`security_id` via `app.security_links` — plus the currency `COALESCE`. Without
both resolutions the `dim_holdings` reconciliation join silently matches
nothing (Plaid-native ids never equal canonical ids).

---

## Opening-lot bootstrap

**The problem.** Plaid's `/investments/transactions/get` returns at most ~24
months of history, but `/investments/holdings/get` returns the *current*
position regardless of when it was opened. A share lot bought five years ago
therefore appears in the holdings snapshot with a real quantity but has **no
acquiring transaction** in the window. With only the transaction pipeline
feeding the ledger, that position never opens a lot — and a later Plaid *sale*
of it is processed by the engine as an **oversold disposal**: zero cost basis,
fully-taxed phantom gain, term forced short. This is not an edge case; it is
the normal state of any established brokerage account on first connect.

**The fix — seed opening lots; the snapshot is authoritative for what's held.**
Plaid's `tax_lots[]` describe the *shares still held*, so for anything currently
held, per-lot cost basis and acquisition date are available regardless of a
lot's age (subject to institution support). What the snapshot cannot recover is
the basis of shares **bought before the window and sold inside it**: that lot is
gone from the snapshot, and Plaid's sell `InvestmentTransaction` carries only
proceeds, no cost basis. So bootstrap's job is twofold — (1) open pre-window
lots so the *held* position carries correct basis and term, and (2) give
in-window disposals of pre-window shares *something* to consume — a flagged
`basis_incomplete` lot ("unknown basis") — instead of an oversold zero-basis
phantom gain. Everything held is exact; realized gains on the pre-window-sold
sliver are best-effort by construction (see "Snapshot is authoritative" below).

**Inputs — anchored to first connect.** The bootstrap reconstructs the
pre-window state *as observed at first connect*, so it reads exclusively from the
**first successful investments sync** for the `(account, source_origin)`: that
sync's holdings snapshot (`H` and `tax_lots[]`), the transactions in its window,
and its **transaction-window start** `W` (`transactions_window_start`, the
date-range start the server queried from, delivered on the response and
persisted on `raw.plaid_investment_holdings`; § Server contract). Because
`raw.plaid_investment_holdings` retains **every** snapshot (its `source_file` is
part of the PK), that first account snapshot stays available forever, so the
bootstrap is deterministically recomputable and **stable**: a later sale that
drops a lot from the *newest* snapshot never retroactively rewrites a pre-window
lot whose basis was known at connect. (The `dim_holdings` reconciliation join, by
contrast, reads the *newest* snapshot — current position and connect-time
reconstruction are deliberately different anchors.) `W` is always known, even
for a security with zero transactions in that first window. The retained first
snapshot is chosen after joining receipts to holdings through `source_file`: for
each `(source_account_key, source_origin)`, rank only receipts containing that account by
`(extracted_at ASC, ingestion_sequence ASC)`. Tied extraction timestamps cannot
rotate the anchor, and an account first delivered by a later pull cannot be
anchored to an earlier item receipt that contains no holdings for it.

**Algorithm.** On an account's first successful investments sync, for each
`(account, security)` the synthetic rows are **opening `transfer_in`**s in
`core.fct_investment_transactions` (`source_type='plaid'`,
`subtype='opening_bootstrap'`, never confused with a real ACATS transfer):

1. **Guards.** Synthesize opening lots only for positive held quantities.
   A short lot, negative or unknown held quantity, or in-window split routes
   the position to `system doctor` review. A known zero alone describes a
   closed position. If that position has unmatched in-window share activity,
   doctor reports `negative_gap` for reconciliation.
2. **Gap** `G = H − (in-window net signed transaction quantity)`, with `split`
   rows **excluded** from the sum (their `quantity` is a multiplier, not shares).
   Bootstrap fires only when `G > 0`.
3. **Eligible pre-window lots** = `tax_lots[]` with `original_purchase_datetime
   < W` (strict; the transaction window is inclusive `≥ W`, so a lot dated
   exactly on `W` belongs to the window, not the bootstrap). Zero-quantity lots
   are skipped.
4. **Draw `G` oldest-first** across eligible lots. A fully-drawn lot →
   `amount = cost_basis`; the boundary lot (cumulative draw crosses `G`) →
   `amount = cost_basis × drawn_qty / lot_qty`, so `amount` never claims more
   basis than the quantity it opens. **Two dates, deliberately different** — the
   engine keys lot-*opening* order on `trade_date` but holding-period **term**
   and FIFO consumption on `acquisition_date`: set `original_acquisition_date =
   the lot's original_purchase_datetime` (correct term) and the row's **trade
   date to just before `W`** (so the opening lot is processed *before* every
   in-window disposal; otherwise an in-window sell runs first and goes oversold).
5. **Known basis, unknown date.** A lot with a real `cost_basis` but NULL
   `original_purchase_datetime` still opens with that basis, dated at `W` — a
   **synthetic** acquisition date, not a recovered one, so the holding-period term
   computed from it is understated by design (nothing downstream marks the term
   itself uncertain). Its basis is never discarded to the residual.
6. **Residual (`amount = NULL`).** Any part of `G` the eligible lots cannot
   cover — the pre-window-sold sliver, or an institution reporting no lot for
   part of the position — opens as a single `basis_incomplete` row, **dated
   oldest of all** (before every drawn lot). Under the engine's default FIFO this
   makes in-window disposals consume the *unknown-basis* shares first, leaving
   the known `tax_lots` intact as the held position.
7. **Empty `tax_lots[]`.** One `transfer_in` for the whole `G`:
   `amount = Holding.cost_basis` **only when `G = H`** (no in-window activity, so
   the whole-position basis belongs entirely to the gap); when `G < H`,
   position-level data can't isolate the gap's basis → `amount = NULL`
   (`basis_incomplete`). Same before-`W` dating as the residual.

**In-window splits route to review.** The gap is measured against the *current*
(post-split) holdings snapshot, but a synthetic opening `transfer_in` is dated
*before* the window — so the engine re-applies any in-window `split` multiplier
to it, double-scaling the opened quantity (open 200 post-split shares and a
later in-window 2:1 split lifts them to 400). Reconstructing the pre-split
opening quantity in staging would duplicate the engine's event-ordered split
handling and is error-prone, so v1 does **not** auto-bootstrap a position whose
security has an in-window `split`: that `(account, security)` is routed to
`system doctor` review instead of synthesizing a row. A documented, visible v1
limitation — like the cancel/removal boundary above — not silent corruption.

**Fully-sold pre-window positions route to review, too.** A broker can omit
a closed position entirely. A position fully sold before the first snapshot
can therefore leave **no** `raw.plaid_investment_holdings` row at all — it never
reaches the guards above (they all key off a holdings row) and, without an
explicit check, would sail past both `stg_plaid__opening_lots` and
`stg_plaid__opening_lot_review` invisibly: the in-window sell finds no lot to
consume and realizes a fully-taxed zero-basis phantom gain that `basis_incomplete`
flags but nothing explains. `prep.stg_plaid__opening_lot_review` closes this gap
directly: any in-window `sell`/`transfer_out` for an `(account, security)` with
no holdings row in **any** snapshot is flagged `sold_out_prewindow`.

The window bound that makes "in-window" meaningful is read from the item's first
snapshot **receipt**, never from its holdings rows. `transactions_window_start` is
item-level metadata, but the only other table carrying it is
`raw.plaid_investment_holdings` — which has no row at all for an account whose
broker reported zero positions. Keying the window on those rows would drop the
*fully-liquidated* account outright, taking every disposal it ever made out of the
review queue: the largest possible instance of precisely the gap being checked for.
The receipt is written whenever the item reported, empty or not, so it is the one
anchor that survives an empty snapshot. (`int_plaid__opening_positions` still
anchors on holdings rows, correctly — it asks which *positions* the first snapshot
held, and an empty snapshot held none. This asks *when* the window opened, which an
empty snapshot still knows.)

**Determinism & idempotence.** Each synthetic row carries a
`plaid_opening_`-prefixed content-hash `investment_transaction_id` (the
source-specific prefix `identifiers.md` requires, matching `lot_`/`manual_`
elsewhere) over `(source_origin, account_id, security_id, lot_key,
original_acquisition_date, cost_basis, 'opening_bootstrap')`. `source_origin` is
included because `(source_account_key, security_id)` is only unique **within** a Plaid
item (§ raw PK). `lot_key` **always** carries the lot's position within the
frozen first snapshot (§ Inputs) — `institution_lot_id`, when the broker
supplies one, is appended to that positional key, never substituted for it, so
two lots sharing one broker-supplied `institution_lot_id` still hash to distinct
ids instead of colliding onto one engine `lot_id`; the residual uses a reserved
sentinel. Because the bootstrap reads only that immutable first snapshot, even
the positional component is stable across syncs though Plaid may reorder
`tax_lots[]` later — but that freezes only the holdings side (`lot_key`,
`original_acquisition_date`); `cost_basis` on a boundary lot derives from
`gap_qty`, which reads the transaction window and is **not** frozen. So the
synthetic `investment_transaction_id`, the engine `lot_id` hashed from it, and
any `app.lot_selections` pointing at those lots are stable against a **later
snapshot** — never against an in-window transaction correction landing after the
fact. Because the rows live in the ledger, lots/gains/holdings derive from them
through the unchanged engine — no special-casing downstream.

**Snapshot is authoritative; the ledger is reconciled to it.** `tax_lots[]` are
the *survivors* of any in-window disposal, and the engine elects its own
lot-relief method (default FIFO, which may differ from the broker's), so
replaying in-window sells against bootstrapped lots **cannot** perfectly
reproduce the broker's realized gains when a pre-window lot was partially sold
in-window. Two consequences, both handled visibly:

- **Held position:** `dim_holdings` carries the snapshot's
  `provider_reported_quantity`/`provider_reported_cost_basis` (§ Core
  integration) as the authoritative held figures; `system doctor` **warns**
  whenever the engine-derived held lots diverge from the snapshot. The
  residual-first FIFO dating (step 6) keeps them aligned in the common case, but
  a HIFO/average/specific-ID election or a broker relief-method mismatch can
  still diverge — the warning makes that visible rather than silently wrong.
- **Realized gains** on the pre-window-sold sliver carry the `basis_incomplete`
  flag downstream and are never presented as authoritative.

**Reconciliation, not fabrication.** Bootstrap fires only on a *positive*
holdings-vs-ledger quantity gap — never when in-window transactions already
account for `H` (no gap → no synthetic row). A *negative* gap (ledger shows more
than held — a disposal Plaid dropped from the window) is a `system doctor`
warning, not a silent adjustment. The whole step is visible: bootstrap rows are
queryable by `subtype='opening_bootstrap'` and counted in the sync envelope.

**Reconciliation cases.** Every case reconciles held quantity to `H`; basis is
exact for held shares and flagged only where genuinely unrecoverable.

| Case | Scenario | Bootstrap emits | Outcome |
|---|---|---|---|
| A | Pre-window buy, untouched | draw all pre-window lots @ real basis | held exact ✓ |
| B | Pre-window + in-window buy, both held | in-window lot dated `≥ W` → excluded; draw the pre-window portion | held exact; in-window buy not double-counted ✓ |
| C | Pre-window buy, in-window partial sell | draw surviving pre-window lots; shortfall → `basis_incomplete` (dated oldest) | held exact; sell consumes the incomplete shares first ✓ |
| D | Sell-then-rebuy (pre-window lot closed, in-window replacement held) | replacement lot dated `≥ W` → excluded; residual `basis_incomplete` before `W` | held = replacement @ real basis; sold sliver flagged, **not** wrong-lot basis ✓ |
| E | In-window split of pre-window shares | — | routed to `system doctor` review |
| F | Empty `tax_lots[]` | `G=H` → `Holding.cost_basis`; `G<H` → `basis_incomplete` | held reconciles; basis exact only with no in-window activity |
| G | Lot with NULL acquisition date | open @ real `cost_basis`, dated `W`, term flagged | basis kept, term uncertain |
| H | Multiple pre-window lots, non-uniform basis, in-window sell | draw surviving lots; shortfall → `basis_incomplete` first; **doctor warns** if derived ≠ snapshot | held anchored to snapshot; realized best-effort |

---

## Core integration

This section records the integration shipped before M1J.7. The amendment above
replaces only the transaction ledger's direct-union row-production path; the
other models and provider-fidelity columns remain current.

| Core model | Change |
|---|---|
| `core.dim_securities` | **None** (stays a catalog view over `app.securities`). The v1 model's `-- Future: UNION ALL resolved securities from prep.stg_plaid__securities` comment is superseded — minting puts every synced security *in* the catalog, so a union would double-count. Update the comment in place. |
| `core.fct_investment_transactions` | Add **two** Plaid CTEs — `plaid_investment_transactions` (from `prep.stg_plaid__investment_transactions`) **and** `plaid_opening_lots` (from `prep.stg_plaid__opening_lots`, the Requirement 13 bootstrap `transfer_in`s) — both `UNION ALL`'d with the manual staging model (the extension point foundation Requirement 7 reserved). Without the `plaid_opening_lots` branch the bootstrap model is built but never reaches the ledger, so pre-window sells still take the oversold zero-basis path. **New nullable columns** `provider_type VARCHAR`, `provider_subtype VARCHAR` (NULL for manual rows). Before M1J.7, Plaid transaction rows use Plaid's `investment_transaction_id` as the Core id and bootstrap rows use their content-hash id. M1J.7 supersedes that source-derived identity: both remain provenance while Golden membership supplies the MoneyBin-owned Core leg id. |
| `core.dim_holdings` | **New nullable reconciliation columns** — `provider_reported_quantity`, `provider_reported_cost_basis`, `provider_reported_value`, `provider_reported_as_of` (= the joined snapshot's `extracted_at`) — LEFT JOINed from `prep.stg_plaid__investment_holdings` **bounded to each item's newest *snapshot***, never "latest row per position" or "latest holdings_date". Which snapshot is newest comes from `prep.stg_plaid__investment_holdings_snapshots` ranked by `(extracted_at DESC, ingestion_sequence DESC)` per `source_origin`, **not** from the holdings rows themselves — a pull that returns zero positions writes no holdings rows, so a row-derived newest snapshot cannot see it and would keep serving the last non-empty one (see that table). Because the join scopes to one whole snapshot, a position present in an earlier snapshot but omitted from the newest full snapshot — even one pulled the same UTC day, and including the empty snapshot of a fully-liquidated item — has no row in it and correctly shows NULL `provider_reported_*` (itself the reconciliation signal against a nonzero ledger position), instead of a stale survivor masquerading as current. Column comments mark all four explicitly non-authoritative. |
| `core.fct_investment_lots` / `core.fct_realized_gains` | **No changes.** Derived from the unioned ledger; Plaid rows flow through the existing four-method engine automatically. |

**Cross-source dedup was out of scope for this shipped child (deferred, with a
guard).** Before M1J.7, the
`UNION ALL` above places manual and Plaid rows side by side. If a user recorded
buys/sells manually and *later* connects Plaid on the same account, both copies
reach the ledger and the engine double-counts lots and gains — there is no
investment same-record dedup yet (`matching-overview.md` reserves investment
dedup + transfer detection for a matching-initiative child, exactly as cash
dedup is a separate concern). This spec does **not** solve it — that would
duplicate a whole matching surface — but it must not let the double-count land
silently: on a sync into an account that already carries manual investment
rows, `SyncService` raises a **review-surfaced warning** (and `system doctor`
flags the overlap) recommending the user pick one source per account until the
investment-matching child ships. The interim posture is *visible collision*,
not silent corruption.

Data flow:

```mermaid
flowchart LR
    A[raw.plaid_securities] --> R[SecurityResolver<br/>adopt / bind / review / mint]
    R --> C[app.securities +<br/>app.security_links]
    B[raw.plaid_investment_transactions<br/>immutable revisions] --> S[prep.stg_plaid__<br/>investment_transactions]
    BR[raw.plaid_investment_transaction_receipts<br/>current occurrence] --> S
    C -.resolution join.-> S
    S --> F[core.fct_investment_transactions]
    F --> L[lots / realized gains / holdings<br/>existing engine, unchanged]
    H[raw.plaid_investment_holdings] --> HS[prep.stg_plaid__<br/>investment_holdings]
    HS -.reconciliation columns.-> D[core.dim_holdings]
```

---

## Amount sign convention

Worth restating loudly, as the cash spec does. For **investment** rows:

| System | Cash out (buy) | Cash in (sell, dividend) |
|---|---|---|
| **Plaid Investments** (server delivers this) | Positive (`2145.50`) | Negative (`-500.00`) |
| **MoneyBin ledger convention** | Negative (`-2145.50`) | Positive (`500.00`) |

The flip happens **exclusively** in `prep.stg_plaid__investment_transactions`
via `-1 * amount`. `quantity` is **not** flipped — Plaid already signs it the
ledger's way (+ acquire, − dispose). No other code path touches either sign.

---

## Investments-specific error codes

Extends the `sync-plaid.md` error table (all codes there still apply):

| Plaid error code | Meaning | Client message |
|---|---|---|
| `PRODUCT_NOT_READY` | Plaid hasn't finished the initial investments pull | "{institution} is still processing investment data. Try again in a few minutes." |
| `PRODUCTS_NOT_SUPPORTED` | Institution/account doesn't support the investments product | "{institution} doesn't provide investment data through Plaid. Cash accounts still sync normally." |
| `INVALID_PRODUCT` | Item lacks investments consent (linked before consent expansion) | "{institution} was linked before investment access — run `moneybin sync link` to re-consent." |

`GET /sync/data` reports one outcome per institution, not separate cash and
investments outcomes. Product-specific partial-failure reporting is
unimplemented.

---

## Testing strategy

### Unit tests (no server required)

| Test area | What's tested |
|---|---|
| `PlaidExtractor.load()` | Golden-file JSON → in-memory DuckDB: row counts, column values, metadata generation for all three tables. Empty arrays load cleanly. Replaying the same `source_file` is idempotent and preserves its receipt sequence; a different `job_id` writes a distinct receipt, reuses an identical content revision or appends a changed content revision, and never duplicates a same-grain receipt. |
| M1J.7 transaction revision migration | Future matching slice 1: existing rows become first revisions and receipts with monotonic ingestion sequences; identical content reuses a revision while every distinct sync job records one idempotent receipt; replay preserves the original sequence; changing any matching or Golden-projected value appends a revision; A→B→A selects A from the third receipt without deleting B even when extraction timestamps tie; lineage-only changes do not create content revisions. |
| Holdings snapshot receipt order | Distinct pulls with equal `metadata.synced_at` receive increasing `ingestion_sequence` values; first-snapshot bootstrap ranks holdings-bearing receipts per `(source_account_key, source_origin)`, including an account first delivered later, and newest-snapshot reconciliation selects the last applicable receipt, while same-job replay preserves the stored sequence and cannot rotate either anchor. |
| `PlaidExtractor.load()` — multi-item scoping | A **two-item** golden payload: (1) each item's own `transactions_window_start` (from its per-institution `metadata` result) is stamped onto **that item's** holdings rows, matched by `source_origin` — never one item's window flattened onto another's; (2) two items that share a provider-local `(account_id, security_id)` produce **distinct, non-colliding** `raw.plaid_investment_holdings` and `raw.plaid_investment_holding_lots` rows (PK includes `source_origin`), so neither newest-snapshot reconciliation nor the opening-lot bootstrap conflates them. |
| `SecurityResolver` | Each ladder rung: adopt existing binding; CUSIP/ISIN exact → auto-bind (exchange irrelevant); ticker match with MIC normalization (`"NASDAQ"`↔`"XNAS"` normalize equal → bind; both-absent → bind on unique ticker; unnormalizable free-text exchange → treated as absent, binds not reviews; both-present-different-MIC → rung 3); **identifier tie** (one CUSIP/ISIN/ticker matching **more than one** catalog entry — exercised at two and at three) → provisional mint + one pending merge decision **per tied candidate** (`identifier_tie`), never auto-pick; **stripped-ticker hit** (`VOD.L`→`VOD`, share-class `HEI.A`→`HEI`, preferred `BAC-PL`→`BAC`) never auto-binds — provisional mint + `ticker_suffix_strip` decision per stem candidate, and a batch carrying both stem and share class mints **two** securities regardless of `security_id` order; fuzzy → provisional mint + bind + pending **merge** decision **per** equally-named catalog entry (a duplicate name never collapses to one); an in-batch provisional mint is an auto-bind target but is **never offered as a merge candidate** to a later row; mint with `created_by='plaid'`; merge-accept rebinds and removes the provisional row (audited); merge-reject keeps it; Guard-2 rejection (contradicting strong identifier); attribute refresh touches minted rows only; institution-scoped composite `ref_value`. |
| Taxonomy mapping | Parametrized over the full mapping table — every Plaid (type, subtype) pair → expected (`type`, `subtype`), including every excluded-at-staging row. |
| `doctor_service` — short-leg surface | Golden payload with `buy to cover`/`sell short` legs: they map to `other` (recorded, kept out of the lot engine — no spurious long lot, no oversold phantom gain), and `system doctor` reports them as unmodeled short activity — surfaced, never silently dropped. |

### SQL tests (no server required)

| Test area | What's tested |
|---|---|
| `stg_plaid__investment_transactions` | Sign flip (`2145.50` → `-2145.50`; quantity untouched); fee-convention handling per the validated branch (+ drift-guard fires on a row reconciling under neither); `trade_date` prefers `transaction_datetime` with `trade_date_basis='explicit'` and otherwise uses posting date with `trade_date_basis='posting_fallback'`; lifecycle exclusion; `provider_type`/`provider_subtype` string passthrough; canonical id resolution; Plaid `event_group_id` remains NULL pending M1J.7. |
| `stg_plaid__securities` / `__investment_holdings` | Currency `COALESCE`; MIC → `exchange`; defensive type mapping; both-id resolution on holdings. |
| Pre-M1J.7 Core union | Plaid rows in `fct_investment_transactions` with correct sign + provider columns; manual rows carry NULL provider columns; Plaid buys/sells produce lots and realized gains through the **unmodified** engine; `dim_holdings` reconciliation columns join only each account's newest snapshot — a position absent from it (sold elsewhere, broker stopped reporting) shows NULL `provider_reported_*`, and manual-only positions stay NULL throughout. M1J.7 replaces the direct union with active-membership projection and owns its tests. |
| Reinvest pairing | Shipped behavior: separately delivered Plaid legs retain NULL source grouping while their independent lot and income effects remain intact; whole-event matching is tested by M1J.7. |
| Basis-unknown transfer | An in-window `transfer_in`/`stock distribution` with Plaid `amount = 0` maps to `amount = NULL` (not 0) → the engine opens a `basis_incomplete` lot. Staging does **not** borrow basis from `Holding.tax_lots[]` for an individual in-window transfer (those lots describe the whole position and carry no transaction link) — per-lot basis is exercised only by the opening-lot bootstrap row below. |
| Split normalization | A `transfer/split` share-delta converts to the multiplier `M` from the pre-split running position; every open lot scales by `M`, `cost_basis_total` preserved; an underivable pre-split position routes the split to review, not a corrupted lot. |
| Opening-lot bootstrap | The eight reconciliation cases (A–H in § Opening-lot bootstrap) each drive a golden fixture: pre-window lots dated `< transactions_window_start` open with real basis+date; in-window and sold-then-rebought lots are excluded; the residual `basis_incomplete` row is dated before `W` and consumed first (a later sell never realizes oversold zero-basis); split/short positions route to review; empty `tax_lots[]` uses `Holding.cost_basis` only when `G=H`; rebuild is idempotent on `institution_lot_id`; no gap → no row; negative gap and engine-derived-≠-snapshot both raise a doctor warning, never a silent write. |
| Merge migrates lot selections | Accepting a provisional-security merge re-points `app.lot_selections` to the survivor (recomputed `lot_id`); a specific-ID sale stays specific-ID across the rebuild; an unremappable selection blocks the merge. |

### Integration tests (server required)

Same gate as `sync-plaid.md`: `@pytest.mark.integration`, skipped by default,
enabled via `MONEYBIN_SYNC__TEST_SERVER_URL`. Blocked until moneybin-sync
implements the contract above. Plaid Sandbox provides investment-account test
fixtures (`user_good` includes investment accounts with holdings and
transactions), which also seed the golden files.

---

## Implementation plan

### Files to create

| File | Purpose |
|---|---|
| `src/moneybin/extractors/plaid/extractor.py` | Extend the existing `PlaidExtractor`: optional investment arrays → the raw tables |
| `src/moneybin/services/security_resolver.py` | `SecurityResolver` adopt-or-mint ladder |
| `src/moneybin/repositories/security_links_repo.py` | Binding + decision writes (Invariant 10; audit-emitting); merge-accept also migrates `app.lot_selections` |
| `src/moneybin/extractors/plaid/schema/raw_plaid_securities.sql` | DDL — provider-owned raw, in the Plaid extractor's schema dir (auto-discovered) |
| `src/moneybin/extractors/plaid/schema/raw_plaid_investment_transactions.sql` | DDL — provider-owned raw |
| `src/moneybin/extractors/plaid/schema/raw_plaid_investment_transaction_receipts.sql` | DDL — provider-owned raw; per-row, per-pull receipt naming the delivered immutable observation version and sole source of which revision is current |
| `src/moneybin/extractors/plaid/schema/raw_plaid_investment_holdings.sql` | DDL — provider-owned raw |
| `src/moneybin/extractors/plaid/schema/raw_plaid_investment_holding_lots.sql` | DDL — provider-owned raw (per-lot `tax_lots[]` — basis/acquisition source for bootstrap) |
| `src/moneybin/extractors/plaid/schema/raw_plaid_investment_holdings_snapshots.sql` | DDL — provider-owned raw; per-item, per-pull holdings receipt with a replay-stable monotonic ingestion sequence, written even when the item reports ZERO positions (the sole source of first/newest snapshot order) |
| `src/moneybin/sql/schema/app_security_links.sql` | DDL — cross-cutting `app.*`, registered in `_NON_PROVIDER_SCHEMA_FILES` |
| `src/moneybin/sql/schema/app_security_link_decisions.sql` | DDL — cross-cutting `app.*` |
| `src/moneybin/sqlmesh/models/prep/stg_plaid__securities.sql` | Staging view |
| `src/moneybin/sqlmesh/models/prep/stg_plaid__investment_transactions.sql` | Staging view (incl. split-multiplier conversion, basis→NULL) |
| `src/moneybin/sqlmesh/models/prep/stg_plaid__investment_holdings.sql` | Staging view |
| `src/moneybin/sqlmesh/models/prep/stg_plaid__investment_holdings_snapshots.sql` | Staging view (passthrough) — the sequence-ordered first-snapshot source for opening-lot reconstruction and newest-snapshot source for `core.dim_holdings` and the doctor's holdings checks |
| `src/moneybin/sqlmesh/models/prep/stg_plaid__opening_lots.sql` | Opening-lot bootstrap anchored to the first holdings-bearing snapshot per `(source_account_key, source_origin)`, ranked after the receipt-to-holdings join by `(extracted_at ASC, ingestion_sequence ASC)`; the selected receipt supplies the unique `source_file`. Draw the gap `G` from pre-window `tax_lots[]` (dated `< transactions_window_start`) oldest-first, residual `basis_incomplete` dated before `W`, dual-date (trade before `W`, real acquisition date), guards for short/split → synthetic `opening_bootstrap` `transfer_in`s into the ledger union |
| `seeds/exchange_mic_map.csv` (+ SQLMesh seed model) | MIC↔common-name registry for exchange normalization; the few dozen exchanges a personal portfolio touches, extensible |
| Migration (next free `V0xx`) | `app.securities.created_by`; new app tables; core column additions |
| `tests/moneybin/test_extractors/fixtures/plaid_investments_sync_response.yaml` | Extractor fixture, hand-authored to the server contract. Not a Sandbox capture: Sandbox investment payloads are captured on the moneybin-sync side, and none of them carries a `transfer/split` row |
| Unit/SQL test modules | Per the testing strategy |

### Files to modify

| File | Change |
|---|---|
| `src/moneybin/sqlmesh/models/core/fct_investment_transactions.sql` | Shipped pre-M1J.7: Plaid transaction CTE **and** `stg_plaid__opening_lots` CTE, both `UNION ALL`'d, plus `provider_type`/`provider_subtype` columns. M1J.7 replaces the direct union with active-membership projection while retaining the columns. |
| `src/moneybin/sqlmesh/models/core/dim_holdings.sql` | Reconciliation columns (LEFT JOIN latest snapshot) |
| `src/moneybin/sqlmesh/models/core/dim_securities.sql` | Supersede the union comment (no structural change) |
| `src/moneybin/repositories/securities_repo.py` | Add `created_by` to the repo's column list so mint/refresh writes go through `SecuritiesRepo` (Invariant 10 — the only `app.securities` write path); the resolver's "never touch `created_by='user'` rows" rule is enforced here, not in the service |
| `src/moneybin/schema.py` | Add the two `app.security_link*` files to `_NON_PROVIDER_SCHEMA_FILES` (the four raw DDL files auto-discover from the Plaid extractor's schema dir — no edit needed) |
| `src/moneybin/services/sync_service.py` | Use the existing `PlaidExtractor` and invoke `SecurityResolver` in `pull()` (load → resolve → refresh) |
| `src/moneybin/services/doctor_service.py` | **Nine** investment reconciliation checks: staging rows held out of the ledger for review (`split_underivable` / `unmapped_subtype`); opening-lot-bootstrap positions the bootstrap declined to synthesize (short/split/negative-gap); unmodeled legs stripped of ledger quantity (short/option/adjustment); engine-derived held lots diverging from the `tax_lots` snapshot; manual-and-Plaid source overlap on one account; unresolved (pending-review) securities; one provider security bound to two canonical securities; positions Plaid reports holding but the ledger never opened; and phantom holdings the ledger carries but the newest snapshot no longer reports |
| `src/moneybin/connectors/sync_models.py` and `src/moneybin/extractors/plaid/extractor.py` | `SyncDataResponse` carries the three optional arrays; `PlaidExtractor` loads them |
| `src/moneybin/connectors/sync_models.py` | `PullResult`: carry the per-outcome security-resolution counts (adopted / auto-bound / proposed / minted / pending) in the pull envelope — resolution is a reported stage, not a silent side effect |
| `src/moneybin/cli/commands/sync.py` | `sync pull` output: render those counts, naming the pending-decision command whenever an identity is awaiting review |
| Review sweep (CLI `moneybin review` / MCP `reviews(kind="summary")`) | Add `security_links_pending` count |

Server-side work (moneybin-sync: consent already requested at link time;
endpoints to fetch/assemble the three arrays) is tracked in that repo — the
contract above is its specification.

---

## Out of scope

| Exclusion | Reason |
|---|---|
| Plaid Liabilities product | Separate M1X child, sequenced after this spec — no shared plumbing (2026-07-09 roadmap decision) |
| Holdings-reconciliation report/CLI surface | The `dim_holdings` columns expose the data; a dedicated drift report is a natural Pillar C companion |
| Cross-source investment dedup (manual + Plaid on one account) | Owned by the investment-matching child (`matching-overview.md`), as cash dedup is; this spec ships a *visible-collision* warning, not a resolver (§ Core integration) |
| Removal / cancel reversal (`removed_investment_transactions`, `cancel` rows) | No Plaid removal mechanism for investments; no removed-array, `cancel` rows excluded and the referenced original not reversed — documented v1 limitation (§ Server contract) |
| Options, margin/short positions | Out of scope per `investments-data-model.md`; mapped to `other` |
| Vested and unvested shares, employer stock options | Decided in [`investments-employer-equity.md`](investments-employer-equity.md); `vested_quantity`/`vested_value` reach `core.dim_holdings_broker_positions` |
| Multi-currency FX conversion | M1K; `currency_code` lands losslessly via the COALESCE |
| Multi-provider holdings tiebreak on `dim_holdings` | Single provider in v1; adopt the `fct_balances_daily` precedence pattern when a second holdings source lands |
| Webhook-based sync, offline queue | Same exclusions as `sync-plaid.md` |
| Price feeds (`close_price` as history) | `raw.plaid_securities.close_price` is a point-in-time convenience; the append-only price history is Pillar C (`investments-price-feeds.md`) |
| Dividend diff-detection (propose dividends *missing* from the ledger, computed from held-quantity history × provider dividend data, behind a visible confirm) | Deferred to **M1J.2** (registered in `roadmap.md`) — an analysis/reconciliation flow on top of the synced ledger, not ingestion; needs holdings history and a dividend-expectation model this spec doesn't build |

## Key decisions

- **Unified `sync pull` job, additive contract.** One command syncs everything
  the item consents to; zero new client surface. Plaid's mechanically different
  investments endpoints (snapshot holdings, date-range transactions, no cursor)
  stay server-internal.
- **Mint-into-catalog, not union-into-dim.** Follows the shipped merchant
  precedent; doing both (the foundation model's inline union comment *and*
  minting) would double-count every synced security. The comment is superseded;
  `dim_securities` remains a catalog view.
- **`provider_type`/`provider_subtype` promoted to core.** The
  `original_description` precedent: provider fidelity that consumers can query
  without raw access. Corrects the foundation's "no core migration" note
  (additive nullable columns; no reshape).
- **Per-snapshot holdings keying + labeled reconciliation columns.** Each pull
  is a full snapshot keyed by `source_file` (not by date), so prior snapshots
  survive as history *and* a full snapshot's omission of a position is
  faithfully represented — the newest-snapshot join then shows the broker's
  claim beside ledger-derived numbers on `dim_holdings`, NULL where the broker
  dropped the position, never blended into the ledger figures. The snapshot's
  *identity* is recorded independently of its rows
  (`raw.plaid_investment_holdings_snapshots`), because the one pull that carries
  no rows — an item whose every account is liquidated — is the one whose omission
  matters most; keying "which snapshot is newest" on the rows themselves would
  make that pull invisible and its stale predecessor look current. Dated,
  immutable snapshots preserve the distinction between an empty pull and an
  incomplete feed; overwrite-in-place with hard deletion would force fragile
  "did the broker sell it or did the feed glitch?" heuristics.
- **Refuse to merge on ambiguous identity; resolution is its own stage.** One
  identifier matching more than one catalog entry is a duplicate-catalog signal,
  not a match — so every tied candidate is surfaced as its own merge proposal and
  the resolver picks none of them. This is the strictest confirm in the pipeline
  on purpose: a wrong silent merge fuses two securities' lots and corrupts cost
  basis irreversibly, which is precisely the "cost of a wrong silent action" test
  from `design-principles.md`. Reporting per-outcome resolution counts in the pull
  envelope is the other half — it makes identity failures reviewable as their own
  stage, distinct from row-level staging rejects, the two-stage shape shipped
  brokerage importers converge on.
- **Exchange compared as normalized MIC, never raw strings.** The catalog's
  free-text `exchange` (`"NASDAQ"`) and Plaid's ISO-10383 MIC (`"XNAS"`) are
  different vocabularies; a raw compare reads every real match as a
  contradiction. Both sides normalize to a canonical MIC through a small seeded
  registry before comparison, and an unnormalizable value is treated as absent
  (not a contradiction) so an incomplete seed never manufactures review noise.
  This applies the static-registry approach of the one surveyed implementation
  that solves exchange identity (which normalizes at write time into a stored
  MIC column; we normalize at compare-time — equivalent for the resolver, see
  the ladder's exchange-agreement note; most tools don't model exchange at all)
  — and it resolves the precision/recall
  tension the review surfaced across two rounds: strong ids (CUSIP/ISIN) bypass
  exchange, both-absent binds on the unique ticker, only a genuine cross-listing
  contradiction falls to review.
- **Plaid grouping remains NULL in staging.** Plaid exposes no reliable
  pairing identifier, and a content hash over mutable financial fields would
  confuse source-event evidence with Golden identity. M1J.7 owns Golden
  grouping outside Plaid staging: it constructs only the validated reinvest
  pair, keeps ordinary transfers as one-leg Source events, and leaves compound
  internal transfers and corporate actions unsupported.
- **Taxonomy as an explicit staging `CASE`.** Versioned with the model, exact,
  and testable row-by-row; no seed-table indirection for a mapping that changes
  only when Plaid's enum does.
- **Provisional mint on fuzzy — never hold rows out of the ledger.** The
  cost-basis engine skips NULL-`security_id` events by design (cash-only), so
  parking security-bearing rows behind a review gate would silently understate
  lots/gains until the human acts. Rung 3 therefore mints immediately and turns
  the review decision into a visible, reversible merge proposal — the
  account-identity mint-now/merge-later precedent. (Surfaced by external
  review on this spec's PR; the original propose-without-mint shape was a
  correctness bug.)
- **Raw keys scoped by `source_origin`, not `source_file`.** The implemented
  extractor matches the shipped cash tables (the `sync-plaid.md` doc had drifted
  from the implementation — corrected alongside this spec): overlapping
  date-range pulls re-deliver the same provider rows, and origin-scoped keys
  currently make re-delivery a replace instead of a duplicate that would
  double-count lots. M1J.7 supersedes the investment-transaction table with an
  observation-version key: identical content remains idempotent, while changed
  source values append reviewed evidence rather than overwrite it.

## Open questions

- **Reinvest pairing moved to M1J.7; compound corporate actions deferred.**
  Plaid exposes no explicit pairing identifier. Plaid staging therefore stays
  NULL-grouped. The review-first matcher constructs only a validated reinvest
  pair, treats ordinary transfers as one-leg Source events, and leaves
  internal-transfer, merger, spin-off, and trade construction for a later
  atomic manual interface and comparison-adapter contract.
- **Split-source symmetry (M1J.5) — deriving the multiplier.** Whether Plaid's `transfer/split`
  `quantity` is a share delta, a post-split total, or something
  institution-dependent is **unverified and not settleable in Sandbox** (staging
  § step 3 records why). The evidence that *can* settle it is already collected
  by this spec and needs no provider cooperation: `raw.plaid_investment_holdings`
  keys its PK on `source_file`, so every pull is retained as a distinct
  snapshot, and a snapshot pair straddling an ex-date yields a provider-reported
  before/after quantity ratio independent of how the split row is encoded. A
  derivation anchored there can carry the row's own `quantity` as a
  corroborating second opinion and record every disagreement, which settles the
  encoding from real accounts without betting on it. Until M1J.5 designs that
  contract, every Plaid split stays `split_underivable` and the affected
  positions publish `valuation_status = 'withheld'`; a user restores the correct
  quantity with `moneybin investments add --type split`. Do not re-file this as
  a Sandbox-capture task.
- **Fee inclusion in Plaid `amount`.** Plaid's API reference does not state
  whether `InvestmentTransaction.amount` includes `fees`, and ships no worked
  sample (verified 2026-07-10). A Sandbox golden capture must assert `|amount|`
  against `quantity × price ± fees` and settle the convention; staging § step 5
  specifies both branches, so the
  answer selects a branch rather than reopening design. Institution-level
  variance, if the goldens reveal it, escalates this from a constant to a
  per-row reconciliation rule — surface to review if so.
- **Plaid `security_id` churn rate in practice.** The binding model absorbs
  churn, but if corporate actions produce frequent re-mints (rung 4 firing for
  a security that should have re-bound at rung 2/3), the resolver's strong-rung
  ordering may need tuning. Watch during the first real-account cycles.
