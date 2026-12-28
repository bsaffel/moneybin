# Employer Equity

> Last updated: 2026-12-24
> Status: in-progress. Phase 1 (disclosure and the manual path) is built. Phases 2 to 4 are decided here and not scheduled.
> Type: Feature
> Address: M1J (Investments)
> Refines: [`investments-data-model.md`](investments-data-model.md),
> [`sync-plaid-investments.md`](sync-plaid-investments.md)
> Constrained by: [`investments-overview.md`](investments-overview.md) (each
> account counts once in net worth), [`extension-contracts.md`](extension-contracts.md)
> (tax rules belong to `us_tax`)

## Goal

Restricted stock units (RSUs), employee stock purchase plan (ESPP) shares, and
stock options are often a person's largest holding and often do not arrive over a
bank connection. MoneyBin must never understate or overstate them in silence.
This spec records how each maps onto lots, holdings, gains, and net worth, so
later work does not redecide it.

## The rule

**A position is shares you own today.** Lots, `core.dim_holdings`, realized gains,
and net worth hold vested, delivered shares and nothing else. Anything conditional
on future employment, a future purchase date, or an exercise decision is shown
beside the position, labelled as not owned, and added to no total.

An unvested unit in the quantity column overstates net worth by an amount the
holder can lose by leaving the job. Leaving it out of every surface hides what may
be the largest number in their finances. A separate, labelled figure does neither.

## Representation

| Kind | Lots | Holdings | Gains | Net worth |
|---|---|---|---|---|
| Vested RSU shares | One lot per vest: acquired on the vest date, basis is the value taxed as income at vest | Ordinary shares | Ordinary disposal | Counted |
| Unvested RSUs | None | Not in `quantity`; shown separately | None | Not counted |
| ESPP shares, purchased | One lot per purchase: acquired on the purchase date, basis is the price paid | Ordinary shares | Ordinary disposal; the ordinary-income part is a tax adjustment, below | Counted |
| ESPP contributions before a purchase | None: cash withheld, not shares | Not shown | None | Not counted unless an account balance carries it |
| Options, unexercised (vested or not) | None | Not in `quantity`; shown separately with strike and expiry | None | Not counted |
| Shares from an exercise | One lot per exercise, in the employer's stock: acquired on the exercise date, basis is the strike paid plus any amount taxed as income at exercise | Ordinary shares | Ordinary disposal | Counted |
| Exchange-traded options | Out of scope, per `investments-data-model.md` | | | |

Decisions behind the table:

1. **Vested shares use the existing ledger.** They are recorded as `transfer_in`
   with `--acquired` and `--basis`. No new event type is needed: a vest delivers
   shares with a date and a basis, which is what `transfer_in` carries.
2. **`transfer_in`, not `buy`, for an ESPP purchase.** A `buy` is also a price
   observation (`trade_implied`), and an ESPP price is discounted, so a `buy` would
   value the whole position at the discounted price until a newer close arrives.
3. **MoneyBin stores the basis it is given.** What was taxed as income at vest,
   purchase, or exercise comes from the plan's statement. MoneyBin does not compute it.
4. **Qualifying-disposition tests belong to `us_tax`.** They need the offering
   (grant) date and the market value on the offering and purchase dates. Phase 3
   stores those as facts about the purchase; the core cost-basis engine never
   branches on them.
5. **A grant is user state, not a security.** Phase 3 puts grants and their vesting
   schedules in `app.*` through a repository. A vest date passing *proposes* a
   `transfer_in` for the person to confirm. It never writes one, because shares
   withheld for tax make the delivered count differ from the scheduled count.
6. **Potential value is a separate figure.** A surface may show unvested units at
   today's price, or an option's spread over its strike. It names the figure as not
   owned and never adds it to a portfolio or net-worth total.

## What the broker reports

Plaid carries `vested_quantity` and `vested_value` on a holding. Both are nullable.
MoneyBin reads a NULL `vested_quantity` as "the institution does not say", not as
"fully vested" and not as zero.

`core.dim_holdings_broker_positions` (view, one row per account and security)
publishes the newest snapshot's quantity and value beside the vested figures. It is
the broker's claim and a sibling of `core.dim_holdings`, not extra columns on it,
because `core.dim_holdings` has no row for a security reported at zero shares.

Until phase 2, a position synced with unvested units opens its lot at the full
reported quantity. The disclosure below is what keeps that visible.

Plaid's assignment, exercise, and expiry legs stay mapped to `other`. They do not
state the strike, the grant, or the income taxed, so a lot derived from one would
carry an invented basis.

## Phase 1: disclosure and the manual path (built)

`InvestmentService.holdings()` adds a warning, so `moneybin investments holdings`
and the MCP `investments(view="holdings")` read both carry it:

| Trigger, from the newest broker snapshot | What the warning says |
|---|---|
| A security at exactly zero shares | The institution may not share the stock plan, so shares may be missing |
| `vested_quantity` below the reported quantity | Quantity and value can include shares not owned yet |

Each names the security and links the guide's
[employer stock section](../guides/investments.md#employer-stock).

The zero-share warning stays silent where a zero hides nothing:

- the security is cash or cash-equivalent, because an idle sweep sits at zero;
- MoneyBin has any lot for it in that account. A closed lot explains the zero as
  a sale. An open one is already on the list, `withheld` for disagreeing with the
  broker;
- the quantity is NULL. Unknown is not zero.

Both warnings stop once the shares are held in an account no broker reports on and
the synced account no longer lists the security, which is where the guide's steps
end. A holding of the same stock at another synced broker does not stop them.

**Accepted limit.** Someone who sold every share before first connecting, at an
institution that still lists the security at zero, sees the zero-share warning with
nothing to fix. The text says to ignore it in that case. The snapshot cannot tell
the two apart.

A security no accepted link resolves has no row in the view. `system doctor`
reports those under `investment_unresolved_securities`.

## Later phases

| Phase | Work |
|---|---|
| 2 | Open the lot for a synced position at `vested_quantity` when it is reported, compare the ledger to the vested count in the withhold rule and the doctor checks, and show the unvested count beside the position |
| 3 | Grants and vesting schedules in `app.*`; vest dates propose a `transfer_in`; ESPP offering facts for `us_tax` |
| 4 | Option grants with strike, expiry, and exercise; an exercise proposes a lot in the employer's stock |

Phase 2 changes the quantity of existing positions, so it ships with a changelog
entry that says so.

## Testing

- Service: each trigger, and each case that must stay silent.
- Model: newest snapshot only, zero rows kept, mixed vesting, missing figures and units.
- CLI and MCP: the warning reaches both, on an empty list as well.
