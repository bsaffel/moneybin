# src/moneybin/services/investment_service.py
"""Investment read/write path: resolution, event recording, lot selection, and reads.

Business logic behind the ``investments`` CLI group and the ``investments_*``
MCP tools. Composes ``SecuritiesRepo`` and ``LotSelectionsRepo`` (Invariant 10)
and writes manual events to ``raw.manual_investment_transactions`` mirroring the
``TransactionService.create_manual_batch`` raw-write path. The read methods
(``list_events``, ``holdings``, ``lots``, ``gains``) are parameterized SELECTs
over the derived ``core.*`` investment models, mirroring
``AccountService.list_accounts``'s SELECT-fetchall-dataclass pattern.

Correctness contracts implemented here (see
``docs/specs/investments-data-model.md``):

- **Req 3 — resolution chain.** ``resolve_security`` resolves a single free-text
  reference CUSIP/ISIN → ticker (exchange-suffix stripped) → name. Identifier
  collisions raise :class:`SecurityResolutionError` naming the colliding
  attribute; never auto-merge (identifiers.md Guard 2). A name match to a
  candidate that carries a strong identifier (cusip/isin/ticker) is rejected —
  the single-string adaptation of Portfolio Performance's name-contradiction
  guard: a strongly-identified security must be referenced by its identifier,
  and since the reference reached the name rung it is known *not* to be that id.
- **Req 6 — sign conventions.** Validated before any write. ``quantity`` is
  positive for acquisitions, negative for disposals, NULL for cash-only events;
  ``amount`` is negative for cash out (buy/reinvest) and positive for cash in
  (sell/dividend/interest), total *including* fees. ``buy``/``sell`` with a NULL
  ``amount`` are rejected (the engine would degrade a null-amount sell to a
  full-basis loss — Task-8 review finding).
- **Reinvest pairing (Req 6).** A ``reinvest`` writes two rows in one
  transaction sharing a minted ``event_group_id``: the acquisition leg
  (positive quantity, negative amount) and a paired income row whose type
  derives from ``subtype`` (``dividend`` default / ``interest`` /
  ``capital_gain`` → ``capital_gain_distribution``).
- **Split (D6).** ``split`` carries the multiplier in ``quantity``
  (validated present and positive); price/amount/fees are NULL — the multiplier
  is a ratio, not a signed acquisition quantity.
- **transfer_in.** ``acquired`` → ``original_acquisition_date`` (holding period
  transfers with the shares); ``basis`` → the row's ``amount`` (negative =
  supplied basis).
- **Req 12 — method election.** ``upsert_security`` validates ``average`` to
  ``mutual_fund``/``etf``; ``fifo``/``hifo``/``specific`` are unrestricted.
"""

from __future__ import annotations

import logging
import shlex
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import RecoveryAction, UserError
from moneybin.investments.cost_basis import (
    AVERAGE_ELIGIBLE_SECURITY_TYPES,
    resolve_cost_basis_method,
)
from moneybin.matching.hashing import gold_key_unmatched
from moneybin.metrics.registry import (
    INVESTMENT_EVENTS_RECORDED_TOTAL,
    PRICE_RESOLUTION_STATUS_TOTAL,
    PRICE_STALENESS_DAYS,
    SECURITY_RESOLUTION_OUTCOMES_TOTAL,
)
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.repositories.lot_selections_repo import LotSelectionsRepo
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.services.account_service import COST_BASIS_METHODS
from moneybin.services.audit_service import AuditService
from moneybin.tables import (
    ACCOUNT_SETTINGS,
    DIM_HOLDINGS,
    DIM_HOLDINGS_BROKER_POSITIONS,
    DIM_SECURITIES,
    FCT_INVESTMENT_LOTS,
    FCT_INVESTMENT_TRANSACTIONS,
    FCT_REALIZED_GAINS,
    INVESTMENT_EVENT_MEMBERS,
    LOT_SELECTIONS,
    MANUAL_INVESTMENT_TRANSACTIONS,
    SECURITIES,
)

if TYPE_CHECKING:
    # Type-only: `currency_service` imports polars and this module sits on the
    # CLI's eager import chain (tests/moneybin/test_cli/test_cold_start.py), so
    # the runtime import stays deferred inside `_portfolio_total`.
    from moneybin.services.account_service import AccountService
    from moneybin.services.currency_service import ResolvedRate

logger = logging.getLogger(__name__)

# ── Closed taxonomy (Req 5) ──────────────────────────────────────────────────

TAXONOMY: frozenset[str] = frozenset({
    "buy",
    "sell",
    "reinvest",
    "dividend",
    "interest",
    "capital_gain_distribution",
    "transfer_in",
    "transfer_out",
    "deposit",
    "withdrawal",
    "split",
    "fee",
    "return_of_capital",
    "other",
})

# The machine-readable code every investment read prefixes its degraded_reason
# with when a returned row is unreconciled (its account's ledger arrives from
# two sources at once). Exported so the MCP and CLI surfaces branch on one token
# rather than re-spelling it: the doctor invariant of the same name is what
# blocks on the state, and the same string ties a degraded response back to the
# check that explains it.
SOURCE_OVERLAP_CODE = "investment_source_overlap"

_EMPLOYER_STOCK_GUIDE = "docs/guides/investments.md#employer-stock"
# A broker can list many closed positions; past this the names stop helping.
_MAX_NAMED_SECURITIES = 5

# Closed vocabulary (Req 12) — mirrors the app.securities.security_type CHECK
# constraint. Hard-validated in upsert_security(); the DB CHECK is the backstop,
# not the primary contract (same pattern as account_service.COST_BASIS_METHODS).
SECURITY_TYPES: frozenset[str] = frozenset({
    "equity",
    "etf",
    "mutual_fund",
    "bond",
    "crypto",
    "cash",
    "other",
})

# Per-type refinement vocabulary for USER-AUTHORABLE subtypes; a type absent from
# this map admits no subtype. Gates _validate_event on manual writes ONLY — the
# sync pipeline writes provider-derived rows straight into core (SQLMesh, not
# record_events) and is not bound by this map. See _PIPELINE_EMITTED_SUBTYPES: the
# pipeline emits a STRICT SUPERSET of this vocabulary, and the two must never be
# merged into one map — a subtype that claims "provider-derived reconstruction"
# (e.g. transfer_in/opening_bootstrap) must stay impossible for a user to hand-author.
_SUBTYPE_VOCAB: dict[str, frozenset[str]] = {
    "dividend": frozenset({"qualified", "non_qualified"}),
    "capital_gain_distribution": frozenset({"short_term", "long_term"}),
    "fee": frozenset({"tax_withheld"}),
    "reinvest": frozenset({"dividend", "interest", "capital_gain"}),
}

# Subtypes the sync pipeline emits directly into core.fct_investment_transactions,
# bypassing _validate_event entirely (e.g. prep.stg_plaid__opening_lots writes
# subtype='opening_bootstrap' under type='transfer_in' via SQLMesh). NOT
# user-authorable — see the _SUBTYPE_VOCAB comment above. The ledger-wide closed
# vocabulary is _SUBTYPE_VOCAB ∪ _PIPELINE_EMITTED_SUBTYPES; pinned by
# test_ledger_subtype_vocabulary_is_closed in test_investment_service.py.
_PIPELINE_EMITTED_SUBTYPES: dict[str, frozenset[str]] = {
    "transfer_in": frozenset({"opening_bootstrap"}),
}

# ── Sign rules (Req 6) ───────────────────────────────────────────────────────

_QTY_POSITIVE: frozenset[str] = frozenset({"buy", "reinvest", "transfer_in"})
_QTY_NEGATIVE: frozenset[str] = frozenset({"sell", "transfer_out"})
# Cash-only / basis-only events carry no share movement.
_QTY_NULL: frozenset[str] = frozenset({
    "dividend",
    "interest",
    "capital_gain_distribution",
    "deposit",
    "withdrawal",
    "fee",
    "return_of_capital",
    "other",
})
# 'split' is handled separately: quantity is the multiplier, not a signed qty.

# amount must be present (non-NULL) — a NULL degrades the cost-basis engine.
_AMOUNT_REQUIRED: frozenset[str] = frozenset({"buy", "sell", "reinvest"})
_AMOUNT_NEGATIVE: frozenset[str] = frozenset({"buy", "reinvest", "withdrawal", "fee"})
_AMOUNT_POSITIVE: frozenset[str] = frozenset({
    "sell",
    "deposit",
    "dividend",
    "interest",
    "capital_gain_distribution",
    "return_of_capital",
})

# security_id presence per type.
_SECURITY_REQUIRED: frozenset[str] = frozenset({
    "buy",
    "sell",
    "reinvest",
    "transfer_in",
    "transfer_out",
    "split",
    "return_of_capital",
})
_SECURITY_FORBIDDEN: frozenset[str] = frozenset({"deposit", "withdrawal"})

# reinvest income leg: subtype (funding source) → income row type.
_REINVEST_INCOME_TYPE: dict[str, str] = {
    "dividend": "dividend",
    "interest": "interest",
    "capital_gain": "capital_gain_distribution",
}

_VALID_CREATED_BY: frozenset[str] = frozenset({"cli", "mcp"})


def _blank_to_none(currency_code: str | None) -> str | None:
    """A blank currency means "not specified", so store nothing.

    ``COALESCE`` only replaces NULL, so a stored ``''`` would be neither
    inherited from the account nor the documented unknown state — it would
    silently defeat both. An agent sending ``"currency": ""`` for "not
    specified" is the realistic input this guards.
    """
    if currency_code is None or not currency_code.strip():
        return None
    return currency_code


def _opt_currency(value: object, *, upper: bool = False) -> str | None:
    """A currency column as text, preserving an unknown as ``None``.

    ``str(None)`` is the token ``"None"`` — a fabricated currency on exactly the
    surfaces this ledger exists to keep honest (multi-currency.md Requirement 8).
    """
    if value is None:
        return None
    return str(value).upper() if upper else str(value)


# raw.manual_investment_transactions schema DEFAULTs feed the gold-key hash.
_SOURCE_TYPE = "manual"
_SOURCE_ORIGIN = "user"
_IMPORT_FORMAT_NAME = "manual_investment_entry"

_AUDIT_TARGET = (
    MANUAL_INVESTMENT_TRANSACTIONS.schema,
    MANUAL_INVESTMENT_TRANSACTIONS.name,
)

# record_event writes only raw.*; the disposal row and its tax lots materialize
# into core.* (which select_lots validates against) only on the next refresh.
# Surface that so a not-found error on a just-recorded id isn't a dead end.
_REFRESH_MATERIALIZE_HINT = (
    "Newly recorded events materialize into the ledger only after a refresh — "
    "run 'moneybin refresh', then retry."
)


class SecurityResolutionError(UserError):
    """A security reference is ambiguous or unresolvable.

    Names the colliding attribute on ambiguity (never auto-merges — Guard 2);
    points at ``investments securities add`` when nothing matches.
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = error_codes.MUTATION_NOT_FOUND,
        hint: str | None = None,
    ) -> None:
        """Store a user-safe message + code (``MUTATION_AMBIGUOUS`` on collision)."""
        super().__init__(message, code=code, hint=hint)


# The catalog columns every ledger read joins in so a table can name a security
# by ticker. ``ticker_shared`` is true when another catalog row carries the same
# ticker — a supported case, ``exchange`` being the documented disambiguator —
# so the label can add the exchange instead of printing two identical cells.
_SECURITY_LABELS_SQL = f"""
    (SELECT security_id, ticker, name, exchange,
            NOT ticker IS NULL
            AND COUNT(*) OVER (PARTITION BY UPPER(ticker)) > 1 AS ticker_shared
       FROM {DIM_SECURITIES.full_name})
"""  # TableRef constant


def security_label(
    ticker: str | None,
    name: str | None,
    security_id: str | None,
    *,
    exchange: str | None = None,
    ticker_shared: bool = False,
) -> str:
    """Name a security in a table: its ticker, else its catalog name, else its id.

    A ticker another catalog row also carries is written ``TICKER.EXCHANGE`` —
    the form the security resolver accepts back — so two positions never share
    a cell. Without an exchange to tell them apart the id is the label, as it
    is when the catalog has no row for it at all, so the cell is never blank;
    ``-`` is an event that names no security.
    """
    if ticker and ticker_shared:
        return f"{ticker}.{exchange}" if exchange else security_id or ticker
    return ticker or name or security_id or "-"


# ── Read-path result shapes ───────────────────────────────────────────────
# One row dataclass + one result wrapper per read method, mirroring
# AccountSummary/AccountListPayload (privacy/payloads/accounts.py). No
# Annotated[T, DataClass.X] privacy metadata here — that's applied when the
# MCP/CLI surface wraps these in a payload at the boundary (not yet wired).


@dataclass(frozen=True, slots=True)
class EventRow:
    """One row of the canonical investment-transaction ledger (Req 5/6 shape)."""

    investment_transaction_id: str
    account_id: str
    security_id: str | None
    ticker: str | None
    security_name: str | None
    exchange: str | None
    ticker_shared: bool
    trade_date: date
    settlement_date: date | None
    original_acquisition_date: date | None
    type: str
    subtype: str | None
    event_group_id: str | None
    quantity: Decimal | None
    price: Decimal | None
    amount: Decimal | None
    fees: Decimal | None
    currency_code: str | None
    description: str | None


@dataclass(frozen=True, slots=True)
class EventsResult:
    """Result of :meth:`InvestmentService.list_events`."""

    rows: list[EventRow]
    warnings: list[str]


@dataclass(frozen=True, slots=True)
class RecordEventsResult:
    """Result of :meth:`InvestmentService.record_events` — the batch write.

    ``investment_transaction_ids`` are the ids written (one per row; two for a
    reinvest). ``error_details`` carries one ``{"index", "reason"}`` entry per
    event soft-skipped for an unresolved/ambiguous security.
    """

    investment_transaction_ids: list[str]
    error_details: list[dict[str, str]]


@dataclass(frozen=True, slots=True)
class HoldingRow:
    """One current position — cost basis plus the Pillar-C valuation.

    ``market_value``/``unrealized_gain`` are NULL — never zero — whenever
    ``valuation_status`` is ``unpriced`` or ``withheld``; a zero is
    indistinguishable from a worthless position. ``unrealized_gain`` is signed
    (negative below cost); ``market_value`` is not. ``reconciliation_status``
    is ``unreconciled`` when the account's ledger arrives from two sources; the
    figures still publish and the read's ``degraded_reason`` carries the caveat.
    """

    account_id: str
    security_id: str
    ticker: str | None
    security_name: str | None
    exchange: str | None
    ticker_shared: bool
    quantity: Decimal
    cost_basis: Decimal
    average_cost: Decimal | None
    reconciliation_status: str
    currency_code: str | None
    market_value: Decimal | None
    unrealized_gain: Decimal | None
    price_date: date | None
    price_source: str | None
    days_since_observed: int | None
    valuation_status: str


@dataclass(frozen=True, slots=True)
class HoldingsResult:
    """Result of :meth:`InvestmentService.holdings`.

    ``max_days_since_observed`` is the largest ``days_since_observed`` across
    the priced positions — the age of the stalest close any published figure
    rests on. It is a number, not a warning: markets close ~114 days a year, so
    a boolean staleness flag would fire on most days for most users and train
    the reader to ignore it. NULL when no position priced, because a 0 there
    would read as "every close is today's".

    ``total_market_value`` is one figure for the whole portfolio, and
    ``total_market_value_currency`` names the unit it is in — always, including
    the single-currency case, so no reader has to infer it from the breakdown.
    ``core.fct_security_prices`` converts nothing, so a mixed portfolio's
    ``market_value`` column holds figures in two units and cannot simply be
    summed; each position is instead priced into the profile's home currency at
    its own close's rate (Requirement 16) before the addition. Both are NULL
    when that pricing is unavailable — an unset home currency, or a pair no
    stored rate covers — and ``market_value_by_currency`` carries the split in
    original units either way. A sum across units is prevented structurally,
    never by a caveat the reader has to notice.

    ``applied_rates`` names every distinct rate that priced a position, so a
    converted total can be audited back to what produced it (multi-currency.md
    Requirement 10) — the same answer the reports surface publishes as
    ``summary.applied_rates``. Empty whenever nothing was converted, because
    "no conversion happened" and "converted at a rate nobody recorded" must not
    look alike to a reader.

    ``degraded_reason`` is the machine-readable half of the warning above it:
    set only when an ``unreconciled`` position is in the result, so the flag
    means one thing and a consumer can branch on it. The totals still include
    that position's figure; the reason names how many accounts contributed.
    Both CLI and MCP put it on ``summary.degraded_reason``, which is where an
    agent reads "this answer is less than you asked for" without parsing prose.
    """

    rows: list[HoldingRow]
    warnings: list[str]
    max_days_since_observed: int | None = None
    total_market_value: Decimal | None = None
    total_market_value_currency: str | None = None
    market_value_by_currency: dict[str, Decimal] = field(default_factory=dict)
    applied_rates: tuple[ResolvedRate, ...] = ()
    degraded_reason: str | None = None


@dataclass(frozen=True, slots=True)
class LotRow:
    """One tax lot (open or closed) produced by the cost-basis engine."""

    lot_id: str
    account_id: str
    security_id: str
    ticker: str | None
    security_name: str | None
    exchange: str | None
    ticker_shared: bool
    acquisition_date: date
    acquisition_type: str
    original_quantity: Decimal
    remaining_quantity: Decimal
    cost_basis_total: Decimal
    cost_basis_remaining: Decimal
    cost_basis_method: str
    reconciliation_status: str
    currency_code: str | None
    is_open: bool
    basis_incomplete: bool


@dataclass(frozen=True, slots=True)
class LotsResult:
    """Result of :meth:`InvestmentService.lots`.

    ``degraded_reason`` carries the same machine-readable code
    ``HoldingsResult`` uses, set when any returned lot is ``unreconciled``:
    computed from two interleaved ledgers, its quantity and basis double-count.
    """

    rows: list[LotRow]
    warnings: list[str]
    degraded_reason: str | None = None


@dataclass(frozen=True, slots=True)
class RealizedGainRow:
    """One (disposal, consumed lot) realized gain/loss slice — the 1099-B grain."""

    realized_gain_id: str
    account_id: str
    security_id: str
    ticker: str | None
    security_name: str | None
    exchange: str | None
    ticker_shared: bool
    disposal_txn_id: str
    lot_id: str
    quantity: Decimal
    acquisition_date: date
    disposal_date: date
    proceeds: Decimal
    cost_basis: Decimal
    gain_loss: Decimal
    term: str
    cost_basis_method: str
    basis_incomplete: bool
    reconciliation_status: str
    currency_code: str | None


@dataclass(frozen=True, slots=True)
class GainsResult:
    """Result of :meth:`InvestmentService.gains`.

    ``degraded_reason`` carries the same machine-readable code
    ``HoldingsResult`` uses, set when any returned row is ``unreconciled``:
    proceeds, basis and gain are all computed from two interleaved ledgers.
    """

    rows: list[RealizedGainRow]
    warnings: list[str]
    degraded_reason: str | None = None


@dataclass(frozen=True, slots=True)
class LotSelectionResult:
    """Result of :meth:`InvestmentService.select_lots`.

    ``degraded_reason`` is set when the disposal's account is unreconciled: the
    selection is written, but a selected lot may be one of a duplicated pair.
    """

    warnings: list[str]
    degraded_reason: str | None


@dataclass(frozen=True, slots=True)
class SecurityRow:
    """One catalog entry from ``core.dim_securities`` (projects ``app.securities``)."""

    security_id: str
    name: str
    security_type: str
    ticker: str | None
    exchange: str | None
    cusip: str | None
    isin: str | None
    figi: str | None
    coingecko_id: str | None
    is_cash_equivalent: bool | None
    currency_code: str


@dataclass(frozen=True, slots=True)
class SecuritiesResult:
    """Result of :meth:`InvestmentService.list_securities`."""

    rows: list[SecurityRow]
    warnings: list[str]


@dataclass(frozen=True, slots=True)
class _ExistingSecurity:
    """Full ``app.securities`` row — the merge base for ``set_security``.

    Distinct from :class:`SecurityRow` (the ``core.dim_securities``
    read-projection shape, which omits ``cost_basis_method``) — private to
    this module, not a surface-crossing return type.
    """

    name: str
    security_type: str
    ticker: str | None
    exchange: str | None
    cusip: str | None
    isin: str | None
    figi: str | None
    coingecko_id: str | None
    is_cash_equivalent: bool | None
    cost_basis_method: str | None
    currency_code: str


class InvestmentService:
    """Investment read/write path — resolution, event recording, lot selection, and reads."""

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Initialize with an open Database; lazily build ``AuditService``.

        ``audit`` is shared with the composed repos so every mutation and its
        paired audit row land on one connection/transaction.
        """
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._securities_repo = SecuritiesRepo(db, audit=self._audit)
        self._lot_selections_repo = LotSelectionsRepo(db, audit=self._audit)
        self._import_log = ImportLogRepo(db)

    # ------------------------------------------------------------------
    # Security resolution (Req 3)
    # ------------------------------------------------------------------

    def resolve_security(self, ref: str) -> str:
        """Resolve a free-text reference to a unique ``security_id``.

        Chain: CUSIP → ISIN (exact) → ticker (exchange suffix stripped,
        disambiguated by ``exchange``) → name (case-insensitive exact). A name
        match to a candidate carrying any strong identifier is rejected. Raises
        :class:`SecurityResolutionError` on collision (naming the attribute) or
        no match.
        """
        ref_clean = ref.strip()
        if not ref_clean:
            self._record_resolution("unresolved")
            raise SecurityResolutionError(
                "Empty security reference cannot be resolved.",
                hint="💡 Pass a ticker, CUSIP, ISIN, or catalog name.",
            )

        # Rung 0 — canonical stable id. Coarse surfaces resolve a user-facing
        # reference through the shared entity resolver before binding filters.
        row = self._db.execute(
            f"SELECT security_id FROM {SECURITIES.full_name} WHERE security_id = ?",  # TableRef constant
            [ref_clean],
        ).fetchone()
        if row is not None:
            return self._record_resolution("security_id", str(row[0]))

        # Rung 1a — CUSIP exact.
        sid = self._resolve_by_identifier("cusip", ref_clean)
        if sid is not None:
            return self._record_resolution("cusip", sid)

        # Rung 1b — ISIN exact.
        sid = self._resolve_by_identifier("isin", ref_clean)
        if sid is not None:
            return self._record_resolution("isin", sid)

        # Rung 2 — ticker (exchange suffix stripped, disambiguated by exchange).
        sid = self._resolve_by_ticker(ref_clean)
        if sid is not None:
            return self._record_resolution("ticker", sid)

        # Rung 3 — name (case-insensitive exact), with the contradiction guard.
        sid = self._resolve_by_name(ref_clean)
        if sid is not None:
            return self._record_resolution("name", sid)

        self._record_resolution("unresolved")
        raise SecurityResolutionError(
            f"No security matches {ref!r}.",
            hint="💡 Run 'moneybin investments securities add' to add it.",
        )

    def _resolve_by_identifier(self, attribute: str, ref: str) -> str | None:
        """Return the sole ``security_id`` matching ``attribute`` (cusip|isin).

        Raises on collision naming ``attribute``; returns ``None`` on no match.
        """
        column = "cusip" if attribute == "cusip" else "isin"
        rows = self._db.execute(
            f"SELECT security_id FROM {SECURITIES.full_name} "  # column from a fixed 2-value allowlist
            f"WHERE UPPER({column}) = UPPER(?)",
            [ref],
        ).fetchall()
        if len(rows) > 1:
            self._record_resolution("ambiguous")
            raise SecurityResolutionError(
                f"{attribute} {ref!r} matches {len(rows)} securities "
                f"({', '.join(str(r[0]) for r in rows)}). "
                "Resolve the collision before recording events.",
                code=error_codes.MUTATION_AMBIGUOUS,
            )
        return str(rows[0][0]) if rows else None

    def _resolve_by_ticker(self, ref: str) -> str | None:
        """Resolve by ticker, honoring dotted tickers and exchange suffixes.

        Tries the FULL reference as a stored ticker first, so a ticker that
        legitimately contains a dot (``BRK.B``, ``BF.B``, ``RDS.A``) resolves by
        its own ticker. Only when the full ticker matches nothing does a
        ``.SUFFIX`` fall back to the exchange-disambiguation reading
        (``UMAX.AX`` → ticker ``UMAX`` on exchange ``AX``). Raises on collision
        naming ``ticker``.
        """
        # Rung 2a — exact full ticker (dots included).
        full = self._query_ticker(ref, None, ref)
        if full is not None:
            return full

        # Rung 2b — exchange-suffix fallback: only if the ref carries a suffix
        # and the full-ticker match found nothing.
        base, _, suffix = ref.partition(".")
        if not suffix:
            return None
        return self._query_ticker(base, suffix, ref)

    def _query_ticker(self, ticker: str, exchange: str | None, ref: str) -> str | None:
        """Return the sole ``security_id`` for a ticker (+optional exchange).

        Raises :class:`SecurityResolutionError` naming ``ticker`` on collision;
        returns ``None`` on no match.
        """
        params: list[object] = [ticker]
        exchange_filter = ""
        if exchange is not None:
            exchange_filter = "AND UPPER(exchange) = UPPER(?)"
            params.append(exchange)
        rows = self._db.execute(
            f"SELECT security_id FROM {SECURITIES.full_name} "  # TableRef + static filter
            f"WHERE UPPER(ticker) = UPPER(?) {exchange_filter}",
            params,
        ).fetchall()
        if len(rows) > 1:
            self._record_resolution("ambiguous")
            raise SecurityResolutionError(
                f"ticker {ref!r} matches {len(rows)} securities "
                f"({', '.join(str(r[0]) for r in rows)}). "
                "Append a `.EXCHANGE` suffix (e.g. `UMAX.AX`) to disambiguate.",
                code=error_codes.MUTATION_AMBIGUOUS,
            )
        return str(rows[0][0]) if rows else None

    def _resolve_by_name(self, ref: str) -> str | None:
        """Resolve by case-insensitive exact name, applying the contradiction guard.

        Raises on an ambiguous name (naming ``name``) or when the single match
        carries a strong identifier (it must be referenced by that identifier).
        Returns ``None`` on no match.
        """
        rows = self._db.execute(
            f"SELECT security_id, cusip, isin, ticker FROM {SECURITIES.full_name} "  # TableRef constant
            "WHERE LOWER(name) = LOWER(?)",
            [ref],
        ).fetchall()
        if not rows:
            return None
        if len(rows) > 1:
            self._record_resolution("ambiguous")
            raise SecurityResolutionError(
                f"name {ref!r} matches {len(rows)} securities "
                f"({', '.join(str(r[0]) for r in rows)}). "
                "Reference one by its ticker, CUSIP, or ISIN.",
                code=error_codes.MUTATION_AMBIGUOUS,
            )
        security_id, cusip, isin, ticker = rows[0]
        strong = next(
            (
                (label, value)
                for label, value in (
                    ("cusip", cusip),
                    ("isin", isin),
                    ("ticker", ticker),
                )
                if value
            ),
            None,
        )
        if strong is not None:
            self._record_resolution("unresolved")
            raise SecurityResolutionError(
                f"{ref!r} matches a security that carries a {strong[0]} "
                f"({strong[1]!r}); reference it by that identifier instead of "
                "its name.",
            )
        return str(security_id)

    @staticmethod
    def _record_resolution(rung: str, security_id: str | None = None) -> str:
        """Increment the resolution-outcome metric; echo ``security_id`` back."""
        SECURITY_RESOLUTION_OUTCOMES_TOTAL.labels(rung=rung).inc()
        return security_id if security_id is not None else ""

    # ------------------------------------------------------------------
    # Security catalog upsert (Req 12)
    # ------------------------------------------------------------------

    def upsert_security(
        self,
        *,
        security_id: str | None,
        name: str,
        security_type: str,
        ticker: str | None = None,
        exchange: str | None = None,
        cusip: str | None = None,
        isin: str | None = None,
        figi: str | None = None,
        coingecko_id: str | None = None,
        is_cash_equivalent: bool | None = None,
        cost_basis_method: str | None = None,
        currency_code: str = "USD",
        actor: str,
    ) -> str:
        """Create-or-update one catalog entry; return its ``security_id``.

        ``security_type`` and ``cost_basis_method`` are hard-validated against
        their closed vocabularies (:data:`SECURITY_TYPES`,
        :data:`account_service.COST_BASIS_METHODS`) before the DB write — the
        column CHECK constraints are the backstop, not the primary contract
        (same pattern as ``AccountService.settings_update``). Also validates
        ``average`` cost basis to ``mutual_fund``/``etf`` (Req 12) — electing it
        on any other type raises a :class:`UserError`. Delegates the row +
        audit write to :class:`SecuritiesRepo`; the resulting id (minted when
        ``security_id`` is ``None``) is recovered from the returned
        ``AuditEvent.target_id`` (Decision D1).
        """
        if security_type not in SECURITY_TYPES:
            valid = ", ".join(sorted(SECURITY_TYPES))
            raise UserError(
                f"Invalid security type: {security_type!r}. Valid types: {valid}.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint=f"Valid types: {valid}.",
            )
        if (
            cost_basis_method is not None
            and cost_basis_method not in COST_BASIS_METHODS
        ):
            valid = ", ".join(sorted(COST_BASIS_METHODS))
            raise UserError(
                f"Invalid cost-basis method: {cost_basis_method!r}. "
                f"Valid methods: {valid}.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint=f"Valid methods: {valid}.",
            )
        if (
            cost_basis_method == "average"
            and security_type not in AVERAGE_ELIGIBLE_SECURITY_TYPES
        ):
            raise UserError(
                "Cost-basis method 'average' is valid only for mutual_fund or "
                f"etf securities, not {security_type!r}.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        event = self._securities_repo.upsert(
            security_id=security_id,
            name=name,
            security_type=security_type,
            ticker=ticker,
            exchange=exchange,
            cusip=cusip,
            isin=isin,
            figi=figi,
            coingecko_id=coingecko_id,
            is_cash_equivalent=is_cash_equivalent,
            cost_basis_method=cost_basis_method,
            currency_code=currency_code,
            actor=actor,
        )
        if event.target_id is None:  # defensive — upsert always sets target_id
            raise RuntimeError("securities.upsert returned no security_id")
        logger.info(
            f"securities.upsert security_id={event.target_id} "
            f"type={security_type} actor={actor}"
        )
        from moneybin.services.restate import restate_after_write

        restate_after_write(self._db, [SECURITIES], committed_change="security")
        return event.target_id

    def set_security(
        self,
        security_id: str,
        *,
        name: str | None = None,
        ticker: str | None = None,
        exchange: str | None = None,
        cusip: str | None = None,
        isin: str | None = None,
        figi: str | None = None,
        coingecko_id: str | None = None,
        is_cash_equivalent: bool | None = None,
        cost_basis_method: str | None = None,
        currency_code: str | None = None,
        actor: str,
    ) -> str:
        """Partially update one existing catalog entry; return its ``security_id``.

        ``SecuritiesRepo.upsert`` always writes the full row (by design —
        partial-field editing is a service-layer concern per its docstring),
        so this method fetches the current row, merges the caller's non-``None``
        overrides onto it, and delegates the merged full row to
        :meth:`upsert_security` (which re-validates the ``average`` /
        mutual_fund-etf constraint on every call). ``security_type`` is not
        settable here — the CLI/MCP ``set`` surfaces carry no flag for it (no
        spec requirement to change it post-creation) — and is always carried
        through unchanged from the existing row. Raises :class:`UserError`
        (``MUTATION_NOT_FOUND``) when ``security_id`` doesn't exist.
        """
        existing = self._fetch_security(security_id)
        if existing is None:
            raise UserError(
                f"Security {security_id!r} not found.",
                code=error_codes.MUTATION_NOT_FOUND,
                hint="💡 Run 'moneybin investments securities list' to see known securities.",
            )
        return self.upsert_security(
            security_id=security_id,
            name=name if name is not None else existing.name,
            security_type=existing.security_type,
            ticker=ticker if ticker is not None else existing.ticker,
            exchange=exchange if exchange is not None else existing.exchange,
            cusip=cusip if cusip is not None else existing.cusip,
            isin=isin if isin is not None else existing.isin,
            figi=figi if figi is not None else existing.figi,
            coingecko_id=(
                coingecko_id if coingecko_id is not None else existing.coingecko_id
            ),
            is_cash_equivalent=(
                is_cash_equivalent
                if is_cash_equivalent is not None
                else existing.is_cash_equivalent
            ),
            cost_basis_method=(
                cost_basis_method
                if cost_basis_method is not None
                else existing.cost_basis_method
            ),
            currency_code=(
                currency_code if currency_code is not None else existing.currency_code
            ),
            actor=actor,
        )

    def _fetch_security(self, security_id: str) -> _ExistingSecurity | None:
        """Return the full ``app.securities`` row (incl. ``cost_basis_method``) or ``None``.

        Reads ``app.securities`` directly rather than ``core.dim_securities``
        (the read-projection view) because the view deliberately omits
        ``cost_basis_method`` (Req 12 is an app-layer-only field); a merge
        read sourced from the view would silently null it out on every
        :meth:`set_security` call that doesn't also pass ``--method``.
        """
        row = self._db.execute(
            f"""
            SELECT name, security_type, ticker, exchange, cusip, isin, figi,
                   coingecko_id, is_cash_equivalent, cost_basis_method, currency_code
              FROM {SECURITIES.full_name}
             WHERE security_id = ?
            """,  # TableRef constant
            [security_id],
        ).fetchone()
        if row is None:
            return None
        return _ExistingSecurity(
            name=str(row[0]),
            security_type=str(row[1]),
            ticker=row[2],
            exchange=row[3],
            cusip=row[4],
            isin=row[5],
            figi=row[6],
            coingecko_id=row[7],
            is_cash_equivalent=row[8],
            cost_basis_method=row[9],
            currency_code=str(row[10]),
        )

    # ------------------------------------------------------------------
    # Event recording (Req 5/6, reinvest pairing, split, transfer_in)
    # ------------------------------------------------------------------

    def record_event(
        self,
        *,
        account_ref: str,
        security_ref: str | None,
        type_: str,
        subtype: str | None,
        trade_date: date,
        quantity: Decimal | None,
        price: Decimal | None,
        amount: Decimal | None,
        fees: Decimal | None,
        acquired: date | None,
        basis: Decimal | None,
        currency_code: str | None,
        description: str | None,
        actor: str,
        created_by: str,
    ) -> list[str]:
        """Record one investment event; return the ``investment_transaction_id``(s).

        Validates taxonomy, subtype, sign conventions, and security presence
        *before* writing; resolves ``account_ref`` and ``security_ref`` at the
        boundary (Guard 2). A ``reinvest`` writes the acquisition + income row
        pair sharing a minted ``event_group_id`` and returns both ids. All rows
        for one event land in a single DuckDB transaction under one
        ``app.import_log`` batch, mirroring the manual-cash-transaction path.

        A ``currency_code`` of ``None`` is stored as NULL, not fabricated:
        ``core.fct_investment_transactions`` inherits the account's own currency
        onto it, as ``core.fct_transactions`` does for the cash grain
        (multi-currency.md Requirement 3).
        """
        if created_by not in _VALID_CREATED_BY:
            raise UserError(
                f"created_by must be one of {sorted(_VALID_CREATED_BY)}, "
                f"got {created_by!r}.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        self._validate_event(
            type_=type_,
            subtype=subtype,
            quantity=quantity,
            amount=amount,
            security_ref=security_ref,
        )

        # Resolve free-text at the boundary; both may raise UserError-family.
        from moneybin.services.account_service import AccountService

        account_svc = AccountService(self._db)
        account_id = account_svc.resolve_account(account_ref, allow_archived=False)
        self._refuse_excluded_source(account_svc, account_id)
        currency_code = _blank_to_none(currency_code)
        security_id = (
            self.resolve_security(security_ref) if security_ref is not None else None
        )

        rows = self._build_rows(
            account_id=account_id,
            security_id=security_id,
            security_ref=security_ref,
            type_=type_,
            subtype=subtype,
            trade_date=trade_date,
            quantity=quantity,
            price=price,
            amount=amount,
            fees=fees,
            acquired=acquired,
            basis=basis,
            currency_code=currency_code,
            description=description,
            created_by=created_by,
        )
        return self._write_rows(
            account_id=account_id, type_=type_, rows=rows, actor=actor
        )

    def _refuse_excluded_source(
        self, account_svc: AccountService, account_id: str
    ) -> None:
        """Refuse a recorded trade the account's ledger would never include."""
        choice = account_svc.investment_source_type(account_id)
        if choice is None or choice == "manual":
            return
        raise UserError(
            f"This account's investment history comes from {choice} "
            "(investment_source_type), so a recorded trade would not reach its "
            "ledger.",
            code=error_codes.INVESTMENT_SOURCE_EXCLUDED,
            hint=(
                "To record trades here: moneybin accounts set <account> "
                "--investment-source-type manual"
            ),
        )

    def record_events(
        self, events: list[dict[str, Any]], *, actor: str, created_by: str
    ) -> RecordEventsResult:
        """Record a batch of events atomically; return written ids + soft errors.

        The batch analogue of :meth:`record_event` for the MCP ``investments_record``
        tool. Each dict carries the same fields ``record_event`` takes as kwargs
        (``account_ref``, ``security_ref``, ``type_``, ``trade_date``, …).

        Two passes with a hard atomicity boundary between them:

        - **Pass 1 (validate + resolve, no writes).** Every event is validated
          (taxonomy/sign/subtype/presence) and its account resolved — either is
          a HARD failure that raises and aborts the whole batch with nothing
          written. An unresolved/ambiguous *security* is SOFT: that event is
          skipped, recorded in ``error_details`` by its index, and the batch
          continues. Each event's ``account``/``security`` is resolved exactly
          once here (not again at write time).
        - **Pass 2 (write, one transaction).** Every surviving event's rows are
          inserted under ONE ``app.import_log`` batch in ONE DuckDB transaction
          with ONE audit event. A failure part-way rolls the whole batch back,
          so a failed write leaves nothing to retry. After commit, one rebuild
          returns current Golden IDs; a rebuild failure reports the saved batch
          and requires rebuilding rather than recording it again.
        """
        if created_by not in _VALID_CREATED_BY:
            raise UserError(
                f"created_by must be one of {sorted(_VALID_CREATED_BY)}, "
                f"got {created_by!r}.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        from moneybin.services.account_service import AccountService

        account_svc = AccountService(self._db)
        groups: list[tuple[str, list[dict[str, object]]]] = []
        error_details: list[dict[str, str]] = []
        for index, ev in enumerate(events):
            if "event_group_id" in ev:
                raise UserError(
                    "Caller-authored event grouping is unavailable; submit one reinvest event.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            type_ = ev["type_"]
            security_ref = ev["security_ref"]
            # HARD: taxonomy/sign/subtype/presence + account resolution.
            self._validate_event(
                type_=type_,
                subtype=ev["subtype"],
                quantity=ev["quantity"],
                amount=ev["amount"],
                security_ref=security_ref,
            )
            account_id = account_svc.resolve_account(
                ev["account_ref"], allow_archived=False
            )
            self._refuse_excluded_source(account_svc, account_id)
            # SOFT: an unresolved/ambiguous security skips just this event.
            try:
                security_id = (
                    self.resolve_security(security_ref)
                    if security_ref is not None
                    else None
                )
            except SecurityResolutionError as exc:
                error_details.append({"index": str(index), "reason": str(exc)})
                continue
            rows = self._build_rows(
                account_id=account_id,
                security_id=security_id,
                security_ref=security_ref,
                type_=type_,
                subtype=ev["subtype"],
                trade_date=ev["trade_date"],
                quantity=ev["quantity"],
                price=ev["price"],
                amount=ev["amount"],
                fees=ev["fees"],
                acquired=ev["acquired"],
                basis=ev["basis"],
                currency_code=_blank_to_none(ev["currency_code"]),
                description=ev["description"],
                created_by=created_by,
            )
            groups.append((account_id, rows))

        written = self._write_batch(groups, actor=actor)
        return RecordEventsResult(
            investment_transaction_ids=written, error_details=error_details
        )

    def _validate_event(
        self,
        *,
        type_: str,
        subtype: str | None,
        quantity: Decimal | None,
        amount: Decimal | None,
        security_ref: str | None,
    ) -> None:
        """Raise :class:`UserError` on any taxonomy/subtype/sign/presence violation."""
        if type_ not in TAXONOMY:
            raise UserError(
                f"Unknown event type {type_!r}; must be one of {sorted(TAXONOMY)}.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if subtype is not None:
            allowed = _SUBTYPE_VOCAB.get(type_)
            if allowed is None or subtype not in allowed:
                allowed_desc = sorted(allowed) if allowed else "no subtype"
                raise UserError(
                    f"subtype {subtype!r} is not valid for type {type_!r} "
                    f"(allowed: {allowed_desc}).",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )

        # Security presence.
        if type_ in _SECURITY_FORBIDDEN and security_ref is not None:
            raise UserError(
                f"{type_} is an external cash event and must not name a security.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if type_ in _SECURITY_REQUIRED and security_ref is None:
            raise UserError(
                f"{type_} requires a security reference.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

        self._validate_quantity(type_, quantity)
        self._validate_amount(type_, amount)

    @staticmethod
    def _validate_quantity(type_: str, quantity: Decimal | None) -> None:
        """Enforce the per-type ``quantity`` sign convention (Req 6, D6 for split)."""
        if type_ == "split":
            # D6: quantity is the split multiplier — present and positive.
            if quantity is None or quantity <= 0:
                raise UserError(
                    "A split's quantity is the multiplier and must be positive "
                    "(e.g. 2 for a 2:1 split).",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            return
        if type_ in _QTY_POSITIVE:
            if quantity is None or quantity <= 0:
                raise UserError(
                    f"{type_} requires a positive quantity.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
        elif type_ in _QTY_NEGATIVE:
            if quantity is None or quantity >= 0:
                raise UserError(
                    f"{type_} requires a negative quantity.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
        elif type_ in _QTY_NULL and quantity is not None:
            raise UserError(
                f"{type_} is a cash-only event and must not carry a quantity.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

    @staticmethod
    def _validate_amount(type_: str, amount: Decimal | None) -> None:
        """Enforce the per-type ``amount`` sign convention (Req 6)."""
        if type_ == "split":
            return  # split carries no amount
        if type_ in _AMOUNT_REQUIRED and amount is None:
            raise UserError(
                f"{type_} requires an amount (a NULL amount degrades the "
                "cost-basis engine).",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if amount is None:
            return
        if type_ in _AMOUNT_NEGATIVE and amount >= 0:
            raise UserError(
                f"{type_} moves cash out; amount must be negative.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if type_ in _AMOUNT_POSITIVE and amount <= 0:
            raise UserError(
                f"{type_} brings cash in; amount must be positive.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

    def _build_rows(
        self,
        *,
        account_id: str,
        security_id: str | None,
        security_ref: str | None,
        type_: str,
        subtype: str | None,
        trade_date: date,
        quantity: Decimal | None,
        price: Decimal | None,
        amount: Decimal | None,
        fees: Decimal | None,
        acquired: date | None,
        basis: Decimal | None,
        currency_code: str | None,
        description: str | None,
        created_by: str,
    ) -> list[dict[str, object]]:
        """Materialize the 1 (or 2 for reinvest) raw rows for one economic event."""

        def base_row(
            *,
            row_type: str,
            row_subtype: str | None,
            row_quantity: Decimal | None,
            row_price: Decimal | None,
            row_amount: Decimal | None,
            row_fees: Decimal | None,
            row_group_id: str | None,
            row_oad: date | None,
        ) -> dict[str, object]:
            return {
                "account_id": account_id,
                "security_id": security_id,
                "security_ref": security_ref,
                "type": row_type,
                "subtype": row_subtype,
                "event_group_id": row_group_id,
                "trade_date": trade_date,
                "settlement_date": None,
                "original_acquisition_date": row_oad,
                "quantity": row_quantity,
                "price": row_price,
                "amount": row_amount,
                "fees": row_fees,
                "currency_code": currency_code,
                "description": description,
                "created_by": created_by,
            }

        if type_ == "reinvest":
            # Share a minted event_group_id across the acquisition + income legs.
            group_id = uuid.uuid4().hex[:12]
            income_type = _REINVEST_INCOME_TYPE[subtype or "dividend"]
            acquisition = base_row(
                row_type="reinvest",
                row_subtype=subtype,
                row_quantity=quantity,
                row_price=price,
                row_amount=amount,  # negative — cash redeployed
                row_fees=fees,
                row_group_id=group_id,
                row_oad=None,
            )
            # Income leg: NULL quantity, positive amount, carries the security.
            # `amount` is fee-inclusive (Req 6); the fee is a transaction cost,
            # not part of the taxable dividend/interest/capital-gain income, so
            # it's added back before negating (amount is negative, fees is not).
            income_amount = (
                -(amount + (fees or Decimal("0"))) if amount is not None else None
            )
            income = base_row(
                row_type=income_type,
                row_subtype=None,
                row_quantity=None,
                row_price=None,
                row_amount=income_amount,
                row_fees=None,
                row_group_id=group_id,
                row_oad=None,
            )
            return [acquisition, income]

        if type_ == "split":
            # D6: multiplier in quantity; price/amount/fees NULL.
            return [
                base_row(
                    row_type="split",
                    row_subtype=subtype,
                    row_quantity=quantity,
                    row_price=None,
                    row_amount=None,
                    row_fees=None,
                    row_group_id=None,
                    row_oad=None,
                )
            ]

        if type_ == "transfer_in":
            # acquired → original_acquisition_date; basis → negative amount.
            row_amount = -abs(basis) if basis is not None else amount
            return [
                base_row(
                    row_type="transfer_in",
                    row_subtype=subtype,
                    row_quantity=quantity,
                    row_price=price,
                    row_amount=row_amount,
                    row_fees=fees,
                    row_group_id=None,
                    row_oad=acquired,
                )
            ]

        return [
            base_row(
                row_type=type_,
                row_subtype=subtype,
                row_quantity=quantity,
                row_price=price,
                row_amount=amount,
                row_fees=fees,
                row_group_id=None,
                row_oad=acquired,
            )
        ]

    def _insert_event_row(
        self, *, import_id: str, account_id: str, row: dict[str, object]
    ) -> str:
        """Insert one Raw investment row; return its provenance ID.

        No transaction management — the caller owns the enclosing transaction so
        multi-row / multi-event writes stay atomic.
        """
        source_transaction_id = "manual_" + uuid.uuid4().hex[:12]
        investment_transaction_id = gold_key_unmatched(
            _SOURCE_TYPE,
            _SOURCE_ORIGIN,
            account_id,
            source_transaction_id,
        )
        self._db.conn.execute(
            f"""
            INSERT INTO {MANUAL_INVESTMENT_TRANSACTIONS.full_name} (
                source_transaction_id, import_id, account_id, security_id,
                security_ref, type, subtype, event_group_id, trade_date,
                settlement_date, original_acquisition_date, quantity,
                price, amount, fees, currency_code, description,
                created_by, investment_transaction_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,  # TableRef + parameterized values
            [
                source_transaction_id,
                import_id,
                row["account_id"],
                row["security_id"],
                row["security_ref"],
                row["type"],
                row["subtype"],
                row["event_group_id"],
                row["trade_date"],
                row["settlement_date"],
                row["original_acquisition_date"],
                row["quantity"],
                row["price"],
                row["amount"],
                row["fees"],
                row["currency_code"],
                row["description"],
                row["created_by"],
                investment_transaction_id,
            ],
        )
        return investment_transaction_id

    def _write_rows(
        self,
        *,
        account_id: str,
        type_: str,
        rows: list[dict[str, object]],
        actor: str,
    ) -> list[str]:
        """Insert one event's rows + one audit event under a single import batch.

        Mirrors ``TransactionService.create_manual_batch``: allocate one
        ``app.import_log`` row, insert every row in one transaction, emit one
        ``investment.record`` audit event, and mark the batch failed on rollback
        so a crashed write leaves no orphaned ``importing`` batch. The
        multi-event analogue is :meth:`_write_batch`.
        """
        from moneybin.services.import_service import ImportService

        import_id = ImportService(self._db).allocate_import_log(
            source_type=_SOURCE_TYPE,
            format_name=_IMPORT_FORMAT_NAME,
            actor=actor,
        )

        written: list[str] = []
        try:
            with self._db.transaction():
                for row in rows:
                    written.append(
                        self._insert_event_row(
                            import_id=import_id, account_id=account_id, row=row
                        )
                    )
                self._audit.record_audit_event(
                    action="investment.record",
                    target=(*_AUDIT_TARGET, import_id),
                    before=None,
                    after={"row_count": len(written), "type": type_},
                    actor=actor,
                )
        except BaseException:
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=0,
                rows_imported=0,
                outcome="needs_help",
            )
            raise

        # Close the batch this path opened. Without it the row stays 'importing'
        # forever with a NULL completed_at and NULL row counts, which
        # `moneybin import history` / `import_status` cannot tell apart from a
        # genuinely crashed write.
        self._import_log.finalize_import(
            import_id,
            status="complete",
            rows_total=len(written),
            rows_imported=len(written),
            outcome="imported",
        )

        for row in rows:
            INVESTMENT_EVENTS_RECORDED_TOTAL.labels(type=str(row["type"])).inc()

        logger.info(
            f"investment.record import_id={import_id} type={type_} "
            f"row_count={len(written)} actor={actor}"
        )
        return self._materialize_recorded(written, actor=actor)

    def _write_batch(
        self,
        groups: list[tuple[str, list[dict[str, object]]]],
        *,
        actor: str,
    ) -> list[str]:
        """Insert many events' rows atomically under one import batch.

        The multi-event analogue of :meth:`_write_rows`: every group's rows
        (``(account_id, rows)``) are inserted under ONE ``app.import_log`` batch
        in ONE transaction with ONE ``investment.record`` audit event. A failure
        part-way rolls the whole batch back and marks the import failed, so a
        retry can't double-insert events that would otherwise have committed
        before the failure.
        """
        if not groups:
            return []
        from moneybin.services.import_service import ImportService

        import_id = ImportService(self._db).allocate_import_log(
            source_type=_SOURCE_TYPE,
            format_name=_IMPORT_FORMAT_NAME,
            actor=actor,
        )

        written: list[str] = []
        try:
            with self._db.transaction():
                for account_id, rows in groups:
                    for row in rows:
                        written.append(
                            self._insert_event_row(
                                import_id=import_id, account_id=account_id, row=row
                            )
                        )
                self._audit.record_audit_event(
                    action="investment.record",
                    target=(*_AUDIT_TARGET, import_id),
                    before=None,
                    after={"row_count": len(written), "event_count": len(groups)},
                    actor=actor,
                )
        except BaseException:
            self._import_log.finalize_import(
                import_id,
                status="failed",
                rows_total=0,
                rows_imported=0,
                outcome="needs_help",
            )
            raise

        # Close the batch this path opened — see :meth:`_write_rows`.
        self._import_log.finalize_import(
            import_id,
            status="complete",
            rows_total=len(written),
            rows_imported=len(written),
            outcome="imported",
        )

        for _account_id, rows in groups:
            for row in rows:
                INVESTMENT_EVENTS_RECORDED_TOTAL.labels(type=str(row["type"])).inc()

        logger.info(
            f"investment.record import_id={import_id} event_count={len(groups)} "
            f"row_count={len(written)} actor={actor}"
        )
        return self._materialize_recorded(written, actor=actor)

    def _materialize_recorded(
        self, provenance_ids: list[str], *, actor: str
    ) -> list[str]:
        """Finish committed recording once and resolve exact active Golden identities."""
        from moneybin.services.transform_service import TransformService

        failure = UserError(
            "Investment events were saved, but the rebuild did not make their Golden IDs available.",
            code=error_codes.REFRESH_MODEL_FAILED,
            hint="Resolve any pending Account, Security or currency issues, run `moneybin refresh --step transform`, then look up the saved events. Do not record them again.",
        )
        try:
            result = TransformService(self._db).apply(actor=actor)
            if not result.applied or result.error:
                raise failure
            identities: list[str] = []
            for provenance in provenance_ids:
                matches = self._db.execute(
                    f"""SELECT m.investment_transaction_id
                    FROM {MANUAL_INVESTMENT_TRANSACTIONS.full_name} AS r
                    JOIN {INVESTMENT_EVENT_MEMBERS.full_name} AS m
                      ON m.source_type = r.source_type AND m.source_origin = r.source_origin
                     AND m.native_reference = r.source_transaction_id
                     AND m.retired_at IS NULL AND m.member_kind = 'source_event'
                    JOIN {FCT_INVESTMENT_TRANSACTIONS.full_name} AS f
                      ON f.investment_transaction_id = m.investment_transaction_id
                    WHERE r.investment_transaction_id = ?""",  # fixed TableRefs, bound provenance
                    [provenance],
                ).fetchall()
                if len(matches) != 1:
                    raise failure
                identities.append(matches[0][0])
            return identities
        except Exception as exc:
            if exc is failure:
                raise
            raise failure from exc

    # ------------------------------------------------------------------
    # Lot selection (Req 13)
    # ------------------------------------------------------------------

    def select_lots(
        self,
        disposal_txn_id: str,
        selections: list[tuple[str, Decimal]],
        *,
        actor: str,
    ) -> LotSelectionResult:
        """Set the full specific-identification selection for a disposal.

        Validates that the disposal exists and is a ``sell``, that the security
        actually replays under specific identification, that each selected lot
        exists, and that the selected quantities sum to no more than the
        disposal's magnitude — raising a :class:`UserError` naming the problem —
        then delegates to :meth:`LotSelectionsRepo.set_for_disposal` (the
        declarative set; ``selections=[]`` clears all overrides → FIFO). Warns,
        without refusing, when the disposal's account is unreconciled (D5).
        """
        from moneybin.investments.freshness import require_current_relations

        require_current_relations(self._db, {FCT_INVESTMENT_TRANSACTIONS.full_name})
        row = self._db.execute(
            f"SELECT account_id, security_id, type, quantity, trade_date, "  # TableRef constant
            "reconciliation_status "
            f"FROM {FCT_INVESTMENT_TRANSACTIONS.full_name} "
            "WHERE investment_transaction_id = ?",
            [disposal_txn_id],
        ).fetchone()
        if row is None:
            raise UserError(
                f"Disposal {disposal_txn_id!r} not found in the investment ledger.",
                code=error_codes.MUTATION_NOT_FOUND,
                hint=_REFRESH_MATERIALIZE_HINT,
            )
        (
            disposal_account_id,
            disposal_security_id,
            disposal_type,
            disposal_quantity,
            disposal_date,
            disposal_reconciliation_status,
        ) = row
        if disposal_type != "sell":
            raise UserError(
                f"{disposal_txn_id!r} is a {disposal_type!r}, not a disposal; "
                "lot selection applies only to sells.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

        if selections:
            self._require_specific_identification(
                disposal_txn_id, disposal_account_id, disposal_security_id
            )
            self._validate_selection_lots(
                selections,
                disposal_account_id,
                disposal_security_id,
                disposal_txn_id,
                disposal_date,
            )
            total = sum((qty for _, qty in selections), Decimal("0"))
            available = abs(Decimal(str(disposal_quantity)))
            if total > available:
                raise UserError(
                    f"Selected quantity {total} exceeds the disposal's "
                    f"{available} units.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )

        self._lot_selections_repo.set_for_disposal(
            investment_transaction_id=disposal_txn_id,
            selections=selections,
            actor=actor,
        )
        logger.info(
            f"lot_selections.set disposal={disposal_txn_id} "
            f"count={len(selections)} actor={actor}"
        )
        from moneybin.services.restate import restate_after_write

        restate_after_write(
            self._db, [LOT_SELECTIONS], committed_change="lot selection"
        )
        degraded_reason = (
            self._unreconciled_reason(1, 1, "disposal(s)")
            if disposal_reconciliation_status == "unreconciled"
            else None
        )
        return LotSelectionResult(
            warnings=[degraded_reason] if degraded_reason is not None else [],
            degraded_reason=degraded_reason,
        )

    def _require_specific_identification(
        self, disposal_txn_id: str, account_id: str, security_id: str | None
    ) -> None:
        """Raise unless the disposal replays under specific identification.

        The cost-basis engine reads ``app.lot_selections`` only under
        ``'specific'`` (``cost_basis.py::_consumption_plan``); every other method
        derives its own draw order. Writing a selection the resolved method will
        discard would persist rows, report success, and then silently do nothing
        at the next refresh — the only symptom being gains that still show FIFO.

        Resolved live from ``app.*``, never from ``core.fct_realized_gains
        .cost_basis_method``: that column reflects the last refresh, so a user who
        elected 'specific' and has not refreshed yet would be wrongly refused.
        Clearing (``selections=[]``) is exempt — it deletes rather than writes, so
        gating it would strand selections made while the election was 'specific'.
        A ``security_id`` with no ``app.securities`` row is refused outright
        rather than resolved: the account default would otherwise answer on
        behalf of a security that no longer exists.
        """
        if security_id is None:
            # The engine skips security-NULL events outright, so this disposal
            # replays under no method at all. Resolving one anyway would name an
            # election the disposal never reaches, and following that advice
            # (setting the ACCOUNT default to 'specific') would talk the user
            # past this guard into an unrelated lot-validation failure.
            # Reachable: a synced sell whose security link is still pending.
            raise UserError(
                f"Disposal {disposal_txn_id!r} has no security bound to it, so it "
                "never reaches the lot-consumption engine and cannot carry a lot "
                "selection.",
                code=error_codes.INVESTMENT_SECURITY_NOT_BOUND,
                hint=(
                    "Bind the security first — review the pending link with "
                    "'moneybin investments securities links pending', accept "
                    "it, then run 'moneybin refresh' so the ledger carries the "
                    "binding, and retry the selection."
                ),
            )
        security = self._fetch_security(security_id)
        if security is None:
            # A merge deletes the losing security while core.* keeps naming it
            # until the next refresh. Consulting the ACCOUNT default here would
            # resolve 'specific' and admit a selection against lot ids the
            # refresh is about to re-key under the survivor — the selection then
            # stops matching and the engine discards it, which is the silent
            # discard this guard exists to prevent. No RecoveryAction:
            # investments_securities_set on a deleted id raises
            # mutation_not_found, and an action that 404s is worse than none.
            raise UserError(
                f"Security {security_id!r} is not in the securities catalog, so "
                "this disposal's cost-basis election cannot be resolved and a "
                "lot selection against it would not survive the next refresh.",
                code=error_codes.INVESTMENT_SECURITY_NOT_IN_CATALOG,
                hint=(
                    "If a security-link merge just ran, the ledger still names "
                    "the deleted security until you run 'moneybin refresh' — "
                    "refresh, then select lots against the surviving security."
                ),
            )
        settings = self._db.execute(
            f"SELECT default_cost_basis_method "  # TableRef constant
            f"FROM {ACCOUNT_SETTINGS.full_name} WHERE account_id = ?",
            [account_id],
        ).fetchone()
        method = resolve_cost_basis_method(
            security_method=security.cost_basis_method,
            account_default=settings[0] if settings is not None else None,
            security_type=security.security_type,
        )
        if method == "specific":
            return
        raise UserError(
            f"This disposal replays under {method!r} cost basis, which ignores "
            "lot selections; only 'specific' identification consumes them.",
            code=error_codes.INVESTMENT_METHOD_NOT_SPECIFIC,
            hint=(
                "Elect specific identification first — `moneybin investments "
                f"securities set {shlex.quote(security_id)} --method specific` — then "
                "retry the selection."
            ),
            recovery_actions=[
                RecoveryAction(
                    tool="investments_securities_set",
                    arguments={
                        "security_id": security_id,
                        "cost_basis_method": "specific",
                    },
                    rationale=(
                        "Lot selections are consumed only under specific "
                        "identification; electing it on this security makes "
                        "the selection take effect."
                    ),
                    confidence="certain",
                    idempotent=True,
                )
            ],
        )

    def _validate_selection_lots(
        self,
        selections: list[tuple[str, Decimal]],
        account_id: str,
        security_id: str | None,
        disposal_txn_id: str,
        disposal_date: date,
    ) -> None:
        """Raise unless every selected lot has enough quantity open at replay time.

        A lot is valid only if it exists in ``core.fct_investment_lots``,
        belongs to the disposal's ``(account_id, security_id)``, was acquired
        on or before ``disposal_date``, AND has enough quantity available as of
        this disposal's position in the replay. All four are load-bearing: the
        engine's chronological replay (``compute_lots_and_gains``) mutates each
        lot's ``remaining_quantity`` in place as it consumes disposals in
        trade-date order, so a lot from another position, one acquired after
        this disposal, or one already exhausted (fully or partially) by an
        earlier disposal isn't available for the full requested quantity in
        ``_consumption_plan``'s ``by_lot_id`` at replay time — the selection
        (or its unavailable remainder) is silently dropped to a FIFO fallback,
        producing a wrong 1099-B with no error. Same-day acquisitions ARE
        valid: ``_SAME_DAY_TYPE_ORDER`` processes acquisitions before disposals
        on a shared trade date.

        Availability is derived from ``l.remaining_quantity`` — the lot's
        *current* leftover after every disposal recorded against it, sell or
        ``transfer_out`` alike — rather than from ``original_quantity`` minus a
        sum over ``core.fct_realized_gains``. ``transfer_out`` consumes lots
        but realizes no gain (``cost_basis.py``'s ``_consume``), so it never
        writes a ``fct_realized_gains`` row; a check built only from that table
        is blind to an earlier ``transfer_out``'s draw-down. Starting from
        ``remaining_quantity`` bakes in every disposal type's consumption, then
        adds back whatever this disposal itself (or any disposal NOT strictly
        earlier — a later date, or a tie broken by ``investment_transaction_id``)
        drew via ``fct_realized_gains``, since only sells are addressable that
        way. A later ``transfer_out``'s consumption can't be added back the
        same way and stays folded into ``remaining_quantity``'s reduction —
        conservative by construction (can only under-state availability, never
        over-state it), so the check fails closed toward a clean rejection
        rather than a silent bad selection.
        """
        for lot_id, qty in selections:
            if qty <= 0:
                raise UserError(
                    f"Lot selection quantity for {lot_id!r} must be positive.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
        requested = dict(selections)
        lot_ids = list(requested)
        placeholders = ", ".join("?" * len(lot_ids))
        rows = self._db.execute(
            f"SELECT l.lot_id, l.remaining_quantity, "  # TableRef constant
            "COALESCE(SUM(g.quantity), 0) "
            f"FROM {FCT_INVESTMENT_LOTS.full_name} l "
            f"LEFT JOIN {FCT_REALIZED_GAINS.full_name} g "
            "ON g.lot_id = l.lot_id "
            "AND (g.disposal_date > ? "
            "OR (g.disposal_date = ? AND g.disposal_txn_id >= ?)) "
            f"WHERE l.lot_id IN ({placeholders}) "
            "AND l.account_id = ? AND l.security_id = ? "
            "AND l.acquisition_date <= ? "
            "GROUP BY l.lot_id, l.remaining_quantity",
            [
                disposal_date,
                disposal_date,
                disposal_txn_id,
                *lot_ids,
                account_id,
                security_id,
                disposal_date,
            ],
        ).fetchall()
        available = {str(r[0]): Decimal(str(r[1])) + Decimal(str(r[2])) for r in rows}
        problems = [
            lot_id
            for lot_id in lot_ids
            if lot_id not in available or requested[lot_id] > available[lot_id]
        ]
        if problems:
            raise UserError(
                "Lot(s) not part of this disposal's position, or already "
                "exhausted by an earlier disposal, as of its trade date "
                f"(account/security/acquisition date/available quantity): "
                f"{', '.join(repr(m) for m in problems)}.",
                code=error_codes.MUTATION_NOT_FOUND,
                hint=_REFRESH_MATERIALIZE_HINT,
            )

    # ------------------------------------------------------------------
    # Read path — list_events, holdings, lots, gains
    # ------------------------------------------------------------------

    # Statuses that publish no market value. Mirrors dim_holdings.sql's
    # valuation_status vocabulary; 'valued'/'carried_forward' both carry a number.
    _UNVALUED_STATUSES: frozenset[str] = frozenset({"unpriced", "withheld"})
    _VALID_TERMS: frozenset[str] = frozenset({"short", "long"})

    def _unreconciled_reason(self, rows: int, accounts: int, noun: str) -> str:
        """The one degraded_reason vocabulary every investment read speaks.

        Same leading code on holdings, lots, gains and lot selection so an agent
        branches on one token rather than parsing prose variants.
        """
        return (
            f"{SOURCE_OVERLAP_CODE}: {rows} {noun} in {accounts} account(s) are "
            "unreconciled — their investment ledger arrives from two sources "
            "at once and the two ledgers interleave, so these figures "
            "double-count and their cost basis mixes two accountings. Choose one "
            "source for the account with 'moneybin accounts set <account> "
            "--investment-source-type manual|plaid' (if one is already "
            "chosen, run 'moneybin refresh'), then run 'moneybin system "
            "doctor' to confirm."
        )

    def _unreconciled_degradation(
        self, rows: Sequence[HoldingRow | LotRow | RealizedGainRow], noun: str
    ) -> str | None:
        """Return the reason when any RETURNED row is unreconciled.

        Scoped to the rows actually returned, so a read filtered to a clean
        account never inherits another account's overlap.
        """
        unreconciled = [r for r in rows if r.reconciliation_status == "unreconciled"]
        if not unreconciled:
            return None
        accounts = len({r.account_id for r in unreconciled})
        return self._unreconciled_reason(len(unreconciled), accounts, noun)

    def _resolve_filters(
        self, account_ref: str | None, security_ref: str | None
    ) -> tuple[str | None, str | None]:
        """Resolve free-text account/security refs to ids at the boundary.

        Guard 2 (identifiers.md): the caller's WHERE binds to the returned ids,
        never the free text. Both resolvers raise UserError-family errors
        (``AccountNotFoundError``/``SecurityResolutionError``), which propagate.
        """
        from moneybin.services.account_service import AccountService

        account_id = (
            AccountService(self._db).resolve_account(account_ref)
            if account_ref is not None
            else None
        )
        security_id = (
            self.resolve_security(security_ref) if security_ref is not None else None
        )
        return account_id, security_id

    def list_events(
        self,
        *,
        account_ref: str | None = None,
        security_ref: str | None = None,
        type_filter: str | None = None,
        date_from: date | None = None,
        date_to: date | None = None,
    ) -> EventsResult:
        """List ledger events from ``core.fct_investment_transactions``.

        All filters are optional and AND-combined; ``account_ref``/
        ``security_ref`` accept free text and resolve to ids before binding
        (Guard 2). Carries no mandatory warning.
        """
        from moneybin.investments.freshness import require_current_relations

        require_current_relations(self._db, {FCT_INVESTMENT_TRANSACTIONS.full_name})
        if type_filter is not None and type_filter not in TAXONOMY:
            raise ValueError(
                f"type_filter must be one of {sorted(TAXONOMY)}, got {type_filter!r}"
            )
        account_id, security_id = self._resolve_filters(account_ref, security_ref)

        where: list[str] = []
        params: list[object] = []
        if account_id is not None:
            where.append("t.account_id = ?")
            params.append(account_id)
        if security_id is not None:
            where.append("t.security_id = ?")
            params.append(security_id)
        if type_filter is not None:
            where.append("t.type = ?")
            params.append(type_filter)
        if date_from is not None:
            where.append("t.trade_date >= ?")
            params.append(date_from)
        if date_to is not None:
            where.append("t.trade_date <= ?")
            params.append(date_to)
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        rows = self._db.execute(
            f"""
            SELECT t.investment_transaction_id, t.account_id, t.security_id,
                   s.ticker, s.name, t.trade_date, t.settlement_date,
                   t.original_acquisition_date, t.type, t.subtype,
                   t.event_group_id, t.quantity, t.price, t.amount, t.fees,
                   t.currency_code, t.description, s.exchange, s.ticker_shared
              FROM {FCT_INVESTMENT_TRANSACTIONS.full_name} AS t
              LEFT JOIN {_SECURITY_LABELS_SQL} AS s
                ON s.security_id = t.security_id
              {where_sql}
             ORDER BY t.trade_date, t.investment_transaction_id
            """,  # TableRef + parameterized values; where_sql built from literal fragments above
            params,
        ).fetchall()
        return EventsResult(
            rows=[
                EventRow(
                    investment_transaction_id=str(r[0]),
                    account_id=str(r[1]),
                    security_id=r[2],
                    ticker=r[3],
                    security_name=r[4],
                    trade_date=r[5],
                    settlement_date=r[6],
                    original_acquisition_date=r[7],
                    type=str(r[8]),
                    subtype=r[9],
                    event_group_id=r[10],
                    quantity=r[11],
                    price=r[12],
                    amount=r[13],
                    fees=r[14],
                    currency_code=_opt_currency(r[15]),
                    description=r[16],
                    exchange=r[17],
                    ticker_shared=bool(r[18]),
                )
                for r in rows
            ],
            warnings=[],
        )

    def holdings(
        self,
        *,
        account_ref: str | None = None,
        security_ref: str | None = None,
    ) -> HoldingsResult:
        """Current positions from ``core.dim_holdings``, valued where possible.

        Each row carries cost basis and — when a close resolved — market value,
        unrealized gain, the date of the close used, and how many days old it
        is. A position whose value is ``unpriced`` or ``withheld`` reports NULL
        rather than zero; the count of those rows is named in a warning, the
        same shape ``lots()`` uses for ``basis_incomplete``. An
        ``unreconciled`` position keeps its figures and counts toward the
        totals, but adds a second warning and sets ``degraded_reason``, because
        its remedy is outside the pipeline. Two more warnings come from the
        broker's newest snapshot (``_employer_stock_warnings``).

        ``max_days_since_observed`` carries the age of the stalest close behind
        any published figure — always present, never a warning.
        ``total_market_value`` is published only when every priced position
        shares one currency; otherwise it is NULL and
        ``market_value_by_currency`` carries the per-currency split.
        """
        from moneybin.investments.freshness import require_current_relations

        require_current_relations(self._db, {DIM_HOLDINGS.full_name})
        account_id, security_id = self._resolve_filters(account_ref, security_ref)

        where: list[str] = []
        params: list[object] = []
        if account_id is not None:
            where.append("h.account_id = ?")
            params.append(account_id)
        if security_id is not None:
            where.append("h.security_id = ?")
            params.append(security_id)
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        rows = self._db.execute(
            f"""
            SELECT h.account_id, h.security_id, s.ticker, s.name, h.quantity,
                   h.cost_basis, h.average_cost, h.currency_code, h.market_value,
                   h.unrealized_gain, h.price_date, h.price_source,
                   h.days_since_observed, h.valuation_status, s.exchange,
                   s.ticker_shared, h.reconciliation_status
              FROM {DIM_HOLDINGS.full_name} AS h
              LEFT JOIN {_SECURITY_LABELS_SQL} AS s
                ON s.security_id = h.security_id
              {where_sql}
             ORDER BY h.account_id, h.security_id
            """,  # TableRef + parameterized values; where_sql built from literal fragments above
            params,
        ).fetchall()
        holding_rows = [
            HoldingRow(
                account_id=str(r[0]),
                security_id=str(r[1]),
                ticker=r[2],
                security_name=r[3],
                quantity=r[4],
                cost_basis=r[5],
                average_cost=r[6],
                reconciliation_status=str(r[16]),
                # Normalize to the price layer's canonical UPPER form (lots store the
                # code verbatim; 'usd' and 'USD' are one currency): keeps a row's own
                # currency_code equal to the market_value_by_currency key a consumer
                # would look it up under.
                currency_code=_opt_currency(r[7], upper=True),
                market_value=r[8],
                unrealized_gain=r[9],
                price_date=r[10],
                price_source=None if r[11] is None else str(r[11]),
                days_since_observed=None if r[12] is None else int(r[12]),
                valuation_status=str(r[13]),
                exchange=r[14],
                ticker_shared=bool(r[15]),
            )
            for r in rows
        ]
        warnings: list[str] = []
        unvalued = sum(
            1 for row in holding_rows if row.valuation_status in self._UNVALUED_STATUSES
        )
        if unvalued:
            warnings.append(
                f"{unvalued} position(s) report no market value — see each row's "
                "valuation_status: 'unpriced' (no close resolved) or 'withheld' "
                "(a known-wrong share count, or lots that disagree on currency)."
            )
        # A second warning rather than a clause in the first: the count above
        # says how many figures are missing, while this one says which figures
        # are present but double-count, and how to fix that.
        degraded_reason = self._unreconciled_degradation(holding_rows, "position(s)")
        if degraded_reason is not None:
            warnings.append(degraded_reason)
        warnings.extend(self._employer_stock_warnings(account_id, security_id))
        # Scope the age to the rows carrying a figure: it discloses how old the
        # published numbers are, not how old an absent one would have been.
        observed_ages = [
            row.days_since_observed
            for row in holding_rows
            if row.market_value is not None and row.days_since_observed is not None
        ]
        by_currency: dict[str, Decimal] = {}
        for row in holding_rows:
            # An amount with no currency has no unit, so it can never join a
            # bucket; bucketing it under a placeholder would publish a total in a
            # currency nothing is denominated in (multi-currency.md Requirement 5).
            # Unreachable while dim_holdings prices on a currency match, which a
            # NULL never satisfies — the guard is what keeps that true.
            if row.market_value is None or row.currency_code is None:
                continue
            # Fold case before grouping: 'usd' and 'USD' name one currency, and
            # treating them as two would suppress a total that is safe to publish.
            code = row.currency_code.upper()
            by_currency[code] = by_currency.get(code, Decimal("0")) + row.market_value
        # Only an unfiltered read describes the portfolio, and both instruments
        # here are portfolio-wide by definition. Recording a filtered read would
        # make the exported value depend on whichever filter the last caller
        # happened to pass — `--security AAPL` would publish that one position's
        # age as the age of every number in net worth.
        if account_id is None and security_id is None:
            for row in holding_rows:
                PRICE_RESOLUTION_STATUS_TOTAL.labels(status=row.valuation_status).inc()
            # NaN, not 0, when nothing is priced. days_since_observed is 0 on a
            # same-day close, so 0 would make a total pricing outage read as a
            # perfectly fresh portfolio and leave a `> N days` alert unable to
            # fire in the one case this gauge exists to expose. NaN is
            # Prometheus's no-data convention and agrees with
            # max_days_since_observed, which reports None for the same empty set.
            PRICE_STALENESS_DAYS.set(
                max(observed_ages) if observed_ages else float("nan")
            )
        total, total_currency, applied_rates = self._portfolio_total(
            holding_rows, by_currency
        )
        return HoldingsResult(
            rows=holding_rows,
            warnings=warnings,
            max_days_since_observed=max(observed_ages) if observed_ages else None,
            total_market_value=total,
            total_market_value_currency=total_currency,
            market_value_by_currency=by_currency,
            applied_rates=applied_rates,
            degraded_reason=degraded_reason,
        )

    def _employer_stock_warnings(
        self, account_id: str | None, security_id: str | None
    ) -> list[str]:
        """Say when the broker's own snapshot suggests this list misstates a holding.

        Two signals from the newest snapshot, both typical of a stock plan:

        - A security listed at zero shares. ``core.dim_holdings`` sums open lots,
          so the list simply lacks it. Cash sweeps idle at zero and are skipped;
          so is a security with any lot in that account, because the ledger then
          already explains the zero (sold) or the row is on the list (withheld).
        - Fewer vested shares than shares. The ledger does not separate them.

        Either stops once the shares are recorded in an account no broker
        reports on and the synced account no longer lists the security, which is
        the end state the guide's steps reach.
        """
        rows = self._db.execute(
            f"""
            WITH recorded_by_hand AS (
                SELECT DISTINCT h.security_id
                  FROM {DIM_HOLDINGS.full_name} AS h
                 WHERE h.account_id NOT IN (
                     SELECT account_id FROM {DIM_HOLDINGS_BROKER_POSITIONS.full_name}
                 )
            )
            SELECT DISTINCT b.provider_reported_quantity = 0 AS is_zero,
                   s.ticker, s.name, b.security_id, s.exchange, s.ticker_shared
              FROM {DIM_HOLDINGS_BROKER_POSITIONS.full_name} AS b
              JOIN {_SECURITY_LABELS_SQL} AS s
                ON s.security_id = b.security_id
              JOIN {DIM_SECURITIES.full_name} AS d
                ON d.security_id = b.security_id
              LEFT JOIN {DIM_HOLDINGS.full_name} AS h
                ON h.account_id = b.account_id AND h.security_id = b.security_id
              LEFT JOIN recorded_by_hand AS m
                ON m.security_id = b.security_id
             WHERE (
                       b.vested_quantity < b.provider_reported_quantity
                       OR (
                           b.provider_reported_quantity = 0
                           AND d.security_type <> 'cash'
                           AND NOT COALESCE(d.is_cash_equivalent, FALSE)
                           AND NOT EXISTS (
                               SELECT 1 FROM {FCT_INVESTMENT_LOTS.full_name} AS l
                                WHERE l.account_id = b.account_id
                                  AND l.security_id = b.security_id
                           )
                       )
                   )
               AND (m.security_id IS NULL OR h.security_id IS NOT NULL)
               AND (?::VARCHAR IS NULL OR b.account_id = ?)
               AND (?::VARCHAR IS NULL OR b.security_id = ?)
             ORDER BY b.security_id
            """,  # TableRef constants + parameterized values
            [account_id, account_id, security_id, security_id],
        ).fetchall()

        def named(zero: bool) -> str:
            labels = [
                security_label(
                    r[1], r[2], r[3], exchange=r[4], ticker_shared=bool(r[5])
                )
                for r in rows
                if bool(r[0]) is zero
            ]
            shown = ", ".join(labels[:_MAX_NAMED_SECURITIES])
            extra = len(labels) - _MAX_NAMED_SECURITIES
            return f"{shown} and {extra} more" if extra > 0 else shown

        warnings: list[str] = []
        if zero := named(True):
            warnings.append(
                f"Your broker lists {zero} with 0 shares. That can mean it does not "
                "share your stock plan (RSUs, ESPP, options), so shares you own may "
                "be missing from this list and its total. If you hold none, ignore "
                "this. Otherwise record your vested shares in a separate manual "
                f"account: {_EMPLOYER_STOCK_GUIDE}"
            )
        if unvested := named(False):
            warnings.append(
                f"Your broker says some {unvested} shares have not vested. MoneyBin "
                "does not separate them, so the quantity and value shown can include "
                "shares you do not own yet. To count only vested shares, record them "
                f"in a separate manual account: {_EMPLOYER_STOCK_GUIDE}"
            )
        return warnings

    def _portfolio_total(
        self, rows: list[HoldingRow], by_currency: dict[str, Decimal]
    ) -> tuple[Decimal | None, str | None, tuple[ResolvedRate, ...]]:
        """One figure for the portfolio, and the currency it is denominated in.

        Positions are priced individually rather than by converting each
        currency's subtotal: a subtotal spans however many close dates its
        positions were valued on, and there is no one rate that prices it. Each
        position carries the date its own close came from, so pricing it there
        keeps the converted figure consistent with the valuation it converts.

        Returning a null figure for a pair no stored rate covers is
        Requirement 15's segmentation fallback, not a swallowed error: the
        per-currency split is already published beside this, so the caller
        loses the combined figure and nothing else. Rates are never fetched
        here — a read holds no writer lock (see
        ``build_cache_only_currency_service``).

        The third element is every distinct rate that priced a position,
        deduplicated by pair and date so a portfolio holding twenty euro
        positions valued on one close names that rate once (Requirement 10).
        """
        if not by_currency:
            return None, None, ()
        if len(by_currency) == 1:
            code, amount = next(iter(by_currency.items()))
            # One unit, so the total is already denominated and nothing was
            # priced — an identity rate here would claim a conversion happened.
            return amount, code, ()
        # Deferred: currency_service imports polars, and this module is on the
        # CLI's eager import chain (tests/moneybin/test_cli/test_cold_start.py).
        # defer to avoid cold-start cost
        from moneybin.services.currency_service import (
            RateUnavailableError,
            build_cache_only_currency_service,
            require_currency,
        )

        home = ProfileSettingsRepo(self._db).get_home_currency()
        if home is None:
            # Requirement 9: an unset home currency has no default. Substituting
            # 'USD' would label a foreign-currency portfolio's total in a unit
            # its owner never chose.
            return None, None, ()
        try:
            target = require_currency(home)
        except UserError:
            # A malformed standing profile setting degrades this one figure
            # rather than failing the whole holdings read, matching how the
            # reports layer treats the same setting.
            return None, None, ()
        currency = build_cache_only_currency_service(self._db)
        total = Decimal("0")
        resolved: dict[tuple[str, date], ResolvedRate] = {}
        for row in rows:
            if row.market_value is None or row.price_date is None:
                continue
            if row.currency_code is None:
                # A valued position with no currency has no unit to convert
                # from. Withhold the whole total rather than skip the row:
                # skipping would silently understate it, which is the failure
                # every other branch here fails closed against.
                return None, None, ()
            try:
                priced, rate = currency.convert(
                    row.market_value, row.currency_code, target, row.price_date
                )
            except (RateUnavailableError, UserError):
                # UserError too, not only the missing-rate case: a lot's
                # currency_code is stored verbatim (dim_holdings documents
                # uncased, unofficial crypto codes), so `resolve_rate` refuses a
                # code that would match nothing with a plain UserError. One
                # mis-mapped or non-ISO position must degrade this one figure,
                # never fail the whole holdings read — the same rule
                # `reports/_framework/convert.py` applies to a report's rows.
                return None, None, ()
            total += priced
            if rate.from_currency != rate.to_currency:
                resolved.setdefault((rate.from_currency, rate.requested_date), rate)
        # Sorted rather than left in row order so the provenance a caller reads
        # does not depend on which position happened to come first.
        applied = tuple(
            sorted(
                resolved.values(),
                key=lambda r: (r.from_currency, r.requested_date, r.rate_date),
            )
        )
        return total, target, applied

    def lots(
        self,
        *,
        account_ref: str | None = None,
        security_ref: str | None = None,
        open_only: bool = True,
    ) -> LotsResult:
        """Tax lots from ``core.fct_investment_lots``; open lots only by default.

        Pass ``open_only=False`` for the full open+closed history. Carries a
        warning naming the count of ``basis_incomplete`` rows (e.g. a
        ``transfer_in`` recorded with no supplied basis) when any are present.

        Sets ``degraded_reason`` when any returned lot is ``unreconciled``:
        those lots double-count, which is a different claim from an incomplete
        basis (conservative, not wrong) and gets its own warning for that reason.
        """
        from moneybin.investments.freshness import require_current_relations

        require_current_relations(self._db, {FCT_INVESTMENT_LOTS.full_name})
        account_id, security_id = self._resolve_filters(account_ref, security_ref)

        where: list[str] = []
        params: list[object] = []
        if account_id is not None:
            where.append("l.account_id = ?")
            params.append(account_id)
        if security_id is not None:
            where.append("l.security_id = ?")
            params.append(security_id)
        if open_only:
            where.append("l.is_open = TRUE")
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        rows = self._db.execute(
            f"""
            SELECT l.lot_id, l.account_id, l.security_id, s.ticker, s.name,
                   l.acquisition_date, l.acquisition_type, l.original_quantity,
                   l.remaining_quantity, l.cost_basis_total,
                   l.cost_basis_remaining, l.cost_basis_method, l.currency_code,
                   l.is_open, l.basis_incomplete, s.exchange, s.ticker_shared,
                   l.reconciliation_status
              FROM {FCT_INVESTMENT_LOTS.full_name} AS l
              LEFT JOIN {_SECURITY_LABELS_SQL} AS s
                ON s.security_id = l.security_id
              {where_sql}
             ORDER BY l.acquisition_date, l.lot_id
            """,  # TableRef + parameterized values; where_sql built from literal fragments above
            params,
        ).fetchall()
        lot_rows = [
            LotRow(
                lot_id=str(r[0]),
                account_id=str(r[1]),
                security_id=str(r[2]),
                ticker=r[3],
                security_name=r[4],
                acquisition_date=r[5],
                acquisition_type=str(r[6]),
                original_quantity=r[7],
                remaining_quantity=r[8],
                cost_basis_total=r[9],
                cost_basis_remaining=r[10],
                cost_basis_method=str(r[11]),
                reconciliation_status=str(r[17]),
                currency_code=_opt_currency(r[12]),
                is_open=bool(r[13]),
                basis_incomplete=bool(r[14]),
                exchange=r[15],
                ticker_shared=bool(r[16]),
            )
            for r in rows
        ]
        warnings: list[str] = []
        incomplete_count = sum(1 for row in lot_rows if row.basis_incomplete)
        if incomplete_count:
            warnings.append(
                f"{incomplete_count} lot(s) have incomplete cost basis "
                "(e.g. a transfer_in with no supplied basis) — figures are "
                "conservative."
            )
        # A separate warning from the one above, and a separate degradation:
        # an incomplete basis makes a figure conservative, while a source
        # overlap makes it wrong. A reader must not confuse the two.
        degraded_reason = self._unreconciled_degradation(lot_rows, "lot(s)")
        if degraded_reason is not None:
            warnings.append(degraded_reason)
        return LotsResult(
            rows=lot_rows, warnings=warnings, degraded_reason=degraded_reason
        )

    def gains(
        self,
        *,
        account_ref: str | None = None,
        security_ref: str | None = None,
        date_from: date | None = None,
        date_to: date | None = None,
        term: str | None = None,
    ) -> GainsResult:
        """Realized gain/loss (the 1099-B surface) from ``core.fct_realized_gains``.

        Carries a warning naming the count of ``basis_incomplete`` rows
        (oversold / missing acquisition) when any are present in the result.

        Sets ``degraded_reason`` when any returned row is ``unreconciled`` —
        proceeds, basis and gain all double-count until one source is chosen.
        """
        from moneybin.investments.freshness import require_current_relations

        require_current_relations(self._db, {FCT_REALIZED_GAINS.full_name})
        if term is not None and term not in self._VALID_TERMS:
            raise ValueError(
                f"term must be one of {sorted(self._VALID_TERMS)}, got {term!r}"
            )
        account_id, security_id = self._resolve_filters(account_ref, security_ref)

        where: list[str] = []
        params: list[object] = []
        if account_id is not None:
            where.append("g.account_id = ?")
            params.append(account_id)
        if security_id is not None:
            where.append("g.security_id = ?")
            params.append(security_id)
        if date_from is not None:
            where.append("g.disposal_date >= ?")
            params.append(date_from)
        if date_to is not None:
            where.append("g.disposal_date <= ?")
            params.append(date_to)
        if term is not None:
            where.append("g.term = ?")
            params.append(term)
        where_sql = ("WHERE " + " AND ".join(where)) if where else ""

        rows = self._db.execute(
            f"""
            SELECT g.realized_gain_id, g.account_id, g.security_id, s.ticker,
                   s.name, g.disposal_txn_id, g.lot_id, g.quantity,
                   g.acquisition_date, g.disposal_date, g.proceeds, g.cost_basis,
                   g.gain_loss, g.term, g.cost_basis_method, g.basis_incomplete,
                   g.currency_code, s.exchange, s.ticker_shared,
                   g.reconciliation_status
              FROM {FCT_REALIZED_GAINS.full_name} AS g
              LEFT JOIN {_SECURITY_LABELS_SQL} AS s
                ON s.security_id = g.security_id
              {where_sql}
             ORDER BY g.disposal_date, g.realized_gain_id
            """,  # TableRef + parameterized values; where_sql built from literal fragments above
            params,
        ).fetchall()
        gain_rows = [
            RealizedGainRow(
                realized_gain_id=str(r[0]),
                account_id=str(r[1]),
                security_id=str(r[2]),
                ticker=r[3],
                security_name=r[4],
                disposal_txn_id=str(r[5]),
                lot_id=str(r[6]),
                quantity=r[7],
                acquisition_date=r[8],
                disposal_date=r[9],
                proceeds=r[10],
                cost_basis=r[11],
                gain_loss=r[12],
                term=str(r[13]),
                cost_basis_method=str(r[14]),
                basis_incomplete=bool(r[15]),
                reconciliation_status=str(r[19]),
                currency_code=_opt_currency(r[16]),
                exchange=r[17],
                ticker_shared=bool(r[18]),
            )
            for r in rows
        ]
        warnings: list[str] = []
        incomplete_count = sum(1 for row in gain_rows if row.basis_incomplete)
        if incomplete_count:
            warnings.append(
                f"{incomplete_count} realized-gain row(s) have incomplete cost "
                "basis (oversold / missing acquisition) — figures are "
                "conservative."
            )
        degraded_reason = self._unreconciled_degradation(
            gain_rows, "realized-gain row(s)"
        )
        if degraded_reason is not None:
            warnings.append(degraded_reason)
        return GainsResult(
            rows=gain_rows, warnings=warnings, degraded_reason=degraded_reason
        )

    def list_securities(self, *, security_type: str | None = None) -> SecuritiesResult:
        """List the securities catalog from ``core.dim_securities``.

        Optional ``security_type`` filter; no mandatory warning.
        """
        if security_type is not None and security_type not in SECURITY_TYPES:
            raise ValueError(
                f"security_type must be one of {sorted(SECURITY_TYPES)}, "
                f"got {security_type!r}"
            )
        where_sql = ""
        params: list[object] = []
        if security_type is not None:
            where_sql = "WHERE security_type = ?"
            params.append(security_type)

        rows = self._db.execute(
            f"""
            SELECT security_id, name, security_type, ticker, exchange, cusip,
                   isin, figi, coingecko_id, is_cash_equivalent, currency_code
              FROM {DIM_SECURITIES.full_name}
              {where_sql}
             ORDER BY name, security_id
            """,  # TableRef + parameterized values; where_sql built from literal fragment above
            params,
        ).fetchall()
        return SecuritiesResult(
            rows=[
                SecurityRow(
                    security_id=str(r[0]),
                    name=str(r[1]),
                    security_type=str(r[2]),
                    ticker=r[3],
                    exchange=r[4],
                    cusip=r[5],
                    isin=r[6],
                    figi=r[7],
                    coingecko_id=r[8],
                    is_cash_equivalent=r[9],
                    currency_code=str(r[10]),
                )
                for r in rows
            ],
            warnings=[],
        )
