"""Convert a report's money columns into a display currency (Requirement 9).

Presentation only. Nothing here writes a converted amount anywhere — the rows it
returns are the ones about to be redacted and rendered, and the original-currency
values stay untouched in ``core.*``.

Two properties shape the whole module:

**A report read never fetches a rate.** Rates are gathered during the refresh
cascade, where the exclusive per-profile writer lock is already held; a read
opens the database read-only, so fetching here would take that lock behind a
read-only-looking command and fail whenever a sync held it. Callers therefore
pass a ``CurrencyService`` built with no adapter, and a cache miss is simply a
miss.

**A missing rate degrades, it never raises.** ``resolve_rate`` raises for an
uncovered pair because a caller asking for one rate must not receive a
fabricated one. A *report* asking for many has a third option the single-rate
caller does not: fall back to M1K.1 per-currency segmentation and say so
(Requirement 15). One exotic holding must not break a net-worth read.
"""

from __future__ import annotations

import calendar
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Any, cast, get_type_hints

from moneybin.errors import NextStep
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_next_step,
    classified_value,
    encoded_value,
    formatted_text,
    mapping_value,
    public_literal,
)
from moneybin.privacy.payloads.reports import ReportOutputColumn, ReportSemanticsPayload
from moneybin.privacy.taxonomy import MONEY_CLASSES, DataClass
from moneybin.reports._framework.contract import (
    ORIGINAL_CURRENCY_COLUMN,
    OutputColumn,
    ReportSemantics,
)
from moneybin.services._validators import validate_currency_code
from moneybin.services.currency_service import (
    CurrencyService,
    MissingRate,
    RateUnavailableError,
    ResolvedRate,
    apply_rate,
    canonical_currency,
)

logger = logging.getLogger(__name__)

_MONTH_GRAIN = re.compile(r"\d{4}-\d{2}")

#: Why a report went unpriced when it states no reason of its own.
_NO_DECLARED_BASIS = (
    "this report does not declare which column names each row's currency and "
    "which dates it, so its amounts cannot be priced"
)


@dataclass(frozen=True, slots=True)
class ConversionOutcome:
    """The rows a report should render, and what happened to them.

    ``display_currency`` is the requested currency when every row converted and
    ``None`` when any did not — there is no partial state, because a result
    holding some converted and some original amounts under one label is the
    blended number multi-currency.md exists to prevent.
    """

    records: list[dict[str, Any]]
    display_currency: str | None
    degraded_reason: str | None = None
    applied_rates: tuple[ResolvedRate, ...] = ()
    """Every distinct rate that priced a row, deduplicated by (currency, date).

    Requirement 10 wants "the exact rate behind any converted number", and
    `convert_records` is the only place that still knows it: the rate is applied
    into the amount and `currency_column` is relabelled to the target.

    Deduplicating by (currency, date) is what makes this a *set*, so on its own
    it answers "which rates priced this report", not "which rate priced this
    row" — two source currencies on one date publish two entries that a
    relabelled row can no longer be matched against. `ORIGINAL_CURRENCY_COLUMN`
    carries the missing half of that join key onto each converted row.

    Empty whenever no conversion happened — a segmented result priced nothing,
    and an empty tuple says that without a caller having to cross-check
    ``display_currency``.
    """
    actions: tuple[NextStep, ...] = ()
    degraded_disclosure: ClassifiedValue | None = field(
        default=None, repr=False, compare=False
    )


def _degraded_outcome(
    rows: list[dict[str, Any]],
    reason: ClassifiedValue,
    *,
    actions: tuple[NextStep, ...] = (),
) -> ConversionOutcome:
    """Keep the authored conversion reason and its exact source evidence together."""
    return ConversionOutcome(
        rows, None, str(reason.value), actions=actions, degraded_disclosure=reason
    )


def money_columns(classes: Mapping[str, DataClass]) -> tuple[str, ...]:
    """The declared columns holding money, in declaration order."""
    return tuple(
        name for name, data_class in classes.items() if data_class in MONEY_CLASSES
    )


def _home_basis_columns(columns: Sequence[OutputColumn] | None) -> frozenset[str]:
    """Money columns whose declared basis is the profile's home currency.

    ``convert_records`` prices these FROM the home currency rather than from
    ``semantics.currency``'s row value — see ``OutputColumn.currency_basis``.
    ``None`` (every report defined before that field existed) names none,
    which is what keeps every existing declaration converting exactly as it
    did before this function was added.
    """
    if not columns:
        return frozenset()
    return frozenset(
        column.name for column in columns if column.currency_basis == "home"
    )


def rates_pricing(
    rows: Sequence[Mapping[str, Any]],
    rates: tuple[ResolvedRate, ...],
    *,
    date_column: str | None,
    columns: Sequence[OutputColumn] | None = None,
    home_currency: str | None = None,
    today: date | None,
) -> tuple[ResolvedRate, ...]:
    """The subset of ``rates`` that priced a figure in ``rows``.

    Conversion runs before a deferred row cap, so it prices the ``limit + 1``
    sentinel row too. A rate resolved only for that row would otherwise ride the
    response having priced nothing the caller received — and ``as_provenance``
    publishes ``requested_date``, which on a per-transaction report is the date
    of a row that was withheld.

    Keyed the same way ``convert_records`` resolves — ``(currency, date)`` — with
    ``ORIGINAL_CURRENCY_COLUMN`` supplying the currency half, since the rows have
    been relabelled to the target by now.

    Narrows only when every row can name what priced it. A row that names no
    original currency was priced by more than one rate — an ``on_converted``
    callback that collapses several currencies' rows into one headline row
    would produce exactly this — so pruning to what the rows can name would
    drop real provenance. Provenance is audit evidence: publishing one rate
    too many is a smaller error than dropping the rate behind a figure on
    screen.

    A report declaring a home-basis column needs a second key beside the row's
    own: ``ORIGINAL_CURRENCY_COLUMN`` names only the row's currency, so a rate
    resolved to price a home-basis column matches nothing there and would be
    pruned even though it priced a surviving row. ``home_currency`` supplies
    that key, added for a row that actually carries a home-basis value. Without
    it — a caller whose surviving rows actually hold one — there is no way to
    tell that rate from a stale one, so nothing is narrowed.

    Whether a home key is needed is read off the surviving ``rows`` themselves,
    the same test ``convert_records``' ``needs_home`` applies: a home-basis
    column being *declared* is not evidence any row holds a value in it, and
    ``account_balance_home`` is documented nullable
    (``reports-net-worth-sql-surface.md``). A report whose home-basis column is
    null on every surviving row converted without ever resolving a home rate,
    so nothing here needs one either — narrowing must not bail out over a
    currency nothing actually needed.

    Narrowing still applies in the home-basis case, deliberately: the sentinel
    row is exactly what this function exists to cut, and a report with a
    home-basis column has no weaker claim to that than any other.
    """
    if not rates or date_column is None:
        return rates
    home_basis = _home_basis_columns(columns)
    needs_home = home_basis and any(
        row.get(name) is not None for row in rows for name in home_basis
    )
    home = canonical_currency(home_currency) if home_currency else None
    if needs_home and (home is None or not _is_currency_code(home)):
        return rates
    priced: set[tuple[str, date]] = set()
    if today is None:
        raise ValueError("Converted execution is missing its report calendar date")
    for row in rows:
        source = row.get(ORIGINAL_CURRENCY_COLUMN)
        on = _rate_date(row.get(date_column), today=today)
        if not isinstance(source, str) or on is None:
            return rates
        priced.add((source, on))
        if home is not None and any(row.get(name) is not None for name in home_basis):
            priced.add((home, on))
    return tuple(
        rate for rate in rates if (rate.from_currency, rate.requested_date) in priced
    )


def convert_records(
    records: Sequence[Mapping[str, Any]],
    *,
    classes: Mapping[str, DataClass],
    semantics: ReportSemantics,
    to_currency: str,
    service: CurrencyService,
    columns: Sequence[OutputColumn] | None = None,
    home_currency: str | None = None,
    today: date,
) -> ConversionOutcome:
    """Price every row's money columns in ``to_currency``, or segment and say why.

    Every money column is priced FROM its declared basis: ``semantics.currency``'s
    row value by default, or the currency named by ``home_currency`` for a column
    whose ``OutputColumn.currency_basis`` is ``"home"``. Converts nothing unless
    the report declares both the column naming each row's currency
    (``semantics.currency``) and the column dating it (``semantics.fx_date``);
    without either, no defensible rate exists to apply.

    ``columns`` is the report's declared ``OutputColumn`` sequence, needed only
    to find a column whose basis is ``"home"`` — see ``_home_basis_columns``.
    ``home_currency`` is required only when a row actually holds a value in
    such a column — ``account_balance_home`` is documented nullable
    (``reports-net-worth-sql-surface.md``), so declaring the column is not
    evidence any row needs the rate, and a projection where it is null on
    every row must not degrade over a currency nobody asked to price. A
    home-basis column already equal to ``to_currency`` resolves an identity
    rate for free (``CurrencyService.resolve_rate``), so a read into the home
    currency — the common case (Requirement 9's default) — leaves it untouched
    at zero extra cost, while a read into an arbitrary third currency reprices
    it from ``home_currency`` exactly like any other column. Both default to
    ``None``, which is every call site before the net-worth ladder and converts
    every money-classed column exactly as this function always has.
    """
    target = canonical_currency(to_currency)
    rows = [dict(record) for record in records]

    home_basis = _home_basis_columns(columns)
    amounts = money_columns(classes)
    #: The home-basis columns conversion will actually price. A declared basis
    #: on a column no longer projected by this read names nothing to resolve a
    #: rate for, so it must not force one.
    home_amounts = tuple(name for name in amounts if name in home_basis)
    if not _holds_money(rows, amounts):
        # Nothing to convert is not a degraded conversion. A report of counts and
        # categories has no amounts to denominate, so it reports no currency and
        # no complaint.
        #
        # Declaring a money column is not holding money in one, so the test is
        # the values rather than the schema: a report that synthesizes one
        # placeholder row with every amount NULL for an otherwise-empty result
        # has a NULL `currency_code` too, which would otherwise be read below
        # as a row that lost its currency. A report returning no rows at all
        # reaches the same state from the other side — the row loop is what
        # resolves a rate, so it would otherwise claim the target currency
        # without reading one.
        return ConversionOutcome(rows, None)

    currency_column = semantics.currency
    date_column = semantics.fx_date
    if currency_column is None or date_column is None:
        # A report that cannot be priced states why in its own `fx_basis`, and
        # the obstacle differs per report: `core:cash_flow` has one date at its
        # grain and still cannot convert, because `currency_code` sits in its
        # GROUP BY; `core:merchant_activity` spans a range of dates instead of one.
        # Deriving a reason from whichever declaration is missing would give one
        # report's obstacle for another's. A report that declares no basis
        # either — every user-created one, per `dynamic.py` — gets the generic
        # reading, which is accurate for it.
        reason = (
            classified_value(
                semantics.fx_basis,
                contract_type=get_type_hints(
                    ReportSemanticsPayload, include_extras=True
                )["fx_basis"],
            )
            if semantics.fx_basis
            else public_literal(_NO_DECLARED_BASIS)
        )
        return _degraded_outcome(rows, reason)

    home: str | None = None
    #: Whether this projection actually needs a home rate — the same per-row
    #: test `home_plan` applies a few lines down. `account_balance_home` is
    #: documented nullable (`reports-net-worth-sql-surface.md`), so a home-basis
    #: column being declared is not evidence any row holds a value in it; an
    #: all-null projection must convert its row-basis amounts exactly like a
    #: report that declares no home-basis column at all.
    needs_home = home_basis and any(
        row.get(name) is not None for row in rows for name in home_amounts
    )
    if needs_home:
        # A home-basis column needs its own FROM currency, and this function has
        # no row-level source for it the way `currency_column` is one — the
        # profile's home currency is report-level metadata, resolved once rather
        # than read per row.
        if not isinstance(home_currency, str) or not home_currency.strip():
            return _degraded_outcome(
                rows,
                public_literal(
                    "this report has a column already priced in the profile's home "
                    "currency, but no home currency is set for this profile"
                ),
            )
        candidate = canonical_currency(home_currency)
        if not _is_currency_code(candidate):
            # Never echoed: a malformed profile setting is not user input to this
            # call, but the same rule as a malformed row currency applies — the
            # value never rides the reason.
            return _degraded_outcome(
                rows,
                public_literal(
                    "the profile's home currency is not a valid ISO-4217 code"
                ),
            )
        home = candidate

    # Resolved once per (currency, date) rather than per row: a 12-month rollup
    # in three currencies asks 36 questions however many rows it holds.
    resolved: dict[tuple[str, date], ResolvedRate] = {}
    plan: list[tuple[str, date]] = []
    home_plan: list[tuple[str, date] | None] = []
    for row in rows:
        source = row.get(currency_column)
        if not isinstance(source, str) or not source.strip():
            # The M1K.1 case that must never be guessed: the amount is in
            # *something*, and pricing it as though it were already the target
            # would invent a number rather than decline to state one.
            return _degraded_outcome(
                rows, public_literal("some rows do not record which currency they hold")
            )
        on = _rate_date(row.get(date_column), today=today)
        if on is None:
            return _degraded_outcome(
                rows,
                formatted_text(
                    "some rows carry no usable date in '{column}' to price them on",
                    column=classified_value(
                        date_column,
                        contract_type=get_type_hints(
                            ReportOutputColumn, include_extras=True
                        )["name"],
                    ),
                ),
            )
        base = canonical_currency(source)
        if not _is_currency_code(base):
            # `currency_code` holds whatever the source file put there, and
            # `resolve_rate` refuses a code that would match nothing by raising a
            # plain UserError — not RateUnavailableError. Caught here instead,
            # because one mis-mapped cell must not break a whole read. The value
            # never rides the reason: arbitrary source text is exactly what a
            # malformed code contains.
            return _degraded_outcome(
                rows,
                public_literal(
                    "some rows record a currency that is not an ISO-4217 code"
                ),
            )
        plan.append((base, on))
        if (base, on) not in resolved:
            try:
                resolved[(base, on)] = service.resolve_rate(base, target, on)
            except RateUnavailableError:
                return _missing_conversion(rows, service, base, target)

        # Resolved only for a row that actually holds a home-basis amount. A
        # report whose home-basis column is null on some rows would otherwise
        # degrade the whole result over a rate that would never have been
        # applied — the same fail-shut that is correct for a value being priced
        # is wrong for a value that is not there.
        if home is None or not any(row.get(name) is not None for name in home_amounts):
            home_plan.append(None)
        else:
            home_key = (home, on)
            home_plan.append(home_key)
            if home_key not in resolved:
                try:
                    resolved[home_key] = service.resolve_rate(home, target, on)
                except RateUnavailableError:
                    return _missing_conversion(rows, service, home, target)

    # Built beside the originals rather than in place: a row that fails to
    # convert half way through would otherwise leave the caller holding a
    # partially converted result under a single currency label.
    converted: list[dict[str, Any]] = []
    for row, key, home_key in zip(rows, plan, home_plan, strict=True):
        rate = resolved[key].rate
        priced = dict(row)
        for column in amounts:
            value = row.get(column)
            if value is None:
                continue
            amount = _as_decimal(value)
            if amount is None:
                # The column name rides the response, never this record: a
                # user-created report names its own columns, so the name is
                # user-authored text (test_log_hygiene.py).
                logger.warning(
                    "A report column declared as money holds a non-numeric "
                    "value; segmenting rather than converting"
                )
                return _degraded_outcome(
                    rows,
                    public_literal(
                        "a column declared as money does not hold a number that can "
                        "be priced in another currency"
                    ),
                )
            if column in home_basis:
                # Reached only for a column in `amounts` holding a non-None
                # value, which is exactly the condition `home_amounts` tested
                # when it set `home_key` — so a home-basis column being priced
                # always has its rate.
                assert home_key is not None  # noqa: S101  # narrowed by home_amounts
                priced[column] = apply_rate(amount, resolved[home_key].rate)
            else:
                priced[column] = apply_rate(amount, rate)
        priced[currency_column] = target
        converted.append(priced)

    # A row already in the target resolves to an in-memory identity rate that
    # was never stored, and `display_currency` defaults to the home currency —
    # so the ordinary single-currency read arrives here with every row in that
    # state. Publishing those would have the terminal announce a conversion on
    # a report where nothing was priced, and have the CLI count an entry that
    # is not a stored rate. Sorted, rather than left in resolution order, so
    # the provenance a caller reads does not depend on which row came first.
    applied = tuple(
        sorted(
            (
                rate
                for rate in resolved.values()
                if rate.from_currency != rate.to_currency
            ),
            key=lambda r: (r.from_currency, r.requested_date, r.rate_date),
        )
    )
    if applied:
        # `plan` holds the canonical source currency per row, in row order, and
        # is the last place it survives — `priced` overwrote the column it came
        # from. Attached only when a rate was actually applied, so the ordinary
        # single-currency read does not grow a column restating what
        # `currency_column` already says.
        for priced, (source_currency, _) in zip(converted, plan, strict=True):
            priced[ORIGINAL_CURRENCY_COLUMN] = source_currency

    return ConversionOutcome(converted, target, None, applied)


def _holds_money(rows: Sequence[Mapping[str, Any]], amounts: Sequence[str]) -> bool:
    """Whether any declared money column holds a value in any row."""
    return any(row.get(column) is not None for row in rows for column in amounts)


def _is_currency_code(candidate: str) -> bool:
    """Whether ``candidate`` can name a currency at all.

    Shares the shape gate ``require_currency`` applies rather than re-deriving
    one, so a code the service would refuse is refused here identically.
    """
    try:
        validate_currency_code(candidate)
    except ValueError:
        return False
    return True


def _as_decimal(value: Any) -> Decimal | None:
    """``value`` as a Decimal, or ``None`` when it does not hold a number.

    ``str`` is converted deliberately: DuckDB hands back ``DECIMAL`` as
    ``decimal.Decimal``, but a service-backed report may have formatted one.
    ``bool`` is excluded even though it is an ``int`` — a true/false in a money
    column is a declaration bug, and pricing it would hide that.

    A non-finite value is excluded for a sharper reason than the others: NaN
    times a rate is NaN, so it prices without error and reaches the reader
    under the display currency, claiming a conversion that never happened. It
    is a value that does not hold a number, which is the case the caller
    already segments and reports.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, int | float | str):
        try:
            parsed = Decimal(str(value))
        except InvalidOperation:
            return None
        return parsed if parsed.is_finite() else None
    return None


def _rate_date(value: Any, *, today: date) -> date | None:
    """The day a row's amounts are priced on, or ``None`` if it names none.

    A ``YYYY-MM`` grain resolves to that month's close, because a month's flows
    are summarized as of the month end — capped at today, since a rate for a day
    that has not happened does not exist and ``resolve_rate`` refuses to invent
    one. A month still open therefore prices at today, and rolls forward as the
    month does.
    """
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    if _MONTH_GRAIN.fullmatch(text):
        year, month = int(text[:4]), int(text[5:7])
        try:
            close = date(year, month, calendar.monthrange(year, month)[1])
        except ValueError:
            # The regex matches the shape, not the calendar: '2026-13' and
            # '0000-00' both reach here. Naming no usable date segments the
            # report, which is what every other unpriceable row does — raising
            # would take down the read instead.
            return None
        return min(close, today)  # a rate date is a calendar day, not an instant
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _missing_conversion(
    rows: list[dict[str, Any]], service: CurrencyService, base: str, target: str
) -> ConversionOutcome:
    """Keep recovery commands separate from the durable conversion disclosure."""
    missing = service.explain_missing(base, target)
    actions: tuple[NextStep, ...] = ()
    if missing.rate_targets_unset and not missing.unsupported:
        actions = (
            classified_next_step(
                reason=formatted_text(
                    "configuring {currency} as a display currency for this report",
                    currency=classified_value(
                        missing.to_currency,
                        contract_type=Annotated[str, DataClass.CURRENCY],
                    ),
                ),
                cli=("profile", "set", "display_currency_targets", missing.to_currency),
                mcp=formatted_text(
                    "profile_set(display_currency_targets=['{currency}'])",
                    currency=classified_value(
                        missing.to_currency,
                        contract_type=Annotated[str, DataClass.CURRENCY],
                    ),
                ),
                required=True,
            ),
            classified_next_step(
                reason=public_literal(
                    "gathering the requested rates after configuring the display currency"
                ),
                cli=("refresh",),
                mcp=public_literal("refresh_run()"),
                required=True,
            ),
        )
    source = mapping_value({
        "from_currency": classified_value(
            missing.from_currency, contract_type=Annotated[str, DataClass.CURRENCY]
        ),
        "to_currency": classified_value(
            missing.to_currency, contract_type=Annotated[str, DataClass.CURRENCY]
        ),
        "unsupported": classified_value(
            missing.unsupported,
            contract_type=tuple[Annotated[str, DataClass.CURRENCY], ...],
        ),
        "gathered": classified_value(
            missing.gathered, contract_type=Annotated[bool, DataClass.TXN_TYPE]
        ),
        "targets": classified_value(
            missing.targets,
            contract_type=tuple[Annotated[str, DataClass.CURRENCY], ...],
        ),
        "rate_targets_unset": classified_value(
            missing.rate_targets_unset,
            contract_type=Annotated[bool, DataClass.TXN_TYPE],
        ),
    })
    reason = encoded_value(
        _missing_reason(missing),
        source,
        lambda value: _missing_reason(MissingRate(**cast(dict[str, Any], value))),
    )
    return _degraded_outcome(rows, reason, actions=actions)


def _missing_reason(missing: MissingRate) -> str:
    """Why the pair could not be priced, with recovery prose where still needed.

    Unsupported is judged from the provider's currency list as the last refresh
    recorded it, since a report read has no provider to ask; see
    ``CurrencyService.explain_missing``. A market closure is not a reason —
    ``resolve_rate`` already priced any the cache brackets — so what remains is
    a currency no refresh can fill or a date no refresh has fetched yet.

    No branch names a date. ``degraded_reason`` rides the response envelope and
    the CLI's durable log, and a date someone asked about is a date money moved
    on — so the `fx set` command keeps a placeholder for it.
    """
    pair = f"{missing.from_currency}->{missing.to_currency}"
    if missing.unsupported:
        names = ", ".join(missing.unsupported)
        return (
            f"{pair} is unsupported: the rate provider publishes no {names} "
            f"rates, so refresh cannot fetch it; record the rate with "
            f"'moneybin fx set {missing.from_currency} {missing.to_currency} "
            "<date> <rate>'"
        )
    if missing.rate_targets_unset:
        return (
            f"{pair} is unfetched: no home currency or display currency targets "
            "are configured"
        )
    if not missing.gathered and not missing.targets:
        return (
            f"{pair} is unfetched: refresh gathers rates only into the home "
            "currency and declared display currencies, and this profile "
            "already declares the most it may; record the rate with "
            f"'moneybin fx set {missing.from_currency} {missing.to_currency} "
            "<date> <rate>', or replace a declared display currency"
        )
    if not missing.gathered:
        return (
            f"{pair} is unfetched: refresh gathers rates only into the home "
            "currency and declared display currencies; run 'moneybin profile "
            f"set display_currency_targets {','.join(missing.targets)}', then "
            "'moneybin refresh'"
        )
    return (
        f"{pair} is unfetched for some dates in this report; run "
        "'moneybin refresh' to gather them"
    )
