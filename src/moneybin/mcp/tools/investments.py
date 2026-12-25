# src/moneybin/mcp/tools/investments.py
"""Investments namespace tools — functional parity with the CLI `investments` group.

Sensitivity is derived per response from its payload's classified fields (never
declared here): the events, holdings, lots and gains views carry
BALANCE/TXN_AMOUNT fields (cost basis, quantity, proceeds, gain/loss) and resolve
to ``high``; the securities view carries only TXN_TYPE/CURRENCY/RECORD_ID fields
and resolves to ``low``.

All tools delegate to InvestmentService — no business logic here. Free-text
account/security references resolve inside the service (Guard 2,
identifiers.md); ambiguous or unresolved references raise a UserError-family
exception that the ``@mcp_tool`` decorator converts to the standard error
envelope. Security link decisions are read through ``reviews`` and made through
``identity_links_decide``.
"""

from __future__ import annotations

from datetime import date as _date
from decimal import Decimal
from functools import partial
from typing import Annotated, Any, Literal, LiteralString, cast, get_type_hints

from fastmcp import FastMCP
from pydantic import Field, JsonValue, StrictBool

from moneybin import error_codes
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp._registration import register
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.classified_envelope import build_classified_envelope
from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_value,
    encoded_value,
    mapping_value,
    sequence_value,
)
from moneybin.privacy.payloads.investments import (
    InvestmentEventsPayload,
    InvestmentGainsPayload,
    InvestmentHoldingsPayload,
    InvestmentLotSelectionEntry,
    InvestmentLotsPayload,
    InvestmentLotsSelectPayload,
    InvestmentRecordPayload,
    InvestmentsCoarsePayload,
    InvestmentSecuritiesPayload,
    InvestmentSecuritySetPayload,
    InvestmentsEventsView,
    InvestmentsGainsView,
    InvestmentsHoldingsView,
    InvestmentsLotsView,
    InvestmentsSecuritiesView,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.protocol.pagination import (
    KeysetPosition,
    decode_keyset_cursor,
    encode_keyset_cursor,
)
from moneybin.services.account_service import AccountService
from moneybin.services.entity_reference import (
    AmbiguousEntity,
    EntityCandidate,
    MissingEntity,
    resolve_entity_reference,
)
from moneybin.services.investment_service import (
    SOURCE_OVERLAP_CODE,
    InvestmentService,
)


def _parse_date(value: str | None) -> _date | None:
    return _date.fromisoformat(value) if value is not None else None


def _parse_decimal(value: object) -> Decimal | None:
    # str(...) first: a JSON number arriving as a Python float would inject
    # binary rounding noise straight into a money/quantity field. Every other
    # money parser in the codebase (accounts.py, _parse_selection below) does
    # the same. None passes through unchanged.
    return Decimal(str(value)) if value is not None else None


# ─── Write tools ────────────────────────────────────────────────────────────


def _opt_str(value: object) -> str | None:
    return str(value) if value is not None else None


def _require_event_fields(item: dict[str, Any], index: int) -> tuple[str, str, str]:
    """Return (account, type, date) or raise naming the missing field(s)."""
    account = item.get("account")
    type_ = item.get("type")
    date_str = item.get("date")
    if not account or not type_ or not date_str:
        raise UserError(
            f"events[{index}]: 'account', 'type', and 'date' are required.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    return str(account), str(type_), str(date_str)


@mcp_tool(read_only=False, timeout_seconds=180.0)
def investments_record(
    events: list[dict[str, Any]],
) -> ResponseEnvelope[InvestmentRecordPayload]:
    """Record one or more investment ledger events (Shape 3 batch).

    Each item in `events` is a dict with keys:
    - `account` (required): account ID or free-text reference.
    - `type` (required): buy, sell, reinvest, dividend, interest,
      capital_gain_distribution, transfer_in, transfer_out, deposit,
      withdrawal, split, fee, return_of_capital, or other.
    - `date` (required): trade date, ISO YYYY-MM-DD.
    - `security` (optional): ticker, CUSIP, ISIN, or catalog name — resolved
      to a security_id; required for buy/sell/reinvest/transfer_in/
      transfer_out/split/return_of_capital, forbidden for deposit/withdrawal.
    - `quantity`, `price`, `amount`, `fees`, `basis` (optional): decimal
      strings, e.g. "10.5" (never floats — pass as strings to avoid binary
      rounding).
    - `subtype`, `acquired` (ISO date), `description`
      (optional).
    - `currency` (optional): ISO-4217 code. Omit it and the event inherits
      the account's own currency — MoneyBin never assumes USD.

    Sign convention: `quantity` is positive for acquisitions (buy, reinvest,
    transfer_in), negative for disposals (sell, transfer_out), and must be
    absent for cash-only events (dividend, interest,
    capital_gain_distribution, deposit, withdrawal, fee, return_of_capital).
    `amount` is negative for cash leaving the account (buy, reinvest,
    withdrawal, fee) and positive for cash arriving (sell, deposit,
    dividend, interest, capital_gain_distribution, return_of_capital);
    buy/sell/reinvest require a non-null amount — `transfer_in` does not:
    when the transferred-in cost basis is unknown, omit `basis`/`amount` and
    the resulting lot opens at zero basis flagged `basis_incomplete=true`
    (see `investments_lots`) rather than a value being invented. A `split`
    event carries the
    split multiplier in `quantity` (e.g. 2 for a 2:1 split) with price/
    amount/fees left unset. A `reinvest` event atomically writes the
    acquisition leg AND a paired income row sharing one `event_group_id` —
    both ids are returned.

    Resolution behavior is asymmetric by ref kind:
    - A bad/ambiguous ACCOUNT ref is a HARD failure: it aborts the ENTIRE
      call with NOTHING written (standard error envelope), same as a sign
      violation or unknown type/subtype.
    - A bad/ambiguous SECURITY ref is a SOFT, per-item failure: that event
      is skipped and reported in `data.error_details`, and the rest of the
      batch is still written.

    All events are validated and their refs resolved BEFORE any row is
    written: if any HARD failure is found anywhere in the batch, nothing is
    written at all, so a retry after fixing the offending event cannot
    double-insert the events that would otherwise have committed before the
    abort. Events skipped for an unresolved security are simply omitted from
    the write.

    After saving, one rebuild returns current Golden investment IDs ready for
    reads and lot selection. A rebuild failure reports the saved batch and asks
    for refresh rather than recording again.

    Mutation surface: writes raw.manual_investment_transactions (one row per
    event, two for reinvest). No revert tool; every write is recorded in
    app.audit_log under action="investment.record".
    """
    if not events:
        return build_envelope(
            data=InvestmentRecordPayload(investment_transaction_ids=[]),
        )

    # Parse each dict into the typed event shape record_events consumes. A
    # missing required field or unparseable date/decimal raises here, before any
    # write. Validation, ref resolution, the SOFT security-skip, and the atomic
    # single-transaction write all live in record_events (one pass over the
    # batch, so each ref resolves exactly once).
    with get_database(read_only=False) as db:
        typed: list[dict[str, Any]] = []
        for index, item in enumerate(events):
            if "event_group_id" in item:
                raise UserError(
                    "Caller-authored event grouping is unavailable; submit one reinvest event.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            account, type_, date_str = _require_event_fields(item, index)
            typed.append({
                "account_ref": account,
                "security_ref": _opt_str(item.get("security")),
                "type_": type_,
                "subtype": _opt_str(item.get("subtype")),
                "trade_date": _date.fromisoformat(date_str),
                "quantity": _parse_decimal(item.get("quantity")),
                "price": _parse_decimal(item.get("price")),
                "amount": _parse_decimal(item.get("amount")),
                "fees": _parse_decimal(item.get("fees")),
                "acquired": _parse_date(item.get("acquired")),
                "basis": _parse_decimal(item.get("basis")),
                "currency_code": _opt_str(item.get("currency")),
                "description": _opt_str(item.get("description")),
            })
        result = InvestmentService(db).record_events(
            typed, actor="mcp", created_by="mcp"
        )

    return build_envelope(
        data=InvestmentRecordPayload(
            investment_transaction_ids=result.investment_transaction_ids,
            error_details=result.error_details,
        ),
        actions=[
            "Use investments to view recorded events",
            "Use investments(view='holdings') to see updated positions",
        ],
    )


@mcp_tool(read_only=False, timeout_seconds=180.0)
def investments_securities_set(
    security_id: str | None = None,
    name: str | None = None,
    security_type: str | None = None,
    ticker: str | None = None,
    exchange: str | None = None,
    cusip: str | None = None,
    isin: str | None = None,
    figi: str | None = None,
    coingecko_id: str | None = None,
    is_cash_equivalent: bool | None = None,
    cost_basis_method: str | None = None,
    currency_code: str | None = None,
) -> ResponseEnvelope[InvestmentSecuritySetPayload]:
    """Create-or-update one securities-catalog entry (Shape 1b entity upsert).

    Pass `security_id=None` to CREATE a new entry — `name` and
    `security_type` are then required (equity, etf, mutual_fund, bond,
    crypto, cash, or other); other fields default per the catalog schema
    (`currency_code` defaults to "USD"). Pass an existing `security_id` to
    PARTIALLY UPDATE that entry — unset (None) fields keep their current
    value; `security_type` cannot be changed after creation. Updating a
    `security_id` that doesn't exist raises mutation_not_found.

    `cost_basis_method` (fifo, hifo, specific, or average) is a per-security
    override of the account/global default; "average" is valid only for
    mutual_fund or etf securities and raises mutation_invalid_input on any
    other security_type. Changing it on an update applies retroactively:
    core.fct_investment_lots/fct_realized_gains re-derive the full history
    from the current method on every refresh_run, so a disposal already
    realized under the old method silently gets a different cost basis (v1
    does not enforce IRS election lock-in).

    Mutation surface: writes app.securities. No delete tool exists for
    catalog entries in v1; revert by calling again with the prior values.
    """
    with get_database(read_only=False) as db:
        svc = InvestmentService(db)
        if security_id is None:
            if not name or not security_type:
                raise UserError(
                    "Creating a new security requires 'name' and 'security_type'.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            new_id = svc.upsert_security(
                security_id=None,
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
                currency_code=currency_code or "USD",
                actor="mcp",
            )
        else:
            if security_type is not None:
                raise UserError(
                    "security_type cannot be changed after creation.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            new_id = svc.set_security(
                security_id,
                name=name,
                ticker=ticker,
                exchange=exchange,
                cusip=cusip,
                isin=isin,
                figi=figi,
                coingecko_id=coingecko_id,
                is_cash_equivalent=is_cash_equivalent,
                cost_basis_method=cost_basis_method,
                currency_code=currency_code,
                actor="mcp",
            )
    return build_envelope(data=InvestmentSecuritySetPayload(security_id=new_id))


def _parse_selection(entry: dict[str, Any], index: int) -> tuple[str, Decimal]:
    lot_id = entry.get("lot_id")
    quantity = entry.get("quantity")
    if not lot_id or quantity is None:
        raise UserError(
            f"selections[{index}] requires 'lot_id' and 'quantity'.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    return str(lot_id), Decimal(str(quantity))


@mcp_tool(read_only=False, timeout_seconds=180.0)
def investments_lots_select(
    disposal_txn_id: str,
    selections: list[dict[str, Any]],
) -> ResponseEnvelope[InvestmentLotsSelectPayload]:
    """Set (or clear) the full specific-identification lot selection for a disposal.

    Shape 1a (collection state-set): the listed `(lot_id, quantity)` pairs
    REPLACE any prior selection for this disposal in full — an omitted lot
    is dropped, not left in place. Pass `selections=[]` to clear all
    overrides and revert the disposal to FIFO.

    Precondition: the security must resolve to `specific` cost basis (its own
    election, else the account default, else FIFO). Only specific
    identification consumes lot selections, so a non-empty selection under any
    other method raises investment_method_not_specific rather than persisting a
    write that the next refresh would discard — elect it with
    `investments_securities_set(cost_basis_method="specific")` first. A disposal
    whose security is unbound (NULL) or absent from app.securities is refused
    under its own code instead — investment_security_not_bound or
    investment_security_not_in_catalog — because neither replays under an
    election that can be resolved. Clearing is always allowed.

    Args:
        disposal_txn_id: investment_transaction_id of the disposal (must be
            a "sell"; other event types raise mutation_invalid_input).
        selections: List of `{"lot_id": ..., "quantity": "..."}` dicts
            (quantity as a decimal string). The selected quantities must sum
            to no more than the disposal's magnitude.

    Mutation surface: writes app.lot_selections. No revert tool; call again
    with the prior selections (or `[]`) to undo. A disposal in an unreconciled
    account (two source ledgers) is still written, but sets
    `summary.degraded_reason` to `investment_source_overlap: ...`: a selected
    lot may be one of a duplicated pair.
    """
    parsed = [_parse_selection(s, i) for i, s in enumerate(selections)]
    with get_database(read_only=False) as db:
        result = InvestmentService(db).select_lots(disposal_txn_id, parsed, actor="mcp")
    return build_envelope(
        data=InvestmentLotsSelectPayload(
            disposal_txn_id=disposal_txn_id,
            selections=[
                InvestmentLotSelectionEntry(lot_id=lot_id, quantity=qty)
                for lot_id, qty in parsed
            ],
        ),
        degraded=result.degraded_reason is not None,
        degraded_reason=result.degraded_reason,
        actions=["Use investments(view='gains') to see the updated allocation"],
    )


# ─── Standard coarse read ─────────────────────────────────────────────────


def _resolve_coarse_security(reference: str, candidates: list[EntityCandidate]) -> str:
    """Resolve one security filter reference without echoing it in errors."""
    resolution = resolve_entity_reference(reference, candidates)
    if isinstance(resolution, AmbiguousEntity):
        raise UserError(
            "The security reference matches multiple securities.",
            code=error_codes.ENTITY_REFERENCE_AMBIGUOUS,
            details={"candidate_ids": list(resolution.candidate_ids)},
        )
    if isinstance(resolution, MissingEntity):
        raise UserError(
            "The security reference did not match a security.",
            code=error_codes.ENTITY_REFERENCE_NOT_FOUND,
            details={"candidate_ids": []},
        )
    return resolution.entity_id


def _coarse_security_candidates(
    service: InvestmentService,
) -> list[EntityCandidate]:
    """Project securities into the shared resolver shape."""
    return [
        EntityCandidate(
            entity_id=row.security_id,
            display_name=row.name,
            aliases=tuple(
                value
                for value in (
                    row.ticker,
                    (
                        f"{row.ticker}.{row.exchange}"
                        if row.ticker is not None and row.exchange is not None
                        else None
                    ),
                    row.cusip,
                    row.isin,
                    row.figi,
                    row.coingecko_id,
                )
                if value is not None
            ),
        )
        for row in service.list_securities().rows
    ]


def _investment_scope(
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    filters: dict[str, object],
) -> dict[str, object]:
    """Return the complete canonical investment cursor scope."""
    return {"view": view, **filters}


def _investment_position(
    cursor: str | None,
    *,
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    filters: dict[str, object],
) -> KeysetPosition | None:
    """Decode and type-check a stable-identity investment cursor."""
    if cursor is None:
        return None
    try:
        position = decode_keyset_cursor(
            cursor,
            namespace="investments",
            scope=_investment_scope(view, filters),
        )
        key_length = 2 if view == "holdings" else 1
        if (
            len(position.snapshot) != key_length
            or len(position.after) != key_length
            or not all(
                type(value) is str for value in (*position.snapshot, *position.after)
            )
        ):
            raise ValueError("invalid investment key")
        snapshot = cast(tuple[str, ...], position.snapshot)
        after = cast(tuple[str, ...], position.after)
        if after > snapshot:
            raise ValueError("invalid investment key order")
        return position
    except ValueError as exc:
        raise UserError(
            "Invalid pagination cursor.",
            code=error_codes.INVESTMENT_CURSOR_INVALID,
        ) from exc


def _investment_row_key(
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    row: Any,
) -> tuple[str, ...]:
    """Return immutable stable IDs for one investment projection row."""
    if view == "events":
        return (str(row.investment_transaction_id),)
    if view == "holdings":
        return (str(row.account_id), str(row.security_id))
    if view == "lots":
        return (str(row.lot_id),)
    if view == "gains":
        return (str(row.realized_gain_id),)
    return (str(row.security_id),)


def _investment_page[T](
    rows: list[T],
    *,
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    filters: dict[str, object],
    limit: int,
    position: KeysetPosition | None,
) -> tuple[list[T], str | None, int]:
    """Page immutable identities within the initial high-water boundary."""
    ordered = sorted(rows, key=lambda row: _investment_row_key(view, row))
    if position is None:
        eligible = ordered
        total_count = len(ordered)
        snapshot = _investment_row_key(view, ordered[-1]) if ordered else None
    else:
        snapshot = cast(tuple[str, ...], position.snapshot)
        after = cast(tuple[str, ...], position.after)
        eligible = [
            row for row in ordered if after < _investment_row_key(view, row) <= snapshot
        ]
        total_count = position.total
    page = eligible[:limit]
    if len(eligible) <= limit or not page or snapshot is None:
        return page, None, total_count
    return (
        page,
        encode_keyset_cursor(
            namespace="investments",
            scope=_investment_scope(view, filters),
            snapshot=snapshot,
            after=_investment_row_key(view, page[-1]),
            total=total_count,
        ),
        total_count,
    )


def _investment_period(start: _date | None, end: _date | None) -> str | None:
    """Render the selected investment date window."""
    if start is not None and end is not None:
        return f"{start.isoformat()} to {end.isoformat()}"
    if start is not None:
        return f"from {start.isoformat()}"
    if end is not None:
        return f"through {end.isoformat()}"
    return None


def _holdings_pointers(degraded_reason: str | None) -> list[str]:
    """The two views a holdings answer hands off to, caveated when unreconciled.

    ``lots`` and ``gains`` read the same interleaved ledger an unreconciled
    holding comes from, so while that state stands both carry the same
    double-count. The caveat repeats the code from ``summary.degraded_reason``
    so an agent reading only ``actions`` still lands on one vocabulary.
    """
    caveat = (
        f" — double-counted while {SOURCE_OVERLAP_CODE} stands"
        if degraded_reason is not None
        and degraded_reason.startswith(f"{SOURCE_OVERLAP_CODE}:")
        else ""
    )
    return [
        f"Use investments(view='lots') for per-lot basis{caveat}",
        f"Use investments(view='gains') for realized gain/loss{caveat}",
    ]


def _investment_actions(
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    *,
    account: str | None,
    security: str | None,
    start: _date | None,
    end: _date | None,
    open_only: bool | None,
    limit: int,
    next_cursor: str | None,
    degraded_reason: str | None = None,
) -> list[str]:
    """Return replacement-only hints with an executable continuation."""
    by_view = {
        "events": [
            "Use investments(view='holdings') for current positions",
            "Use investments(view='gains') for realized gain/loss",
        ],
        "holdings": _holdings_pointers(degraded_reason),
        "lots": [
            "Use investments_lots_select to override FIFO for a disposal",
            "Use investments(view='gains') for realized gain/loss",
        ],
        "gains": ["Use investments(view='lots') for lot-level detail"],
        "securities": [
            "Use investments_securities_set to add or update a catalog entry"
        ],
    }
    actions = list(by_view[view])
    if next_cursor is not None:
        arguments = [f"view={view!r}"]
        if account is not None:
            arguments.append(f"account={account!r}")
        if security is not None:
            arguments.append(f"security={security!r}")
        if start is not None:
            arguments.append(f"start={start.isoformat()!r}")
        if end is not None:
            arguments.append(f"end={end.isoformat()!r}")
        if open_only is not None:
            arguments.append(f"open_only={open_only!r}")
        arguments.extend((f"limit={limit}", f"cursor={next_cursor!r}"))
        actions.append(f"Continue with investments({', '.join(arguments)})")
    return actions


def _investment_optional_fact(value: object, contract: Any) -> ClassifiedValue:
    """A missing selector is control metadata, rather than disclosed free text."""
    return classified_value(
        value,
        contract_type=Annotated[None, DataClass.TXN_TYPE]
        if value is None
        else contract,
    )


def _investment_metadata_cursor(value: JsonValue) -> str:
    source = cast(dict[str, Any], value)
    return encode_keyset_cursor(
        namespace="investments",
        scope=source["scope"],
        snapshot=tuple(source["snapshot"]),
        after=tuple(source["after"]),
        total=source["total"],
    )


def _investment_metadata_action(value: JsonValue, *, index: int | None = None) -> str:
    source = cast(dict[str, Any], value)
    actions = _investment_actions(
        source["view"],
        account=source.get("account"),
        security=source.get("security"),
        start=_parse_date(source.get("start")),
        end=_parse_date(source.get("end")),
        open_only=source.get("open_only"),
        limit=source.get("limit", 100),
        next_cursor=source.get("cursor"),
        degraded_reason=SOURCE_OVERLAP_CODE + ":" if source.get("overlap") else None,
    )
    return actions[index if index is not None else -1]


def _investment_metadata_period(value: JsonValue) -> str:
    source = cast(dict[str, Any], value)
    period = _investment_period(
        _parse_date(source["start"]), _parse_date(source["end"])
    )
    if period is None:
        raise PrivacyContractError("Investment period has no selected dates.")
    return period


def _investment_metadata_warning(value: JsonValue) -> str:
    for warning in cast(list[str], value):
        if warning.startswith(SOURCE_OVERLAP_CODE + ":"):
            return warning
    raise PrivacyContractError("Investment overlap has no typed source warning.")


def _investment_metadata(
    envelope: ResponseEnvelope[InvestmentsCoarsePayload],
    *,
    view: Literal["events", "holdings", "lots", "gains", "securities"],
    filters: dict[str, object],
    account: str | None,
    security: str | None,
    start: _date | None,
    end: _date | None,
    open_only: bool | None,
    limit: int,
    warning_source: list[str],
    warning_contract: Any,
    source_keys: frozenset[tuple[str, ...]],
) -> dict[str, ClassifiedValue]:
    """Prove exact metadata from typed selectors, opaque keys and source warnings."""
    view_fact = classified_value(view, contract_type=Annotated[str, DataClass.TXN_TYPE])
    dates: dict[LiteralString, ClassifiedValue] = {
        "start": _investment_optional_fact(
            start.isoformat() if start else None, Annotated[str, DataClass.TXN_DATE]
        ),
        "end": _investment_optional_fact(
            end.isoformat() if end else None, Annotated[str, DataClass.TXN_DATE]
        ),
    }
    cursor = envelope.next_cursor
    facts: dict[str, ClassifiedValue] = {}
    if cursor is not None:
        position = decode_keyset_cursor(
            cursor, namespace="investments", scope=_investment_scope(view, filters)
        )
        # A later page inherits an unsigned client snapshot. Only keys present
        # in the full filtered source may be attested as opaque record IDs.
        if position.snapshot not in source_keys or position.after not in source_keys:
            raise PrivacyContractError("Investment cursor keys lack source evidence.")
        scope_fact = mapping_value({
            "view": view_fact,
            "account": _investment_optional_fact(
                filters["account"], Annotated[str, DataClass.USER_NOTE]
            ),
            "security": _investment_optional_fact(
                filters["security"], Annotated[str, DataClass.USER_NOTE]
            ),
            "start": dates["start"],
            "end": dates["end"],
            "open_only": _investment_optional_fact(
                filters["open_only"], Annotated[bool, DataClass.TXN_TYPE]
            ),
        })
        cursor_source = mapping_value({
            "scope": scope_fact,
            "snapshot": classified_value(
                position.snapshot,
                contract_type=Annotated[tuple[str, ...], DataClass.RECORD_ID],
            ),
            "after": classified_value(
                position.after,
                contract_type=Annotated[tuple[str, ...], DataClass.RECORD_ID],
            ),
            "total": classified_value(
                position.total, contract_type=Annotated[int, DataClass.AGGREGATE]
            ),
        })
        facts["next_cursor"] = encoded_value(
            cursor, cursor_source, _investment_metadata_cursor
        )
    overlap = (
        envelope.summary.degraded_reason is not None
        and envelope.summary.degraded_reason.startswith(SOURCE_OVERLAP_CODE + ":")
    )
    base_source = mapping_value({
        "view": view_fact,
        "overlap": classified_value(
            overlap, contract_type=Annotated[bool, DataClass.TXN_TYPE]
        ),
    })
    base_actions = envelope.actions[:-1] if cursor is not None else envelope.actions
    action_facts = [
        encoded_value(
            action, base_source, partial(_investment_metadata_action, index=index)
        )
        for index, action in enumerate(base_actions)
    ]
    if cursor is not None:
        continuation = mapping_value({
            "view": view_fact,
            "account": _investment_optional_fact(
                account, Annotated[str, DataClass.USER_NOTE]
            ),
            "security": _investment_optional_fact(
                security, Annotated[str, DataClass.USER_NOTE]
            ),
            "start": dates["start"],
            "end": dates["end"],
            "open_only": _investment_optional_fact(
                open_only, Annotated[bool, DataClass.TXN_TYPE]
            ),
            "limit": classified_value(
                limit, contract_type=Annotated[int, DataClass.AGGREGATE]
            ),
            "cursor": facts["next_cursor"],
        })
        action_facts.append(
            encoded_value(
                envelope.actions[-1], continuation, _investment_metadata_action
            )
        )
    facts["actions"] = sequence_value(action_facts)
    if envelope.summary.period is not None:
        facts["summary.period"] = encoded_value(
            envelope.summary.period, mapping_value(dates), _investment_metadata_period
        )
    if envelope.summary.degraded_reason is not None:
        warnings = classified_value(warning_source, contract_type=warning_contract)
        facts["summary.degraded_reason"] = encoded_value(
            envelope.summary.degraded_reason, warnings, _investment_metadata_warning
        )
    return facts


def _investment_coarse_envelope(
    data: InvestmentsCoarsePayload,
    *,
    total_count: int,
    next_cursor: str | None,
    period: str | None,
    actions: list[str],
    degraded_reason: str | None = None,
) -> ResponseEnvelope[InvestmentsCoarsePayload]:
    """Build a runtime-classified investment envelope."""
    return build_classified_envelope(
        data,
        total_count=total_count,
        returned_count=len(data.rows),
        next_cursor=next_cursor,
        period=period,
        actions=actions,
        degraded=degraded_reason is not None,
        degraded_reason=degraded_reason,
        has_more=next_cursor is not None,
    )


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
def investments_coarse(
    view: Literal["events", "holdings", "lots", "gains", "securities"] = "holdings",
    account: str | None = None,
    security: str | None = None,
    start: _date | None = None,
    end: _date | None = None,
    open_only: StrictBool | None = None,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[InvestmentsCoarsePayload]:
    """Return one paginated investment projection selected by a closed view."""
    if view not in ("events", "gains") and (start is not None or end is not None):
        raise UserError(
            "start and end are only valid for investment events and gains.",
            code=error_codes.INVESTMENT_DATES_NOT_ALLOWED,
        )
    if view != "lots" and open_only is not None:
        raise UserError(
            "open_only is only valid for investment lots.",
            code=error_codes.INVESTMENT_OPEN_ONLY_NOT_ALLOWED,
        )
    if view == "securities" and account is not None:
        raise UserError(
            "account is not valid for the securities catalog.",
            code=error_codes.INVESTMENT_ACCOUNT_NOT_ALLOWED,
        )
    if start is not None and end is not None and start > end:
        raise UserError(
            "Investment start must not be after end.",
            code=error_codes.INVESTMENT_DATE_RANGE_INVALID,
        )

    filters: dict[str, object] = {
        "account": account.casefold().strip() if account is not None else None,
        "end": end.isoformat() if end is not None else None,
        "open_only": (True if view == "lots" and open_only is None else open_only),
        "security": security.casefold().strip() if security is not None else None,
        "start": start.isoformat() if start is not None else None,
    }
    position = _investment_position(cursor, view=view, filters=filters)

    with get_database(read_only=True) as db:
        service = InvestmentService(db)
        account_id = (
            AccountService(db).resolve_account(account) if account is not None else None
        )
        security_id = (
            _resolve_coarse_security(security, _coarse_security_candidates(service))
            if security is not None
            else None
        )

        # One reason across every view that can carry it. Holdings, lots and
        # gains all derive from the ledger a source overlap corrupts, so all
        # three degrade; events and securities describe the ledger and the
        # catalog rather than a figure computed from them, and leave it None.
        degraded_reason: str | None = None
        if view == "events":
            result = service.list_events(
                account_ref=account_id,
                security_ref=security_id,
                date_from=start,
                date_to=end,
            )
            all_rows = InvestmentEventsPayload.from_result(result)
        elif view == "holdings":
            holdings_result = service.holdings(
                account_ref=account_id,
                security_ref=security_id,
            )
            degraded_reason = holdings_result.degraded_reason
            all_rows = InvestmentHoldingsPayload.from_result(holdings_result)
        elif view == "lots":
            lots_result = service.lots(
                account_ref=account_id,
                security_ref=security_id,
                open_only=True if open_only is None else bool(open_only),
            )
            degraded_reason = lots_result.degraded_reason
            all_rows = InvestmentLotsPayload.from_result(lots_result)
        elif view == "gains":
            gains_result = service.gains(
                account_ref=account_id,
                security_ref=security_id,
                date_from=start,
                date_to=end,
            )
            degraded_reason = gains_result.degraded_reason
            all_rows = InvestmentGainsPayload.from_result(gains_result)
        else:
            result = service.list_securities()
            all_rows = InvestmentSecuritiesPayload.from_result(result)
            filtered_rows = (
                [row for row in all_rows.rows if row.security_id == security_id]
                if security_id is not None
                else all_rows.rows
            )
            all_rows = InvestmentSecuritiesPayload(
                rows=filtered_rows,
                warnings=all_rows.warnings,
            )
        page, next_cursor, total_count = _investment_page(
            cast(list[Any], all_rows.rows),
            view=view,
            filters=filters,
            limit=limit,
            position=position,
        )
        if view == "events":
            data: InvestmentsCoarsePayload = InvestmentsEventsView(
                rows=page,
                warnings=all_rows.warnings,
            )
        elif view == "holdings":
            holdings = cast(InvestmentHoldingsPayload, all_rows)
            data = InvestmentsHoldingsView(
                rows=page,
                warnings=holdings.warnings,
                max_days_since_observed=holdings.max_days_since_observed,
                total_market_value=holdings.total_market_value,
                total_market_value_currency=holdings.total_market_value_currency,
                market_value_by_currency=holdings.market_value_by_currency,
                applied_rates=holdings.applied_rates,
            )
        elif view == "lots":
            data = InvestmentsLotsView(
                rows=page,
                warnings=all_rows.warnings,
            )
        elif view == "gains":
            data = InvestmentsGainsView(
                rows=page,
                warnings=all_rows.warnings,
            )
        else:
            data = InvestmentsSecuritiesView(
                rows=page,
                warnings=all_rows.warnings,
            )

    envelope = _investment_coarse_envelope(
        data,
        total_count=total_count,
        next_cursor=next_cursor,
        period=_investment_period(start, end),
        degraded_reason=degraded_reason,
        actions=_investment_actions(
            view,
            account=account,
            security=security,
            start=start,
            end=end,
            open_only=open_only,
            limit=limit,
            next_cursor=next_cursor,
            degraded_reason=degraded_reason,
        ),
    )

    try:
        envelope.metadata_disclosures = _investment_metadata(
            envelope,
            view=view,
            filters=filters,
            account=account,
            security=security,
            start=start,
            end=end,
            open_only=open_only,
            limit=limit,
            warning_source=all_rows.warnings,
            warning_contract=get_type_hints(type(all_rows), include_extras=True)[
                "warnings"
            ],
            source_keys=frozenset(
                _investment_row_key(view, row) for row in all_rows.rows
            ),
        )
    except PrivacyContractError:
        # Preserve local output when future metadata has no reviewed provenance;
        # the remote envelope boundary will refuse its missing facts.
        pass
    return envelope


def register_investment_coarse_reads(mcp: FastMCP) -> None:
    """Register the standard investment read."""
    register(
        mcp,
        investments_coarse,
        "investments",
        # 896 of the 900-character budget. The unreconciled sentence names all
        # three degrading views: an agent that learns only at call time which
        # views can degrade has already chosen the wrong one, and a
        # realized-gain figure is the last place to find that out.
        "Return investment events, holdings, tax lots (open or all), realized "
        "gains, or securities. Amounts use the ledger sign convention; currency "
        "is summary.display_currency except holdings rows (own "
        "currency_code). Holdings valuation_status: valued, carried_forward, "
        "unpriced, withheld (wrong share count or currency); the last two null "
        "market_value/unrealized_gain (never zero), counted in data.warnings. "
        "reconciliation_status=unreconciled: one account, two source ledgers; "
        "holdings, lots and gains double-count (summary.degraded_reason). "
        "Never sum market_value across rows: read data.total_market_value in "
        "data.total_market_value_currency — mixed currencies price into home at "
        "each position's close, both null with no covering rate; "
        "data.market_value_by_currency gives the original-unit split and "
        "data.applied_rates names each rate. "
        "data.max_days_since_observed is the stalest close behind a figure.",
        privacy_actor="investments",
    )


# ─── Registration ──────────────────────────────────────────────────────────


def register_investments_tools(mcp: FastMCP) -> None:
    """Register the standard investment read and write boundaries."""
    register_investment_coarse_reads(mcp)
    register(
        mcp,
        investments_record,
        "investments_record",
        "Record investment ledger events as one validated batch. Quantity and "
        "cash signs follow the investment event convention. Rebuilds once and returns "
        "usable Golden IDs; a saved-batch rebuild failure must be retried as refresh.",
    )
    register(
        mcp,
        investments_securities_set,
        "investments_securities_set",
        "Create or update securities in app.securities by stable ID or ticker. "
        "Call again with prior values to revert.",
    )
    register(
        mcp,
        investments_lots_select,
        "investments_lots_select",
        "Select specific acquisition lots for one disposal. Requires the "
        "security to resolve to 'specific' cost basis. Writes "
        "app.lot_selections; replace the selection to revert.",
    )
