# tests/moneybin/test_mcp/test_investments_tools.py
"""Tests for investments.* MCP tools (Task 16).

Read tools query core.* investment tables/views, which are SQLMesh-managed
in production; ``create_core_dim_stub_views`` materializes them with the
real column shapes for unit tests — the same helper
``tests/moneybin/test_services/test_investment_service.py`` uses (the
service these tools wrap). Seeding goes directly into those core tables
(per the Task-16 brief) rather than through the SQLMesh transform, since the
transform's correctness is covered by ``test_investment_models_transform.py``
and the engine unit tests — this module is testing the MCP tool boundary
(envelope shape, derived sensitivity, warnings, error classification), not
the transform.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal, NamedTuple
from unittest.mock import patch

import pytest
from fastmcp import FastMCP

from moneybin.database import get_database
from moneybin.mcp.tools.investments import (
    investments,
    investments_lots_select,
    investments_record,
    investments_securities_set,
    register_investments_tools,
)
from moneybin.privacy.payloads.investments import (
    InvestmentEventRow,
    InvestmentEventsPayload,
    InvestmentGainRow,
    InvestmentHoldingRow,
    InvestmentLotRow,
    InvestmentSecuritiesPayload,
    InvestmentSecurityRow,
)
from moneybin.protocol.pagination import NEXT_PAGE_ACTION, encode_keyset_cursor
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.services.investment_service import (
    GainsResult,
    HoldingsResult,
    InvestmentService,
    LotsResult,
)
from tests.moneybin.db_helpers import create_core_dim_stub_views
from tests.moneybin.test_investments.comparison_helpers import seed_account_metadata

pytestmark = pytest.mark.usefixtures("mcp_db")

_ACCOUNT = "ACC001"


def _seed_investment_core() -> None:
    """Materialize the SQLMesh-managed investment core.* stubs for this test's DB."""
    with get_database(read_only=False) as db:
        create_core_dim_stub_views(db)
        seed_account_metadata(db, _ACCOUNT, currency="USD")


def _add_security(**kwargs: object) -> str:
    """Insert one security via the real repo; return its (possibly minted) id."""
    defaults: dict[str, object] = {
        "security_id": None,
        "name": "Apple Inc.",
        "security_type": "equity",
        "ticker": "AAPL",
        "actor": "test",
    }
    defaults.update(kwargs)
    with get_database(read_only=False) as db:
        event = SecuritiesRepo(db).upsert(**defaults)  # type: ignore[arg-type]
    assert event.target_id is not None
    return event.target_id


def _insert_event(
    *,
    investment_transaction_id: str,
    account_id: str = _ACCOUNT,
    security_id: str | None,
    trade_date: date = date(2024, 1, 15),
    type_: str = "buy",
    quantity: Decimal | None = Decimal("10"),
    amount: Decimal | None = Decimal("-1500.00"),
    source_type: str = "manual",
) -> None:
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity, amount, currency_code, source_type)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'USD', ?)
            """,  # test fixture insert, static SQL
            [
                investment_transaction_id,
                account_id,
                security_id,
                trade_date,
                type_,
                quantity,
                amount,
                source_type,
            ],
        )


def _count_raw_investment_rows() -> int:
    """Count rows in raw.manual_investment_transactions (the record write target)."""
    with get_database(read_only=True) as db:
        row = db.execute(
            "SELECT COUNT(*) FROM raw.manual_investment_transactions"
        ).fetchone()
    assert row is not None
    return int(row[0])


InvestmentView = Literal["events", "holdings", "lots", "gains", "securities"]


def _investment_result(
    view: InvestmentView,
    ids: list[str],
) -> (
    InvestmentEventsPayload
    | HoldingsResult
    | LotsResult
    | GainsResult
    | InvestmentSecuritiesPayload
):
    """Build minimal service rows whose immutable pagination keys use ``ids``."""
    if view == "events":
        return InvestmentEventsPayload(
            rows=[
                InvestmentEventRow(
                    investment_transaction_id=row_id,
                    account_id=_ACCOUNT,
                    security_id=None,
                    ticker=None,
                    security_name=None,
                    exchange=None,
                    ticker_shared=False,
                    trade_date=date(2024, 1, 15),
                    settlement_date=None,
                    original_acquisition_date=None,
                    type="buy",
                    subtype=None,
                    event_group_id=None,
                    quantity=Decimal("1"),
                    price=Decimal("1"),
                    amount=Decimal("-1"),
                    fees=None,
                    currency_code="USD",
                    description=None,
                )
                for row_id in ids
            ],
            warnings=[],
        )
    if view == "holdings":
        return HoldingsResult(
            rows=[
                InvestmentHoldingRow(
                    account_id=row_id,
                    security_id="security",
                    ticker=None,
                    security_name=None,
                    exchange=None,
                    ticker_shared=False,
                    quantity=Decimal("1"),
                    cost_basis=Decimal("1"),
                    average_cost=Decimal("1"),
                    reconciliation_status="reconciled",
                    currency_code="USD",
                    market_value=None,
                    unrealized_gain=None,
                    price_date=None,
                    price_source=None,
                    days_since_observed=None,
                    valuation_status="unpriced",
                )
                for row_id in ids
            ],
            warnings=[],
        )
    if view == "lots":
        return LotsResult(
            rows=[
                InvestmentLotRow(
                    lot_id=row_id,
                    account_id=_ACCOUNT,
                    security_id="security",
                    ticker=None,
                    security_name=None,
                    exchange=None,
                    ticker_shared=False,
                    acquisition_date=date(2024, 1, 15),
                    acquisition_type="buy",
                    original_quantity=Decimal("1"),
                    remaining_quantity=Decimal("1"),
                    cost_basis_total=Decimal("1"),
                    cost_basis_remaining=Decimal("1"),
                    cost_basis_method="fifo",
                    reconciliation_status="reconciled",
                    currency_code="USD",
                    is_open=True,
                    basis_incomplete=False,
                )
                for row_id in ids
            ],
            warnings=[],
        )
    if view == "gains":
        return GainsResult(
            rows=[
                InvestmentGainRow(
                    realized_gain_id=row_id,
                    account_id=_ACCOUNT,
                    security_id="security",
                    ticker=None,
                    security_name=None,
                    exchange=None,
                    ticker_shared=False,
                    disposal_txn_id=f"disposal-{row_id}",
                    lot_id=f"lot-{row_id}",
                    quantity=Decimal("1"),
                    acquisition_date=date(2024, 1, 1),
                    disposal_date=date(2024, 1, 15),
                    proceeds=Decimal("2"),
                    cost_basis=Decimal("1"),
                    gain_loss=Decimal("1"),
                    term="short",
                    cost_basis_method="fifo",
                    basis_incomplete=False,
                    reconciliation_status="reconciled",
                    currency_code="USD",
                )
                for row_id in ids
            ],
            warnings=[],
        )
    return InvestmentSecuritiesPayload(
        rows=[
            InvestmentSecurityRow(
                security_id=row_id,
                name=row_id,
                security_type="equity",
                ticker=None,
                exchange=None,
                cusip=None,
                isin=None,
                figi=None,
                coingecko_id=None,
                is_cash_equivalent=False,
                currency_code="USD",
            )
            for row_id in ids
        ],
        warnings=[],
    )


def _investment_method(view: InvestmentView) -> str:
    """Return the service method backing one coarse investment view."""
    return {
        "events": "list_events",
        "holdings": "holdings",
        "lots": "lots",
        "gains": "gains",
        "securities": "list_securities",
    }[view]


def _investment_row_id(view: InvestmentView, row: object) -> str:
    """Read the stable pagination id from one surfaced investment row."""
    attribute = {
        "events": "investment_transaction_id",
        "holdings": "account_id",
        "lots": "lot_id",
        "gains": "realized_gain_id",
        "securities": "security_id",
    }[view]
    return str(getattr(row, attribute))


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------


class TestRegistration:
    """Verify all investments tools are registered with the FastMCP server."""

    @pytest.mark.unit
    async def test_all_investments_tools_registered(self) -> None:
        srv = FastMCP("test")
        register_investments_tools(srv)
        names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
        assert names == {
            "investments",
            "investments_record",
            "investments_securities_set",
            "investments_lots_select",
        }


# ---------------------------------------------------------------------------
# Read tools
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "view",
    ["events", "holdings", "lots", "gains", "securities"],
)
async def test_investment_coarse_views_are_typed(
    view: str,
    mcp_db: Path,
) -> None:
    _seed_investment_core()

    response = await investments(view=view)  # pyright: ignore[reportArgumentType]

    assert response.data.kind == view


@pytest.mark.parametrize(
    ("view", "arguments", "code"),
    [
        (
            "holdings",
            {"start": date(2024, 1, 1)},
            "investment_dates_not_allowed",
        ),
        ("lots", {"end": date(2024, 12, 31)}, "investment_dates_not_allowed"),
        ("events", {"open_only": False}, "investment_open_only_not_allowed"),
        ("securities", {"account": _ACCOUNT}, "investment_account_not_allowed"),
    ],
)
async def test_investment_coarse_rejects_unused_arguments(
    view: str,
    arguments: dict[str, object],
    code: str,
    mcp_db: Path,
) -> None:
    _seed_investment_core()

    response = await investments(  # pyright: ignore[reportArgumentType]
        view=view,
        **arguments,
    )

    assert response.error is not None
    assert response.error.code == code


async def test_investment_coarse_paginates_with_exact_counts(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    sec = _add_security()
    _insert_event(investment_transaction_id="evt_1", security_id=sec)
    _insert_event(
        investment_transaction_id="evt_2",
        security_id=sec,
        trade_date=date(2024, 1, 15),
    )

    first = await investments(
        view="events",
        account=_ACCOUNT,
        security="AAPL",
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        limit=1,
    )
    second = await investments(
        view="events",
        account=_ACCOUNT,
        security="AAPL",
        start=date(2024, 1, 1),
        end=date(2024, 12, 31),
        limit=1,
        cursor=first.next_cursor,
    )

    assert first.summary.total_count == 2
    assert first.summary.returned_count == 1
    assert first.summary.has_more is True
    assert first.next_cursor is not None
    assert second.summary.total_count == 2
    assert second.summary.returned_count == 1
    assert second.summary.has_more is False
    assert second.next_cursor is None
    assert [
        first.data.rows[0].investment_transaction_id,
        second.data.rows[0].investment_transaction_id,
    ] == ["evt_1", "evt_2"]
    assert first.actions[-1] == NEXT_PAGE_ACTION
    assert NEXT_PAGE_ACTION not in second.actions


@pytest.mark.parametrize(
    "view",
    ["events", "holdings", "lots", "gains", "securities"],
)
async def test_investment_continuation_survives_first_page_removal(
    view: InvestmentView,
) -> None:
    with patch.object(
        InvestmentService,
        _investment_method(view),
        side_effect=[
            _investment_result(view, ["item-b", "item-c"]),
            _investment_result(view, ["item-c"]),
        ],
    ):
        first = await investments(view=view, limit=1)
        second = await investments(
            view=view,
            limit=1,
            cursor=first.next_cursor,
        )

    assert [
        _investment_row_id(view, first.data.rows[0]),
        _investment_row_id(view, second.data.rows[0]),
    ] == ["item-b", "item-c"]
    assert first.summary.total_count == 2
    assert second.summary.total_count == 2
    assert second.next_cursor is None


@pytest.mark.parametrize(
    "view",
    ["events", "holdings", "lots", "gains", "securities"],
)
async def test_investment_continuation_excludes_prepended_row(
    view: InvestmentView,
) -> None:
    with patch.object(
        InvestmentService,
        _investment_method(view),
        side_effect=[
            _investment_result(view, ["item-b", "item-c"]),
            _investment_result(view, ["item-a", "item-b", "item-c"]),
        ],
    ):
        first = await investments(view=view, limit=1)
        second = await investments(
            view=view,
            limit=1,
            cursor=first.next_cursor,
        )

    assert [
        _investment_row_id(view, first.data.rows[0]),
        _investment_row_id(view, second.data.rows[0]),
    ] == ["item-b", "item-c"]
    assert first.summary.total_count == 2
    assert second.summary.total_count == 2
    assert second.next_cursor is None


@pytest.mark.parametrize(
    "view",
    ["events", "holdings", "lots", "gains", "securities"],
)
async def test_investment_continuation_excludes_appended_row(
    view: InvestmentView,
) -> None:
    with patch.object(
        InvestmentService,
        _investment_method(view),
        side_effect=[
            _investment_result(view, ["item-b", "item-c"]),
            _investment_result(view, ["item-b", "item-c", "item-z"]),
        ],
    ):
        first = await investments(view=view, limit=1)
        second = await investments(
            view=view,
            limit=1,
            cursor=first.next_cursor,
        )

    assert [
        _investment_row_id(view, first.data.rows[0]),
        _investment_row_id(view, second.data.rows[0]),
    ] == ["item-b", "item-c"]
    assert second.summary.total_count == 2
    assert second.next_cursor is None


@pytest.mark.parametrize(
    "view",
    ["events", "holdings", "lots", "gains", "securities"],
)
async def test_investment_rejects_typed_key_shape_before_reading_live_rows(
    view: InvestmentView,
) -> None:
    invalid_key = (1, 2) if view == "holdings" else (1,)
    cursor = encode_keyset_cursor(
        namespace="investments",
        scope={
            "account": None,
            "end": None,
            "open_only": True if view == "lots" else None,
            "security": None,
            "start": None,
            "view": view,
        },
        snapshot=invalid_key,
        after=invalid_key,
        total=2,
    )

    with patch.object(InvestmentService, _investment_method(view)) as read:
        response = await investments(view=view, cursor=cursor)

    assert response.error is not None
    assert response.error.code == "investment_cursor_invalid"
    read.assert_not_called()


async def test_investment_rejects_cursor_after_beyond_high_water() -> None:
    cursor = encode_keyset_cursor(
        namespace="investments",
        scope={
            "account": None,
            "end": None,
            "open_only": None,
            "security": None,
            "start": None,
            "view": "events",
        },
        snapshot=("item-b",),
        after=("item-c",),
        total=2,
    )

    with patch.object(InvestmentService, _investment_method("events")) as read:
        response = await investments(view="events", cursor=cursor)

    assert response.error is not None
    assert response.error.code == "investment_cursor_invalid"
    read.assert_not_called()


async def test_investment_coarse_cursor_is_bound_to_filters(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    sec = _add_security()
    _insert_event(investment_transaction_id="evt_1", security_id=sec)
    _insert_event(
        investment_transaction_id="evt_2",
        security_id=sec,
        trade_date=date(2024, 1, 16),
    )
    first = await investments(view="events", limit=1)

    response = await investments(
        view="events",
        start=date(2024, 1, 16),
        limit=1,
        cursor=first.next_cursor,
    )

    assert response.error is not None
    assert response.error.code == "investment_cursor_invalid"


async def test_investment_cursor_is_validated_before_reference_data_access() -> None:
    cursor = encode_keyset_cursor(
        namespace="investments",
        scope={
            "account": "checking",
            "end": None,
            "open_only": None,
            "security": None,
            "start": None,
            "view": "holdings",
        },
        snapshot=(1, 2),
        after=(1, 2),
        total=2,
    )

    with patch(
        "moneybin.mcp.tools.investments.get_database",
        side_effect=AssertionError("reference data accessed"),
    ):
        response = await investments(
            view="holdings",
            account="CHECKING",
            cursor=cursor,
        )

    assert response.error is not None
    assert response.error.code == "investment_cursor_invalid"


async def test_investment_coarse_cursor_is_bound_to_view(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    sec = _add_security()
    _insert_event(investment_transaction_id="evt_1", security_id=sec)
    _insert_event(
        investment_transaction_id="evt_2",
        security_id=sec,
        trade_date=date(2024, 1, 16),
    )
    first = await investments(view="events", limit=1)

    response = await investments(
        view="gains",
        limit=1,
        cursor=first.next_cursor,
    )

    assert response.error is not None
    assert response.error.code == "investment_cursor_invalid"


async def test_investment_lots_open_only_matches_the_cli_selector(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    sec = _add_security()
    with get_database(read_only=False) as db:
        db.executemany(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES (?, ?, ?, '2024-01-15', 'buy', 10, ?, 1500, ?, 'fifo',
                    'USD', ?, FALSE)
            """,
            [
                ["lot_open", _ACCOUNT, sec, Decimal("10"), Decimal("1500"), True],
                ["lot_closed", _ACCOUNT, sec, Decimal("0"), Decimal("0"), False],
            ],
        )

    open_lots = await investments(view="lots", open_only=True)
    all_lots = await investments(view="lots", open_only=False, limit=1)

    assert [row.lot_id for row in open_lots.data.rows] == ["lot_open"]
    assert all_lots.summary.total_count == 2
    assert all_lots.next_cursor is not None

    reused = await investments(
        view="lots",
        open_only=True,
        limit=1,
        cursor=all_lots.next_cursor,
    )
    assert reused.error is not None
    assert reused.error.code == "investment_cursor_invalid"


async def test_lots_view_degrades_on_an_unreconciled_lot(mcp_db: Path) -> None:
    """An unreconciled lot publishes its figures, marked per row and on the envelope."""
    _seed_investment_core()
    sec = _add_security()
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 reconciliation_status, currency_code, is_open, basis_incomplete)
            VALUES ('lot_open', ?, ?, '2024-01-15', 'buy', 10, 10, 1500, 1500,
                    'fifo', 'unreconciled', 'USD', TRUE, FALSE)
            """,  # test fixture insert, static SQL
            [_ACCOUNT, sec],
        )

    response = await investments(view="lots")

    assert response.data.rows[0].reconciliation_status == "unreconciled"
    assert response.data.rows[0].cost_basis_remaining == Decimal("1500")
    assert response.summary.degraded is True
    assert response.summary.degraded_reason is not None
    # The same leading token the holdings path uses, so one vocabulary covers
    # every investment view an agent may branch on.
    assert response.summary.degraded_reason.startswith("investment_source_overlap:")


async def test_gains_view_degrades_on_an_unreconciled_gain(mcp_db: Path) -> None:
    """Realized gains double-count for the same reason, on the tax surface."""
    _seed_investment_core()
    sec = _add_security()
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, reconciliation_status, currency_code)
            VALUES ('gain_1', ?, ?, 'sell_1', 'lot_1', 5, '2024-01-01',
                    '2024-06-12', 950.00, 750.00, 200.00, 'long', 'fifo',
                    FALSE, 'unreconciled', 'USD')
            """,  # test fixture insert, static SQL
            [_ACCOUNT, sec],
        )

    response = await investments(view="gains")

    assert response.data.rows[0].reconciliation_status == "unreconciled"
    assert response.data.rows[0].gain_loss == Decimal("200.00")
    assert response.summary.degraded is True
    assert response.summary.degraded_reason is not None
    assert response.summary.degraded_reason.startswith("investment_source_overlap:")


async def test_gains_filter_by_term(mcp_db: Path) -> None:
    _seed_investment_core()
    sec = _add_security()
    with get_database(read_only=False) as db:
        for gain_id, term in (("gain_1", "long"), ("gain_2", "short")):
            db.execute(
                """
                INSERT INTO core.fct_realized_gains
                    (realized_gain_id, account_id, security_id, disposal_txn_id,
                     lot_id, quantity, acquisition_date, disposal_date, proceeds,
                     cost_basis, gain_loss, term, cost_basis_method,
                     basis_incomplete, currency_code)
                VALUES (?, ?, ?, 'sell_1', 'lot_1', 5, '2024-01-01',
                        '2024-06-12', 950.00, 750.00, 200.00, ?, 'fifo',
                        FALSE, 'USD')
                """,  # test fixture insert, static SQL
                [gain_id, _ACCOUNT, sec, term],
            )

    response = await investments(view="gains", term="short")

    assert [row.realized_gain_id for row in response.data.rows] == ["gain_2"]


async def test_events_filter_by_type(mcp_db: Path) -> None:
    _seed_investment_core()
    with get_database(read_only=False) as db:
        for event_id, type_ in (("e1", "deposit"), ("e2", "fee")):
            db.execute(
                """
                INSERT INTO core.fct_investment_transactions
                    (investment_transaction_id, account_id, type, trade_date,
                     amount, currency_code)
                VALUES (?, ?, ?, '2024-01-15', 1, 'USD')
                """,  # test fixture insert, static SQL
                [event_id, _ACCOUNT, type_],
            )

    response = await investments(view="events", type="fee")

    assert [row.investment_transaction_id for row in response.data.rows] == ["e2"]


@pytest.mark.parametrize(
    ("arguments", "code"),
    [
        ({"view": "holdings", "type": "buy"}, "investment_type_not_allowed"),
        ({"view": "events", "term": "long"}, "investment_term_not_allowed"),
        ({"view": "events", "type": "junk"}, "infra_invalid_input"),
    ],
)
async def test_type_and_term_belong_to_one_view(
    mcp_db: Path, arguments: dict[str, Any], code: str
) -> None:
    _seed_investment_core()

    response = (await investments(**arguments)).to_dict()

    assert response["error"]["code"] == code


async def test_degraded_holdings_caveats_the_views_it_points_at(
    mcp_db: Path,
) -> None:
    """The holdings hand-off to lots and gains carries the same caveat.

    While the overlap stands those views carry the same double-count, so the
    recommendation has to say so where the agent reads it.
    """
    _seed_investment_core()
    sec = _add_security()
    _replace_holdings_view([
        _Holding(
            _ACCOUNT,
            sec,
            market_value="1200.00",
            valuation_status="valued",
            reconciliation_status="unreconciled",
        )
    ])

    response = await investments(view="holdings")

    pointers = [
        a for a in response.actions if "view='lots'" in a or "view='gains'" in a
    ]
    assert len(pointers) == 2
    assert all("investment_source_overlap" in a for a in pointers)


async def test_undegraded_holdings_points_at_the_views_plainly(
    mcp_db: Path,
) -> None:
    """The caveat is the exception, not a permanent hedge on every read."""
    _seed_investment_core()
    sec = _add_security()
    _replace_holdings_view([_Holding(_ACCOUNT, sec, valuation_status="unpriced")])

    response = await investments(view="holdings")

    assert response.actions[:2] == [
        "Use investments(view='lots') for per-lot basis",
        "Use investments(view='gains') for realized gain/loss",
    ]


async def test_investment_coarse_returns_sanitized_ambiguity(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    _add_security(security_id="sec_a", name="Shared Fund", ticker=None)
    _add_security(security_id="sec_b", name="Shared Fund", ticker=None)

    response = await investments(
        view="events",
        security="Shared Fund",
    )

    assert response.error is not None
    assert response.error.code == "entity_reference_ambiguous"
    assert response.error.details == {"candidate_ids": ["sec_a", "sec_b"]}
    assert "Shared Fund" not in response.error.message


async def test_investment_coarse_binds_resolved_security_id(
    mcp_db: Path,
) -> None:
    _seed_investment_core()
    sec = _add_security(security_id="sec_1", name="Indexed Fund", ticker="IDX")
    _insert_event(investment_transaction_id="evt_1", security_id=sec)

    response = await investments(view="events", security="Indexed   Fund")

    assert response.error is None
    assert [row.investment_transaction_id for row in response.data.rows] == ["evt_1"]


async def test_the_securities_catalog_is_low_sensitivity(mcp_db: Path) -> None:
    """The catalog holds no balance or amount fields."""
    _seed_investment_core()
    _add_security(name="Apple Inc.", ticker="AAPL", security_type="equity")

    response = await investments(view="securities")

    assert response.summary.sensitivity == "low"
    assert len(response.data.rows) == 1


# ---------------------------------------------------------------------------
# Write tools
# ---------------------------------------------------------------------------


class TestInvestmentsRecord:
    """Tests for the investments_record MCP tool (batch event recording)."""

    @pytest.mark.unit
    async def test_caller_group_is_rejected_without_a_partial_write(self) -> None:
        _seed_investment_core()
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "type": "deposit",
                    "date": "2026-01-01",
                    "amount": "10",
                    "event_group_id": "caller-group",
                }
            ]
        )
        assert result.to_dict()["status"] == "error"
        with get_database(read_only=True) as db:
            assert db.execute(
                "SELECT COUNT(*) FROM raw.manual_investment_transactions"
            ).fetchone() == (0,)

    @pytest.mark.unit
    async def test_records_single_buy_event(self, mcp_db: Path) -> None:
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "-1504.95",
                    "fees": "4.95",
                }
            ]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "ok"
        # InvestmentRecordPayload carries only RECORD_ID + AGGREGATE fields -> LOW.
        assert parsed["summary"]["sensitivity"] == "low"
        ids = parsed["data"]["investment_transaction_ids"]
        assert len(ids) == 1
        assert parsed["data"]["error_details"] == []
        with get_database(read_only=True) as db:
            assert db.execute(
                """SELECT account_id, security_id, type
                FROM core.fct_investment_transactions
                WHERE investment_transaction_id = ?""",
                ids,
            ).fetchall() == [(_ACCOUNT, "sec_1", "buy")]
            raw_ids = {
                row[0]
                for row in db.execute(
                    "SELECT investment_transaction_id FROM raw.manual_investment_transactions"
                ).fetchall()
            }
            assert set(ids).isdisjoint(raw_ids)

    @pytest.mark.unit
    async def test_omitted_currency_is_stored_as_unknown(self, mcp_db: Path) -> None:
        """No `currency` key writes NULL, for core to inherit the account's onto.

        Substituting `"USD"` here denominates a EUR account's event in dollars
        before `core.fct_investment_transactions` can inherit the account's own
        currency (multi-currency.md Requirement 3).
        """
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "amount": "-1500.00",
                }
            ]
        )
        assert result.to_dict()["status"] == "ok"
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT currency_code FROM raw.manual_investment_transactions"
            ).fetchall()
        assert rows == [(None,)]

    @pytest.mark.unit
    async def test_blank_currency_is_stored_as_unknown(self, mcp_db: Path) -> None:
        """`"currency": ""` means "not specified", not a currency named `''`.

        An empty string is neither inheritable nor the documented unknown state:
        `COALESCE` only replaces NULL, so a stored `''` silently defeats the
        account inheritance and no check tests for it. `sync_models.py` records
        the same `''`-vs-code mismatch as a live valuation-join failure.
        """
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "amount": "-1500.00",
                    "currency": "   ",
                }
            ]
        )
        assert result.to_dict()["status"] == "ok"
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT currency_code FROM raw.manual_investment_transactions"
            ).fetchall()
        assert rows == [(None,)]

    @pytest.mark.unit
    async def test_supplied_currency_is_stored_verbatim(self, mcp_db: Path) -> None:
        """A caller-supplied `currency` still wins over inheritance."""
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "amount": "-1500.00",
                    "currency": "EUR",
                }
            ]
        )
        assert result.to_dict()["status"] == "ok"
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT currency_code FROM raw.manual_investment_transactions"
            ).fetchall()
        assert rows == [("EUR",)]

    @pytest.mark.unit
    async def test_reinvest_expands_to_two_rows(self, mcp_db: Path) -> None:
        _seed_investment_core()
        _add_security(security_id="sec_1", name="Vanguard", ticker="VTSAX")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "VTSAX",
                    "type": "reinvest",
                    "date": "2024-03-20",
                    "quantity": "1.5",
                    "price": "100.00",
                    "amount": "-150.00",
                }
            ]
        )
        parsed = result.to_dict()
        ids = parsed["data"]["investment_transaction_ids"]
        assert len(ids) == 2
        with get_database(read_only=True) as db:
            assert db.execute(
                """SELECT type FROM core.fct_investment_transactions
                WHERE investment_transaction_id IN (?, ?) ORDER BY type""",
                ids,
            ).fetchall() == [("dividend",), ("reinvest",)]

    @pytest.mark.unit
    async def test_unresolved_security_is_soft_others_still_written(
        self, mcp_db: Path
    ) -> None:
        """Event 2's unknown security is a SOFT skip; events 1 & 3 are still written."""
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "-1500.00",
                },
                {
                    "account": _ACCOUNT,
                    "security": "NOPE-DOES-NOT-EXIST",
                    "type": "buy",
                    "date": "2024-01-16",
                    "quantity": "1",
                    "price": "1.00",
                    "amount": "-1.00",
                },
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-17",
                    "quantity": "2",
                    "price": "150.00",
                    "amount": "-300.00",
                },
            ]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "ok"
        # Events 1 & 3 written (both single-row buys); event 2 skipped.
        assert len(parsed["data"]["investment_transaction_ids"]) == 2
        assert _count_raw_investment_rows() == 2
        assert len(parsed["data"]["error_details"]) == 1
        assert parsed["data"]["error_details"][0]["index"] == "1"

    @pytest.mark.unit
    async def test_hard_error_mid_batch_writes_nothing(self, mcp_db: Path) -> None:
        """A sign violation on event 2 aborts the whole call with NOTHING written."""
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "-1500.00",
                },
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-16",
                    "quantity": "5",
                    "price": "150.00",
                    "amount": "750.00",  # wrong sign for a buy — HARD failure
                },
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-17",
                    "quantity": "2",
                    "price": "150.00",
                    "amount": "-300.00",
                },
            ]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_invalid_input"
        # Pre-pass caught event 2 before any write: event 1 must NOT have committed.
        assert _count_raw_investment_rows() == 0

    @pytest.mark.unit
    async def test_unknown_account_mid_batch_writes_nothing(self, mcp_db: Path) -> None:
        """An unresolved ACCOUNT on event 2 is HARD: whole call aborts, nothing written."""
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "-1500.00",
                },
                {
                    "account": "no-such-account",  # HARD: AccountNotFoundError
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-16",
                    "quantity": "5",
                    "price": "150.00",
                    "amount": "-750.00",
                },
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-17",
                    "quantity": "2",
                    "price": "150.00",
                    "amount": "-300.00",
                },
            ]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert _count_raw_investment_rows() == 0

    @pytest.mark.unit
    async def test_sign_violation_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "1504.95",  # wrong sign for a buy
                }
            ]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_invalid_input"

    @pytest.mark.unit
    async def test_missing_required_field_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        _seed_investment_core()
        result = await investments_record(events=[{"account": _ACCOUNT}])
        parsed = result.to_dict()
        assert parsed["status"] == "error"

    @pytest.mark.unit
    async def test_empty_events_returns_empty_payload(self, mcp_db: Path) -> None:
        result = await investments_record(events=[])
        parsed = result.to_dict()
        assert parsed["status"] == "ok"
        assert parsed["data"]["investment_transaction_ids"] == []

    @pytest.mark.unit
    async def test_infra_failure_mid_write_rolls_back_whole_batch(
        self, mcp_db: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Atomicity: an infra error AFTER the validation pre-pass, part-way
        # through the write, must roll the WHOLE batch back — otherwise the
        # tool's "nothing written / safe to retry" contract is violated and a
        # retry double-inserts the events that committed before the failure.
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        import moneybin.services.investment_service as svc_mod

        # Patch the canonical per-row gold-key function to raise mid-batch — the
        # injection point for a simulated infra failure inside the write transaction.
        real = svc_mod.gold_key_unmatched
        calls = {"n": 0}

        def _boom(
            source_type: str,
            source_origin: str,
            source_account_key: str,
            source_transaction_id: str,
        ) -> str:
            calls["n"] += 1
            if calls["n"] == 2:  # fail on the second row's insert
                raise RuntimeError("simulated infra failure mid-batch")
            return real(
                source_type,
                source_origin,
                source_account_key,
                source_transaction_id,
            )

        monkeypatch.setattr(svc_mod, "gold_key_unmatched", _boom)

        def _buy(day: str, amount: str) -> dict[str, object]:
            return {
                "account": _ACCOUNT,
                "security": "AAPL",
                "type": "buy",
                "date": day,
                "quantity": "10",
                "price": "150.00",
                "amount": amount,
            }

        try:
            result = await investments_record(
                events=[_buy("2024-01-15", "-1500.00"), _buy("2024-01-16", "-1600.00")]
            )
            assert result.to_dict()["status"] == "error"
        except RuntimeError:
            pass
        # The first event must NOT have committed on its own.
        assert _count_raw_investment_rows() == 0

    @pytest.mark.unit
    async def test_record_actions_offer_current_events_and_holdings(
        self, mcp_db: Path
    ) -> None:
        _seed_investment_core()
        _add_security(security_id="sec_1", ticker="AAPL")
        result = await investments_record(
            events=[
                {
                    "account": _ACCOUNT,
                    "security": "AAPL",
                    "type": "buy",
                    "date": "2024-01-15",
                    "quantity": "10",
                    "price": "150.00",
                    "amount": "-1500.00",
                }
            ]
        )
        assert result.to_dict()["status"] == "ok"
        assert result.to_dict()["actions"] == [
            "Use investments to view recorded events",
            "Use investments(view='holdings') to see updated positions",
        ]
        events = await investments(view="events", account=_ACCOUNT)
        assert events.error is None
        assert [
            row["investment_transaction_id"] for row in events.to_dict()["data"]["rows"]
        ] == result.to_dict()["data"]["investment_transaction_ids"]
        holdings = await investments(view="holdings", account=_ACCOUNT)
        assert holdings.error is None
        assert len(holdings.to_dict()["data"]["rows"]) == 1


class TestInvestmentsSecuritiesSet:
    """Tests for the investments_securities_set MCP tool (Shape 1b upsert)."""

    @pytest.mark.unit
    async def test_create_new_security(self, mcp_db: Path) -> None:
        result = await investments_securities_set(
            name="Apple Inc.", security_type="equity", ticker="AAPL"
        )
        parsed = result.to_dict()
        assert parsed["status"] == "ok"
        assert parsed["summary"]["sensitivity"] == "low"
        sid = parsed["data"]["security_id"]
        with get_database(read_only=True) as db:
            row = db.execute(
                "SELECT name, ticker FROM app.securities WHERE security_id = ?",
                [sid],
            ).fetchone()
        assert row == ("Apple Inc.", "AAPL")

    @pytest.mark.unit
    async def test_create_missing_required_fields_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        result = await investments_securities_set(name="Apple Inc.")
        assert result.to_dict()["status"] == "error"

    @pytest.mark.unit
    async def test_invalid_cost_basis_method_returns_clean_error_envelope(
        self, mcp_db: Path
    ) -> None:
        # Must surface as a clean UserError envelope, not a raw
        # duckdb.ConstraintException — the point of the hard-validation fix.
        result = await investments_securities_set(
            name="Apple Inc.", security_type="equity", cost_basis_method="lifo"
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert "lifo" in parsed["error"]["message"]

    @pytest.mark.unit
    async def test_invalid_security_type_returns_clean_error_envelope(
        self, mcp_db: Path
    ) -> None:
        result = await investments_securities_set(
            name="Apple Inc.", security_type="stock"
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert "stock" in parsed["error"]["message"]

    @pytest.mark.unit
    async def test_update_existing_security_preserves_unset_fields(
        self, mcp_db: Path
    ) -> None:
        sid = _add_security(
            security_id="sec_vt",
            name="Vanguard Total Stock Market",
            security_type="mutual_fund",
            ticker="VTSAX",
            cost_basis_method="fifo",
        )
        result = await investments_securities_set(
            security_id=sid, cost_basis_method="average"
        )
        parsed = result.to_dict()
        assert parsed["data"]["security_id"] == sid
        with get_database(read_only=True) as db:
            row = db.execute(
                "SELECT name, ticker, cost_basis_method FROM app.securities "
                "WHERE security_id = ?",
                [sid],
            ).fetchone()
        assert row == ("Vanguard Total Stock Market", "VTSAX", "average")

    @pytest.mark.unit
    async def test_average_on_equity_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        sid = _add_security(security_id="sec_eq", security_type="equity")
        result = await investments_securities_set(
            security_id=sid, cost_basis_method="average"
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_invalid_input"

    @pytest.mark.unit
    async def test_update_unknown_security_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        result = await investments_securities_set(
            security_id="does-not-exist", name="X"
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_not_found"

    @pytest.mark.unit
    async def test_update_rejects_security_type_change(self, mcp_db: Path) -> None:
        # security_type is immutable post-creation (docstring says so); the
        # update path must reject an attempt to change it, not silently drop
        # it while returning an "ok" envelope.
        sid = _add_security(
            security_id="sec_eq", name="Apple Inc.", security_type="equity"
        )
        result = await investments_securities_set(security_id=sid, security_type="bond")
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_invalid_input"
        with get_database(read_only=True) as db:
            row = db.execute(
                "SELECT security_type FROM app.securities WHERE security_id = ?",
                [sid],
            ).fetchone()
        assert row == ("equity",)


class TestInvestmentsLotsSelect:
    """Tests for the investments_lots_select MCP tool (Shape 1a state-set)."""

    def _seed_disposal_and_lots(
        self, cost_basis_method: str | None = "specific"
    ) -> None:
        """Seed one disposal + two lots; ``sec_1`` elects ``specific`` by default.

        Any other resolved method makes the tool refuse the write, so the
        election is the precondition every selection test here depends on.
        """
        _seed_investment_core()
        sec = _add_security(
            security_id="sec_1", ticker="AAPL", cost_basis_method=cost_basis_method
        )
        with get_database(read_only=False) as db:
            db.execute(
                """
                INSERT INTO core.fct_investment_transactions
                    (investment_transaction_id, account_id, security_id, trade_date,
                     type, quantity)
                VALUES ('sell_1', ?, ?, '2024-06-15', 'sell', -10)
                """,  # test fixture insert, static SQL
                [_ACCOUNT, sec],
            )
            db.executemany(
                """
                INSERT INTO core.fct_investment_lots
                    (lot_id, account_id, security_id, acquisition_date,
                     original_quantity, remaining_quantity)
                VALUES (?, ?, ?, '2024-01-10', ?, ?)
                """,  # test fixture insert, static SQL
                [
                    ["lot_a", _ACCOUNT, sec, Decimal("6"), Decimal("6")],
                    ["lot_b", _ACCOUNT, sec, Decimal("6"), Decimal("6")],
                ],
            )

    @pytest.mark.unit
    async def test_unreconciled_disposal_degrades_the_envelope(
        self, mcp_db: Path
    ) -> None:
        """The selection is written, and the response says a lot may be doubled."""
        self._seed_disposal_and_lots()
        with get_database(read_only=False) as db:
            db.execute(
                "UPDATE core.fct_investment_transactions "
                "SET reconciliation_status = 'unreconciled'"  # test fixture update
            )
        result = await investments_lots_select(
            disposal_txn_id="sell_1", selections=[{"lot_id": "lot_a", "quantity": "6"}]
        )
        assert result.summary.degraded is True
        assert result.summary.degraded_reason is not None
        assert result.summary.degraded_reason.startswith("investment_source_overlap:")
        assert len(result.data.selections) == 1

    @pytest.mark.unit
    async def test_reconciled_disposal_is_not_degraded(self, mcp_db: Path) -> None:
        self._seed_disposal_and_lots()
        with get_database(read_only=False) as db:
            db.execute(
                "UPDATE core.fct_investment_transactions "
                "SET reconciliation_status = 'reconciled'"  # test fixture update
            )
        result = await investments_lots_select(
            disposal_txn_id="sell_1", selections=[{"lot_id": "lot_a", "quantity": "6"}]
        )
        assert result.summary.degraded is False
        assert result.summary.degraded_reason is None

    @pytest.mark.unit
    async def test_sets_selection(self, mcp_db: Path) -> None:
        self._seed_disposal_and_lots()
        result = await investments_lots_select(
            disposal_txn_id="sell_1",
            selections=[
                {"lot_id": "lot_a", "quantity": "6"},
                {"lot_id": "lot_b", "quantity": "4"},
            ],
        )
        parsed = result.to_dict()
        assert parsed["summary"]["sensitivity"] == "high"
        assert len(parsed["data"]["selections"]) == 2
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT lot_id, quantity FROM app.lot_selections "
                "WHERE investment_transaction_id = 'sell_1' ORDER BY lot_id"
            ).fetchall()
        assert rows == [
            ("lot_a", Decimal("6.0000000000")),
            ("lot_b", Decimal("4.0000000000")),
        ]

    @pytest.mark.unit
    async def test_empty_selections_clears(self, mcp_db: Path) -> None:
        self._seed_disposal_and_lots()
        seeded = await investments_lots_select(
            disposal_txn_id="sell_1",
            selections=[{"lot_id": "lot_a", "quantity": "5"}],
        )
        # Without this the clear has nothing to remove and the test is vacuous.
        assert seeded.to_dict()["status"] == "ok"
        result = await investments_lots_select(disposal_txn_id="sell_1", selections=[])
        parsed = result.to_dict()
        assert parsed["data"]["selections"] == []
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT 1 FROM app.lot_selections "
                "WHERE investment_transaction_id = 'sell_1'"
            ).fetchall()
        assert rows == []

    @pytest.mark.unit
    async def test_unknown_lot_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        self._seed_disposal_and_lots()
        result = await investments_lots_select(
            disposal_txn_id="sell_1",
            selections=[{"lot_id": "lot_ghost", "quantity": "1"}],
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_not_found"

    @pytest.mark.unit
    async def test_non_specific_method_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        self._seed_disposal_and_lots(cost_basis_method=None)
        result = await investments_lots_select(
            disposal_txn_id="sell_1",
            selections=[{"lot_id": "lot_a", "quantity": "6"}],
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "investment_method_not_specific"
        assert parsed["recovery_actions"][0]["tool"] == "investments_securities_set"
        with get_database(read_only=True) as db:
            rows = db.execute(
                "SELECT 1 FROM app.lot_selections "
                "WHERE investment_transaction_id = 'sell_1'"
            ).fetchall()
        assert rows == []

    @pytest.mark.unit
    async def test_malformed_selection_returns_standard_error_envelope(
        self, mcp_db: Path
    ) -> None:
        self._seed_disposal_and_lots()
        result = await investments_lots_select(
            disposal_txn_id="sell_1", selections=[{"lot_id": "lot_a"}]
        )
        parsed = result.to_dict()
        assert parsed["status"] == "error"
        assert parsed["error"]["code"] == "mutation_invalid_input"


# ---------------------------------------------------------------------------
# Holdings valuation (Pillar C price feeds) — through the coarse read
# ---------------------------------------------------------------------------


class _Holding(NamedTuple):
    """One ``core.dim_holdings`` fixture row (valuation defaults to unpriced)."""

    account_id: str
    security_id: str
    quantity: str = "10"
    cost_basis: str = "1000.00"
    average_cost: str | None = "100.00"
    currency_code: str = "USD"
    market_value: str | None = None
    unrealized_gain: str | None = None
    price_date: str | None = None
    price_source: str | None = None
    days_since_observed: str | None = None
    valuation_status: str = "unpriced"
    reconciliation_status: str = "reconciled"


def _replace_holdings_view(rows: list[_Holding]) -> None:
    """Override the empty core.dim_holdings stub with literal test rows.

    Mirrors ``test_investment_service.py``'s helper of the same name — values
    are literal test data, not user input (security.md's test-fixture
    exception).
    """
    parts: list[str] = []
    for h in rows:
        avg_sql = (
            "CAST(NULL AS DECIMAL(28,10))"
            if h.average_cost is None
            else f"{h.average_cost}::DECIMAL(28,10)"
        )
        mv_sql = (
            "CAST(NULL AS DECIMAL(18,2))"
            if h.market_value is None
            else f"{h.market_value}::DECIMAL(18,2)"
        )
        ug_sql = (
            "CAST(NULL AS DECIMAL(18,2))"
            if h.unrealized_gain is None
            else f"{h.unrealized_gain}::DECIMAL(18,2)"
        )
        pd_sql = (
            "CAST(NULL AS DATE)" if h.price_date is None else f"DATE '{h.price_date}'"
        )
        ps_sql = (
            "CAST(NULL AS VARCHAR)" if h.price_source is None else f"'{h.price_source}'"
        )
        dso_sql = (
            "CAST(NULL AS INT)"
            if h.days_since_observed is None
            else f"{h.days_since_observed}::INT"
        )
        parts.append(
            f"SELECT '{h.account_id}' AS account_id, "
            f"'{h.security_id}' AS security_id, "
            f"{h.quantity}::DECIMAL(28,10) AS quantity, "
            f"{h.cost_basis}::DECIMAL(18,2) AS cost_basis, "
            f"{avg_sql} AS average_cost, '{h.currency_code}' AS currency_code, "
            f"{mv_sql} AS market_value, {ug_sql} AS unrealized_gain, "
            f"{pd_sql} AS price_date, {ps_sql} AS price_source, "
            f"{dso_sql} AS days_since_observed, "
            f"'{h.valuation_status}' AS valuation_status, "
            f"'{h.reconciliation_status}' AS reconciliation_status"
        )
    select_sql = " UNION ALL ".join(parts)
    with get_database(read_only=False) as db:
        db.execute(  # test fixture view, literal test data only
            f"CREATE OR REPLACE VIEW core.dim_holdings AS {select_sql}"
        )


class TestHoldingsValuation:
    """Valuation semantics as the agent sees them via investments(view='holdings')."""

    @pytest.mark.unit
    async def test_empty_result_is_high_sensitivity_and_unwarned(
        self, mcp_db: Path
    ) -> None:
        _seed_investment_core()
        result = await investments(view="holdings")
        parsed = result.to_dict()
        assert parsed["summary"]["sensitivity"] == "high"
        assert parsed["data"]["warnings"] == []

    @pytest.mark.unit
    async def test_returns_seeded_rows_with_valuation(self, mcp_db: Path) -> None:
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([
            _Holding(
                _ACCOUNT,
                sec,
                quantity="15",
                cost_basis="2475.00",
                average_cost="165.00",
                market_value="2700.00",
                unrealized_gain="225.00",
                price_date="2026-07-15",
                price_source="plaid",
                days_since_observed="0",
                valuation_status="valued",
            ),
        ])
        result = await investments(view="holdings")
        rows = result.data.rows
        assert len(rows) == 1
        assert rows[0].quantity == Decimal("15")
        assert rows[0].cost_basis == Decimal("2475.00")
        # Pillar C: the agent sees the value, not a "no price feed" caveat.
        assert rows[0].market_value == Decimal("2700.00")
        assert rows[0].unrealized_gain == Decimal("225.00")
        assert rows[0].valuation_status == "valued"
        assert result.data.warnings == []

    @pytest.mark.unit
    async def test_withheld_row_reports_null_value_and_a_counted_warning(
        self, mcp_db: Path
    ) -> None:
        """A withheld position must not surface as zero — null plus a count."""
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([_Holding(_ACCOUNT, sec, valuation_status="withheld")])
        result = await investments(view="holdings")
        assert result.data.rows[0].market_value is None
        assert result.data.rows[0].unrealized_gain is None
        assert "1" in result.data.warnings[0]

    @pytest.mark.unit
    async def test_zero_share_security_carries_the_employer_stock_warning(
        self, mcp_db: Path
    ) -> None:
        _seed_investment_core()
        sec = _add_security()
        with get_database(read_only=False) as db:
            db.execute(
                f"""
                CREATE OR REPLACE VIEW core.dim_holdings_broker_positions AS
                SELECT '{_ACCOUNT}' AS account_id, '{sec}' AS security_id,
                       0::DECIMAL(28,10) AS provider_reported_quantity,
                       NULL::DECIMAL(28,10) AS vested_quantity
                """  # test fixture view, minted test id
            )
        result = await investments(view="holdings")
        assert result.data.rows == []
        assert "with 0 shares" in result.data.warnings[0]
        assert "separate manual account" in result.data.warnings[0]

    @pytest.mark.unit
    async def test_unreconciled_holding_publishes_and_degrades_the_envelope(
        self, mcp_db: Path
    ) -> None:
        """The figure publishes; `summary.degraded_reason` carries the caveat."""
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([
            _Holding(
                _ACCOUNT,
                sec,
                market_value="1200.00",
                valuation_status="valued",
                reconciliation_status="unreconciled",
            )
        ])
        result = await investments(view="holdings")

        assert result.summary.degraded is True
        assert result.summary.degraded_reason is not None
        assert result.summary.degraded_reason.startswith("investment_source_overlap:")
        assert result.data.rows[0].reconciliation_status == "unreconciled"
        assert result.data.rows[0].market_value == Decimal("1200.00")
        assert result.data.total_market_value == Decimal("1200.00")

    @pytest.mark.unit
    async def test_a_valued_holdings_read_is_not_degraded(self, mcp_db: Path) -> None:
        """`degraded` means one thing, so an ordinary read never sets it."""
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([_Holding(_ACCOUNT, sec, valuation_status="unpriced")])
        result = await investments(view="holdings")

        assert result.summary.degraded is False
        assert result.summary.degraded_reason is None

    @pytest.mark.unit
    async def test_stale_portfolio_discloses_its_age_not_a_warning(
        self, mcp_db: Path
    ) -> None:
        """A four-month-old close publishes its age; no warning is raised."""
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([
            _Holding(
                _ACCOUNT,
                sec,
                market_value="2700.00",
                unrealized_gain="225.00",
                price_date="2026-03-02",
                price_source="plaid",
                days_since_observed="135",
                valuation_status="carried_forward",
            ),
        ])
        result = await investments(view="holdings")
        assert result.data.max_days_since_observed == 135
        assert result.data.warnings == []

    @pytest.mark.unit
    async def test_max_days_since_observed_is_null_when_nothing_is_priced(
        self, mcp_db: Path
    ) -> None:
        """Null, not 0 — a 0 would read as "every close is today's"."""
        _seed_investment_core()
        sec = _add_security()
        _replace_holdings_view([_Holding(_ACCOUNT, sec, valuation_status="unpriced")])
        result = await investments(view="holdings")
        assert result.data.max_days_since_observed is None

    @pytest.mark.unit
    async def test_single_currency_portfolio_publishes_a_total(
        self, mcp_db: Path
    ) -> None:
        """The common case: one currency, one summable total."""
        _seed_investment_core()
        sec_a = _add_security(security_id="sec_usd_a", ticker="AAA")
        sec_b = _add_security(security_id="sec_usd_b", ticker="BBB")
        _replace_holdings_view([
            _Holding(
                _ACCOUNT,
                sec_a,
                currency_code="USD",
                market_value="1200.00",
                unrealized_gain="200.00",
                price_date="2026-07-15",
                price_source="plaid",
                days_since_observed="0",
                valuation_status="valued",
            ),
            _Holding(
                _ACCOUNT,
                sec_b,
                currency_code="USD",
                market_value="800.00",
                unrealized_gain="-200.00",
                price_date="2026-07-15",
                price_source="plaid",
                days_since_observed="0",
                valuation_status="valued",
            ),
        ])
        result = await investments(view="holdings")
        assert result.data.total_market_value == Decimal("2000.00")
        assert result.data.market_value_by_currency == {"USD": Decimal("2000.00")}

    @pytest.mark.unit
    async def test_mixed_currency_portfolio_publishes_no_total(
        self, mcp_db: Path
    ) -> None:
        """No single figure an agent could report as "the portfolio value"."""
        _seed_investment_core()
        sec_a = _add_security(security_id="sec_usd", ticker="AAA")
        sec_b = _add_security(security_id="sec_eur", ticker="BBB")
        _replace_holdings_view([
            _Holding(
                _ACCOUNT,
                sec_a,
                currency_code="USD",
                market_value="1200.00",
                unrealized_gain="200.00",
                price_date="2026-07-15",
                price_source="plaid",
                days_since_observed="0",
                valuation_status="valued",
            ),
            _Holding(
                _ACCOUNT,
                sec_b,
                currency_code="EUR",
                market_value="900.00",
                unrealized_gain="100.00",
                price_date="2026-07-15",
                price_source="plaid",
                days_since_observed="0",
                valuation_status="valued",
            ),
        ])
        result = await investments(view="holdings")
        assert result.data.total_market_value is None
        assert result.data.market_value_by_currency == {
            "USD": Decimal("1200.00"),
            "EUR": Decimal("900.00"),
        }


class TestHoldingsDescription:
    """The coarse `investments` description is the agent's only tool-time contract."""

    @pytest.mark.unit
    async def test_description_explains_the_staleness_number(self) -> None:
        srv = FastMCP("test")
        register_investments_tools(srv)
        tools = await srv._list_tools()  # pyright: ignore[reportPrivateUsage]
        tool = next(t for t in tools if t.name == "investments")
        assert tool.description is not None
        assert "max_days_since_observed" in tool.description

    @pytest.mark.unit
    async def test_description_scopes_currency_to_holdings_rows(self) -> None:
        """market_value is per-row; the coarse currency line must carve holdings out."""
        srv = FastMCP("test")
        register_investments_tools(srv)
        tools = await srv._list_tools()  # pyright: ignore[reportPrivateUsage]
        tool = next(t for t in tools if t.name == "investments")
        assert tool.description is not None
        # display_currency still applies to the other four views...
        assert "summary.display_currency" in tool.description
        # ...but holdings is explicitly carved out as per-row currency. Assert
        # the carve-out names the column it redirects to rather than pinning the
        # prose around it: the rule is "the sentence that excepts holdings says
        # where the currency lives instead", and a reword that keeps both halves
        # keeps the contract.
        carve_out = next(
            sentence
            for sentence in tool.description.split(". ")
            if "except holdings" in sentence
        )
        assert "currency_code" in carve_out
