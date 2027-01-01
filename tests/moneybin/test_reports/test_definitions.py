"""Tests for the in-tree report runners (ported from the old ReportsService).

Runners build SQL; these execute that SQL against stub ``reports.*`` views to
verify the dynamic shapes (cash_flow ``by``, balance_drift account resolution)
and the enum-allowlist ValueError branches the surfaces rely on.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import NextStep, UserError, next_step_text
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.catalog import get_report_catalog
from moneybin.reports._framework.contract import (
    Binding,
    ReportSemantics,
    Runner,
    bound_class,
    bound_value,
)
from moneybin.reports._framework.execute import (
    execute_catalog_report,
    redact_catalog_execution,
)
from moneybin.reports._framework.registry import spec_of
from moneybin.reports.definitions import ALL_REPORTS
from moneybin.reports.definitions._shared import CASHFLOW_GROUPINGS
from moneybin.reports.definitions.balance_drift import balance_drift
from moneybin.reports.definitions.cash_flow import cash_flow
from moneybin.reports.definitions.large_transactions import large_transactions
from moneybin.reports.definitions.merchant_activity import merchant_activity
from moneybin.reports.definitions.realized_fx import realized_fx
from moneybin.reports.definitions.recurring_subscriptions import recurring_subscriptions
from moneybin.reports.definitions.spending_trend import spending_trend
from tests.moneybin.db_helpers import (
    create_core_tables_raw,
    install_categories,
    link_dim_accounts,
    name_account,
)

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("by", ["account", "category"])
def test_cash_flow_only_offers_category_regrouping_when_it_changes_the_view(
    db: Database, by: str
) -> None:
    query = cash_flow(db, by=by, from_month="2026-01", to_month="2026-12")

    category_retry = ("reports", "cash-flow", "--by", "category")
    assert any(
        isinstance(action, NextStep) and action.cli == category_retry
        for action in query.actions
    ) == (by != "category")


def _install_categories(db: Database, *names: str) -> None:
    """Give the category filter a taxonomy to check a name against."""
    create_core_tables_raw(db.conn)
    install_categories(db, *((name, None, True) for name in names))


@pytest.mark.parametrize("category", [None, "Food"])
def test_spending_trend_only_offers_category_filter_when_unfiltered(
    db: Database, category: str | None
) -> None:
    _install_categories(db, "Food")
    query = spending_trend(
        db, category=category, from_month="2026-01", to_month="2026-12"
    )

    category_retry = ("reports", "spending-trend", "--category", "<name>")
    assert any(
        isinstance(action, NextStep) and action.cli == category_retry
        for action in query.actions
    ) == (category is None)


_CORE_REPORT_IDS = {
    "spending_trend": "core:spending_trend",
    "cash_flow": "core:cash_flow",
    "recurring_subscriptions": "core:recurring_subscriptions",
    "merchant_activity": "core:merchant_activity",
    "large_transactions": "core:large_transactions",
    "balance_drift": "core:balance_drift",
    "realized_fx": "core:realized_fx",
    "net_worth_currencies": "core:net_worth_currencies",
    "net_worth_accounts": "core:net_worth_accounts",
    "net_worth": "core:net_worth",
}
#: Position reports whose comparison-window/denominator shape is balance_drift's
#: own (asserted vs. computed as of one date) rather than a flow's.
_POSITION_COMPARISON_REPORTS = frozenset({"balance_drift"})
#: Position reports with no comparison baseline at all — net worth's own two
#: rungs are a plain sum, not a comparison against a prior period.
_POSITION_PLAIN_REPORTS = frozenset({"net_worth_currencies", "net_worth_accounts"})
#: The day-grain rung: a position report like the two above, but the one that
#: *does* carry a comparison — change_abs/change_pct against the immediately
#: preceding bucket — so it needs its own branch below rather than either of
#: theirs. Also the one report priced in `home_currency_code`, not
#: `currency_code`, because every account and currency has already collapsed
#: into one home-currency total by the time this rung reads them.
_HOME_TOTAL_REPORTS = frozenset({"net_worth"})
#: The net-worth ladder's own rungs declare the underlying core.* tables they
#: read too, beside the view itself — reports-net-worth-sql-surface.md
#: Requirement 10's deeper lineage disclosure. Shared by all three rungs.
_DEEP_LINEAGE_REPORTS = _POSITION_PLAIN_REPORTS | _HOME_TOTAL_REPORTS
_FLOW_REPORTS = (
    frozenset(_CORE_REPORT_IDS)
    - _POSITION_COMPARISON_REPORTS
    - _POSITION_PLAIN_REPORTS
    - _HOME_TOTAL_REPORTS
)
#: The one promise every report's `fx_basis` makes, however it converts. What
#: each report does with a display currency differs — five price their rows,
#: five aggregate per currency and cannot — and which reports do which is pinned
#: by set equality in `test_only_reports_whose_rows_price_exactly_declare_an_fx_date`.
#: What none of them may do is put two currencies behind one figure.
_NEVER_BLENDED = "segmented per currency_code, never blended"
_EXPECTED_DESCRIPTIONS = {
    "spending_trend": (
        "Spending amounts are positive absolute outflows; comparison deltas "
        "are current spend minus comparison-period spend."
    ),
    "recurring_subscriptions": (
        "Average and annualized costs are positive absolute outflows in each "
        "row's own currency_code."
    ),
    "merchant_activity": (
        "total_spend is positive absolute outflow; total_outflow is negative; "
        "total_inflow is positive; avg_amount and median_amount are signed."
    ),
    "balance_drift": (
        "Drift is asserted balance minus the independent transaction-derived "
        "position for assertion_date."
    ),
    "realized_fx": (
        "Disposed amount is in ``currency_code``; proceeds, cost basis, fees, "
        "and gain/loss are in ``home_currency``."
    ),
}


def _rows(db: Database, runner: Runner, **params: Any) -> list[dict[str, Any]]:
    rq = runner(db, **params)
    # Unwrapped through the same accessor `execute_catalog_report` uses: the
    # class travels with the value for the provenance renderer, and DuckDB is
    # handed the value alone.
    cur = db.execute(rq.sql, [bound_value(item) for item in rq.params])
    cols = [d[0] for d in cur.description] if cur.description else []
    return [dict(zip(cols, r, strict=False)) for r in cur.fetchall()]


def test_realized_fx_filters_are_canonicalized_and_typed() -> None:
    """Every optional filter binds to the matching report field and class."""
    query = realized_fx(
        None,  # type: ignore[arg-type]  # pure SQL runner does not read db
        from_date="2026-01-01",
        to_date="2026-12-31",
        currency=" eur ",
        coverage="incomplete",
    )

    assert [bound_value(binding) for binding in query.params] == [
        "2026-01-01",
        "2026-12-31",
        "EUR",
        "incomplete",
    ]
    assert [bound_class(binding) for binding in query.params] == [
        DataClass.TXN_DATE,
        DataClass.TXN_DATE,
        DataClass.CURRENCY,
        DataClass.TXN_TYPE,
    ]
    assert "AND disposal_date >= ?" in query.sql
    assert "AND disposal_date <= ?" in query.sql
    assert "AND currency_code = ?" in query.sql
    assert "AND coverage_status = ?" in query.sql
    assert query.sql.count("?") == 4
    assert query.period == "2026-01-01 to 2026-12-31"


@pytest.mark.parametrize(
    ("parameters", "message"),
    [
        ({"from_date": "2026/01/01"}, "from_date must be an ISO date"),
        ({"from_date": "2026-02-30"}, "from_date must be an ISO date"),
        ({"to_date": "2026-1-01"}, "to_date must be an ISO date"),
        ({"currency": "EURO"}, "currency_code must be exactly 3 uppercase letters"),
        ({"coverage": "covered"}, "Unknown coverage: covered"),
    ],
)
def test_realized_fx_rejects_invalid_filters(
    parameters: dict[str, str], message: str
) -> None:
    """Malformed filters fail before DuckDB can compare them lexically."""
    with pytest.raises(ValueError, match=message):
        realized_fx(None, **parameters)  # type: ignore[arg-type]


def test_realized_fx_rejects_inverted_date_range() -> None:
    """A report window cannot end before it starts."""
    with pytest.raises(ValueError, match="from_date must be on or before to_date"):
        realized_fx(  # type: ignore[arg-type]
            None,
            from_date="2026-02-02",
            to_date="2026-02-01",
        )


def test_every_report_id_names_the_view_it_reads() -> None:
    """The id, the view, and the derived command are one name.

    Requirement 13 of `reports-net-worth-sql-surface.md` is a convention until a
    test enforces it, and four of these seven had drifted before the rename that
    added this guard. `cli_name` is `name` with hyphens, so pinning `name` pins
    the command too.
    """
    for runner in ALL_REPORTS:
        spec = spec_of(runner)
        assert spec.view is not None, f"{spec.report_id} declares no view"
        name_half = spec.report_id.partition(":")[2]
        assert name_half == spec.name == spec.view.name


def test_core_report_definitions_have_complete_financial_semantics() -> None:
    specs = {spec.name: spec for spec in map(spec_of, ALL_REPORTS)}

    assert {name: spec.report_id for name, spec in specs.items()} == _CORE_REPORT_IDS
    for name, spec in specs.items():
        assert spec.columns
        assert all(column.description for column in spec.columns)
        assert {column.name: column.data_class for column in spec.columns} == dict(
            spec.classes
        )

        semantics = spec.semantics
        assert isinstance(semantics, ReportSemantics)
        assert semantics.unit
        assert semantics.sign
        assert semantics.valuation_basis
        assert semantics.fx_basis
        assert semantics.time_basis
        assert semantics.exclusions
        # Decorated reports are graph-backed; only a dynamic report has no view.
        assert spec.view is not None
        if name in _DEEP_LINEAGE_REPORTS:
            assert semantics.provenance[0] == spec.view.full_name
            expected_provenance = (
                spec.view.full_name,
                "core.fct_balances_daily",
                "core.dim_accounts",
                "core.fct_exchange_rates_effective",
            )
            assert semantics.provenance == expected_provenance
        else:
            assert semantics.provenance == (spec.view.full_name,)

        monetary_classes = {DataClass.TXN_AMOUNT, DataClass.BALANCE}
        assert monetary_classes.intersection(spec.classes.values())
        assert semantics.unit == "currency"
        assert semantics.fx_basis is not None
        if name == "realized_fx":
            # This row deliberately carries two units. Treating either column
            # as the one report currency would re-price the other one's values
            # as though they shared a denomination.
            assert semantics.currency is None
            assert semantics.fx_date is None
            assert "mixed-unit" in semantics.fx_basis
        elif name in _HOME_TOTAL_REPORTS:
            # Already blended into one home-currency total — there is no
            # per-row currency_code left to be the authority.
            assert semantics.currency == "home_currency_code"
        else:
            # Rows are segmented, so the per-row column is the authority for
            # which currency an amount is in — not one envelope-level field.
            assert semantics.currency == "currency_code"
            assert _NEVER_BLENDED in semantics.fx_basis

        if name in _FLOW_REPORTS:
            assert semantics.kind == "flow"
            assert "inclusive" in semantics.time_basis
        elif name in _POSITION_PLAIN_REPORTS:
            # Net worth's currency/account rungs are a plain sum, not a
            # comparison against a prior period, so neither a comparison
            # window nor a ratio denominator is declared.
            assert semantics.kind == "position"
            assert semantics.comparison_window is None
            assert semantics.denominator is None
            assert "one row per" in semantics.time_basis
        elif name in _HOME_TOTAL_REPORTS:
            # The day-grain rung's change_abs/change_pct compare consecutive
            # buckets, so — unlike its two sibling rungs above — it declares
            # both a comparison window and a denominator.
            assert semantics.kind == "position"
            assert semantics.comparison_window
            assert semantics.denominator
            assert "one row per" in semantics.time_basis
            assert "bucket" in semantics.time_basis
        else:
            assert semantics.kind == "position"
            assert semantics.comparison_window
            assert semantics.denominator
            assert semantics.time_basis == (
                "asserted and transaction-derived positions compared as of "
                "assertion_date; freshness measured from assertion_date through "
                "current date"
            )

    assert specs["spending_trend"].semantics.denominator == (
        "previous-month spend for mom_pct; prior-year spend for yoy_pct; "
        "available calendar months up to three for trailing_3mo_avg, including "
        "zero-spend months"
    )
    assert specs["spending_trend"].semantics.time_basis == (
        "inclusive eligible-data calendar-month period with zero-filled missing "
        "category-months"
    )
    assert specs["spending_trend"].semantics.comparison_window == (
        "previous calendar month, same calendar month one year earlier, and "
        "trailing three calendar months including current month"
    )
    assert (
        specs["merchant_activity"].semantics.denominator == "txn_count for avg_amount"
    )
    assert specs["large_transactions"].semantics.exclusions == (
        "transfers",
        "archived accounts",
        "account z-scores for zero median absolute deviation",
        "category z-scores for fewer than five transactions or zero median "
        "absolute deviation",
    )
    assert specs["balance_drift"].semantics.valuation_basis == (
        "transaction-derived position reconstructed from daily balance minus "
        "reconciliation_delta"
    )
    assert specs["balance_drift"].semantics.comparison_window == (
        "asserted position versus independent transaction-derived position on "
        "assertion_date"
    )

    for name, expected in _EXPECTED_DESCRIPTIONS.items():
        assert expected in specs[name].description
        assert "negative = expense, positive = income" not in specs[name].description


def _install_cash_flow_view(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.cash_flow AS
        SELECT * FROM (VALUES
            ('2026-01', 'A1', 'Alpha', 'Food', 'USD', 100.0, -30.0, 70.0, 5),
            ('2026-01', 'A1', 'Alpha', 'Travel', 'USD', 0.0, -50.0, -50.0, 2),
            ('2026-01', 'A2', 'Alpha', 'Food', 'USD', 50.0, -10.0, 40.0, 3),
            -- A1/Food again in EUR: the only row that can tell a runner
            -- grouping by currency_code from one that drops it. Every `by`
            -- branch collapses this into the USD row above if the column
            -- leaves the GROUP BY, and the account/category assertions below
            -- cannot see that happen.
            ('2026-01', 'A1', 'Alpha', 'Food', 'EUR', 20.0, -8.0, 12.0, 1)
        ) AS t(year_month, account_id, account_name, category, currency_code,
               inflow, outflow, net, txn_count)
    """)


def test_cashflow_by_account_keeps_accounts_distinct(db: Database) -> None:
    _install_cash_flow_view(db)
    rows = _rows(db, cash_flow, by="account", from_month="2026-01", to_month="2026-12")
    assert {r["account_id"] for r in rows} == {"A1", "A2"}
    assert "category" not in rows[0]  # not grouped → column omitted entirely


def test_cashflow_by_category_groups_by_category(db: Database) -> None:
    _install_cash_flow_view(db)
    rows = _rows(db, cash_flow, by="category", from_month="2026-01", to_month="2026-12")
    assert {r["category"] for r in rows} == {"Food", "Travel"}
    assert "account_id" not in rows[0]  # not grouped → column omitted entirely


def test_cashflow_default_groups_by_account_and_category(db: Database) -> None:
    # The default by="account-and-category" fires BOTH grouping branches; the
    # GROUP BY must carry account_id AND category, keeping (account, category)
    # pairs distinct rather than collapsing them.
    _install_cash_flow_view(db)
    rows = _rows(db, cash_flow, from_month="2026-01", to_month="2026-12")
    assert "account_id" in rows[0] and "category" in rows[0]
    assert {(r["account_id"], r["category"]) for r in rows} == {
        ("A1", "Food"),
        ("A1", "Travel"),
        ("A2", "Food"),
    }


@pytest.mark.parametrize("by", sorted(CASHFLOW_GROUPINGS))
def test_cashflow_never_blends_currencies_whichever_by_is_chosen(
    db: Database, by: str
) -> None:
    """`currency_code` is in the GROUP BY for every `by` value, not just the default.

    The runner assembles `group_cols` per branch, so each one is a separate
    chance to drop the column — and dropping it re-blends the very rows the
    view segmented. Parametrized across all four branches because a fix applied
    to one is not a fix applied to the others. Parametrized over
    CASHFLOW_GROUPINGS itself so a new grouping is covered on the commit that
    adds it, rather than whenever someone remembers this list exists.
    """
    _install_cash_flow_view(db)

    rows = _rows(db, cash_flow, by=by, from_month="2026-01", to_month="2026-12")

    assert {r["currency_code"] for r in rows} == {"USD", "EUR"}
    eur = [r for r in rows if r["currency_code"] == "EUR"]
    assert len(eur) == 1
    # 12.0 is the EUR row alone; 82.0 would be it summed into A1/Food's USD net.
    assert eur[0]["net"] == 12.0


def test_cashflow_defaults_to_12_month_window(db: Database) -> None:
    rq = cash_flow(db)
    assert rq.period is not None
    assert any("last 12 months" in next_step_text(a) for a in rq.actions)
    assert len(rq.params) == 2  # from + to bounds applied


@pytest.mark.parametrize(
    ("runner", "kwargs"),
    [
        (cash_flow, {"by": "bogus"}),
        (spending_trend, {"compare": "bogus"}),
        (recurring_subscriptions, {"status": "bogus"}),
        (recurring_subscriptions, {"cadence": "hourly"}),
        (merchant_activity, {"sort": "bogus"}),
        (large_transactions, {"anomaly": "bogus"}),
        (balance_drift, {"status": "bogus"}),
    ],
)
def test_runner_rejects_bad_enum(runner: Runner, kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="Unknown"):
        runner(None, **kwargs)  # type: ignore[arg-type]  # validation precedes db use


@pytest.mark.parametrize(
    ("runner", "kwargs", "match"),
    [
        # numeric range guards — out-of-range silently returned empty/odd results
        (recurring_subscriptions, {"min_confidence": 1.5}, "min_confidence"),
        (recurring_subscriptions, {"min_confidence": -0.1}, "min_confidence"),
        (large_transactions, {"top": 0}, "top"),
        (merchant_activity, {"top": -5}, "top"),
        # month/date format guards — malformed strings silently mis-windowed
        (cash_flow, {"from_month": "2024-1"}, "YYYY-MM"),
        (spending_trend, {"to_month": "2024/12"}, "YYYY-MM"),
        (balance_drift, {"since": "2024/01/01"}, "since"),
    ],
)
def test_runner_rejects_bad_input(
    runner: Runner, kwargs: dict[str, Any], match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        runner(None, **kwargs)  # type: ignore[arg-type]  # validation precedes db use


def _install_balance_drift(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute("""
        CREATE OR REPLACE VIEW core.dim_accounts AS
        SELECT * FROM (VALUES
            ('A1', 'Alpha', false),
            ('A2', 'Beta', false),
            ('A3', 'Joint', false),
            ('A4', 'Joint', false)
        ) AS t(account_id, account_name, archived)
    """)
    link_dim_accounts(db)
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.balance_drift AS
        SELECT * FROM (VALUES
            ('A1', 'Alpha', 'USD', DATE '2026-04-01', 1000.00, 1010.00, 10.00,
             10.00, 1.0, 5, 'drift'),
            ('A2', 'Beta', 'USD', DATE '2026-04-01', 500.00, 500.00, 0.00, 0.00,
             0.0, 5, 'clean')
        ) AS t(account_id, account_name, currency_code, assertion_date,
               asserted_balance, computed_balance, drift, drift_abs, drift_pct,
               days_since_assertion, status)
    """)


def _install_mixed_currency_drift(db: Database) -> None:
    """A JPY account whose nominal drift dwarfs a USD account's.

    ¥120,000 of drift is roughly $800 — the same order of magnitude — but
    ranked on raw `drift_abs` the JPY rows occupy every leading slot.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.balance_drift AS
        SELECT * FROM (VALUES
            ('J1', 'Tokyo', 'JPY', DATE '2026-04-01', 900000.00, 1020000.00,
             120000.00, 120000.00, 13.3, 5, 'drift'),
            ('J2', 'Osaka', 'JPY', DATE '2026-04-01', 800000.00, 910000.00,
             110000.00, 110000.00, 13.8, 5, 'drift'),
            ('J3', 'Kyoto', 'JPY', DATE '2026-04-01', 700000.00, 800000.00,
             100000.00, 100000.00, 14.3, 5, 'drift'),
            ('U1', 'Checking', 'USD', DATE '2026-04-01', 1000.00, 1800.00,
             800.00, 800.00, 80.0, 5, 'drift'),
            ('U2', 'Savings', 'USD', DATE '2026-04-01', 500.00, 1200.00,
             700.00, 700.00, 140.0, 5, 'drift')
        ) AS t(account_id, account_name, currency_code, assertion_date,
               asserted_balance, computed_balance, drift, drift_abs, drift_pct,
               days_since_assertion, status)
    """)


def test_balance_drift_ranks_within_currency_not_across(db: Database) -> None:
    """The row cap must not be able to starve a currency.

    `execute.py` truncates with `records[:max_rows]`, so a global
    `ORDER BY drift_abs DESC` lets one high-denomination currency fill the cap
    and drop every other currency out of the response entirely — not merely
    mis-ranked, absent, with nothing in the payload saying so. This is the same
    reason `top` became per-currency (`multi-currency.md` Requirement 5).

    Asserted on the leading three rows because three is where the starvation
    shows: JPY has exactly three rows, so a global ordering returns JPY, JPY,
    JPY and no USD at all.
    """
    _install_mixed_currency_drift(db)

    leading = [r["currency_code"] for r in _rows(db, balance_drift)[:3]]

    assert set(leading) == {"JPY", "USD"}, (
        f"first three rows are {leading}; a cap here would hide a whole currency"
    )


def test_balance_drift_resolves_account_id(db: Database) -> None:
    _install_balance_drift(db)
    rows = _rows(db, balance_drift, account="A1")
    assert {r["account_id"] for r in rows} == {"A1"}


def test_balance_drift_resolves_account_name(db: Database) -> None:
    _install_balance_drift(db)
    name_account(db, "A2", "Beta")
    rows = _rows(db, balance_drift, account="Beta")
    assert {r["account_id"] for r in rows} == {"A2"}


def test_balance_drift_default_columns_keep_the_assertion_date() -> None:
    """One row per assertion, so the date is half the grain, not detail.

    An account may hold several assertions -- the shape both an unfiltered read
    and a broad `since` return -- and every row is a different `assertion_date`.
    Every sibling report keeps its non-id grain columns in the default set:
    `cash_flow` its `year_month`, `large_transactions` its `txn_date`,
    `merchants` its `last_seen`. Without the date here, two assertions for one
    account differ only in figures a reader cannot tie to a point in time, and
    otherwise identical assertions read as one row duplicated.

    `account_id` is deliberately not the answer to the same question: the width
    contract keeps a source-provided id out of every default set
    (`test_default_column_widths.py`), which is why the temporal half of the
    grain has to carry it.
    """
    declared = spec_of(balance_drift).default_columns

    assert isinstance(declared, tuple), (
        "balance_drift declares a static default column set"
    )
    assert "assertion_date" in declared, (
        f"default columns are {declared}; two assertions for one account "
        "render as indistinguishable rows without the date"
    )


#: Every binding site in every shipped runner, with the class each declares.
#: The kwargs fire every conditional append, so ``isinstance`` over the result is
#: a completeness check rather than a spot check — R9's requirement that every
#: binding site declare a class, made executable.
#:
#: Classes are pinned exactly, not counted, because the failure this guards is a
#: *wrong* class as much as a missing one. ``balance_drift``'s first entry is
#: R9's worked example: the parameter is declared ACCOUNT_IDENTIFIER (CRITICAL
#: free text), the binding is a resolved opaque ``account_id`` (RECORD_ID, LOW),
#: and reading the class off the signature would render one under the other.
_BINDING_CLASSES: list[tuple[str, Runner, dict[str, Any], tuple[str, ...]]] = [
    (
        "cash_flow",
        cash_flow,
        {"by": "account", "from_month": "2026-01", "to_month": "2026-12"},
        ("txn_date", "txn_date"),
    ),
    (
        "spending_trend",
        spending_trend,
        {"from_month": "2026-01", "to_month": "2026-12", "category": "Food"},
        ("txn_date", "txn_date", "category"),
    ),
    (
        "recurring_subscriptions",
        recurring_subscriptions,
        {"min_confidence": 0.5, "status": "active", "cadence": "monthly"},
        ("aggregate", "txn_type", "txn_type"),
    ),
    ("merchant_activity", merchant_activity, {"top": 5}, ("aggregate",)),
    ("large_transactions", large_transactions, {"top": 5}, ("aggregate",)),
    (
        "balance_drift",
        balance_drift,
        {"account": "A1", "status": "drift", "since": "2026-01-01"},
        ("record_id", "txn_type", "txn_date"),
    ),
    (
        "realized_fx",
        realized_fx,
        {
            "from_date": "2026-01-01",
            "to_date": "2026-12-31",
            "currency": "EUR",
            "coverage": "complete",
        },
        ("txn_date", "txn_date", "currency", "txn_type"),
    ),
]


@pytest.mark.parametrize(
    ("name", "runner", "kwargs", "expected"),
    _BINDING_CLASSES,
    ids=[case[0] for case in _BINDING_CLASSES],
)
def test_every_binding_a_shipped_runner_returns_declares_its_class(
    db: Database,
    name: str,
    runner: Runner,
    kwargs: dict[str, Any],
    expected: tuple[str, ...],
) -> None:
    """A bare value would fail closed at render time; none should reach there."""
    if name == "spending_trend":
        _install_categories(db, "Food")
    else:
        _install_balance_drift(db)  # supplies core.dim_accounts for the lookup

    rq = runner(db, **kwargs)

    assert all(isinstance(item, Binding) for item in rq.params), (
        f"an unwrapped binding would render as UNRESOLVED: {rq.params}"
    )
    assert (
        tuple(item.data_class.value for item in rq.params if isinstance(item, Binding))
        == expected
    )


def _install_recurring(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.recurring_subscriptions AS
        SELECT * FROM (VALUES
            ('m1', 'Netflix', 'USD', -15.99, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', -191.88, 0.95)
        ) AS t(merchant_id, merchant_normalized, currency_code, avg_amount,
               cadence, interval_days_avg, interval_days_stddev,
               occurrence_count, first_seen, last_seen, status,
               annualized_cost, confidence)
    """)


def test_recurring_projects_all_declared_interval_columns(db: Database) -> None:
    # The runner SELECT must project every column it declares in `classes`,
    # including interval_days_avg/stddev — otherwise reports_recurring silently
    # drops two metrics it claims to return (the masking declares them, but the
    # query never selected them).
    _install_recurring(db)
    rows = _rows(db, recurring_subscriptions)
    assert "interval_days_avg" in rows[0]
    assert "interval_days_stddev" in rows[0]


# --------------------------------------------------------------------------
# Runner-level ranking is per currency (multi-currency.md Requirements 5 and 7).
#
# Segmenting the model is not enough: a runner that ranks the segmented rows
# with one cross-currency ORDER BY ... LIMIT compares unlike units, and at the
# default `top` it can drop an entire currency out of the result. Each fixture
# below pairs one small-denomination row against enough large-denomination
# rows to fill the limit on its own.
# --------------------------------------------------------------------------


def _install_large_transactions_view(db: Database, *, jpy_rows: int) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute(
        """
        CREATE OR REPLACE VIEW reports.large_transactions AS
        SELECT 'usd1' AS transaction_id, 'A1' AS account_id, 'Alpha' AS account_name,
               DATE '2026-01-01' AS txn_date, -40.00 AS amount, 'small' AS description,
               'm1' AS merchant_id, 'Corner Store' AS merchant_normalized,
               'Food' AS category, 'USD' AS currency_code,
               3.0 AS amount_zscore_account, 3.0 AS amount_zscore_category,
               TRUE AS is_top_100
        UNION ALL
        SELECT 'jpy' || i, 'A2', 'Beta', DATE '2026-01-01', -(8000.0 + i), 'big',
               'm2', 'Depato', 'Food', 'JPY', 3.0, 3.0, TRUE
        FROM GENERATE_SERIES(1, ?) AS t(i)
    """.replace("?", str(jpy_rows))
    )  # test-controlled row count


def test_large_transactions_keeps_each_currency_inside_the_top_n(
    db: Database,
) -> None:
    """A ¥8,001 charge must not outrank a $40 one out of the result."""
    _install_large_transactions_view(db, jpy_rows=30)

    rows = _rows(db, large_transactions, top=25)

    assert "usd1" in {row["transaction_id"] for row in rows}
    per_currency = Counter(str(row["currency_code"]) for row in rows)
    assert per_currency == Counter({"JPY": 25, "USD": 1})


def _install_merchant_activity_view(db: Database, *, jpy_rows: int) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute(
        """
        CREATE OR REPLACE VIEW reports.merchant_activity AS
        SELECT 'm_usd' AS merchant_id, 'Corner Store' AS merchant_normalized,
               'USD' AS currency_code, 40.00 AS total_spend, 0.00 AS total_inflow,
               -40.00 AS total_outflow, 2 AS txn_count, -20.00 AS avg_amount,
               -20.00 AS median_amount, DATE '2026-01-01' AS first_seen,
               DATE '2026-01-02' AS last_seen, 1 AS active_months,
               'Food' AS top_category, 1 AS account_count
        UNION ALL
        SELECT 'm_jpy' || i, 'Depato' || i, 'JPY', 8000.0 + i, 0.00, -(8000.0 + i),
               2, -4000.0, -4000.0, DATE '2026-01-01', DATE '2026-01-02', 1,
               'Food', 1
        FROM GENERATE_SERIES(1, ?) AS t(i)
    """.replace("?", str(jpy_rows))
    )  # test-controlled row count


def test_merchants_keeps_each_currency_inside_the_top_n(db: Database) -> None:
    """A ¥-billed merchant list must not evict every $-billed merchant."""
    _install_merchant_activity_view(db, jpy_rows=30)

    rows = _rows(db, merchant_activity, top=25, sort="spend")

    assert "m_usd" in {row["merchant_id"] for row in rows}
    assert sum(1 for row in rows if row["currency_code"] == "JPY") == 25


def test_recurring_groups_candidates_by_the_currency_they_are_billed_in(
    db: Database,
) -> None:
    """Ordering by cost alone would interleave ¥ and $ candidates."""
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.recurring_subscriptions AS
        SELECT * FROM (VALUES
            ('m1', 'Netflix', 'USD', 15.99, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 191.88, 0.95),
            ('m2', 'Depato', 'JPY', 1200.0, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 14400.0, 0.95),
            ('m3', 'Spotify', 'USD', 11.99, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 143.88, 0.95)
        ) AS t(merchant_id, merchant_normalized, currency_code, avg_amount,
               cadence, interval_days_avg, interval_days_stddev,
               occurrence_count, first_seen, last_seen, status,
               annualized_cost, confidence)
    """)

    rows = _rows(db, recurring_subscriptions, min_confidence=0.5, status="active")

    # Cost-ordered within each currency — not one ¥14,400 row sitting above both
    # dollar subscriptions on nominal magnitude. Interleaving by rank puts the
    # two rank-1 rows first, so this order also holds under the fixed ordering.
    assert [row["merchant_id"] for row in rows] == ["m2", "m1", "m3"]


# --------------------------------------------------------------------------
# Interleaving: ranking within a currency is not enough on its own.
#
# `execute.py` truncates the finished row list with `records[:max_rows]`. A
# runner that ranks per currency but then emits `ORDER BY currency_code, ...`
# hands the cap one currency's rows in full before the next one starts, so the
# lexicographically-later currency can be absent from the response entirely —
# not mis-ranked, missing, with nothing in the payload saying so. Ordering on
# `rank_in_currency` first interleaves the segments, so any prefix of the
# result still represents every currency.
#
# Each fixture below is built so the two orderings genuinely differ: asserting
# on the leading rows is what separates "grouped by currency" from
# "interleaved by rank". A fixture where both produce the same sequence would
# pass against the bug.
# --------------------------------------------------------------------------


# The source scan that sweeps for this across every report channel lives in
# `test_currency_truncation.py`. It replaced a literal `"ORDER BY
# currency_code"` scan kept here, which could not see `ORDER BY year_month,
# currency_code` and had exempted `cash_flow` / `spending_trend` outright.


def test_large_transactions_interleaves_currencies_before_truncation(
    db: Database,
) -> None:
    """A cap of two must not return two JPY rows and no USD row."""
    _install_large_transactions_view(db, jpy_rows=30)

    leading = [
        row["currency_code"] for row in _rows(db, large_transactions, top=25)[:2]
    ]

    assert set(leading) == {"JPY", "USD"}, (
        f"first two rows are {leading}; a cap here would hide a whole currency"
    )


def test_merchants_interleave_currencies_before_truncation(db: Database) -> None:
    """A cap of two must not return two JPY merchants and no USD merchant."""
    _install_merchant_activity_view(db, jpy_rows=30)

    rows = _rows(db, merchant_activity, top=25, sort="spend")
    leading = [row["currency_code"] for row in rows[:2]]

    assert set(leading) == {"JPY", "USD"}, (
        f"first two rows are {leading}; a cap here would hide a whole currency"
    )


def test_recurring_interleaves_currencies_before_truncation(db: Database) -> None:
    """A cap of two must not return two JPY subscriptions and no USD one.

    Two candidates per currency, so grouping and interleaving disagree:
    grouped gives JPY, JPY, USD, USD; interleaved gives JPY, USD, JPY, USD.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.recurring_subscriptions AS
        SELECT * FROM (VALUES
            ('m1', 'Netflix', 'USD', 15.99, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 191.88, 0.95),
            ('m2', 'Depato', 'JPY', 1200.0, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 14400.0, 0.95),
            ('m3', 'Spotify', 'USD', 11.99, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 143.88, 0.95),
            ('m4', 'Konbini', 'JPY', 1000.0, 'monthly', 30.0, 1.5, 12,
             DATE '2025-01-01', DATE '2025-12-01', 'active', 12000.0, 0.95)
        ) AS t(merchant_id, merchant_normalized, currency_code, avg_amount,
               cadence, interval_days_avg, interval_days_stddev,
               occurrence_count, first_seen, last_seen, status,
               annualized_cost, confidence)
    """)

    rows = _rows(db, recurring_subscriptions, min_confidence=0.5, status="active")
    leading = [row["currency_code"] for row in rows[:2]]

    assert set(leading) == {"JPY", "USD"}, (
        f"first two rows are {leading}; a cap here would hide a whole currency"
    )


def test_cashflow_interleaves_currencies_within_a_month(db: Database) -> None:
    """A cap of two must not return two EUR categories and no USD one.

    `by="category"` is what makes the two orderings disagree: it puts several
    rows in one month per currency, so currency-major yields EUR, EUR, EUR, USD
    while interleaving by rank yields EUR, USD, EUR, EUR. The default
    `by="none"` is one row per (month, currency) and would pass against the bug.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.cash_flow AS
        SELECT * FROM (VALUES
            ('2026-01', 'A1', 'Alpha', 'Food',   'EUR', 100.0, -30.0,  70.0, 5),
            ('2026-01', 'A1', 'Alpha', 'Travel', 'EUR',   0.0, -50.0, -50.0, 2),
            ('2026-01', 'A1', 'Alpha', 'Rent',   'EUR',   0.0, -40.0, -40.0, 1),
            ('2026-01', 'A2', 'Beta',  'Food',   'USD',  20.0,  -8.0,  12.0, 1)
        ) AS t(year_month, account_id, account_name, category, currency_code,
               inflow, outflow, net, txn_count)
    """)

    rows = _rows(db, cash_flow, by="category", from_month="2026-01", to_month="2026-12")
    leading = [row["currency_code"] for row in rows[:2]]

    assert set(leading) == {"EUR", "USD"}, (
        f"first two rows are {leading}; a cap here would hide a whole currency"
    )


def _install_spending_trend(db: Database) -> None:
    db.execute("CREATE SCHEMA IF NOT EXISTS reports")
    db.execute("""
        CREATE OR REPLACE VIEW reports.spending_trend AS
        SELECT * FROM (VALUES
            ('2026-01', 'Food',   'EUR', 300.0, 9, 280.0, 20.0, 0.07, 250.0, 50.0, 0.20, 290.0),
            ('2026-01', 'Travel', 'EUR', 200.0, 4, 180.0, 20.0, 0.11, 150.0, 50.0, 0.33, 190.0),
            ('2026-01', 'Rent',   'EUR', 100.0, 1,  90.0, 10.0, 0.11,  80.0, 20.0, 0.25,  95.0),
            ('2026-01', 'Food',   'USD',  50.0, 3,  45.0,  5.0, 0.11,  40.0, 10.0, 0.25,  47.0)
        ) AS t(year_month, category, currency_code, total_spend, txn_count,
               prev_month_spend, mom_delta, mom_pct,
               prev_year_spend, yoy_delta, yoy_pct, trailing_3mo_avg)
    """)


def test_spending_trend_interleaves_currencies_within_a_month(db: Database) -> None:
    """A cap of two must not return two EUR categories and no USD one.

    Three EUR categories against one USD category in the same month, so
    currency-major ordering fills the cap with EUR before USD's row is
    reached — the response then reports one currency's spending as if it were
    the month's.
    """
    _install_spending_trend(db)

    rows = _rows(db, spending_trend, from_month="2026-01", to_month="2026-12")
    leading = [row["currency_code"] for row in rows[:2]]

    assert set(leading) == {"EUR", "USD"}, (
        f"first two rows are {leading}; a cap here would hide a whole currency"
    )


def test_spending_trend_tells_a_misspelled_category_from_one_with_no_spending(
    db: Database,
) -> None:
    _install_categories(db, "Food", "Travel", "Gifts")
    _install_spending_trend(db)
    catalog = get_report_catalog()
    month = {"from_month": "2026-01", "to_month": "2026-01"}

    unspent = catalog.execute(
        db,
        report_id="core:spending_trend",
        parameters={"category": "Gifts", **month},
        limit=10,
    )
    assert unspent.records == []

    with pytest.raises(UserError) as exc:
        catalog.execute(
            db,
            report_id="core:spending_trend",
            parameters={"category": "Travle", **month},
            limit=10,
        )
    assert exc.value.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
    assert exc.value.details == {
        "close_matches": [{"category": "Travel", "subcategory": None}]
    }


def _install_mirror_fixture(db: Database, name: str) -> None:
    """Install just enough of one report's view to read its projection back."""
    if name == "balance_drift":
        _install_balance_drift(db)
    elif name == "cash_flow":
        _install_cash_flow_view(db)
    elif name == "large_transactions":
        _install_large_transactions_view(db, jpy_rows=1)
    elif name == "merchant_activity":
        _install_merchant_activity_view(db, jpy_rows=1)
    elif name == "recurring_subscriptions":
        _install_recurring(db)
    elif name == "realized_fx":
        db.execute("CREATE SCHEMA IF NOT EXISTS reports")
        projection = ", ".join(
            f"NULL AS {column.name}" for column in spec_of(realized_fx).columns
        )
        db.execute(f"CREATE OR REPLACE VIEW reports.realized_fx AS SELECT {projection}")
    elif name == "spending_trend":
        _install_spending_trend(db)
    else:
        # Not a default: a mistyped name silently installing some other
        # report's view would mirror that report against this one's
        # declaration and pass, checking nothing.
        raise AssertionError(f"no mirror fixture for {name}")


@pytest.mark.parametrize(
    ("runner", "fixture"),
    [
        (balance_drift, "balance_drift"),
        (cash_flow, "cash_flow"),
        (large_transactions, "large_transactions"),
        (merchant_activity, "merchant_activity"),
        (recurring_subscriptions, "recurring_subscriptions"),
        (realized_fx, "realized_fx"),
        (spending_trend, "spending_trend"),
    ],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_returned_columns_mirror_the_declared_order(
    db: Database, runner: Runner, fixture: str
) -> None:
    """`ReportSpec.columns` is in the order the runner's own SELECT projects.

    A SQL-backed runner builds its own SELECT over the view rather than
    inheriting the model's projection, so no static read of the model gives the
    runner's order — the two can only be compared against a real result. The
    declaration reaches no surface on its own (`column-ordering.md`, "there is
    one source of column order"), which is exactly why it drifts unnoticed: an
    author reordering the tuple expecting an effect gets none, and the next
    reader believes it.
    """
    _install_mirror_fixture(db, fixture)
    # The default window follows today's date and slides off the fixture's month.
    window = (
        {"from_month": "2026-01"} if fixture in ("cash_flow", "spending_trend") else {}
    )

    rows = _rows(db, runner, **window)
    assert rows, "fixture returned no rows, so the projection is unobservable"
    returned = list(rows[0])
    declared = [column.name for column in spec_of(runner).columns]

    assert returned == [name for name in declared if name in rows[0]], (
        f"{spec_of(runner).report_id} returns {returned}, but declares {declared}"
    )


_RETIRED_NETWORTH_LITERALS = ("core:networth", '"networth"', '"networth-history"')


def test_no_retired_net_worth_id_or_command_survives_in_src() -> None:
    """Spec Tier 3: the service-backed ids and the hand-written command are gone."""
    src = Path(__file__).resolve().parents[3] / "src" / "moneybin"
    hits = [
        f"{path.relative_to(src)}: {literal}"
        for path in sorted(src.rglob("*.py"))
        for literal in _RETIRED_NETWORTH_LITERALS
        if literal in path.read_text(encoding="utf-8")
    ]
    assert not hits, hits


#: AGGREGATE columns that are not numbers. `is_top_100` is a boolean flag:
#: `build_rows` never groups a bool and right-aligning "true" reads wrong.
_NON_NUMERIC_AGGREGATES = frozenset({("large_transactions", "is_top_100")})


def test_every_bare_number_column_declares_numeric() -> None:
    """`.claude/rules/cli.md` "Two declarations": there is no third state.

    A column holding a bare number declares `money_kind` or `numeric`. This
    is the contract check the rule asked for, so a new count or ratio cannot
    ship left-aligned and ungrouped beside the columns that declare it.
    """
    undeclared = sorted(
        (spec.name, column.name)
        for spec in map(spec_of, ALL_REPORTS)
        for column in spec.columns
        if column.data_class is DataClass.AGGREGATE
        and column.money_kind is None
        and not column.numeric
        and (spec.name, column.name) not in _NON_NUMERIC_AGGREGATES
    )

    assert undeclared == [], f"bare-number columns with no declaration: {undeclared}"


#: `numeric` columns that are counts without a `_count` suffix.
_COUNTS_BY_NAME = frozenset({"active_months", "days_since_observed"})


def test_every_count_is_grouped_and_nothing_else_is() -> None:
    """`.claude/rules/cli.md`: `grouped=` is the count subset of `numeric=`.

    A row count reads `1,381` beside an amount that reads `1,381.00`; a rate
    at or above 1000 (an IDR or JPY valuation) prints as stored, never
    `16,000.1234`. Equating the two sets grouped `realized_fx`'s rates once.
    """
    numeric = [
        (spec.name, column)
        for spec in map(spec_of, ALL_REPORTS)
        for column in spec.columns
        if column.numeric
    ]
    grouped = sorted((name, c.name) for name, c in numeric if c.grouped)
    counts = sorted(
        (name, c.name)
        for name, c in numeric
        if c.name.endswith("_count") or c.name in _COUNTS_BY_NAME
    )

    assert grouped == counts
    assert ("realized_fx", "executed_rate") not in grouped


def test_every_ratio_is_a_percent_and_nothing_else_is() -> None:
    """A `_pct` column stores a fraction and renders as `+9.4%`, never as a float.

    Set equality rather than a subset: a ratio left undeclared prints eighteen
    binary-float digits, and a non-ratio declared `percent` is multiplied by 100.
    """
    columns = [
        (spec.name, column)
        for spec in map(spec_of, ALL_REPORTS)
        for column in spec.columns
    ]
    percent = sorted((name, c.name) for name, c in columns if c.percent)
    ratios = sorted((name, c.name) for name, c in columns if c.name.endswith("_pct"))

    assert percent == ratios
    assert ("spending_trend", "yoy_pct") in percent


def test_every_assigned_category_column_declares_uncategorized() -> None:
    """A NULL `category` or `top_category` is a taxonomy gap, printed `Uncategorized`.

    Set equality: an undeclared one prints a blank cell, and a declaration on
    any other column would relabel a NULL that means something else.
    """
    columns = [
        (spec.name, column)
        for spec in map(spec_of, ALL_REPORTS)
        for column in spec.columns
    ]
    declared = sorted((name, c.name) for name, c in columns if c.uncategorized)
    categories = sorted(
        (name, c.name) for name, c in columns if c.name in {"category", "top_category"}
    )

    assert declared == categories
    assert ("spending_trend", "category") in declared


@pytest.mark.parametrize(
    ("runner", "expected_start"),
    [(cash_flow, "2026-09-01"), (spending_trend, "2025-09-01")],
)
def test_transaction_report_declares_evidence_window_including_comparisons(
    db: Database, runner: Runner, expected_start: str
) -> None:
    from datetime import date

    query = runner(db, from_month="2026-09", to_month="2026-09")
    assert query.sync_scope is not None
    assert query.sync_scope.transaction_scope
    assert query.sync_scope.from_date == date.fromisoformat(expected_start)
    assert query.sync_scope.to_date == date(2026, 9, 30)


@pytest.mark.parametrize("empty", [False, True])
def test_cashflow_known_partial_warns_without_audit_metadata(
    db: Database, empty: bool
) -> None:
    from moneybin.connectors.sync_models import ScopeOutcome
    from moneybin.reports._framework.catalog import get_report_catalog
    from tests.moneybin.test_extractors.test_simplefin_extractor import load, source
    from tests.moneybin.test_services.test_sync_completeness import (
        _bind,  # pyright: ignore[reportPrivateUsage]  # shared synthetic fixture
        _history,  # pyright: ignore[reportPrivateUsage]  # shared synthetic fixture
    )

    _install_cash_flow_view(db)
    data = source()
    data.outcomes = [
        ScopeOutcome(
            account_id="acct",
            native_scope=_history(1).accounts[0].native_scope,
            window=data.batches[0].window,
            status="partial",
            error_code="provider_error",
        )
    ]
    load(db, data, status="partial")
    _bind(db)
    result = get_report_catalog().execute(
        db,
        report_id="core:cash_flow",
        parameters={
            "from_month": "2026-09" if empty else "2026-01",
            "to_month": "2026-09",
        },
        limit=100,
    )
    assert bool(result.records) is not empty
    assert "Some transaction data may be incomplete" in (result.degraded_reason or "")
    assert "retrieval_partial" not in (result.degraded_reason or "")
    assert "sync_completeness" not in result.to_envelope().to_dict()["summary"]


def test_cashflow_without_evidence_has_normal_result_without_warning(
    db: Database,
) -> None:
    from moneybin.reports._framework.catalog import get_report_catalog

    _install_cash_flow_view(db)
    result = get_report_catalog().execute(
        db,
        report_id="core:cash_flow",
        parameters={"from_month": "2026-01"},
        limit=100,
    )
    assert result.records
    assert result.degraded_reason is None
    assert "sync_completeness" not in result.to_envelope().to_dict()["summary"]


@pytest.mark.parametrize(
    ("month", "warn"),
    [
        ("2026-01", False),
        ("2025-09", True),
        ("2026-07", True),
        ("2026-08", True),
        ("2026-09", True),
    ],
)
def test_spending_warning_uses_disjoint_calculation_windows(
    db: Database, month: str, warn: bool
) -> None:
    from calendar import monthrange
    from datetime import UTC, datetime, timedelta

    from moneybin.connectors.sync_models import (
        ScopeOutcome,
        SimpleFINV2ConnectionScope,
        UTCWindow,
    )
    from moneybin.reports._framework.catalog import get_report_catalog
    from tests.moneybin.test_extractors.test_simplefin_extractor import load, source

    _install_spending_trend(db)
    start = datetime.fromisoformat(month + "-01").replace(tzinfo=UTC)
    end = start + timedelta(days=monthrange(start.year, start.month)[1])
    data = source()
    data.outcomes = [
        ScopeOutcome(
            account_id="acct",
            native_scope=SimpleFINV2ConnectionScope(
                kind="simplefin_v2_connection", conn_id="native-connection"
            ),
            window=UTCWindow(start=start, end=end),
            status="failed",
            error_code="upstream_unavailable",
        )
    ]
    data.batches = []
    load(db, data, status="failed")
    result = get_report_catalog().execute(
        db,
        report_id="core:spending_trend",
        parameters={"from_month": "2026-09", "to_month": "2026-09"},
        limit=100,
    )
    assert (
        "Some transaction data may be incomplete" in (result.degraded_reason or "")
    ) is warn


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        ("0001-01", "0001-01"),
        ("0001-02", "0001-02"),
        (None, "0001-02"),
        ("0001-01", None),
    ],
)
def test_spending_comparison_windows_respect_supported_date_floor(
    db: Database, lower: str | None, upper: str | None
) -> None:
    from datetime import date

    query = spending_trend(db, from_month=lower, to_month=upper)
    assert query.sync_scope is not None
    windows = query.sync_scope.transaction_windows
    assert windows
    assert all(
        bound is None or bound >= date.min for window in windows for bound in window
    )
    if upper is not None:
        assert len(windows) == 1  # Prior-year months precede the supported calendar.


def test_spending_prior_year_window_includes_leap_month_end(db: Database) -> None:
    from datetime import date

    query = spending_trend(db, from_month="2025-02", to_month="2025-02")
    assert query.sync_scope is not None
    assert (date(2024, 2, 1), date(2024, 2, 29)) in query.sync_scope.transaction_windows


def test_an_empty_balance_drift_offers_an_assertion_not_a_narrower_filter(
    db: Database,
) -> None:
    """Narrowing an empty report cannot help; recording a balance can."""
    _install_balance_drift(db)
    spec = spec_of(balance_drift)

    def reasons(**params: Any) -> set[str]:
        result = execute_catalog_report(spec, db, max_rows=10, parameters=params)
        redacted = redact_catalog_execution(spec, result)
        return {a.reason for a in redacted.actions if isinstance(a, NextStep)}

    record = "recording a balance to check against"
    assert "showing drift rows" in reasons()
    assert record not in reasons()

    db.execute(
        "CREATE TABLE drift_shape AS SELECT * FROM reports.balance_drift WHERE false"
    )
    db.execute(
        "CREATE OR REPLACE VIEW reports.balance_drift AS SELECT * FROM drift_shape"
    )
    assert record in reasons()
    assert "showing drift rows" not in reasons()
    # A filter may be what emptied it, so the advice would be a guess.
    assert record not in reasons(status="drift")
