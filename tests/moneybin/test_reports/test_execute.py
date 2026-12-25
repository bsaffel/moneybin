"""Tests for run_report — execute, classify, redact, envelope fields."""

from __future__ import annotations

from dataclasses import replace

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError, next_step_text
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.reports._framework.contract import (
    Binding,
    OutputColumn,
    ReportQuery,
    ReportSpec,
)
from moneybin.reports._framework.execute import (
    HOME_CURRENCY_HINT,
    ReportResult,
    execute_catalog_report,
    redact_catalog_execution,
    run_report,
    truncate_execution,
)
from moneybin.reports._framework.introspect import build_spec
from moneybin.tables import TableRef
from tests.moneybin.test_reports._metadata import TEST_SEMANTICS, output_columns

_VIEW = TableRef("reports", "test_summary")


def _summary(db: Database, *, top: int = 50) -> ReportQuery:
    """Per-account amount + count summary.

    Args:
        db: Open read-only database connection.
        top: Maximum rows to return.
    """
    return ReportQuery(
        "SELECT account_id, amount, txn_count FROM reports.test_summary "
        "ORDER BY account_id LIMIT ?",
        [Binding(top, DataClass.AGGREGATE)],
        actions=("reports.next",),
        period="all time",
    )


def _spec(
    classes: dict[str, DataClass] | None = None, *, name: str = "summary"
) -> ReportSpec:
    declared = classes or {
        "account_id": DataClass.ACCOUNT_IDENTIFIER,
        "amount": DataClass.TXN_AMOUNT,
        "txn_count": DataClass.AGGREGATE,
    }
    return build_spec(
        _summary,
        report_id=f"test:{name}",
        name=name,
        view=_VIEW,
        classes=declared,
        parameter_classes={"top": DataClass.AGGREGATE},
        columns=output_columns(declared),
        semantics=TEST_SEMANTICS,
    )


def test_run_report_masks_critical_and_sets_tier(reports_db: Database) -> None:
    result = run_report(_spec(), reports_db, max_rows=50)
    assert isinstance(result, ReportResult)
    # CRITICAL account_id masked to ****<last4>; tier is the max over columns.
    by_acct = {r["account_id"]: r for r in result.records}
    assert set(by_acct) == {"****2222", "****8888"}
    assert result.tier is Tier.CRITICAL
    # Non-critical columns pass through in the clear.
    assert by_acct["****2222"]["txn_count"] == 2
    assert by_acct["****8888"]["txn_count"] == 1
    assert set(result.classes_returned) == {
        "account_identifier",
        "txn_amount",
        "aggregate",
    }


def test_run_report_truncates(reports_db: Database) -> None:
    result = run_report(_spec(), reports_db, max_rows=1)
    assert result.truncated is True
    assert len(result.records) == 1
    assert result.total_count == 2


@pytest.mark.parametrize(
    "ending",
    [
        "",
        ";",
        " WHERE ';' = ';'",
        " -- all",
        "; -- all",
        ";; /* all; */",
        " -- it's; all",
    ],
)
def test_a_capped_report_counts_every_matching_row(db: Database, ending: str) -> None:
    """``total_count`` is the true total, not the one row past the cap."""

    def many(db: Database) -> ReportQuery:
        """Ten rows, however the statement ends."""
        return ReportQuery(f"SELECT i AS txn_count FROM range(10) t(i){ending}", [])  # noqa: S608  # building test input string

    classes = {"txn_count": DataClass.AGGREGATE}
    spec = build_spec(
        many,
        report_id="test:many",
        name="many",
        view=_VIEW,
        classes=classes,
        parameter_classes={},
        columns=output_columns(classes),
        semantics=TEST_SEMANTICS,
    )

    capped = run_report(spec, db, max_rows=2)
    assert (len(capped.records), capped.total_count) == (2, 10)
    assert capped.truncated is True

    # The converting path defers its cap, and must keep the count it was given.
    deferred = execute_catalog_report(spec, db, max_rows=2, defer_truncation=True)
    cut = truncate_execution(replace(deferred, pending_limit=2))
    assert (len(cut.records), cut.total_count) == (2, 10)

    whole = run_report(spec, db, max_rows=50)
    assert (len(whole.records), whole.total_count) == (10, 10)


def test_run_report_passes_params_to_runner(reports_db: Database) -> None:
    result = run_report(_spec(), reports_db, max_rows=50, top=1)
    assert len(result.records) == 1  # runner bound LIMIT 1
    assert result.truncated is False


def test_execute_catalog_report_exposes_raw_execution_before_public_redaction(
    reports_db: Database,
) -> None:
    spec = _spec()

    raw = execute_catalog_report(spec, reports_db, max_rows=10, parameters={"top": 1})
    public = run_report(spec, reports_db, max_rows=10, top=1)

    assert raw.report_id == "test:summary"
    assert raw.parameters == {"top": 1}
    assert raw.sql is not None
    assert raw.sql.startswith("SELECT account_id, amount, txn_count")
    assert raw.columns == ["account_id", "amount", "txn_count"]
    assert raw.column_types == ["VARCHAR", "DECIMAL(38,2)", "BIGINT"]
    assert raw.output_classes == public.output_classes
    assert raw.records[0]["account_id"] == "acct_11112222"
    assert public.records[0]["account_id"] == "****2222"
    assert raw.actions == ["reports.next"]
    assert raw.period == "all time"
    assert raw.semantics is spec.semantics
    assert raw.provenance == ("reports.test_summary",)


def test_a_stale_saved_query_fails_without_echoing_its_sql(
    reports_db: Database,
) -> None:
    """An upstream change must not turn a saved report into a disclosure.

    A saved report's SQL is user-authored and can carry an inline literal. When an
    upstream rename invalidates it, DuckDB's binder error echoes the statement it
    failed to bind, and ``handle_cli_errors`` re-raises an *unclassified*
    exception — so ``reports run`` and ``export report`` would print a traceback
    carrying that literal. The MCP wrapper masks unclassified failures; the CLI
    does not, so the boundary itself has to classify the failure and drop the SQL.
    """

    def stale(db: Database) -> ReportQuery:  # report contract handle
        """Saved query naming a column no longer present upstream.

        Args:
            db: Open read-only database connection.
        """
        return ReportQuery(
            "SELECT account_id FROM reports.test_summary "
            "WHERE routing_number = '021000021'",
            [],
            actions=("reports.next",),
            period="all time",
        )

    classes = {"account_id": DataClass.ACCOUNT_IDENTIFIER}
    spec = build_spec(
        stale,
        report_id="test:stale",
        name="stale",
        view=_VIEW,
        classes=classes,
        parameter_classes={},
        columns=output_columns(classes),
        semantics=TEST_SEMANTICS,
    )

    with pytest.raises(UserError) as exc_info:
        execute_catalog_report(spec, reports_db, max_rows=10)

    assert exc_info.value.code == error_codes.REPORT_QUERY_EXECUTION_FAILED
    message = str(exc_info.value)
    assert "021000021" not in message
    assert "routing_number" not in message


def test_masked_output_carries_the_inspection_hint(reports_db: Database) -> None:
    """R3: a ``'*****'`` with no explanation is a two-call fix.

    The hint names the CLI command because the verify surface has no MCP
    identity — R3 requires it bind only to an admitted surface.
    """
    result = run_report(_spec(), reports_db, max_rows=50)

    texts = [next_step_text(action) for action in result.actions]
    hints = [text for text in texts if "reports explain" in text]
    assert len(hints) == 1
    assert "test:summary" in hints[0]
    assert "account_id" in hints[0]
    # Names what actually masked, not what is merely sensitive: `amount` is
    # TXN_AMOUNT (HIGH) and today's transform table passes HIGH through, so it
    # comes back in the clear and there is nothing to explain about it. When
    # HIGH transforms are wired, `mask_strength` starts reporting it here with no
    # edit to this code — the hint is measured from the transform, not the tier.
    assert "amount" not in hints[0]
    # The runner's own hint keeps its position; the framework's is appended.
    assert result.actions[0] == "reports.next"


def test_unmasked_output_carries_no_inspection_hint(reports_db: Database) -> None:
    """The over-explaining twin: no column masks, so there is nothing to explain.

    Written deliberately because no test in this repo fails on *over*-hinting,
    the same asymmetry that let three over-masking regressions ship in #340.
    """
    unmasked = {
        "account_id": DataClass.RECORD_ID,
        "amount": DataClass.AGGREGATE,
        "txn_count": DataClass.AGGREGATE,
    }
    result = run_report(_spec(unmasked, name="open"), reports_db, max_rows=50)

    assert result.records[0]["account_id"] == "acct_11112222"
    assert result.actions == ["reports.next"]


_OPEN_CLASSES = {
    "account_id": DataClass.RECORD_ID,
    "amount": DataClass.TXN_AMOUNT,
    "txn_count": DataClass.AGGREGATE,
}


def _home_basis_spec(name: str = "home_basis") -> ReportSpec:
    """A synthetic report declaring one ``currency_basis="home"`` money column."""
    return build_spec(
        _summary,
        report_id=f"test:{name}",
        name=name,
        view=_VIEW,
        classes=_OPEN_CLASSES,
        parameter_classes={"top": DataClass.AGGREGATE},
        columns=(
            OutputColumn("account_id", "Synthetic grain.", DataClass.RECORD_ID),
            OutputColumn(
                "amount",
                "Synthetic home-priced balance.",
                DataClass.TXN_AMOUNT,
                money_kind="balance",
                currency_basis="home",
            ),
            OutputColumn("txn_count", "Synthetic count.", DataClass.AGGREGATE),
        ),
        semantics=TEST_SEMANTICS,
    )


def test_unset_home_currency_names_the_setting_that_fills_the_total(
    reports_db: Database,
) -> None:
    """A NULL home-currency total with no stated cause reads as broken rates.

    Every new profile — and ``moneybin demo`` — starts with no home currency, so
    a report declaring a home-basis column answers with nothing in it. Without
    this hint the response names no setting, and a single-currency user concludes
    the FX spine failed.
    """
    spec = _home_basis_spec()
    execution = execute_catalog_report(spec, reports_db, max_rows=50)
    assert execution.home_currency is None

    result = redact_catalog_execution(spec, execution)

    assert result.actions == ["reports.next", HOME_CURRENCY_HINT]
    assert HOME_CURRENCY_HINT.cli == ("profile", "set", "home_currency", "<CODE>")


def test_set_home_currency_carries_no_hint(reports_db: Database) -> None:
    """The over-explaining twin: the setting is already made, so say nothing."""
    spec = _home_basis_spec(name="home_basis_set")
    execution = replace(
        execute_catalog_report(spec, reports_db, max_rows=50),
        home_currency="USD",
    )

    result = redact_catalog_execution(spec, execution)

    assert result.actions == ["reports.next"]


def test_existing_home_currency_recovery_is_not_duplicated(
    reports_db: Database,
) -> None:
    spec = _home_basis_spec()
    execution = replace(
        execute_catalog_report(spec, reports_db, max_rows=50),
        actions=[HOME_CURRENCY_HINT],
    )

    result = redact_catalog_execution(spec, execution)

    assert result.actions == [HOME_CURRENCY_HINT]


def test_a_report_with_no_home_basis_column_carries_no_hint(
    reports_db: Database,
) -> None:
    """Gated on the declared column, so a report that never converts stays quiet.

    ``applied_rates`` would be the wrong gate — it is false in exactly the case
    the hint explains — so the declaration is what keeps this off the reports
    that hold no home-currency column at all.
    """
    spec = _spec(_OPEN_CLASSES, name="no_home_basis")
    execution = execute_catalog_report(spec, reports_db, max_rows=50)
    assert execution.home_currency is None

    result = redact_catalog_execution(spec, execution)

    assert result.actions == ["reports.next"]
