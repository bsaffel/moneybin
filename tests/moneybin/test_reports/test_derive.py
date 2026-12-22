"""Tests for the saved-report save contract in ``reports/_framework/derive.py``.

``test_user_reports.py`` drives the same pipeline *through* the service. These
sit at the contract itself: which schemas a durable report may read, and what a
report that reads one of the newly-opened schemas can and cannot become.
"""

from __future__ import annotations

from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.sql_query import (
    ALLOWED_QUERY_SCHEMAS,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import ParamSpec
from moneybin.reports._framework.derive import SAVE_SCHEMAS
from moneybin.reports._framework.explain import explain_report
from moneybin.services.user_reports_service import UserReportsService


def _param(name: str, annotation: type = str, **overrides: Any) -> ParamSpec:
    """One declared parameter; ``data_class`` is derived, never read from here."""
    declared: dict[str, Any] = {
        "name": name,
        "annotation": annotation,
        "default": None,
        "required": True,
        "help": "",
        "data_class": DataClass.UNRESOLVED,
    }
    return ParamSpec(**(declared | overrides))


def test_save_schemas_tracks_the_query_gate() -> None:
    """Whatever a user may read ad hoc, they may also save a report over.

    Asserted as equality against the live constant rather than against a literal
    set, so the two can only be changed together. Two hand-kept copies of one
    allowlist is exactly how a schema ends up readable through ``sql_query`` and
    refused at save — or, far worse, the reverse.
    """
    assert SAVE_SCHEMAS == ALLOWED_QUERY_SCHEMAS


@pytest.fixture
def prep_db(saved_db: Database) -> Database:
    """``saved_db`` plus a prep model, deployed as a VIEW the way SQLMesh does."""
    saved_db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    saved_db.execute(
        "CREATE OR REPLACE VIEW prep.int_transactions__merged AS "
        "SELECT transaction_id, amount FROM core.fct_transactions"
    )
    return saved_db


def test_saved_prep_report_is_not_materializable(prep_db: Database) -> None:
    """A saved ``prep`` report runs, and reports itself unable to graduate.

    The load-bearing check on the decision that ``SAVE_SCHEMAS`` may simply track
    the query gate. Widening the save allowlist is safe only because a *second*,
    independent allowlist governs graduation into a materialized ``reports.*``
    view: ``report_materialization.DERIVABLE_UPSTREAM_SCHEMAS`` is ``{core, app}``,
    and ``assert_acyclic`` refuses anything else before lineage resolution runs.
    So the save succeeds, the report serves rows under its derived contract, and
    ``reports explain`` says plainly why it can never become a SQLMesh model.

    If this ever passes only because the save was refused, it proves nothing —
    hence the assertion that the report actually saved and that the blocker names
    the schema rather than merely being non-empty.
    """
    outcome = UserReportsService(prep_db).create(
        name="prep-peek",
        query_sql="SELECT transaction_id FROM prep.int_transactions__merged",
        actor="test",
    )

    explanation = explain_report(prep_db, handle=outcome.report_id, parameters={})

    assert explanation.graduation == "blocked"
    assert any("prep" in blocker for blocker in explanation.graduation_blockers)


def test_an_undeclared_raw_prep_parameter_may_have_a_default(
    prep_db: Database,
) -> None:
    """An undeclared column is not sensitive, so its default is publishable."""
    outcome = UserReportsService(prep_db).create(
        name="internal-default",
        query_sql=(
            "SELECT transaction_id FROM prep.int_transactions__merged "
            "WHERE transaction_id = $txn"
        ),
        actor="test",
        params=[_param("txn", str, default="north branch", required=False)],
    )

    assert outcome.report_id


def test_a_report_stored_with_the_floored_class_still_loads_and_runs(
    prep_db: Database,
) -> None:
    """Reports saved before the value-shape scan was removed name a retired class."""
    outcome = UserReportsService(prep_db).create(
        name="old-report",
        query_sql="SELECT transaction_id FROM prep.int_transactions__merged",
        actor="test",
    )
    prep_db.execute(
        "UPDATE app.user_reports SET classes = ? WHERE report_id = ?",
        ['{"transaction_id": "floored"}', outcome.report_id],
    )
    stored = prep_db.execute("SELECT classes FROM app.user_reports").fetchone()
    assert stored is not None
    assert "floored" in str(stored[0])

    explanation = explain_report(prep_db, handle=outcome.report_id, parameters={})

    assert [column.data_class for column in explanation.columns] == [DataClass.INTERNAL]


def test_an_above_low_passthrough_default_is_still_refused(saved_db: Database) -> None:
    """The non-regression, proven at the call site rather than at the predicate.

    ``TXN_AMOUNT`` is HIGH tier and *passes through* today (PR 3 adds bucketing),
    so it is the exact shape that a mask-strength-only gate would have started
    ALLOWING — a silent widening of ``core``/``app`` by a change meant only to
    add ``raw``/``prep``. The existing refusal tests all use CRITICAL columns,
    which mask, so none of them would have caught it.

    The default is a plain small integer, not a balance: what is under test is
    that the *class* refuses a default at all, and a realistic amount would put a
    financial value in the repo for no added coverage.
    """
    with pytest.raises(UserError) as caught:
        UserReportsService(saved_db).create(
            name="amount-default",
            query_sql="SELECT transaction_id FROM core.fct_transactions WHERE amount = $amt",
            actor="test",
            params=[_param("amt", int, default=1, required=False)],
        )

    assert caught.value.code == error_codes.REPORT_PARAMETER_DEFAULT_NOT_ALLOWED
