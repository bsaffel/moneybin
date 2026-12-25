"""What a saved report over an internal schema can and cannot become.

``test_user_reports.py`` drives the save pipeline through the service, and
``test_dynamic.py`` covers what it refuses.
"""

from __future__ import annotations

import pytest

from moneybin.database import Database
from moneybin.reports._framework.explain import explain_report
from moneybin.services.user_reports_service import UserReportsService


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

    The load-bearing check on the decision that a save may read whatever
    ``sql_query`` may. The wider allowlist is safe only because a *second*,
    independent allowlist governs graduation into a materialized ``reports.*``
    view: ``report_materialization.DERIVABLE_UPSTREAM_SCHEMAS`` is ``{core, app}``,
    and ``assert_acyclic`` refuses anything else before lineage resolution runs.
    So the save succeeds, the report serves rows and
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
