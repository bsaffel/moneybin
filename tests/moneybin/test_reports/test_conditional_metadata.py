"""The report row filter must keep action evidence aligned."""

import pytest

from moneybin.database import Database
from moneybin.errors import NextStep
from moneybin.mcp.remote.egress import (
    _authorize_metadata,  # pyright: ignore[reportPrivateUsage]  # strict egress boundary
)
from moneybin.reports._framework.execute import (
    build_catalog_execution,
    redact_catalog_execution,
)
from moneybin.reports._framework.registry import spec_of
from moneybin.reports.definitions.balance_drift import balance_drift


@pytest.mark.parametrize("has_rows", [False, True])
def test_balance_hints_and_evidence_follow_the_final_rows(
    reports_db: Database, has_rows: bool
) -> None:
    spec = spec_of(balance_drift)
    query = balance_drift(reports_db)
    execution = build_catalog_execution(
        spec,
        parameters={},
        sql=query.sql,
        records=[{"status": "clean"}] if has_rows else [],
        columns=["status"],
        column_types=["VARCHAR"],
        max_rows=10,
        actions=list(query.actions),
    )
    envelope = redact_catalog_execution(spec, execution).to_envelope()
    assert envelope.actions == [
        action.for_mcp()
        for action in query.actions
        if isinstance(action, NextStep)
        and action.when == ("rows" if has_rows else "empty")
    ]
    _, facts = _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)
    assert facts["actions"].matches(envelope.actions)
