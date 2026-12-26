"""Every one-query check publishes account ids only in the masked field."""

from __future__ import annotations

import pytest
from sqlglot import exp, parse_one

from moneybin.database import Database
from moneybin.services.doctor_checks import (
    APP_ROW_CHECKS,
    INVESTMENT_ROW_CHECKS,
    RowCheck,
)
from moneybin.services.doctor_service import DoctorService


@pytest.mark.parametrize(
    "check", [*APP_ROW_CHECKS, *INVESTMENT_ROW_CHECKS], ids=lambda check: check.name
)
def test_a_query_that_returns_an_account_id_declares_it(check: RowCheck) -> None:
    """The first column is masked when ``names_accounts`` is set; no other is."""
    query = parse_one(check.sql, dialect="duckdb")
    assert isinstance(query, exp.Select)
    holds_account = [
        any("account_id" in column.name for column in projection.find_all(exp.Column))
        for projection in query.selects
    ]
    assert holds_account[0] is check.names_accounts
    assert not any(holds_account[1:])


def test_a_row_check_splits_the_account_from_the_rest_of_the_row(db: Database) -> None:
    check = RowCheck(
        name="positions",
        subject="positions",
        sql="SELECT * FROM (VALUES ('000011112222', 'sec1', 'x'), ('acct2', 'sec2', 'y'))",
        detail="{count} position(s)",
        names_accounts=True,
    )
    result = DoctorService(db)._run_row_check(check)  # pyright: ignore[reportPrivateUsage]  # the shared runner
    assert result.affected_ids == ["sec1:x", "sec2:y"]
    assert result.account_ids == ["000011112222", "acct2"]
