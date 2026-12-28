"""A low result cannot reveal filters outside the connection approval."""

from unittest.mock import patch

import pytest

from moneybin import error_codes
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.sharing_consent import (
    open_sharing_gate,
    require_consent_for_query,
    sharing_gate_scope,
)
from moneybin.privacy import sql_query
from moneybin.privacy.taxonomy import DataClass
from tests.moneybin.test_mcp.remote.test_context import active_request as _request
from tests.moneybin.test_mcp.remote.test_egress import approved_sharing as _sharing

authorized_request = _request
approved_sharing = _sharing
_COUNT = "SELECT count(*) AS n FROM core.fct_transactions"


@pytest.mark.usefixtures("approved_sharing")
@pytest.mark.parametrize(
    ("query", "allow_amount", "allowed"),
    [
        (_COUNT, False, True),
        (
            "SELECT count(*) FROM core.dim_accounts WHERE routing_number IS NOT NULL",
            False,
            False,
        ),
        (_COUNT + " WHERE amount < 0", False, False),
        (_COUNT + " WHERE amount < 0", True, True),
        (_COUNT + " WHERE amount < 0 AND description IS NOT NULL", True, False),
        ("SELECT t FROM core.fct_transactions AS t", True, False),
        (
            "SELECT count(*) FROM raw.synthetic_inputs WHERE note IS NOT NULL",
            True,
            False,
        ),
    ],
)
async def test_preflight_checks_all_inputs_before_execution(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    query: str,
    allow_amount: bool,
    allowed: bool,
) -> None:
    authority, original = authorized_request
    classes = {DataClass.AGGREGATE}
    if allow_amount:
        classes.add(DataClass.TXN_AMOUNT)
    approval = original.grant.approval.model_copy(
        update={
            "classes": frozenset(classes),
            "operations": frozenset({"sql_query.read"}),
        }
    )
    await authority.approve(approval)
    request = await authority.register_request(approval.connection, "sql_query.read")
    with get_database(read_only=False) as db:
        db.execute("CREATE TABLE raw.synthetic_inputs (note VARCHAR)")
        with (
            remote_request_scope(
                authority, request, profile_id="alpha", verified_host="claude-ai"
            ),
            sharing_gate_scope(open_sharing_gate()),
            patch.object(
                sql_query,
                "_fetch",
                wraps=sql_query._fetch,  # pyright: ignore[reportPrivateUsage]  # observe SQL dispatch
            ) as fetch,
        ):
            if allowed:
                sql_query.execute_sql_query(
                    db, query, max_rows=1, read_gate=require_consent_for_query
                )
                fetch.assert_called_once()
            else:
                with pytest.raises(UserError) as denied:
                    sql_query.execute_sql_query(
                        db, query, max_rows=1, read_gate=require_consent_for_query
                    )
                assert denied.value.code == error_codes.PRIVACY_SHARING_CONSENT_REQUIRED
                fetch.assert_not_called()


@pytest.mark.usefixtures("approved_sharing")
async def test_query_rechecks_current_connection_policy(
    authorized_request: tuple[RemoteAuthority, RemoteRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    authority, request = authorized_request
    with (
        get_database(read_only=True) as db,
        remote_request_scope(
            authority, request, profile_id="alpha", verified_host="claude-ai"
        ),
        sharing_gate_scope(open_sharing_gate()),
    ):
        monkeypatch.setattr(
            "moneybin.privacy.authorization.DISCLOSURE_POLICY_VERSION", "changed"
        )
        with pytest.raises(UserError) as denied:
            require_consent_for_query(db, _COUNT)
        assert denied.value.code == error_codes.PRIVACY_SHARING_CONSENT_REQUIRED
