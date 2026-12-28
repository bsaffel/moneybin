"""Tests for GSheetConnectionService."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from typing import Any
from unittest.mock import patch

import pytest

from moneybin.connectors.gsheet import errors as gsheet_errors
from moneybin.connectors.gsheet.connection_service import (
    AmbiguousDetectionError,
    ConnectionRequest,
    GSheetConnectionService,
    LowConfidenceError,
    rows_to_df,
)
from moneybin.connectors.gsheet.errors import GSheetError
from moneybin.connectors.gsheet.pull_service import GSheetPullService
from moneybin.connectors.gsheet.testing.fake_oauth_client import TestOAuthClient
from moneybin.connectors.gsheet.testing.fake_sheets_client import (
    FakeSheetTab,
    FakeWorkbook,
    TestSheetsClient,
)
from moneybin.database import Database
from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.export_destinations_repo import ExportDestinationsRepo
from moneybin.repositories.gsheet_connections_repo import (
    GSheetConnectionExportDestinationConflictError,
)
from moneybin.services.account_service import AccountNotFoundError
from moneybin.services.withheld_accounts import withheld_accounts
from moneybin.tables import (
    GSHEET_SEEDS,
    TABULAR_ACCOUNTS,
    TABULAR_TRANSACTIONS,
)
from tests.moneybin.db_helpers import spy_restate


def test_connect_rejects_an_unknown_account_id_before_the_sheets_api(
    in_memory_db: Database,
) -> None:
    service, sheets, oauth = _make_service(in_memory_db)
    oauth.revoke()
    sheets.inject_error_for("metadata", AssertionError("API must not be called"))

    with pytest.raises(AccountNotFoundError) as refused:
        service.connect(
            ConnectionRequest(
                url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
                account="999900001111",
            )
        )

    assert "999900001111" not in str(refused.value)
    assert oauth.authorize_called == 0


def _confirmation_count(outcome: str) -> float:
    """Return the aggregate GSheet confirmation count across confidence tiers."""
    return sum(
        IMPORT_CONFIRMATIONS_TOTAL.labels(
            channel="gsheet",
            tier=tier,
            outcome=outcome,
        )._value.get()  # type: ignore[reportPrivateUsage]  # test metric
        for tier in ("low", "medium", "high")
    )


def _make_service(
    db: Database,
) -> tuple[GSheetConnectionService, TestSheetsClient, TestOAuthClient]:
    oauth = TestOAuthClient(authorized=True)
    sheets = TestSheetsClient()
    svc = GSheetConnectionService(db=db, sheets_client=sheets, oauth_client=oauth)
    return svc, sheets, oauth


def test_stored_connection_instants_reach_payload_as_canonical_utc(
    in_memory_db: Database,
) -> None:
    from moneybin.adapters.gsheet_adapters import gsheet_connection_row
    from moneybin.protocol.envelope import serialize_payload

    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-temporal", _seed_workbook(gid=0))
    connection = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-temporal/edit#gid=0",
            adapter="seed",
            alias="temporal",
            yes=True,
            no_initial_pull=True,
        )
    ).connection
    in_memory_db.execute(
        "UPDATE app.gsheet_connections SET last_pull_at = "
        "TIMESTAMPTZ '2025-11-02 01:30:00.123456-04:00', last_success_at = "
        "TIMESTAMPTZ '2025-11-02 01:31:00-04:00' WHERE connection_id = ?",
        [connection.connection_id],
    )
    loaded = svc.get(connection.connection_id)
    assert loaded is not None
    payload = serialize_payload(gsheet_connection_row(loaded))
    assert payload["last_pull_at"] == "2025-11-02T05:30:00.123456Z"
    assert payload["last_success_at"] == "2025-11-02T05:31:00.000000Z"


def test_connect_rejects_export_overlap_before_oauth_or_sheets_api(
    in_memory_db: Database,
) -> None:
    ExportDestinationsRepo(in_memory_db).set_sheets(
        name="dashboard",
        spreadsheet_id="ss-output",
        managed_tab_prefix="MB",
        actor="test",
    )
    service, sheets, oauth = _make_service(in_memory_db)
    oauth.revoke()
    sheets.inject_error_for("metadata", AssertionError("API must not be called"))

    with pytest.raises(
        GSheetConnectionExportDestinationConflictError, match="export destination"
    ):
        service.connect(
            ConnectionRequest(
                url="https://docs.google.com/spreadsheets/d/ss-output/edit#gid=0"
            )
        )

    assert oauth.authorize_called == 0


def _tiller_workbook() -> FakeWorkbook:
    return FakeWorkbook(
        title="Tiller Foundation",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=[
                    "Date",
                    "Description",
                    "Category",
                    "Amount",
                    "Account",
                ],
                rows=[
                    [
                        "2026-01-15",
                        "Whole Foods",
                        "Groceries",
                        "-87.42",
                        "Chase Checking",
                    ]
                ],
            )
        ],
    )


def _seed_workbook(gid: int = 99) -> FakeWorkbook:
    return FakeWorkbook(
        title="Personal Finance",
        tabs=[
            FakeSheetTab(
                name="Subscriptions",
                gid=gid,
                headers=["Name", "Amount", "Next Charge"],
                rows=[["Netflix", "15.49", "2026-02-15"]],
            )
        ],
    )


def _inverted_sign_workbook(*, include_unknown_amount: bool = False) -> FakeWorkbook:
    """Single-amount credit export that triggers negative-is-income inference."""
    headers = ["Date", "Description", "Transaction Credit"]
    rows = [
        ["2026-01-15", "Whole Foods", "87.42"],
        ["2026-01-20", "Payment", "-250.00"],
    ]
    if include_unknown_amount:
        headers.append("Other Amount")
        rows[0].append("42.00")
        rows[1].append("-60.00")
    return FakeWorkbook(
        title="Card Transactions",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=headers,
                rows=rows,
            )
        ],
    )


def _split_sign_workbook(*, include_unknown_amount: bool = False) -> FakeWorkbook:
    """Split debit/credit export whose positive cells carry source-role polarity."""
    headers = ["Date", "Description", "Debit", "Credit"]
    rows = [
        ["2026-01-15", "Whole Foods", "87.42", ""],
        ["2026-01-20", "Payment", "", "250.00"],
    ]
    if include_unknown_amount:
        headers.append("Other Amount")
        rows[0].append("87.42")
        rows[1].append("250.00")
    return FakeWorkbook(
        title="Card Transactions",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=headers,
                rows=rows,
            )
        ],
    )


def test_connect_transactions_high_confidence(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _tiller_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter=None,
        new_account="Chase Checking",
        yes=True,
    )
    result = svc.connect(req)
    assert result.connection.adapter == "transactions"
    assert result.initial_pull is not None
    assert result.initial_pull.rows_inserted == 1


def test_connect_inferred_inversion_requires_sign_before_write_or_pull(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssCredit", _inverted_sign_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ssCredit/edit#gid=0",
        adapter="transactions",
        new_account="Card",
        yes=True,
    )

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(gsheet_errors.GSheetSignConfirmationRequiredError) as exc_info,
    ):
        svc.connect(req)

    error = exc_info.value
    assert isinstance(error, GSheetError)
    assert error.proposed_convention == "negative_is_income"
    assert error.evidence_header == "Transaction Credit"
    assert "invert every transaction amount" in error.message
    assert "--sign negative_is_income" in error.message
    assert svc.list_connections() == []
    pull.assert_not_called()


def test_connect_rejects_inferred_sign_from_discarded_amount_source(
    in_memory_db: Database,
) -> None:
    """A replacement amount source cannot inherit sign evidence from another column."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ssReplacedAmount",
        _inverted_sign_workbook(include_unknown_amount=True),
    )

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(GSheetError) as exc_info,
    ):
        svc.connect(
            ConnectionRequest(
                url=(
                    "https://docs.google.com/spreadsheets/d/ssReplacedAmount/edit#gid=0"
                ),
                adapter="transactions",
                new_account="Card",
                column_mapping={"Other Amount": "amount"},
                yes=True,
                human_sign_confirmation=True,
            )
        )

    assert not isinstance(
        exc_info.value,
        gsheet_errors.GSheetSignConfirmationRequiredError,
    )
    assert "Other Amount" in str(exc_info.value)
    assert "--sign" in str(exc_info.value)
    assert svc.list_connections() == []
    pull.assert_not_called()


def test_connect_explicit_negative_is_income_sign_succeeds(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssCredit", _inverted_sign_workbook())

    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssCredit/edit#gid=0",
            adapter="transactions",
            new_account="Card",
            sign="negative_is_income",
            yes=True,
            no_initial_pull=True,
        )
    )

    assert result.connection.sign_convention == "negative_is_income"


def test_connect_rejects_split_sign_for_single_amount_before_write_or_pull(
    in_memory_db: Database,
) -> None:
    """A single amount mapping cannot persist the split-only convention."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssSingleSplitSign", _tiller_workbook())

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(GSheetError, match="single amount mapping"),
    ):
        svc.connect(
            ConnectionRequest(
                url=(
                    "https://docs.google.com/spreadsheets/d/"
                    "ssSingleSplitSign/edit#gid=0"
                ),
                adapter="transactions",
                new_account="Card",
                sign="split_debit_credit",
                yes=True,
            )
        )

    assert svc.list_connections() == []
    pull.assert_not_called()


def test_connect_yes_does_not_confirm_inferred_sign(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssCredit", _inverted_sign_workbook())

    with pytest.raises(gsheet_errors.GSheetSignConfirmationRequiredError):
        svc.connect(
            ConnectionRequest(
                url="https://docs.google.com/spreadsheets/d/ssCredit/edit#gid=0",
                adapter="transactions",
                new_account="Card",
                yes=True,
                no_initial_pull=True,
            )
        )


def test_internal_human_sign_confirmation_succeeds_without_persisting_signal(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssCredit", _inverted_sign_workbook())

    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssCredit/edit#gid=0",
            adapter="transactions",
            new_account="Card",
            yes=True,
            human_sign_confirmation=True,
            no_initial_pull=True,
        )
    )

    assert result.connection.sign_convention == "negative_is_income"
    before = _confirmation_count("accepted")

    with pytest.raises(gsheet_errors.GSheetSignConfirmationRequiredError):
        svc.reconnect(result.connection.connection_id, yes=True)
    assert _confirmation_count("accepted") == before

    reconnected = svc.reconnect(
        result.connection.connection_id,
        yes=True,
        human_sign_confirmation=True,
    )
    assert reconnected.connection.sign_convention == "negative_is_income"
    assert _confirmation_count("accepted") == before + 1


def test_split_debit_override_requires_human_then_loads_negative_expense(
    in_memory_db: Database,
) -> None:
    """Selecting detected Debit as amount preserves its expense polarity."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssSplitDebit", _split_sign_workbook())
    request = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ssSplitDebit/edit#gid=0",
        adapter="transactions",
        new_account="Card",
        column_mapping={"Debit": "amount"},
        yes=True,
    )

    before = _confirmation_count("overridden")

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(gsheet_errors.GSheetSignConfirmationRequiredError) as exc_info,
    ):
        svc.connect(request)

    assert exc_info.value.proposed_convention == "negative_is_income"
    assert exc_info.value.evidence_header == "Debit"
    assert svc.list_connections() == []
    pull.assert_not_called()
    assert _confirmation_count("overridden") == before

    approved = svc.connect(replace(request, human_sign_confirmation=True))

    assert approved.connection.column_mapping["Debit"] == "amount"
    assert approved.connection.sign_convention == "negative_is_income"
    assert approved.initial_pull is not None
    amounts = in_memory_db.execute(
        "SELECT amount FROM raw.tabular_transactions "
        "WHERE source_origin = ? ORDER BY transaction_date",
        [approved.connection.connection_id],
    ).fetchall()
    assert amounts == [(Decimal("-87.42"),)]
    assert _confirmation_count("overridden") == before + 1


def test_split_credit_override_retains_positive_income_polarity(
    in_memory_db: Database,
) -> None:
    """Selecting detected Credit as amount keeps the split transform's income sign."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssSplitCredit", _split_sign_workbook())

    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssSplitCredit/edit#gid=0",
            adapter="transactions",
            new_account="Card",
            column_mapping={"Credit": "amount"},
            yes=True,
        )
    )

    assert result.connection.sign_convention == "negative_is_expense"
    amounts = in_memory_db.execute(
        "SELECT amount FROM raw.tabular_transactions WHERE source_origin = ?",
        [result.connection.connection_id],
    ).fetchall()
    assert amounts == [(Decimal("250.00"),)]


def test_split_override_with_unknown_source_role_requires_explicit_sign(
    in_memory_db: Database,
) -> None:
    """A split-to-single source with no detected polarity is never guessed."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ssSplitUnknown",
        _split_sign_workbook(include_unknown_amount=True),
    )

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(GSheetError, match="--sign"),
    ):
        svc.connect(
            ConnectionRequest(
                url=(
                    "https://docs.google.com/spreadsheets/d/ssSplitUnknown/edit#gid=0"
                ),
                adapter="transactions",
                new_account="Card",
                column_mapping={"Other Amount": "amount"},
                yes=True,
            )
        )

    assert svc.list_connections() == []
    pull.assert_not_called()


def test_reconnect_explicit_sign_bypasses_inferred_inversion_gate(
    in_memory_db: Database,
) -> None:
    """A direct CLI reconnect sign remains an explicit human decision."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssReconnectSign", _tiller_workbook())
    connected = svc.connect(
        ConnectionRequest(
            url=("https://docs.google.com/spreadsheets/d/ssReconnectSign/edit#gid=0"),
            adapter="transactions",
            new_account="Card",
            yes=True,
            no_initial_pull=True,
        )
    )
    sheets.register_workbook("ssReconnectSign", _inverted_sign_workbook())

    reconnected = svc.reconnect(
        connected.connection.connection_id,
        yes=True,
        sign="negative_is_income",
    )

    assert reconnected.connection.sign_convention == "negative_is_income"
    assert reconnected.initial_pull is not None
    amounts = in_memory_db.execute(
        "SELECT amount FROM raw.tabular_transactions "
        "WHERE source_origin = ? ORDER BY transaction_date",
        [connected.connection.connection_id],
    ).fetchall()
    assert amounts == [(Decimal("-87.42"),), (Decimal("250.00"),)]


def test_reconnect_rejects_split_sign_for_single_amount_without_mutation(
    in_memory_db: Database,
) -> None:
    """An invalid split sign cannot update or pull an existing single mapping."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssReconnectSplitSign", _tiller_workbook())
    connected = svc.connect(
        ConnectionRequest(
            url=(
                "https://docs.google.com/spreadsheets/d/ssReconnectSplitSign/edit#gid=0"
            ),
            adapter="transactions",
            new_account="Card",
            yes=True,
        )
    )
    connection_id = connected.connection.connection_id
    before = svc.get(connection_id)
    assert before is not None
    rows_before = in_memory_db.execute(
        "SELECT amount, deleted_from_source_at "
        "FROM raw.tabular_transactions WHERE source_origin = ?",
        [connection_id],
    ).fetchall()

    with (
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(GSheetError, match="single amount mapping"),
    ):
        svc.reconnect(
            connection_id,
            yes=True,
            sign="split_debit_credit",
        )

    after = svc.get(connection_id)
    assert after == before
    rows_after = in_memory_db.execute(
        "SELECT amount, deleted_from_source_at "
        "FROM raw.tabular_transactions WHERE source_origin = ?",
        [connection_id],
    ).fetchall()
    assert rows_after == rows_before == [(Decimal("-87.42"), None)]
    pull.assert_not_called()


def test_connect_seed_explicit(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss2", _seed_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss2/edit#gid=99",
        adapter="seed",
        alias="subscriptions",
        yes=True,
    )
    result = svc.connect(req)
    assert result.connection.adapter == "seed"
    assert result.connection.alias == "subscriptions"


def test_connect_seed_requires_alias(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss2", _seed_workbook(gid=0))
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss2/edit#gid=0",
        adapter="seed",
        alias=None,
        yes=True,
    )
    with pytest.raises(GSheetError, match="alias"):
        svc.connect(req)


def test_connect_seed_alias_collision_refused(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssA", _seed_workbook(gid=0))
    sheets.register_workbook("ssB", _seed_workbook(gid=0))
    svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssA/edit#gid=0",
            adapter="seed",
            alias="subs",
            yes=True,
            no_initial_pull=True,
        )
    )
    # DuckDB raises a generic ConstraintException (subclass of Exception)
    # when the UNIQUE constraint on alias fires.
    with pytest.raises(
        Exception, match="(?i)unique|constraint"
    ):  # DuckDB raises generic Exception subclass
        svc.connect(
            ConnectionRequest(
                url="https://docs.google.com/spreadsheets/d/ssB/edit#gid=0",
                adapter="seed",
                alias="subs",
                yes=True,
                no_initial_pull=True,
            )
        )


def test_connect_low_confidence_refused_for_transactions(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ss3",
        FakeWorkbook(
            title="Random",
            tabs=[
                FakeSheetTab(
                    name="random",
                    gid=0,
                    headers=["foo", "bar"],
                    rows=[["1", "2"]],
                )
            ],
        ),
    )
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss3/edit#gid=0",
        adapter="transactions",
        yes=True,
    )
    with pytest.raises(LowConfidenceError):
        svc.connect(req)


def test_connect_falls_through_to_seed_offer_on_low_confidence(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ss3",
        FakeWorkbook(
            title="Random",
            tabs=[
                FakeSheetTab(
                    name="random",
                    gid=0,
                    headers=["foo", "bar"],
                    rows=[["1", "2"]],
                )
            ],
        ),
    )
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss3/edit#gid=0",
        adapter=None,
        accept_seed_fallback=True,
        alias="custom",
        yes=True,
    )
    result = svc.connect(req)
    assert result.connection.adapter == "seed"
    assert result.connection.alias == "custom"


def _no_account_column_workbook() -> FakeWorkbook:
    """A transactions sheet that names no account — nothing to infer one from."""
    return FakeWorkbook(
        title="Personal Finance",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=["Date", "Description", "Category", "Amount"],
                rows=[["2026-01-15", "Whole Foods", "Groceries", "-87.42"]],
            )
        ],
    )


def _multi_account_workbook() -> FakeWorkbook:
    """A transactions sheet whose own Account column names two accounts."""
    return FakeWorkbook(
        title="Personal Finance",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=["Date", "Description", "Category", "Amount", "Account"],
                rows=[
                    ["2026-01-15", "Whole Foods", "Groceries", "-87.42", "Everyday"],
                    ["2026-01-16", "Card payment", "Transfer", "-120.00", "Rewards"],
                ],
            )
        ],
    )


def test_connect_transactions_requires_account_when_sheet_names_none(
    in_memory_db: Database,
) -> None:
    """No account flag and no account column → connect refuses."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _no_account_column_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        yes=True,
    )
    with pytest.raises(GSheetError, match="no account column"):
        svc.connect(req)


def test_connect_transactions_unbound_when_sheet_carries_account_column(
    in_memory_db: Database,
) -> None:
    """A sheet that names its own accounts connects without a bound account."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _multi_account_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        yes=True,
    )

    result = svc.connect(req)

    assert result.connection.account_id is None
    assert result.connection.column_mapping["Account"] == "account_name"


def test_connect_transactions_resolves_account_name_to_id(
    in_memory_db: Database,
) -> None:
    """account_name resolves via AccountService.resolve_account at connect time.

    The dim_accounts view is SQLMesh-built and isn't materialized in the
    in_memory_db fixture; mocking resolve_account tests the *wiring* (that
    connect calls the resolver and stores its result as account_id),
    which is what the surface contract guarantees. AccountService has
    its own tests for the SQL lookup logic.
    """
    from unittest.mock import patch

    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _tiller_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        account="Chase Checking",
        yes=True,
        no_initial_pull=True,
    )
    with patch(
        "moneybin.services.account_service.AccountService.resolve_account",
        return_value="acct_chase_check",
    ) as resolver:
        result = svc.connect(req)
    resolver.assert_called_once_with("Chase Checking", allow_archived=False)
    assert result.connection.account_id == "acct_chase_check"
    assert result.connection.account_name is None


def test_connect_transactions_account_name_not_found_surfaces_error(
    in_memory_db: Database,
) -> None:
    """Unknown account_name → AccountNotFoundError surfaces (UserError subclass)."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _tiller_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        account="Nonexistent Account",
        yes=True,
    )
    with pytest.raises(AccountNotFoundError):
        svc.connect(req)


def _medium_confidence_workbook() -> FakeWorkbook:
    """Header set that map_columns scores at medium confidence."""
    return FakeWorkbook(
        title="Ambiguous Sheet",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=["When", "Memo", "Bucket", "Amt"],
                rows=[["2026-01-01", "Coffee", "Food", "-4.50"]],
            )
        ],
    )


def test_connect_transactions_medium_confidence_requires_yes(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssM", _medium_confidence_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ssM/edit#gid=0",
        adapter="transactions",
        new_account="Chase Checking",
        yes=False,
    )
    # Either rejected as ambiguous (medium) or low-confidence — both are
    # acceptable for this header set; the guarantee is that it does NOT
    # silently persist without explicit acceptance.
    with pytest.raises((AmbiguousDetectionError, LowConfidenceError)):
        svc.connect(req)


def test_reconnect_medium_confidence_requires_yes(in_memory_db: Database) -> None:
    """Symmetric guard to connect: reconnect must not silently re-pin a medium mapping."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssR", _tiller_workbook())
    # Establish a healthy connection first.
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssR/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            yes=True,
            no_initial_pull=True,
        )
    )
    cid = result.connection.connection_id

    # Swap the sheet for an ambiguous one — same workbook id, new shape.
    sheets.register_workbook("ssR", _medium_confidence_workbook())

    # Reconnect WITHOUT yes — must refuse a medium-confidence remap.
    with pytest.raises((AmbiguousDetectionError, LowConfidenceError)):
        svc.reconnect(cid, yes=False)


def test_reconnect_inferred_inversion_stops_before_update_or_pull(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssR", _tiller_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssR/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            yes=True,
            no_initial_pull=True,
        )
    )
    connection_id = result.connection.connection_id
    sheets.register_workbook("ssR", _inverted_sign_workbook())

    with (
        patch.object(
            svc._repo,  # pyright: ignore[reportPrivateUsage]  # test verifies the repository mutation gate
            "update_mapping",
        ) as update_mapping,
        patch(
            "moneybin.connectors.gsheet.pull_service.GSheetPullService.pull_connection"
        ) as pull,
        pytest.raises(gsheet_errors.GSheetSignConfirmationRequiredError) as exc_info,
    ):
        svc.reconnect(connection_id, yes=True)

    assert exc_info.value.evidence_header == "Transaction Credit"
    update_mapping.assert_not_called()
    pull.assert_not_called()
    unchanged = svc.get(connection_id)
    assert unchanged is not None
    assert unchanged.sign_convention == "negative_is_expense"
    assert unchanged.column_mapping["Amount"] == "amount"


def test_connect_no_initial_pull_skips_pull(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss1", _tiller_workbook())
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        new_account="Chase Checking",
        yes=True,
        no_initial_pull=True,
    )
    result = svc.connect(req)
    assert result.initial_pull is None
    assert result.connection.status == "healthy"


def test_disconnect_soft_marks_disconnected(in_memory_db: Database) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss2", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss2/edit#gid=99",
            adapter="seed",
            alias="subscriptions",
            yes=True,
            no_initial_pull=True,
        )
    )
    cid = result.connection.connection_id

    svc.disconnect(cid)

    after = svc.get(cid)
    assert after is not None  # row retained
    assert after.status == "disconnected"


def test_disconnect_purge_drops_view_and_deletes_rows(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss2", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss2/edit#gid=99",
            adapter="seed",
            alias="subscriptions",
            yes=True,
        )
    )
    cid = result.connection.connection_id

    # Pre-conditions: rows + view exist.
    pre_rows = in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.gsheet_seeds WHERE connection_id = ?",
        [cid],
    ).fetchone()
    assert pre_rows is not None
    assert pre_rows[0] > 0

    svc.disconnect(cid, purge=True)

    # Connection row gone.
    assert svc.get(cid) is None

    # raw.gsheet_seeds wiped for this connection.
    post_rows = in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.gsheet_seeds WHERE connection_id = ?",
        [cid],
    ).fetchone()
    assert post_rows is not None
    assert post_rows[0] == 0

    # View dropped.
    view_check = in_memory_db.execute(
        "SELECT COUNT(*) FROM duckdb_views() "
        "WHERE schema_name = 'raw' AND view_name = 'gsheet_subscriptions'"
    ).fetchone()
    assert view_check is not None
    assert view_check[0] == 0


def test_purge_plan_captures_complete_connection_and_raw_rows(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-plan", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-plan/edit#gid=99",
            adapter="seed",
            alias="purge_plan",
            yes=True,
        )
    )

    plan = svc.plan_purge(result.connection.connection_id)

    assert plan.connection_id == result.connection.connection_id
    assert plan.connection_before_state["spreadsheet_id"] == "ss-plan"
    assert plan.connection_before_state["column_mapping"]
    assert len(plan.raw_before_state) == 1
    assert plan.raw_before_state[0]["connection_id"] == result.connection.connection_id
    assert plan.blast_radius == {
        "connections": 1,
        "raw_rows": 1,
        "raw_account_rows": 0,
        "views": 1,
    }


def test_confirmed_purge_revalidates_inside_transaction(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-revalidate", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-revalidate/edit#gid=99",
            adapter="seed",
            alias="revalidate",
            yes=True,
        )
    )
    connection_id = result.connection.connection_id
    expected = svc.plan_purge(connection_id)
    in_memory_db.execute(
        """
        UPDATE raw.gsheet_seeds
        SET data = '{"Name":"Changed"}'::JSON
        WHERE connection_id = ?
        """,
        [connection_id],
    )

    def verify(live: object) -> None:
        assert live == expected

    with pytest.raises(AssertionError):
        svc.purge_confirmed(connection_id, verify=verify, actor="mcp")

    assert svc.get(connection_id) is not None
    assert in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.gsheet_seeds WHERE connection_id = ?",
        [connection_id],
    ).fetchone() == (1,)


def test_confirmed_purge_applies_exact_verified_plan(
    in_memory_db: Database,
) -> None:
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-confirmed", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-confirmed/edit#gid=99",
            adapter="seed",
            alias="confirmed",
            yes=True,
        )
    )
    connection_id = result.connection.connection_id
    expected = svc.plan_purge(connection_id)
    observed: list[object] = []

    svc.purge_confirmed(
        connection_id,
        verify=lambda live: observed.append(live),
        actor="mcp",
    )

    assert observed == [expected]
    assert svc.get(connection_id) is None


class TestGSheetPartialMergeColumnMapping:
    """Verify --column-mapping is partial-merge, not whole-map replacement."""

    def test_partial_merge_keeps_detected_for_unspecified_fields(
        self, in_memory_db: Database
    ) -> None:
        """Override for one dest field; others fall back to detection."""
        svc, sheets, _ = _make_service(in_memory_db)
        # Tiller sheet: detection proposes Date→transaction_date, Amount→amount,
        # Description→description. User supplies description override only.
        sheets.register_workbook("ssPM", _tiller_workbook())
        req = ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssPM/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            # source→dest override: remap "Description" source col to "description" dest
            # (same result as detection, but exercises the partial-merge path)
            column_mapping={"Description": "description"},
            yes=True,
            no_initial_pull=True,
        )
        result = svc.connect(req)
        cm = result.connection.column_mapping
        # Detected fields must survive; the override field is present too.
        assert cm.get("Date") == "transaction_date"
        assert cm.get("Amount") == "amount"
        assert cm.get("Description") == "description"

    def test_partial_merge_validates_missing_required(
        self, in_memory_db: Database
    ) -> None:
        """Override that leaves a required dest unmapped raises an error."""
        svc, sheets, _ = _make_service(in_memory_db)
        # Sheet where column content can't be detected as a date (no date-like data).
        sheets.register_workbook(
            "ssPM2",
            FakeWorkbook(
                title="Sheet",
                tabs=[
                    FakeSheetTab(
                        name="Data",
                        gid=0,
                        # Gibberish content — no date-like values, so the tabular
                        # column_mapper cannot detect transaction_date by content.
                        headers=["ColA", "ColB", "ColC"],
                        rows=[["xyz", "50", "note"], ["abc", "100", "note2"]],
                    )
                ],
            ),
        )
        # User supplies an override for amount only; detection can't find
        # transaction_date and the override doesn't supply it either.
        req = ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssPM2/edit#gid=0",
            adapter="transactions",
            new_account="Test",
            column_mapping={"ColB": "amount"},  # only amount; no transaction_date
            yes=True,
            no_initial_pull=True,
        )
        with pytest.raises(GSheetError, match="transaction_date"):
            svc.connect(req)

    def test_partial_merge_rejects_unknown_source_column(
        self, in_memory_db: Database
    ) -> None:
        """Override naming a header not in the sheet raises an error."""
        svc, sheets, _ = _make_service(in_memory_db)
        sheets.register_workbook("ssPM3", _tiller_workbook())
        req = ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssPM3/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            # "NoSuchCol" is not in the sheet headers.
            column_mapping={"NoSuchCol": "description"},
            yes=True,
            no_initial_pull=True,
        )
        with pytest.raises(GSheetError, match="NoSuchCol"):
            svc.connect(req)


class TestGSheetSharedConfidenceBands:
    """Verify gsheet uses ImportSettings.confidence bands for tier derivation."""

    def test_tier_derived_from_score_with_shared_bands(
        self, in_memory_db: Database
    ) -> None:
        """Detection score drives tier via the shared band thresholds."""
        # The Tiller workbook produces a high-confidence detection (score >= 0.90).
        # Verify that connect() succeeds without --yes for a high-tier result.
        svc, sheets, _ = _make_service(in_memory_db)
        sheets.register_workbook("ssBands", _tiller_workbook())
        req = ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssBands/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            yes=False,  # no explicit acceptance — relies on high confidence
            no_initial_pull=True,
        )
        # High confidence should succeed without --yes.
        result = svc.connect(req)
        assert result.connection.adapter == "transactions"

    def test_tier_responds_to_custom_bands(
        self, in_memory_db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Lowering T_high to the detection score promotes medium → high tier.

        A sheet with score=0.75 is 'medium' under default bands (t_high=0.90).
        When T_high is lowered to 0.70, the same score clears t_high and
        becomes 'high' — the connect succeeds without --yes.
        """
        import moneybin.config as config_module

        # Lower T_high so that a score of 0.75 clears it → "high".
        monkeypatch.setenv("MONEYBIN_IMPORT___CONFIDENCE__T_HIGH", "0.70")
        # Invalidate the global settings cache so the env var takes effect.
        monkeypatch.setattr(config_module, "_current_settings", None)

        svc, sheets, _ = _make_service(in_memory_db)
        # This workbook produces score≈0.75 (medium under defaults): Date/Description/Amount
        # with a non-parseable date value so the date flag marks it below "high".
        sheets.register_workbook(
            "ssBands2",
            FakeWorkbook(
                title="Score75",
                tabs=[
                    FakeSheetTab(
                        name="Transactions",
                        gid=0,
                        headers=["Date", "Description", "Amount"],
                        rows=[["not-a-date", "Coffee", "-4.50"]],
                    )
                ],
            ),
        )
        req = ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssBands2/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            yes=False,  # no explicit acceptance — high tier succeeds without --yes
            no_initial_pull=True,
        )
        # With T_high=0.70, score=0.75 ≥ T_high → "high" → no --yes needed.
        result = svc.connect(req)
        assert result.connection.adapter == "transactions"


def _renamed_account_column_workbook() -> FakeWorkbook:
    """The same sheet after its account column was renamed past recognition."""
    return FakeWorkbook(
        title="Personal Finance",
        tabs=[
            FakeSheetTab(
                name="Transactions",
                gid=0,
                headers=["Date", "Description", "Category", "Amount", "Nickname"],
                rows=[
                    ["2026-01-15", "Whole Foods", "Groceries", "-87.42", "Everyday"],
                    ["2026-01-16", "Card payment", "Transfer", "-120.00", "Rewards"],
                ],
            )
        ],
    )


def test_reconnect_refuses_to_strand_an_unbound_connection(
    in_memory_db: Database,
) -> None:
    """Symmetric guard to connect: an unbound connection keeps an account column.

    Re-pinning a mapping without one leaves every later pull raising inside
    transform, where the failure reaches the user only as a generic ``failed``
    status — the connection is broken with nothing saying why.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssU", _multi_account_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssU/edit#gid=0",
            adapter="transactions",
            yes=True,
            no_initial_pull=True,
        )
    )
    cid = result.connection.connection_id

    sheets.register_workbook("ssU", _renamed_account_column_workbook())
    before = _confirmation_count("accepted")

    with pytest.raises(GSheetError, match="account column"):
        svc.reconnect(cid, yes=True)

    # A refusal that still books an accepted confirmation overstates the
    # metric for a mapping that was never persisted.
    assert _confirmation_count("accepted") == before


def _connect_multi_account(
    svc: GSheetConnectionService, sheets: TestSheetsClient, ss: str
) -> str:
    """Connect an unbound multi-account transactions sheet; return its id."""
    sheets.register_workbook(ss, _multi_account_workbook())
    result = svc.connect(
        ConnectionRequest(
            url=f"https://docs.google.com/spreadsheets/d/{ss}/edit#gid=0",
            adapter="transactions",
            yes=True,
        )
    )
    return result.connection.connection_id


def test_purge_removes_the_account_rows_an_unbound_pull_registered(
    in_memory_db: Database,
) -> None:
    """``disconnect --purge`` promises a permanent purge, so nothing may survive.

    An unbound connection registers one ``raw.tabular_accounts`` row per account
    the sheet names, each holding a label a person wrote. Deleting only the
    transactions leaves those labels — and the accounts projected from them —
    behind after the connection itself is gone.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-accts")
    before = in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.tabular_accounts WHERE source_origin = ?",
        [connection_id],
    ).fetchone()
    assert before is not None
    assert before[0] == 2

    svc.disconnect(connection_id, purge=True)

    after = in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.tabular_accounts WHERE source_origin = ?",
        [connection_id],
    ).fetchone()
    assert after is not None
    assert after[0] == 0


def test_purge_plan_counts_the_account_rows_it_will_delete(
    in_memory_db: Database,
) -> None:
    """The confirmation quotes a blast radius, so it has to count every row."""
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-plan-accts")

    plan = svc.plan_purge(connection_id)

    assert plan.blast_radius["raw_account_rows"] == 2
    assert len(plan.account_before_state) == 2
    assert {row["source_account_key"] for row in plan.account_before_state} == {
        "everyday",
        "rewards",
    }


def test_purge_leaves_another_connections_account_rows_alone(
    in_memory_db: Database,
) -> None:
    """The delete is scoped by ``source_origin``, not by the table."""
    svc, sheets, _ = _make_service(in_memory_db)
    doomed = _connect_multi_account(svc, sheets, "ss-purge-doomed")
    kept = _connect_multi_account(svc, sheets, "ss-purge-kept")

    svc.disconnect(doomed, purge=True)

    survivors = in_memory_db.execute(
        "SELECT COUNT(*) FROM raw.tabular_accounts WHERE source_origin = ?",
        [kept],
    ).fetchone()
    assert survivors is not None
    assert survivors[0] == 2


def test_rows_to_df_dedupes_duplicate_headers() -> None:
    """A duplicated header is renamed, not rejected.

    MoneyBin reads the sheet read-only, so it must not require the user to
    edit their own data to be readable. Matches the ``_duplicated_N`` naming
    polars already applies on the CSV import path.
    """
    rows = [
        ["Date", "Amount", "Amount", "Description"],
        ["2026-01-01", "10", "20", "Coffee"],
    ]

    df = rows_to_df(rows)

    assert df.columns == ["Date", "Amount", "Amount_duplicated_0", "Description"]
    assert df["Amount"].to_list() == ["10"]
    assert df["Amount_duplicated_0"].to_list() == ["20"]


def test_rows_to_df_dedupes_three_occurrences_of_one_header() -> None:
    """Third and later occurrences keep counting up, as polars numbers them."""
    rows = [["Tag", "Tag", "Tag", "Other"], ["a", "b", "c", "d"]]

    df = rows_to_df(rows)

    assert df.columns == ["Tag", "Tag_duplicated_0", "Tag_duplicated_1", "Other"]
    assert df["Tag_duplicated_1"].to_list() == ["c"]


def test_rows_to_df_dedupe_avoids_colliding_with_a_real_header() -> None:
    """A synthesized name must not collide with a header the sheet already has.

    Otherwise de-duplication reintroduces the column collapse it exists to
    prevent: four columns in, three out, one silently overwritten.
    """
    rows = [
        ["Tag", "Tag", "Tag_duplicated_0", "Other"],
        ["a", "b", "c", "d"],
    ]

    df = rows_to_df(rows)

    assert len(df.columns) == 4
    assert len(set(df.columns)) == 4
    assert df.row(0) == ("a", "b", "c", "d")
    # The real column keeps its own name: a synthesized name must route
    # around it, or a pinned mapping silently rebinds to the wrong column
    # while drift detection sees every pinned header still present.
    assert df.columns == ["Tag", "Tag_duplicated_1", "Tag_duplicated_0", "Other"]
    assert df["Tag_duplicated_0"].to_list() == ["c"]


def test_connect_notes_renamed_duplicate_headers(in_memory_db: Database) -> None:
    """A rename must be visible: the renamed copy matches no field alias.

    Its data is therefore never imported, and without a note nothing tells
    the user that a column they can see in the sheet was dropped.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ss1",
        FakeWorkbook(
            title="Budget",
            tabs=[
                FakeSheetTab(
                    name="Transactions",
                    gid=0,
                    headers=["Date", "Description", "Category", "Amount", "Amount"],
                    rows=[
                        ["2026-01-15", "Whole Foods", "Groceries", "-87.42", "-87.42"]
                    ],
                )
            ],
        ),
    )
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        new_account="Chase Checking",
        yes=True,
        no_initial_pull=True,
    )

    result = svc.connect(req)

    notes = " ".join(result.detection.notes)
    assert "Amount_duplicated_0" in notes


def test_connect_seed_note_describes_seed_import_behavior(
    in_memory_db: Database,
) -> None:
    """The seed adapter imports every column, so the note must not claim otherwise.

    ``RawSeedAdapter.transform`` serializes the whole DataFrame into
    ``data_json``, renamed duplicates included. Telling a seed user their
    renamed copy "is not imported" is a false warning about their own data.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ssSeedDup",
        FakeWorkbook(
            title="Personal Finance",
            tabs=[
                FakeSheetTab(
                    name="Subscriptions",
                    gid=7,
                    headers=["Name", "Amount", "Amount"],
                    rows=[["Netflix", "15.49", "15.49"]],
                )
            ],
        ),
    )

    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssSeedDup/edit#gid=7",
            adapter="seed",
            alias="subs_dup",
            yes=True,
            no_initial_pull=True,
        )
    )

    notes = " ".join(result.detection.notes)
    assert "Amount_duplicated_0" in notes
    assert "not imported" not in notes


def test_connect_seed_fallback_retains_duplicate_header_note(
    in_memory_db: Database,
) -> None:
    """The note must survive the seed fall-through, which rebuilds ``detection``."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ssFallDup",
        FakeWorkbook(
            title="Random",
            tabs=[
                FakeSheetTab(
                    name="random",
                    gid=0,
                    headers=["foo", "bar", "foo"],
                    rows=[["1", "2", "3"]],
                )
            ],
        ),
    )

    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssFallDup/edit#gid=0",
            adapter=None,
            accept_seed_fallback=True,
            alias="fallback_dup",
            yes=True,
            no_initial_pull=True,
        )
    )

    assert result.connection.adapter == "seed"
    notes = " ".join(result.detection.notes)
    assert "foo_duplicated_0" in notes


def test_reconnect_notes_renamed_duplicate_headers(in_memory_db: Database) -> None:
    """Reconnect renames duplicates exactly as connect does, so it must say so.

    Before the rename landed, a duplicate raised on this path and the failure
    was impossible to miss. Renaming silently would drop a column the user can
    see with nothing on any surface reporting it.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ssRDup", _tiller_workbook())
    cid = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ssRDup/edit#gid=0",
            adapter="transactions",
            new_account="Chase Checking",
            yes=True,
            no_initial_pull=True,
        )
    ).connection.connection_id

    sheets.mutate_tab(
        "ssRDup",
        0,
        headers=["Date", "Description", "Amount", "Account", "Amount"],
        rows=[["2026-01-15", "Whole Foods", "-87.42", "Checking", "-99.99"]],
    )

    result = svc.reconnect(cid, yes=True)

    notes = " ".join(result.detection.notes)
    assert "Amount_duplicated_0" in notes


def test_connect_note_reflects_an_override_of_a_renamed_column(
    in_memory_db: Database,
) -> None:
    """An override can map the renamed copy, and then it *is* imported.

    ``--column-mapping`` may name the synthesized ``_duplicated_N`` column, and
    the persisted mapping then reads it. Building the note from the adapter
    alone, before that merge, states the opposite of what the pull loaded.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook(
        "ss1",
        FakeWorkbook(
            title="Budget",
            tabs=[
                FakeSheetTab(
                    name="Transactions",
                    gid=0,
                    headers=["Date", "Description", "Category", "Amount", "Amount"],
                    rows=[
                        ["2026-01-15", "Whole Foods", "Groceries", "-87.42", "-99.99"]
                    ],
                )
            ],
        ),
    )
    req = ConnectionRequest(
        url="https://docs.google.com/spreadsheets/d/ss1/edit#gid=0",
        adapter="transactions",
        new_account="Chase Checking",
        yes=True,
        no_initial_pull=True,
        column_mapping={"Amount_duplicated_0": "amount"},
        # Replacing the detected amount source discards the column whose
        # polarity was inferred, so the override path requires an explicit sign.
        sign="negative_is_expense",
    )

    result = svc.connect(req)

    notes = " ".join(result.detection.notes)
    assert "Amount_duplicated_0" in notes
    assert "not imported" not in notes


def test_the_purge_plan_totals_every_row_it_will_delete(
    in_memory_db: Database,
) -> None:
    """The confirmation quotes a total, so it counts every table it empties.

    Quoting only the transaction count while the purge also removes the
    account rows asks the user to approve two rows and then deletes four.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-total")

    plan = svc.plan_purge(connection_id)

    assert plan.blast_radius["raw_rows"] == 2
    assert plan.blast_radius["raw_account_rows"] == 2
    assert plan.rows_to_delete == 4


def _insert_foreign_channel_rows(db: Database, source_origin: str) -> None:
    """A CSV import that happens to name its origin the same string."""
    db.execute(
        """
        INSERT INTO raw.tabular_accounts
            (source_account_key, account_name, source_file, source_type,
             source_origin, import_id)
        VALUES ('csv-checking', 'CSV Checking', '/tmp/x.csv', 'csv', ?, 'imp-csv')
        """,
        [source_origin],
    )
    db.execute(
        """
        INSERT INTO raw.tabular_transactions
            (transaction_id, source_account_key, transaction_date, amount, source_file,
             source_type, source_origin, import_id)
        VALUES ('csv-t1', 'csv-checking', DATE '2026-01-01', -1.00, '/tmp/x.csv',
                'csv', ?, 'imp-csv')
        """,
        [source_origin],
    )


def test_purge_leaves_another_channels_rows_alone(
    in_memory_db: Database,
) -> None:
    """Account identity is the (source_type, source_origin) pair, so both scope it.

    ``source_origin`` is not unique across channels on its own. A purge scoped
    to it alone would delete a file import's rows whenever that import's origin
    string matched this connection's id.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-scoped")
    _insert_foreign_channel_rows(in_memory_db, connection_id)

    svc.disconnect(connection_id, purge=True)

    survivors = in_memory_db.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM raw.tabular_accounts WHERE source_type = 'csv'),
            (SELECT COUNT(*) FROM raw.tabular_transactions WHERE source_type = 'csv')
        """
    ).fetchone()
    assert survivors == (1, 1)


def _rows_left(db: Database, source_origin: str) -> int:
    row = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions WHERE source_origin = ?",
        [source_origin],
    ).fetchone()
    return int(row[0]) if row else -1


def test_purge_restates_the_tables_it_deleted_from_after_the_commit(
    in_memory_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The materialized merges read ``raw.tabular_*``.

    Without a restate the purged rows stay in every report and account list
    until the next refresh, while the purge says it deleted everything.
    """
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-restate")
    calls = spy_restate(monkeypatch, lambda: _rows_left(in_memory_db, connection_id))

    svc.disconnect(connection_id, purge=True)

    assert calls == [((TABULAR_TRANSACTIONS, TABULAR_ACCOUNTS), "purge", 0)]


def test_a_purge_that_deletes_nothing_restates_nothing(
    in_memory_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A connection whose rows are already gone changes no model input."""
    svc, sheets, _ = _make_service(in_memory_db)
    connection_id = _connect_multi_account(svc, sheets, "ss-purge-empty")
    for table in (TABULAR_TRANSACTIONS, TABULAR_ACCOUNTS):
        in_memory_db.execute(
            f"DELETE FROM {table.full_name} WHERE source_origin = ?",  # noqa: S608  # TableRef + parameterized value
            [connection_id],
        )
    calls = spy_restate(monkeypatch, lambda: _rows_left(in_memory_db, connection_id))

    svc.disconnect(connection_id, purge=True)

    assert calls == []


def test_a_seed_purge_names_the_seed_table_it_emptied(
    in_memory_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Every writer names what it wrote; the restate helper knows what is read."""
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-seed-restate", _seed_workbook())
    result = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-seed-restate/edit#gid=99",
            adapter="seed",
            alias="seed_restate",
            yes=True,
        )
    )
    connection_id = result.connection.connection_id
    calls = spy_restate(monkeypatch, lambda: _rows_left(in_memory_db, connection_id))

    svc.disconnect(connection_id, purge=True)

    assert [(tables, change) for tables, change, _ in calls] == [
        ((GSHEET_SEEDS,), "purge")
    ]


def test_a_sheet_bound_to_an_unidentified_account_is_repaired_as_reported(
    in_memory_db: Database,
) -> None:
    """The reported commands must work: a sheet cannot be connected twice."""
    db = in_memory_db
    stale_key = "471166339912"
    AccountLinksRepo(db).insert(
        link_id="link-checking",
        account_id="acct-checking",
        ref_kind="source_native",
        ref_value=stale_key,
        source_type="ofx",
        source_origin="synthetic-bank",
        decided_by="auto",
        actor="test",
    )
    svc, sheets, _ = _make_service(db)
    sheets.register_workbook("ss-stale", _tiller_workbook())

    def connect(url: str, account_id: str) -> str:
        return svc.connect(
            ConnectionRequest(url=url, account=account_id, yes=True)
        ).connection.connection_id

    # The legacy state: an unlinked account was listed under its source key when
    # the sheet was connected, and no longer is.
    AccountLinksRepo(db).insert(
        link_id="link-stale",
        account_id=stale_key,
        ref_kind="source_native",
        ref_value=stale_key,
        source_type="ofx",
        source_origin="earlier-version",
        decided_by="auto",
        actor="test",
    )
    stale = connect(
        "https://docs.google.com/spreadsheets/d/ss-stale/edit#gid=0", stale_key
    )
    db.execute("DELETE FROM app.account_links WHERE account_id = ?", [stale_key])

    held = withheld_accounts(db)
    assert held.transaction_count == 1
    # Pulling again cannot repair it, so it must not be suggested.
    assert held.repairs == ()
    ((connection_id, url),) = held.unidentified_sheets
    assert connection_id == stale
    assert f"moneybin gsheet disconnect {stale} --purge`" in held.summary
    assert f"moneybin gsheet connect '{url}' --account <account>`" in held.summary
    assert stale_key not in held.summary

    svc.disconnect(stale, purge=True)
    connect(url, "acct-checking")
    assert not withheld_accounts(db)


def test_connect_refuses_an_account_id_that_only_the_dim_holds(
    in_memory_db: Database,
) -> None:
    """Before the first refresh, the dim can still list an old account number."""
    number = "400012345678"
    in_memory_db.execute(
        "INSERT INTO core.dim_accounts (account_id) VALUES (?)", [number]
    )
    svc, sheets, _ = _make_service(in_memory_db)
    sheets.register_workbook("ss-number", _tiller_workbook())
    with pytest.raises(AccountNotFoundError) as refused:
        svc.connect(
            ConnectionRequest(
                url="https://docs.google.com/spreadsheets/d/ss-number/edit#gid=0",
                account=number,
                yes=True,
            )
        )
    assert number not in str(refused.value)


def test_a_bound_sheet_keeps_its_row_ids_after_its_account_id_is_replaced(
    in_memory_db: Database,
) -> None:
    db = in_memory_db
    number = "400012345678"
    AccountLinksRepo(db).insert(
        link_id="link-number",
        account_id=number,
        ref_kind="source_native",
        ref_value=number,
        source_type="ofx",
        source_origin="synthetic-bank",
        decided_by="auto",
        actor="test",
    )
    svc, sheets, oauth = _make_service(db)
    sheets.register_workbook("ss-bound", _tiller_workbook())
    connection_id = svc.connect(
        ConnectionRequest(
            url="https://docs.google.com/spreadsheets/d/ss-bound/edit#gid=0",
            account=number,
            yes=True,
        )
    ).connection.connection_id

    def rows() -> list[Any]:
        return db.execute(
            "SELECT transaction_id, source_account_key FROM raw.tabular_transactions"
        ).fetchall()

    before = rows()
    db.execute("DELETE FROM app.account_links WHERE source_type = 'seed'")
    # What the removed `db reissue-account-ids` did in a repaired profile.
    for table in ("account_links", "gsheet_connections"):
        db.execute(
            f"UPDATE app.{table} SET account_id = '0a1b2c3d4e5f' "  # noqa: S608  # fixed test names
            "WHERE account_id = ?",
            [number],
        )
    GSheetPullService(db=db, sheets_client=sheets, oauth_client=oauth).pull_connection(
        connection_id
    )

    assert rows() == before
    assert not withheld_accounts(db)
    assert db.execute(
        "SELECT COUNT(DISTINCT account_id) FROM app.account_links"
    ).fetchone() == (1,)
