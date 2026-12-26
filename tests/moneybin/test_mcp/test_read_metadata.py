"""Account and transaction builders preserve wire values under strict egress."""

from __future__ import annotations

import inspect
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import nullcontext
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, get_type_hints
from unittest.mock import create_autospec, patch

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import RemoteEgressDeniedError, authorize_envelope
from moneybin.mcp.tools.accounts import accounts
from moneybin.mcp.tools.transactions import transactions
from moneybin.privacy.authorization import (
    DISCLOSURE_POLICY_VERSION,
    DisclosureDeniedError,
)
from moneybin.privacy.classification import classify
from moneybin.privacy.metadata import ClassifiedValue
from moneybin.privacy.payloads.accounts import (
    AccountDetail,
    AccountListPayload,
    AccountResolutionItem,
    AccountResolvePayload,
    AccountSummary,
    AccountSummaryStats,
)
from moneybin.privacy.payloads.categories import MerchantRow, MerchantsPayload
from moneybin.privacy.payloads.transactions import TransactionGetPayload
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope
from moneybin.protocol.pagination import encode_keyset_cursor
from moneybin.services.account_service import AccountService
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization.queries import CategorizationQueries
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.transaction_service import (
    OperationalTransactionResult,
    Transaction,
    TransactionService,
)
from moneybin.services.withheld_notice import WithheldAccounts
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)


def account(identifier: str) -> AccountSummary:
    return AccountSummary(
        identifier,
        "Synthetic label" if identifier == "account-a" else identifier,
        "Synthetic Bank" if identifier == "account-a" else identifier,
        "depository",
        "checking",
        "personal",
        "USD",
        False,
        None,
        True,
        "4321",
        Decimal("100"),
    )


@pytest.fixture
def sources() -> Generator[None]:
    """Keep real adapters/builders and replace only database/service boundaries."""
    rows = [account("account-a"), account("account-b"), account("account-c")]
    accounts = create_autospec(AccountService, instance=True)
    accounts.resolve_account.return_value = "account-a"
    accounts.list_accounts.return_value = AccountListPayload(rows)
    accounts.summary.return_value = AccountSummaryStats(
        3, {"depository": 3}, {"checking": 3}, 0, 0, 3
    )
    accounts.resolve.return_value = AccountResolvePayload([
        AccountResolutionItem(
            row.account_id,
            row.account_name,
            row.account_subtype,
            row.institution_name,
            0.1,
        )
        for row in rows
    ])
    accounts.get_account.return_value = AccountDetail(
        "account-a",
        "Synthetic label",
        "Synthetic official",
        "Synthetic Bank",
        "depository",
        "checking",
        "personal",
        "USD",
        "4321",
        "111000025",
        Decimal("100"),
        False,
        None,
        True,
        None,
        "synthetic",
    )
    transactions = create_autospec(TransactionService, instance=True)
    transactions.query_operational.return_value = OperationalTransactionResult(
        [
            Transaction(
                f"txn-{suffix}",
                "account-a",
                "2026-11-01",
                Decimal("12.50"),
                "Synthetic description",
                None,
                "synthetic",
                "Food",
                None,
                "USD",
            )
            for suffix in ("a", "b", "c")
        ],
        3,
    )
    merchants = create_autospec(CategorizationService, instance=True)
    merchants.queries = create_autospec(CategorizationQueries, instance=True)
    merchants.queries.list_merchants.return_value = MerchantsPayload([
        MerchantRow(
            "merchant-a", "Synthetic Shop", "contains", "Synthetic Shop", "Food", None
        )
    ])
    with (
        patch(
            "moneybin.mcp.tools.accounts.get_database",
            return_value=nullcontext(object()),
        ),
        patch("moneybin.mcp.tools.accounts.AccountService", return_value=accounts),
        patch(
            "moneybin.mcp.tools.accounts.withheld_accounts_or_none",
            return_value=WithheldAccounts(),
        ),
        patch(
            "moneybin.mcp.tools.transactions.get_database",
            return_value=nullcontext(object()),
        ),
        patch("moneybin.mcp.tools.transactions.AccountService", return_value=accounts),
        patch(
            "moneybin.mcp.tools.transactions.TransactionService",
            return_value=transactions,
        ),
        patch(
            "moneybin.mcp.tools.transactions.CategorizationService",
            return_value=merchants,
        ),
    ):
        yield


@pytest.fixture
async def requester(
    tmp_path: Path,
) -> AsyncGenerator[
    Callable[[frozenset[DataClass]], Awaitable[tuple[RemoteAuthority, RemoteRequest]]]
]:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=67108864
    )
    authority = RemoteAuthority(state, RemoteMCPConfig())
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))

    async def make(
        classes: frozenset[DataClass],
    ) -> tuple[RemoteAuthority, RemoteRequest]:
        approval = make_approval(deployment).model_copy(
            update={"classes": classes, "policy_version": DISCLOSURE_POLICY_VERSION}
        )
        await authority.approve(approval)
        return authority, await authority.register_request(
            make_connection(deployment), "reports_get"
        )

    yield make
    await authority.lock()
    await state.close()


async def accounts_read(**kwargs: Any) -> ResponseEnvelope[Any]:
    with patch("moneybin.mcp.decorator.write_privacy_event"):
        return await accounts(**kwargs)


def transactions_read(**kwargs: Any) -> ResponseEnvelope[Any]:
    return inspect.unwrap(transactions)(**kwargs)


@pytest.mark.usefixtures("sources")
@pytest.mark.parametrize(
    "arguments",
    [
        {"view": "list", "limit": 1},
        {"view": "detail", "account": "account-a"},
        {"view": "summary"},
        {"view": "resolve", "query": "Synthetic", "limit": 1},
    ],
)
async def test_account_views_have_exact_approved_metadata(
    arguments: dict[str, Any], requester: Any
) -> None:
    envelope = await accounts_read(**arguments)
    assert envelope.error is None
    assert envelope.classes_returned == classify(type(envelope.data)).classes_returned
    wire = envelope.to_json()
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        assert authorize_envelope(envelope, static_classes=None) is envelope
    assert envelope.to_json() == wire
    assert "metadata_disclosures" not in envelope.to_dict()


@pytest.mark.usefixtures("sources")
@pytest.mark.parametrize("last_four", [False, True])
async def test_resolution_hints_have_exact_approved_metadata(
    last_four: bool, requester: Any
) -> None:
    matches = (
        [
            AccountResolutionItem(
                "account-a", "Synthetic", None, None, 1.0, matched_on="last_four"
            )
        ]
        if last_four
        else []
    )
    with patch("moneybin.mcp.tools.accounts.AccountService") as service:
        service.return_value.resolve.return_value = AccountResolvePayload(matches)
        envelope = await accounts_read(view="resolve", query="4321")
    assert envelope.error is None
    assert len(envelope.actions) == 1
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        assert authorize_envelope(envelope, static_classes=None) is envelope


@pytest.mark.usefixtures("sources")
async def test_account_continuation_preserves_exact_cursor_and_text(
    requester: Any,
) -> None:
    envelope = await accounts_read(view="list", include_closed=True, limit=1)
    cursor = encode_keyset_cursor(
        namespace="accounts",
        scope={"filters": {"include_closed": True}, "view": "list"},
        snapshot=("account-a",),
        after=("account-a",),
        total=3,
    )
    assert envelope.next_cursor == cursor
    assert (
        envelope.actions[-1]
        == f"Continue with accounts(view='list', include_closed=True, limit=1, cursor='{cursor}')"
    )
    assert envelope.metadata_disclosures is not None
    proof = envelope.metadata_disclosures["next_cursor"]
    assert isinstance(proof, ClassifiedValue) and proof.matches(cursor)
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        authorize_envelope(envelope, static_classes=None)


@pytest.mark.usefixtures("sources")
async def test_unminted_account_snapshot_has_no_remote_proof_but_preserves_local_page(
    requester: Any,
) -> None:
    cursor = encode_keyset_cursor(
        namespace="accounts",
        scope={"filters": {"include_closed": False}, "view": "list"},
        snapshot=("account-0-private",),
        after=("account-0-private",),
        total=3,
    )
    envelope = await accounts_read(view="list", limit=1, cursor=cursor)
    assert envelope.status == "ok" and envelope.next_cursor is not None
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(envelope, static_classes=None)


@pytest.mark.usefixtures("sources")
@pytest.mark.parametrize(
    "arguments",
    [
        {"limit": 1},
        {"limit": 1, "account": "account-a"},
        {
            "limit": 1,
            "account": "Synthetic label",
            "text": "Synthetic",
            "category": "Food",
            "min_amount": Decimal("12.50"),
        },
        {"limit": 100},
        {"limit": 100, "start": date(2026, 11, 1), "end": date(2026, 11, 30)},
    ],
)
async def test_transaction_metadata_is_approved_without_changing_wire(
    arguments: dict[str, Any], requester: Any
) -> None:
    envelope = transactions_read(**arguments)
    wire = envelope.to_json()
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        authorize_envelope(
            envelope, static_classes=classify(TransactionGetPayload).classes
        )
    assert envelope.to_json() == wire


@pytest.mark.usefixtures("sources")
async def test_account_query_metadata_retains_only_the_resolved_name_class(
    requester: Any,
) -> None:
    envelope = transactions_read(account="Synthetic label", limit=1)
    payload_classes = classify(TransactionGetPayload).classes
    assert DataClass.INSTITUTION not in payload_classes
    assert envelope.metadata_disclosures is not None
    proof = envelope.metadata_disclosures["next_cursor"]
    assert isinstance(proof, ClassifiedValue)
    assert DataClass.USER_NOTE in proof.classes
    assert DataClass.INSTITUTION not in proof.classes
    authority, request = await requester(payload_classes | {DataClass.MERCHANT_NAME})
    with remote_request_scope(authority, request, profile_id="alpha"):
        authorize_envelope(envelope, static_classes=payload_classes)


@pytest.mark.usefixtures("sources")
async def test_merchant_filter_requires_approval_even_when_the_payload_does_not(
    requester: Any,
) -> None:
    envelope = transactions_read(merchant="Synthetic Shop", limit=1)
    payload_classes = classify(TransactionGetPayload).classes
    assert DataClass.MERCHANT_NAME not in payload_classes
    authority, request = await requester(payload_classes)
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(DisclosureDeniedError):
            authorize_envelope(envelope, static_classes=payload_classes)


@pytest.mark.usefixtures("sources")
async def test_unverified_later_transaction_snapshot_has_no_remote_proof(
    requester: Any,
) -> None:
    scope = {
        "account": None,
        "category": None,
        "end": None,
        "max_amount": None,
        "merchant": None,
        "min_amount": None,
        "start": None,
        "text": None,
    }
    cursor = encode_keyset_cursor(
        namespace="transactions",
        scope=scope,
        snapshot=("2026-11-01", "aaa-private-input"),
        after=("2026-11-01", "aaa-private-input"),
        total=3,
    )
    envelope = transactions_read(limit=1, cursor=cursor)
    assert envelope.status == "ok" and envelope.next_cursor is not None
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(
                envelope, static_classes=classify(TransactionGetPayload).classes
            )


@pytest.mark.usefixtures("sources")
async def test_changed_actions_are_denied_after_builder_created_provenance(
    requester: Any,
) -> None:
    envelope = transactions_read(limit=1)
    envelope.actions.append("unreviewed-private-text")
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(
                envelope, static_classes=classify(TransactionGetPayload).classes
            )


@pytest.mark.usefixtures("sources")
async def test_verified_transaction_snapshot_supports_later_page_without_rewriting_cursor(
    requester: Any,
) -> None:
    scope = {
        "account": None,
        "category": None,
        "end": None,
        "max_amount": None,
        "merchant": None,
        "min_amount": None,
        "start": None,
        "text": None,
    }
    cursor = encode_keyset_cursor(
        namespace="transactions",
        scope=scope,
        snapshot=("2026-11-01", "txn-a"),
        after=("2026-11-01", "txn-a"),
        total=3,
    )
    service = create_autospec(TransactionService, instance=True)
    service.query_operational.return_value = OperationalTransactionResult(
        [
            Transaction(
                f"txn-{suffix}",
                "account-a",
                "2026-11-01",
                Decimal("12.50"),
                "Synthetic description",
                None,
                "synthetic",
                "Food",
                None,
                "USD",
            )
            for suffix in ("b", "c")
        ],
        3,
        verified_snapshot=("2026-11-01", "txn-a"),
    )
    with patch(
        "moneybin.mcp.tools.transactions.TransactionService", return_value=service
    ):
        envelope = transactions_read(cursor=cursor, limit=1)
    expected = encode_keyset_cursor(
        namespace="transactions",
        scope=scope,
        snapshot=("2026-11-01", "txn-a"),
        after=("2026-11-01", "txn-b"),
        total=3,
    )
    assert envelope.next_cursor == expected
    assert envelope.data.next_cursor == expected
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        authorize_envelope(
            envelope, static_classes=classify(TransactionGetPayload).classes
        )


@pytest.mark.usefixtures("sources")
async def test_critical_cursor_source_refuses_proof_without_rewriting_local_wire(
    requester: Any,
) -> None:
    def strict_source(contract: Any, **kwargs: Any) -> dict[str, Any]:
        hints = get_type_hints(contract, **kwargs)
        if contract is AccountSummary:
            hints["account_id"] = Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
        return hints

    baseline = await accounts_read(view="list", limit=1)
    with patch("moneybin.mcp.tools.accounts.get_type_hints", strict_source):
        envelope = await accounts_read(view="list", limit=1)
    assert envelope.to_json() == baseline.to_json()
    authority, request = await requester(frozenset(DataClass))
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(envelope, static_classes=None)
