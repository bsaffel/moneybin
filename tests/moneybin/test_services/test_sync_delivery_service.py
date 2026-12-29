"""Authenticated encrypted import against a synthetic paired broker and real Raw."""

import json
from datetime import UTC, date, datetime
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch
from uuid import uuid4

import httpx
import pyrage
import pytest

from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_errors import SyncAPIError
from moneybin.database import Database
from moneybin.extractors.plaid import PlaidExtractor
from moneybin.repositories.sync_job_state_repo import SyncJobStateRepo
from moneybin.services.sync_key_service import SyncKeyService
from moneybin.services.sync_service import SyncService
from tests.moneybin.test_services.test_sync_key_service import (
    Broker,
    MemoryStore,
    terminal,
)

pytestmark = pytest.mark.unit
JOB = str(uuid4())
CONNECTION = str(uuid4())
PROFILE = "profile-a"
OWNER = {
    "issuer": "moneybin-sync-self-hosted",
    "subject": f"self-hosted-user:{PROFILE}",
}
ACCOUNT = {"account_id": "native", "persistent_account_id": "stable", "name": "Test"}
TRANSACTION = {
    "transaction_id": "tx",
    "account_id": "native",
    "transaction_date": "2026-01-02",
    "amount": "12.3400",
    "pending": False,
    "transaction_datetime": None,
    "unofficial_currency_code": None,
    "iso_currency_code": "CAD",
}


class DeliveryBroker(Broker):
    """Serve independently encrypted pages, including authenticated bad input."""

    def __init__(self) -> None:
        """Start with successful cash and a failed investment fetch."""
        super().__init__()
        self.binding: dict[str, Any] = {}
        self.local_admin = True
        self.owner = OWNER.copy()
        self.acks: list[dict[str, str]] = []
        self.reads: list[str] = []
        self.parts: list[bytes] = []
        self.entries: list[dict[str, Any]] = []
        self.scope = {"connection_id": CONNECTION, "provider": "plaid"}
        self.cash: dict[str, Any] = dict(
            self.scope,
            domain="cash",
            state="complete",
            error=None,
            transactions_update_status=None,
        )
        self.investments: dict[str, Any] = dict(
            self.scope,
            domain="investments",
            state="failed",
            error="PROVIDER_ERROR",
            holdings_fetched=False,
        )
        self.manifest: dict[str, Any] = {
            "schema_version": 1,
            "fetched_at": "2026-01-03T01:00:00Z",
            "connections": [
                dict(self.scope, provider_item_id="item", institution_name="Test")
            ],
            "fragments": self.entries,
            "outcomes": [self.cash, self.investments],
        }
        self.descriptor: dict[str, Any] = {}

    def encrypt(self, body: dict[str, Any]) -> bytes:
        assert self.active
        age = cast(Any, pyrage)
        recipient = age.x25519.Recipient.from_str(self.active["recipient"])
        return age.encrypt(json.dumps(body).encode(), [recipient])

    def add(
        self, kind: str, record: dict[str, Any], domain: str = "cash", **overrides: Any
    ) -> None:
        entry = dict(self.scope, domain=domain, kind=kind, sequence=len(self.parts))
        part = self.encrypt({**self.binding, **entry, "records": [record], **overrides})
        self.entries.append(
            dict(
                entry,
                ciphertext_bytes=len(part),
                ciphertext_digest=sha256(part).hexdigest(),
            )
        )
        self.parts.append(part)

    def seal(self) -> None:
        self.ciphertext = self.encrypt({**self.binding, **self.manifest})
        self.descriptor = {
            **self.binding,
            "manifest_bytes": len(self.ciphertext),
            "manifest_digest": sha256(self.ciphertext).hexdigest(),
            "expires_at": "2099-01-01T00:00:00Z",
        }
        del self.descriptor["subject"]

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix("/api")
        if not path.startswith(("/sync/data", "/sync/ack")):
            return super().handle(request)
        assert request.headers["MoneyBin-Delivery-Version"] == "1"
        if path == "/sync/ack":
            self.acks.append(json.loads(request.content))
            return httpx.Response(200, json={"job_id": JOB, "status": "acked"})
        self.reads.append(path)
        if path == "/sync/data":
            assert request.url.params["job_id"] == JOB
            return httpx.Response(200, json=self.descriptor)
        if path.endswith("/manifest"):
            body = self.ciphertext
        else:
            index = int(path.split("/")[-1])
            if index >= len(self.parts):
                return httpx.Response(404)
            body = self.parts[index]
        return httpx.Response(
            200,
            content=body,
            headers={
                "Content-Type": "application/octet-stream",
                "Cache-Control": "no-store",
            },
        )


@pytest.fixture
def delivery(
    db: Database, tmp_path: Path
) -> tuple[SyncService, MemoryStore, DeliveryBroker]:
    store, broker = MemoryStore(), DeliveryBroker()
    client = SyncClient(
        "https://broker.example/api", profile_id=PROFILE, secret_store=store
    )
    client._client = httpx.Client(transport=httpx.MockTransport(broker.handle))  # type: ignore[reportPrivateUsage]  # synthetic HTTP boundary
    keys = SyncKeyService(client, secrets=store, lock_path=tmp_path / "keys.lock")
    generation = keys.setup(terminal()).generation
    broker.binding = {
        "version": 1,
        "suite": "age-x25519-v1",
        "job_id": JOB,
        "subject": broker.owner,
        "generation": str(generation),
    }
    broker.add("accounts", ACCOUNT)
    broker.add(
        "removed_transactions", {"transaction_id": "old", "account_id": "native"}
    )
    broker.add("transactions", TRANSACTION)
    return SyncService(client=client, db=db, loader=PlaidExtractor(db)), store, broker


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "reordered",
        "replayed",
        "malformed",
        "orphan",
        "binding",
        "pending",
        "lots",
        "currency",
        "ambiguous_item",
    ],
)
def test_missing_reordered_or_replayed_fragment_imports_nothing(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker], fault: str
) -> None:
    service, store, broker = delivery
    if fault == "pending":
        missing = dict(TRANSACTION, transaction_id="other")
        missing.pop("pending")
        broker.add("transactions", missing)
    if fault == "currency":
        broker.add(
            "transactions",
            dict(
                TRANSACTION,
                transaction_id="other",
                iso_currency_code=None,
                unofficial_currency_code=42,
            ),
        )
    if fault in {"lots", "ambiguous_item"}:
        broker.investments.update(
            state="complete",
            holdings_fetched=True,
            error=None,
            transactions_window_start="2025-01-01",
        )
        holding: dict[str, Any] = {"account_id": "native", "security_id": "s"}
        if fault == "ambiguous_item":
            holding.update(provider_item_id="other", tax_lots=[])
        broker.add("investment_holdings", holding, "investments")
    if fault == "malformed":
        broker.add("transactions", {"transaction_id": "private-value"})
    if fault == "orphan":
        broker.add("transactions", dict(TRANSACTION, account_id="absent"))
    if fault == "binding":
        broker.add("accounts", ACCOUNT, sequence=0)
    broker.seal()
    if fault == "missing":
        broker.parts.pop()
    if fault == "reordered":
        broker.parts.reverse()
    if fault == "replayed":
        broker.parts[-1] = broker.parts[0]
    with (
        patch.object(service.loader, "handle_removed_transactions") as remove,
        patch.object(service.loader, "load") as load,
        pytest.raises(SyncAPIError) as error,
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert "private-value" not in str(error.value)
    assert broker.reads[-1].endswith(
        "/fragments/0"
        if fault == "reordered"
        else f"/fragments/{len(broker.entries) - 1}"
    )
    remove.assert_not_called()
    load.assert_not_called()
    assert not broker.acks
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is None


@pytest.mark.parametrize(
    "fault",
    [
        "digest",
        "length",
        "job",
        "generation",
        "subject",
        "duplicate",
        "failed_domain",
        "missing_window",
        "expired",
    ],
)
def test_manifest_digest_and_binding_verified(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker], fault: str
) -> None:
    service, store, broker = delivery
    if fault == "job":
        broker.manifest["job_id"] = str(uuid4())
    if fault == "generation":
        broker.manifest["generation"] = str(uuid4())
    if fault == "subject":
        broker.manifest["subject"] = dict(OWNER, subject="another")
    if fault == "duplicate":
        broker.manifest["outcomes"].append(broker.cash)
    if fault == "failed_domain":
        broker.add("accounts", ACCOUNT, "investments")
    if fault == "missing_window":
        broker.investments.update(state="complete", holdings_fetched=True, error=None)
    broker.seal()
    if fault == "digest":
        broker.descriptor["manifest_digest"] = "0" * 64
    if fault == "length":
        broker.descriptor["manifest_bytes"] += 1
    if fault == "expired":
        broker.descriptor["expires_at"] = "2000-01-01T00:00:00Z"
    with pytest.raises(SyncAPIError):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert not broker.acks
    assert not any("fragments" in path for path in broker.reads)
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is None


@pytest.mark.parametrize("fault", ["server", "owner", "generation", "profile"])
def test_refuse_before_decryption(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
    fault: str,
) -> None:
    service, store, broker = delivery
    broker.seal()
    if fault == "server":
        service = SyncService(
            client=SyncClient(
                "https://broker.example/other", profile_id=PROFILE, secret_store=store
            ),
            db=service.db,
            loader=service.loader,
        )
    if fault == "owner":
        broker.owner = dict(OWNER, subject="self-hosted-user:another")
    if fault == "profile":
        service = SyncService(
            client=service.client,
            db=service.db,
            loader=service.loader,
            consumer_id="another",
        )
    if fault == "generation":
        broker.descriptor["generation"] = str(uuid4())
    with pytest.raises(SyncAPIError):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert not broker.acks
    assert not any(path.endswith("/manifest") for path in broker.reads)


def test_cash_success_investment_failure_ack_domains(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.add(
        "balances",
        {
            "account_id": "native",
            "current_balance": "25.36",
            "available_balance": "0.00",
            "iso_currency_code": "CAD",
            "last_updated_datetime": "2026-01-02T21:00:00-04:00",
        },
    )
    broker.seal()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.ack_state == "confirmed" and result.job_status == "partial"
    assert broker.acks == [
        {"job_id": JOB, "manifest_digest": broker.descriptor["manifest_digest"]}
    ]
    assert service.db.execute("""SELECT source_origin, source_account_key, amount, iso_currency_code,
        transaction_date FROM raw.plaid_transactions""").fetchall() == [
        ("item", "native", Decimal("12.34"), "CAD", date(2026, 1, 2))
    ]
    assert service.db.execute("""SELECT available_balance, balance_date, last_updated_datetime
        FROM raw.plaid_balances""").fetchall() == [
        (Decimal("0"), date(2026, 1, 3), datetime(2026, 1, 3, 1, tzinfo=UTC))
    ]
    assert not service.db.execute(
        """SELECT * FROM raw.plaid_investment_holdings_snapshots"""
    ).fetchall()


def test_empty_successful_holdings_remains_complete(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.investments.update(
        state="complete",
        holdings_fetched=True,
        error=None,
        transactions_window_start="2025-01-01",
    )
    broker.add("accounts", dict(ACCOUNT, name="Investment duplicate"), "investments")
    broker.seal()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.job_status == "completed" and result.ack_state == "confirmed"
    assert result.complete
    assert service.db.execute("""SELECT source_origin, holdings_count, transactions_window_start
        FROM raw.plaid_investment_holdings_snapshots""").fetchall() == [
        ("item", 0, date(2025, 1, 1))
    ]
    assert service.db.execute(
        """SELECT name, persistent_account_id FROM raw.plaid_accounts"""
    ).fetchall() == [("Test", "stable")]


def test_import_crash_replays_without_loss(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.seal()
    with (
        patch.object(SyncJobStateRepo, "ensure", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert not broker.acks
    assert not service.db.execute("""SELECT * FROM raw.plaid_transactions""").fetchall()
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is None
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.transactions_loaded == 1 and result.ack_state == "confirmed"


def test_import_before_ack_crash_is_idempotent(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.seal()
    with (
        patch.object(service.client, "ack_delivery", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is not None
    before = service.db.execute("""SELECT * FROM raw.plaid_transactions""").fetchall()
    assert len(before) == 1
    broker.reads.clear()
    with patch.object(service.loader, "load") as load:
        result = service.import_delivery(JOB, secrets=store, refresh=False)
        load.assert_not_called()
    assert not broker.reads
    assert result.transactions_loaded == 0
    assert result.ack_state == "confirmed"
    assert broker.acks == [
        {"job_id": JOB, "manifest_digest": broker.descriptor["manifest_digest"]}
    ]
    assert (
        service.db.execute("""SELECT * FROM raw.plaid_transactions""").fetchall()
        == before
    )


def test_committed_ack_replay_after_revocation(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.seal()
    with (
        patch.object(SyncJobStateRepo, "save", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert len(broker.acks) == 1
    broker.active = None
    broker.reads.clear()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.ack_state == "confirmed"
    assert broker.acks == [broker.acks[0]] * 2
    assert not broker.reads


def test_independent_investments_when_cash_fails(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.parts.clear()
    broker.entries.clear()
    broker.cash.pop("transactions_update_status")
    broker.cash.update(state="failed", error="PROVIDER_ERROR")
    broker.investments.update(
        state="complete",
        holdings_fetched=True,
        error=None,
        transactions_window_start="2025-01-01",
    )
    broker.add("accounts", ACCOUNT, "investments")
    broker.add("securities", {"security_id": "s", "name": "Initial"}, "investments")
    broker.add("securities", {"security_id": "s", "name": "Final"}, "investments")
    broker.add(
        "investment_transactions",
        {
            "account_id": "native",
            "investment_transaction_id": "buy",
            "security_id": "s",
            "amount": "12.3400",
            "quantity": "2",
            "price": "6.17",
            "date": "2026-01-02",
            "transaction_datetime": "2026-01-02T21:00:00-04:00",
            "iso_currency_code": "CAD",
        },
        "investments",
    )
    broker.add(
        "investment_holdings",
        {
            "account_id": "native",
            "security_id": "s",
            "quantity": "2",
            "tax_lots": [{"quantity": "2", "cost_basis": "12.34"}],
        },
        "investments",
    )
    broker.seal()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.job_status == "partial" and result.ack_state == "confirmed"
    assert result.holdings_loaded == result.holding_lots_loaded == 1
    assert service.db.execute("""SELECT source_origin, amount, transaction_date, transaction_datetime,
        iso_currency_code FROM raw.plaid_investment_transactions""").fetchall() == [
        (
            "item",
            Decimal("12.34"),
            date(2026, 1, 2),
            datetime(2026, 1, 3, 1, tzinfo=UTC),
            "CAD",
        )
    ]
    assert service.db.execute(
        """SELECT security_name FROM raw.plaid_securities"""
    ).fetchall() == [("Final",)]


def test_partial_cash_preserves_prefix_and_progress(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.cash.update(
        state="partial_resumable",
        transactions_update_status="HISTORICAL_UPDATE_COMPLETE",
    )
    broker.investments.update(state="not_requested", error=None)
    broker.add("accounts", dict(ACCOUNT, name="Final"))
    broker.seal()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.job_status == "partial" and result.ack_state == "confirmed"
    state = SyncJobStateRepo(service.db).get(JOB, PROFILE)
    assert state and state.details.delivery
    assert (
        state.details.delivery.outcomes[0].transactions_update_status
        == "HISTORICAL_UPDATE_COMPLETE"
    )
    assert service.db.execute("""SELECT name FROM raw.plaid_accounts""").fetchall() == [
        ("Final",)
    ]


@pytest.mark.parametrize(
    "issuer,subject",
    [
        ("https://identity.example", OWNER["subject"]),
        (OWNER["issuer"], "self-hosted-user"),
        (OWNER["issuer"], "self-hosted-user:another"),
    ],
)
def test_pinned_cloud_shared_and_wrong_profile_refuse(
    db: Database,
    tmp_path: Path,
    issuer: str,
    subject: str,
) -> None:
    store, broker = MemoryStore(), DeliveryBroker()
    broker.owner = {"issuer": issuer, "subject": subject}
    client = SyncClient(
        "https://broker.example/api", profile_id=PROFILE, secret_store=store
    )
    client._client = httpx.Client(transport=httpx.MockTransport(broker.handle))  # type: ignore[reportPrivateUsage]  # synthetic HTTP boundary
    SyncKeyService(client, secrets=store, lock_path=tmp_path / "keys.lock").setup(
        terminal()
    )
    service = SyncService(client=client, db=db, loader=PlaidExtractor(db))
    with pytest.raises(SyncAPIError):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert not broker.reads and not broker.acks


def test_duplicate_native_keys_and_removals_stay_with_their_connection(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    service.db.execute("""
        INSERT INTO raw.plaid_transactions
            (transaction_id, source_account_key, amount, transaction_date,
             source_file, source_origin)
        VALUES ('old', 'native', 1, DATE '2026-01-01', 'prior', 'item'),
               ('old', 'native', 2, DATE '2026-01-01', 'prior', 'other')
    """)
    second = str(uuid4())
    broker.scope["connection_id"] = second
    broker.manifest["connections"].append(
        dict(broker.scope, provider_item_id="other", institution_name="Test")
    )
    broker.manifest["outcomes"].extend([
        dict(broker.cash, connection_id=second),
        dict(broker.investments, connection_id=second),
    ])
    broker.add("accounts", dict(ACCOUNT, persistent_account_id="other-stable"))
    broker.add("transactions", dict(TRANSACTION, amount="-4.51"))
    broker.seal()
    result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.transactions_removed == 1 and result.transactions_loaded == 2
    assert service.db.execute("""SELECT source_origin, transaction_id, amount
        FROM raw.plaid_transactions ORDER BY 1, 2""").fetchall() == [
        ("item", "tx", Decimal("12.34")),
        ("other", "old", Decimal("2")),
        ("other", "tx", Decimal("-4.51")),
    ]


@pytest.mark.parametrize("limit", ["plaintext", "decoded", "count", "manifest"])
def test_delivery_budgets(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
    limit: str,
) -> None:
    from moneybin.connectors.sync_encryption_models import (
        DeliveryDescriptor,
        DeliveryLimits,
    )
    from moneybin.services.sync_delivery_service import SyncDeliveryService

    service, store, broker = delivery
    if limit == "plaintext":
        broker.add("accounts", dict(ACCOUNT, provider_extension="x" * 50000))
    broker.seal()
    limits = {
        "plaintext": DeliveryLimits(plaintext_job_bytes=50000),
        "decoded": DeliveryLimits(plaintext_job_bytes=2500),
        "count": DeliveryLimits(fragments_per_job=2),
        "manifest": DeliveryLimits(
            manifest_ciphertext_bytes=len(broker.ciphertext) - 1
        ),
    }
    reader = SyncDeliveryService(
        service.client, secrets=store, loader=service.loader, limits=limits[limit]
    )
    with pytest.raises(SyncAPIError):
        reader.validate_and_decrypt(
            DeliveryDescriptor.model_validate(broker.descriptor)
        )
    assert not broker.acks
    if limit == "plaintext":
        assert broker.reads[-1].endswith("/fragments/3")


def test_unconfirmed_delivery_does_not_use_legacy_recovery(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.seal()
    with patch.object(
        service.client, "ack_delivery", side_effect=SyncAPIError("unavailable")
    ):
        result = service.import_delivery(JOB, secrets=store, refresh=False)
    assert result.ack_state == "unknown" and result.setup_state == "complete"
    with (
        patch.object(service.client, "ack") as legacy,
        patch.object(service.client, "get_status") as status,
    ):
        assert service.recover(JOB, refresh=False).ack_state == "unknown"
        legacy.assert_not_called()
        status.assert_not_called()
    resumed = service.import_delivery(JOB, secrets=store, refresh=False)
    assert resumed.ack_state == "confirmed" and resumed.ack_error_code is None
    assert len(broker.acks) == 1


@pytest.mark.parametrize(
    ("kind", "record"),
    [
        ("accounts", dict(ACCOUNT, apy=0)),
        ("accounts", dict(ACCOUNT, holder_category="personal")),
        (
            "transactions",
            dict(TRANSACTION, transaction_datetime="2026-01-02T10:00:00Z"),
        ),
        ("transactions", dict(TRANSACTION, authorized_datetime="2026-01-01T10:00:00Z")),
        ("transactions", dict(TRANSACTION, merchant_category_code="0000")),
        ("transactions", dict(TRANSACTION, location_store_number="0001")),
        ("securities", {"security_id": "s", "figi": "synthetic"}),
        ("securities", {"security_id": "s", "proxy_security_id": "other"}),
        ("securities", {"security_id": "s", "subtype": "stock"}),
        ("securities", {"security_id": "s", "update_datetime": "2026-01-01T10:00:00Z"}),
        (
            "investment_holdings",
            {
                "account_id": "native",
                "security_id": "s",
                "tax_lots": [],
                "institution_price_datetime": "2026-01-01T10:00:00Z",
            },
        ),
    ],
)
def test_no_ack_for_unknown_fields_alongside_supported_broker_fields(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
    kind: str,
    record: dict[str, Any],
) -> None:
    service, store, broker = delivery
    broker.investments.update(
        state="complete",
        holdings_fetched=True,
        error=None,
        transactions_window_start="2025-01-01",
    )
    broker.add(
        kind,
        dict(record, unknown_field="populated"),
        "cash" if kind in {"accounts", "transactions"} else "investments",
    )
    broker.seal()
    with (
        patch.object(service.loader, "handle_removed_transactions") as remove,
        patch.object(service.loader, "load") as load,
        pytest.raises(SyncAPIError, match="cannot preserve"),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    remove.assert_not_called()
    load.assert_not_called()
    assert not broker.acks
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is None


@pytest.mark.parametrize(
    ("kind", "row"),
    [
        (
            "securities",
            {
                "security_id": "s",
                "close_price": "0.00000000001",
                "close_price_as_of": "2026-01-01",
                "iso_currency_code": "USD",
            },
        ),
        ("accounts", dict(ACCOUNT, apy="4.000000001")),
        ("balances", {"account_id": "native", "current_balance": "12.341"}),
        (
            "transactions",
            dict(TRANSACTION, transaction_id="overflow", amount="10000000000000000.00"),
        ),
        (
            "investment_holdings",
            {
                "account_id": "native",
                "security_id": "s",
                "tax_lots": [{"quantity": "0.00000000001"}],
            },
        ),
    ],
)
def test_unrepresentable_decimal_refuses_entire_delivery(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
    kind: str,
    row: dict[str, Any],
) -> None:
    service, store, broker = delivery
    broker.investments.update(
        state="complete",
        holdings_fetched=True,
        error=None,
        transactions_window_start="2025-01-01",
    )
    broker.add(
        kind,
        row,
        "cash" if kind in {"accounts", "balances", "transactions"} else "investments",
    )
    broker.seal()
    with (
        patch.object(
            service.loader,
            "handle_removed_transactions",
            wraps=service.loader.handle_removed_transactions,
        ) as remove,
        patch.object(service.loader, "load", wraps=service.loader.load) as load,
        pytest.raises(SyncAPIError),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    remove.assert_not_called()
    load.assert_not_called()
    assert not broker.acks
    assert SyncJobStateRepo(service.db).get(JOB, PROFILE) is None


def test_preserve_provider_fields_before_ack_and_on_replay(
    delivery: tuple[SyncService, MemoryStore, DeliveryBroker],
) -> None:
    service, store, broker = delivery
    broker.entries.clear()
    broker.parts.clear()
    broker.investments.update(
        state="complete",
        holdings_fetched=True,
        error=None,
        transactions_window_start="2025-01-01",
    )
    broker.add("accounts", dict(ACCOUNT, apy=4.25, holder_category="personal"))
    broker.add(
        "transactions",
        dict(
            TRANSACTION,
            transaction_datetime="2026-01-02T01:00:00.123456-05:00",
            authorized_datetime="2026-01-01T22:00:00Z",
            merchant_category_code="0001",
            location_store_number="0050",
            iso_currency_code=None,
            unofficial_currency_code="BTC",
        ),
    )
    broker.add(
        "securities",
        {
            "security_id": "s",
            "subtype": "stock",
            "figi": "synthetic",
            "proxy_security_id": "other",
            "update_datetime": "2026-01-01T21:00:00Z",
        },
        "investments",
    )
    broker.add(
        "investment_holdings",
        {
            "account_id": "native",
            "security_id": "s",
            "tax_lots": [],
            "institution_price_datetime": "2026-01-02T21:00:00Z",
        },
        "investments",
    )
    broker.seal()
    with (
        patch.object(service.client, "ack_delivery", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        service.import_delivery(JOB, secrets=store, refresh=False)
    assert not broker.acks
    assert service.db.execute(
        """SELECT apy, holder_category FROM raw.plaid_accounts"""
    ).fetchall() == [(Decimal("4.25"), "personal")]
    assert service.db.execute("""SELECT transaction_datetime, authorized_datetime,
        merchant_category_code, location_store_number, unofficial_currency_code
        FROM raw.plaid_transactions""").fetchall() == [
        (
            datetime(2026, 1, 2, 6, 0, 0, 123456, tzinfo=UTC),
            datetime(2026, 1, 1, 22, tzinfo=UTC),
            "0001",
            "0050",
            "BTC",
        )
    ]
    assert service.db.execute("""SELECT security_subtype, figi, proxy_security_id, update_datetime
        FROM raw.plaid_securities""").fetchall() == [
        (
            "stock",
            "synthetic",
            "other",
            datetime(2026, 1, 1, 21, tzinfo=UTC),
        )
    ]
    assert service.db.execute("""SELECT institution_price_datetime
        FROM raw.plaid_investment_holdings""").fetchall() == [
        (datetime(2026, 1, 2, 21, tzinfo=UTC),)
    ]
    with patch.object(service.loader, "load") as load:
        assert (
            service.import_delivery(JOB, secrets=store, refresh=False).ack_state
            == "confirmed"
        )
        load.assert_not_called()
    assert len(broker.acks) == 1
