"""Real taxonomy commits and confirmation grants honor remote authority."""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastmcp.server.elicitation import AcceptedElicitation

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationBroker,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteAuthority
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import authorize_envelope
from moneybin.mcp.tools.taxonomy import (
    _taxonomy_binding,  # pyright: ignore[reportPrivateUsage]  # exercise actual taxonomy binding
    taxonomy_set,
)
from moneybin.privacy.authorization import DISCLOSURE_POLICY_VERSION
from moneybin.privacy.classification import classify
from moneybin.privacy.payloads.taxonomy import TaxonomySetPayload
from moneybin.protocol.write_contracts import CategoryStateRequest
from moneybin.repositories.user_categories_repo import UserCategoriesRepo
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization.applier import (
    CategoryStateTarget,
    TaxonomyTargetPlan,
)
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.db_helpers import create_core_tables
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)

pytestmark = pytest.mark.unit
_CATEGORY = "Synthetic Remote Boundary"
State = Literal["present", "inactive", "absent"]


@pytest.fixture
async def remote_authority(
    tmp_path: Path,
) -> AsyncGenerator[tuple[RemoteStateStore, RemoteAuthority]]:
    """Use real encrypted delegation state with synthetic secure storage."""
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=67108864
    )
    approval = make_approval(deployment).model_copy(
        update={
            "policy_version": DISCLOSURE_POLICY_VERSION,
            "operations": frozenset(
                f"taxonomy.category.{state}"
                for state in ("present", "inactive", "absent")
            ),
        }
    )
    await state.put_grant(approval)
    authority = RemoteAuthority(state, RemoteMCPConfig())
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    yield state, authority
    await authority.lock()
    await state.close()


def _target(db: Database, state: State) -> CategoryStateTarget:
    create_core_tables(db)
    if state == "present":
        return CategoryStateTarget(state=state, category=_CATEGORY, force=False)
    category_id = CategorizationService(db).applier.create_category(
        _CATEGORY, actor="fixture"
    )
    return CategoryStateTarget(state=state, category_id=category_id, force=False)


def _business(db: Database) -> list[tuple[Any, ...]]:
    return db.execute(
        "SELECT category_id, is_active FROM app.user_categories WHERE category = ?",
        [_CATEGORY],
    ).fetchall()


def _audits(db: Database) -> list[tuple[Any, ...]]:
    return db.execute(
        "SELECT action, actor FROM app.audit_log WHERE actor = ?", ["mcp"]
    ).fetchall()


@pytest.mark.parametrize("state", ["present", "inactive", "absent"])
async def test_authorized_taxonomy_commit_persists_business_and_audit(
    db: Database,
    mock_secret_store: MagicMock,
    remote_authority: tuple[RemoteStateStore, RemoteAuthority],
    state: State,
) -> None:
    store, authority = remote_authority
    target = _target(db, state)
    request = await authority.register_request(
        make_connection(store.deployment), f"taxonomy.category.{state}"
    )
    with remote_request_scope(authority, request, profile_id="alpha"):
        results = await asyncio.to_thread(
            CategorizationService(db).apply_taxonomy_targets, [target], actor="mcp"
        )
    assert len(results) == 1 and results[0].changed
    if state == "absent":
        assert _business(db) == []
    else:
        assert _business(db) == [(results[0].target_id, state == "present")]
    action = {
        "present": "user_category.insert",
        "inactive": "user_category.update_active",
        "absent": "user_category.delete",
    }[state]
    assert _audits(db) == [(action, "mcp")]
    persisted_business = _business(db)
    db.close()
    with Database(
        db.path,
        secret_store=mock_secret_store,
        no_auto_upgrade=True,
        assume_initialized=True,
        read_only=False,
    ) as observer:
        assert _business(observer) == persisted_business
        assert _audits(observer) == [(action, "mcp")]


@pytest.mark.parametrize("state", ["present", "inactive", "absent"])
@pytest.mark.parametrize("stage", ["queued", "before_commit"])
async def test_revocation_rolls_back_taxonomy_business_and_audit(
    db: Database,
    remote_authority: tuple[RemoteStateStore, RemoteAuthority],
    monkeypatch: pytest.MonkeyPatch,
    state: State,
    stage: str,
) -> None:
    store, authority = remote_authority
    target = _target(db, state)
    baseline = _business(db)
    request = await authority.register_request(
        make_connection(store.deployment), f"taxonomy.category.{state}"
    )
    entered, release = threading.Event(), threading.Event()
    observed_audits: list[tuple[Any, ...]] = []

    def pause() -> None:
        observed_audits.extend(_audits(db))
        entered.set()
        if not release.wait(5):
            raise AssertionError("Synthetic mutation latch timed out")

    def verify(_plan: TaxonomyTargetPlan) -> None:
        if stage == "queued":
            pause()

    if stage == "before_commit":
        method = {"present": "insert", "inactive": "update_active", "absent": "delete"}[
            state
        ]
        original = getattr(UserCategoriesRepo, method)

        def pause_after_real_write(
            self: UserCategoriesRepo, *args: Any, **kwargs: Any
        ) -> Any:
            event = original(self, *args, **kwargs)
            pause()
            return event

        monkeypatch.setattr(UserCategoriesRepo, method, pause_after_real_write)

    with remote_request_scope(authority, request, profile_id="alpha"):
        worker = asyncio.create_task(
            asyncio.to_thread(
                CategorizationService(db).apply_taxonomy_targets,
                [target],
                actor="mcp",
                verify=verify,
            )
        )
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            assert len(observed_audits) == (1 if stage == "before_commit" else 0)
            await authority.revoke(request.grant.id)
        finally:
            release.set()
            await asyncio.gather(worker, return_exceptions=True)
        with pytest.raises(RemoteAccessDeniedError):
            await worker
    assert _business(db) == baseline
    assert _audits(db) == []


@pytest.mark.parametrize("changed", ["client", "grant", "lease"])
async def test_taxonomy_confirmation_cannot_cross_remote_authority_generations(
    db: Database,
    remote_authority: tuple[RemoteStateStore, RemoteAuthority],
    changed: str,
) -> None:
    store, authority = remote_authority
    target = _target(db, "present")
    item = CategoryStateRequest(kind="category", state="present", category=_CATEGORY)
    plan = CategorizationService(db).applier.plan_taxonomy_targets([target])
    connection = make_connection(store.deployment)
    first = await authority.register_request(connection, "taxonomy.category.present")
    broker = ConfirmationBroker(ttl_seconds=300)
    now = datetime.now(UTC)
    with remote_request_scope(authority, first, profile_id="alpha"):
        first_binding = _taxonomy_binding([item], plan)
        token = broker.issue(first_binding, now=now)
    grant = broker.consume(token, now=now)
    if changed == "lease":
        await authority.lock()
        authority.heartbeat()
        authority.unlock(timedelta(minutes=1))
    else:
        approval = first.grant.approval
        if changed == "client":
            connection = connection.model_copy(update={"client_id": "other-client"})
            approval = approval.model_copy(update={"connection": connection})
        await authority.approve(approval)
    second = await authority.register_request(connection, "taxonomy.category.present")
    with remote_request_scope(authority, second, profile_id="alpha"):
        changed_binding = _taxonomy_binding([item], plan)
    with pytest.raises(UserError) as caught:
        grant.verify(changed_binding)
    assert caught.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH


class RecordingBroker(ConfirmationBroker):
    """Record real token side effects, including unintended hidden issuance."""

    def __init__(self) -> None:
        """Create a real broker with observable issuance and redemption."""
        super().__init__(ttl_seconds=300)
        self.issued: list[str] = []
        self.consumed: list[str] = []

    def issue(self, binding: ConfirmationBinding, *, now: datetime) -> str:
        token = super().issue(binding, now=now)
        self.issued.append(token)
        return token

    def consume(self, token: str, *, now: datetime) -> ConfirmationGrant:
        self.consumed.append(token)
        return super().consume(token, now=now)


@pytest.mark.parametrize("supports_prompt", [False, True])
@pytest.mark.parametrize("supply_token", [False, True])
async def test_remote_confirmation_refuses_without_wait_mint_or_redemption(
    remote_authority: tuple[RemoteStateStore, RemoteAuthority],
    supports_prompt: bool,
    supply_token: bool,
) -> None:
    store, authority = remote_authority
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.category.absent"
    )
    binding = ConfirmationBinding(
        arguments={"state": "absent"},
        resolved_ids=("synthetic-category",),
        actor="mcp",
        profile="alpha",
        authorization_context="synthetic-context",
        operation_kind="taxonomy_set",
        blast_radius={"targets": 1},
    )
    broker = RecordingBroker()
    token = broker.issue(binding, now=datetime.now(UTC)) if supply_token else None
    initial_issued = list(broker.issued)
    context = MagicMock()
    context.elicit = AsyncMock(return_value=AcceptedElicitation(data=True))
    with (
        remote_request_scope(authority, request, profile_id="alpha"),
        patch("moneybin.mcp.confirmation._active_context", return_value=context),
        patch(
            "moneybin.mcp.confirmation.supports_elicitation",
            return_value=supports_prompt,
        ),
        pytest.raises(UserError) as caught,
    ):
        await grant_confirmation_or_raise(
            binding=None if supply_token else binding,
            message="Confirm the synthetic deletion.",
            confirmation_token=token,
            cli_equivalent="moneybin categories delete synthetic-category",
            broker=broker,
        )
    assert caught.value.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert "remote" in caught.value.message.lower()
    assert "cannot show" not in caught.value.message.lower()
    assert (
        caught.value.hint is not None
        and "moneybin categories delete" in caught.value.hint
    )
    assert broker.issued == initial_issued
    assert broker.consumed == []
    context.elicit.assert_not_called()
    if token is not None:
        broker.consume(token, now=datetime.now(UTC)).verify(binding)


async def test_actual_taxonomy_success_recovery_metadata_crosses_strict_egress(
    db: Database,
    remote_authority: tuple[RemoteStateStore, RemoteAuthority],
) -> None:
    """Exercise provenance on a real write with an already-open synthetic DB."""
    store, authority = remote_authority
    create_core_tables(db)
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.category.present"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with (
        remote_request_scope(authority, request, profile_id="alpha"),
        patch(
            "moneybin.mcp.tools.taxonomy.get_database",
            side_effect=preopened_database,
        ),
    ):
        response = await taxonomy_set(
            items=[
                CategoryStateRequest(
                    kind="category", state="present", category=_CATEGORY
                )
            ]
        )
        assert response.error is None
        assert _business(db) == [(response.data.results[0].target_id, True)]
        assert _audits(db) == [("user_category.insert", "mcp")]
        wire = response.to_json()
        authorized = authorize_envelope(
            response, static_classes=classify(TaxonomySetPayload).classes
        )
        assert authorized is response
        assert authorized.to_json() == wire
    assert response.to_dict()["recovery_actions"] == [
        {
            "tool": "system_audit_undo",
            "arguments": {"operation_id": response.data.operation_id},
            "rationale": "Restore the audited taxonomy mutation.",
            "confidence": "certain",
            "idempotent": False,
        }
    ]
    assert "metadata_disclosures" not in response.to_dict()
    assert "metadata_disclosures" not in wire
