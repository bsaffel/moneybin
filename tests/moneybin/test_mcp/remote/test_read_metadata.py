"""Actual read builders prove metadata without changing continuation contracts."""

from __future__ import annotations

import base64
import json
from collections.abc import AsyncGenerator
from contextlib import nullcontext
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any, Literal, get_type_hints
from unittest.mock import patch

import pytest

from moneybin.config import RemoteMCPConfig
from moneybin.database import Database
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.context import remote_request_scope
from moneybin.mcp.remote.egress import RemoteEgressDeniedError, authorize_envelope
from moneybin.mcp.tools.sql import sql_schema
from moneybin.mcp.tools.taxonomy import taxonomy
from moneybin.privacy.authorization import (
    DISCLOSURE_POLICY_VERSION,
    DisclosureDeniedError,
)
from moneybin.privacy.disclosure import remote_host_for_recipient_name
from moneybin.privacy.metadata import ClassifiedValue
from moneybin.privacy.payloads.categories import CategoryRow
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope
from moneybin.services.categorization import CategorizationService
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from moneybin.services.remote_access.state import RemoteStateStore
from tests.moneybin.db_helpers import create_core_tables
from tests.moneybin.test_mcp.remote.test_state import (
    MemorySecrets,
    make_approval,
    make_connection,
    make_deployment,
)

pytestmark = pytest.mark.unit
View = Literal["categories", "merchants"]


@pytest.fixture
async def reader(
    tmp_path: Path,
) -> AsyncGenerator[tuple[RemoteStateStore, RemoteAuthority]]:
    deployment = make_deployment(tmp_path)
    state = await RemoteStateStore.initialize(
        deployment, MemorySecrets(), max_size_bytes=67108864
    )
    approval = make_approval(deployment).model_copy(
        update={
            "operations": frozenset({"taxonomy.read", "sql_schema.read"}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    await state.put_grant(approval)
    authority = RemoteAuthority(state, RemoteMCPConfig())
    authority.heartbeat()
    authority.unlock(timedelta(minutes=1))
    yield state, authority
    await authority.lock()
    await state.close()


def _seed(db: Database) -> None:
    create_core_tables(db)
    service = CategorizationService(db)
    service.applier.create_category("Synthetic Alpha", actor="fixture")
    service.applier.create_category("Synthetic Beta", actor="fixture")
    for name in ("Alpha", "Beta"):
        service.create_merchant(
            f"SYNTHETIC {name.upper()}",
            f"Synthetic {name}",
            match_type="contains",
            category="Synthetic Alpha",
            actor="fixture",
        )


def _grant_sharing(db: Database) -> None:
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None
    ConsentService(db).grant_host_consent(
        host=host, approved_via="cli_prompt", actor="test", category=SHARING_CATEGORY
    )


@pytest.mark.parametrize("view", ["categories", "merchants"])
@pytest.mark.parametrize("paged", [False, True])
async def test_actual_taxonomy_read_metadata_keeps_wire_and_full_cursor_scope(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
    view: View,
    paged: bool,
) -> None:
    _seed(db)
    _grant_sharing(db)
    store, authority = reader
    connection = make_connection(store.deployment)
    if view == "merchants":
        approval = make_approval(store.deployment).model_copy(
            update={
                "operations": frozenset({"taxonomy.read"}),
                "classes": frozenset({DataClass.MERCHANT_NAME}),
                "policy_version": DISCLOSURE_POLICY_VERSION,
            }
        )
        await authority.approve(approval)
    request = await authority.register_request(connection, "taxonomy.read")
    query = " SyNtHeTiC " if paged else None
    limit = 1 if paged else 100

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with (
        remote_request_scope(
            authority, request, profile_id="alpha", verified_host="claude-ai"
        ),
        patch(
            "moneybin.mcp.sharing_consent.get_database", side_effect=preopened_database
        ),
        patch(
            "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
        ),
    ):
        response = await taxonomy(view=view, query=query, limit=limit)
        assert response.error is None
        wire = response.to_json()
        assert authorize_envelope(response, static_classes=None).to_json() == wire
    kind = "category" if view == "categories" else "merchant"
    expected = [f"Use taxonomy_set with kind={kind!r} to maintain this taxonomy"]
    if paged:
        assert response.next_cursor is not None
        expected.append(
            f"Continue with taxonomy(view={view!r}, include_inactive=False, query={query!r}, "
            f"limit=1, cursor='{response.next_cursor}')"
        )
        decoded = json.loads(base64.urlsafe_b64decode(response.next_cursor))
        assert decoded["scope"] == {
            "view": view,
            "include_inactive": False,
            "query": "synthetic",
        }
        assert decoded["after"] == [
            response.data.rows[0].category_id
            if view == "categories"
            else response.data.rows[0].merchant_id
        ]
        assert decoded["snapshot"] and decoded["namespace"] == "taxonomy"
        assert decoded["total"] == 2 and decoded["version"] == 1
    assert response.actions == expected
    assert "metadata_disclosures" not in response.to_dict()
    assert "metadata_disclosures" not in wire


@pytest.mark.parametrize("path", ["actions", "next_cursor"])
async def test_merchant_query_metadata_alone_requires_merchant_approval(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
    path: str,
) -> None:
    _seed(db)
    store, authority = reader
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.read"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with patch(
        "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
    ):
        response = await taxonomy(view="merchants", query="Synthetic", limit=1)
    assert response.error is None and response.next_cursor is not None
    assert response.metadata_disclosures is not None
    fact = response.metadata_disclosures[path]
    assert isinstance(fact, ClassifiedValue)
    assert DataClass.MERCHANT_NAME in fact.classes
    # Isolate metadata: a Low payload cannot hide a missing query classification.
    metadata_only = ResponseEnvelope(
        summary=response.summary,
        data=[],
        actions=response.actions if path == "actions" else [],
        next_cursor=response.next_cursor if path == "next_cursor" else None,
        metadata_disclosures={path: fact},
        classes_returned=["aggregate"],
    )
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(DisclosureDeniedError):
            authorize_envelope(metadata_only, static_classes=None)


async def test_critical_cursor_key_cannot_be_published_as_unmasked_base64(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _seed(db)
    store, authority = reader
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.read"
    )

    def critical_key_contract(
        obj: Any, *, include_extras: bool = False
    ) -> dict[str, Any]:
        hints = get_type_hints(obj, include_extras=include_extras)
        if obj is CategoryRow:
            hints["category_id"] = Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
        return hints

    # Isolate the cursor source contract so payload-class caches cannot mask a
    # missing encoded-source check or pollute other tests' domain annotations.
    monkeypatch.setattr(
        "moneybin.mcp.tools.taxonomy.get_type_hints", critical_key_contract
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with patch(
        "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
    ):
        response = await taxonomy(view="categories", query="Synthetic", limit=1)
    assert response.error is None and response.next_cursor is not None
    # The established local cursor is unchanged; strict egress must refuse it.
    original = response.next_cursor
    decoded = json.loads(base64.urlsafe_b64decode(original))
    assert not decoded["after"][0].startswith("****")
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(response, static_classes=None)
    assert response.next_cursor == original


@pytest.mark.parametrize("table", [None, "raw.*", "*", "core.fct_transactions"])
async def test_actual_schema_actions_pass_with_identical_local_wire(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
    table: str | None,
) -> None:
    create_core_tables(db)
    store, authority = reader
    request = await authority.register_request(
        make_connection(store.deployment), "sql_schema.read"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with (
        remote_request_scope(authority, request, profile_id="alpha"),
        patch(
            "moneybin.services.schema_catalog.get_database",
            side_effect=preopened_database,
        ),
    ):
        response = await sql_schema(table=table)
        assert response.error is None
        wire = response.to_json()
        assert authorize_envelope(response, static_classes=None).to_json() == wire
    assert bool(response.actions) == (table is None or table == "raw.*")
    assert "metadata_disclosures" not in response.to_dict()
    assert "metadata_disclosures" not in wire


async def test_unclassified_schema_error_remains_refused(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
) -> None:
    create_core_tables(db)
    store, authority = reader
    request = await authority.register_request(
        make_connection(store.deployment), "sql_schema.read"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with patch(
        "moneybin.services.schema_catalog.get_database", side_effect=preopened_database
    ):
        response = await sql_schema(table="core.unknown_synthetic")
    assert response.error is not None
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(response, static_classes=None)


async def test_category_continuation_keeps_inactive_flag_and_original_query_repr(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
) -> None:
    create_core_tables(db)
    service = CategorizationService(db)
    service.applier.create_category("Synthetic 'Alpha'", actor="fixture")
    second_id = service.applier.create_category("Synthetic 'Beta'", actor="fixture")
    service.applier.toggle_category(second_id, is_active=False, actor="fixture")
    store, authority = reader
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.read"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with (
        remote_request_scope(authority, request, profile_id="alpha"),
        patch(
            "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
        ),
    ):
        first = await taxonomy(
            view="categories", include_inactive=True, query="'", limit=1
        )
        assert first.error is None and first.next_cursor is not None
        before = first.to_json()
        assert authorize_envelope(first, static_classes=None).to_json() == before
        assert f"query={chr(39)!r}" in first.actions[1]
        decoded = json.loads(base64.urlsafe_b64decode(first.next_cursor))
        assert decoded["scope"] == {
            "view": "categories",
            "include_inactive": True,
            "query": "'",
        }
        second = await taxonomy(
            view="categories",
            include_inactive=True,
            query="'",
            limit=1,
            cursor=first.next_cursor,
        )
        assert second.error is None and second.next_cursor is None
        assert authorize_envelope(second, static_classes=None) is second
    assert first.data.rows[0].category_id != second.data.rows[0].category_id
    assert first.summary.total_count == second.summary.total_count == 2


@pytest.mark.parametrize("view", ["merchants", "categories"])
async def test_forged_taxonomy_snapshot_is_not_attested_as_a_minted_record_id(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
    view: View,
) -> None:
    from moneybin.protocol.pagination import encode_keyset_cursor

    _seed(db)
    store, authority = reader
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"taxonomy.read"}),
            "classes": frozenset({DataClass.MERCHANT_NAME}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    await authority.approve(approval)
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.read"
    )
    forged = encode_keyset_cursor(
        namespace="taxonomy",
        scope={"view": view, "include_inactive": False, "query": "synthetic"},
        snapshot=("zz-forged-private-snapshot",),
        after=("",),
        total=2,
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with patch(
        "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
    ):
        response = await taxonomy(view=view, query="Synthetic", limit=1, cursor=forged)
    assert response.error is None and response.next_cursor is not None
    assert json.loads(base64.urlsafe_b64decode(response.next_cursor))["snapshot"] == [
        "zz-forged-private-snapshot"
    ]
    with remote_request_scope(authority, request, profile_id="alpha"):
        with pytest.raises(RemoteEgressDeniedError):
            authorize_envelope(response, static_classes=None)


async def test_current_merchant_source_ids_allow_middle_page_continuation(
    db: Database,
    reader: tuple[RemoteStateStore, RemoteAuthority],
) -> None:
    _seed(db)
    _grant_sharing(db)
    CategorizationService(db).create_merchant(
        "SYNTHETIC GAMMA",
        "Synthetic Gamma",
        match_type="contains",
        category="Synthetic Alpha",
        actor="fixture",
    )
    store, authority = reader
    approval = make_approval(store.deployment).model_copy(
        update={
            "operations": frozenset({"taxonomy.read"}),
            "classes": frozenset({DataClass.MERCHANT_NAME}),
            "policy_version": DISCLOSURE_POLICY_VERSION,
        }
    )
    await authority.approve(approval)
    request = await authority.register_request(
        make_connection(store.deployment), "taxonomy.read"
    )

    def preopened_database(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(db)

    with (
        remote_request_scope(
            authority, request, profile_id="alpha", verified_host="claude-ai"
        ),
        patch(
            "moneybin.mcp.sharing_consent.get_database", side_effect=preopened_database
        ),
        patch(
            "moneybin.mcp.tools.taxonomy.get_database", side_effect=preopened_database
        ),
    ):
        first = await taxonomy(view="merchants", query="Synthetic", limit=1)
        assert first.error is None and first.next_cursor is not None
        assert authorize_envelope(first, static_classes=None) is first
        second = await taxonomy(
            view="merchants", query="Synthetic", limit=1, cursor=first.next_cursor
        )
        assert second.error is None and second.next_cursor is not None
        assert authorize_envelope(second, static_classes=None) is second
        last = await taxonomy(
            view="merchants", query="Synthetic", limit=1, cursor=second.next_cursor
        )
        assert last.error is None and last.next_cursor is None
        assert authorize_envelope(last, static_classes=None) is last
    assert len({reply.data.rows[0].merchant_id for reply in (first, second, last)}) == 3
    assert (
        first.summary.total_count
        == second.summary.total_count
        == last.summary.total_count
        == 3
    )
