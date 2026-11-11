"""Remote admission is an explicit projection and whole-batch permission boundary."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import JsonValue

from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteRequest
from moneybin.mcp.surface import STANDARD_TOOL_NAMES
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.models import GrantApproval
from moneybin.services.remote_access.state import RemoteGrant

READ_CASES: list[tuple[str, dict[str, JsonValue], str]] = [
    ("reports", {}, "reports.read"),
    ("reports", {"report_id": "core:net_worth"}, "reports.read"),
    ("accounts", {}, "accounts.read"),
    *[
        ("accounts", {"view": view}, "accounts.read")
        for view in ("list", "detail", "summary", "resolve")
    ],
    ("investments", {}, "investments.read"),
    *[
        ("investments", {"view": view}, "investments.read")
        for view in ("events", "holdings", "lots", "gains", "securities")
    ],
    ("transactions", {}, "transactions.read"),
    ("taxonomy", {}, "taxonomy.read"),
    ("taxonomy", {"view": "categories"}, "taxonomy.read"),
    ("taxonomy", {"view": "merchants"}, "taxonomy.read"),
    ("sql_query", {"query": "SELECT 1"}, "sql_query.read"),
    ("sql_schema", {}, "sql_schema.read"),
    ("moneybin://schema", {}, "schema.read"),
]
READ_NAMES = {name for name, _, _ in READ_CASES}
SURFACE = json.loads(
    (Path(__file__).parents[3] / "fixtures/mcp_surface/standard.json").read_text()
)


def request_for(operation: str, allowed: frozenset[str]) -> RemoteRequest:
    return RemoteRequest(
        grant=RemoteGrant(
            id="synthetic-grant",
            revision=1,
            revoked=False,
            epoch="synthetic-epoch",
            approval=GrantApproval(
                connection=VerifiedConnection(
                    issuer="https://id.example.test",
                    subject="synthetic-owner",
                    client_id="synthetic-client",
                    connection_id="synthetic-connection",
                    resource="https://mcp.example.test/mcp",
                ),
                operations=allowed,
                classes=frozenset({DataClass.AGGREGATE}),
                purpose="Synthetic policy test",
                expires_at=datetime(2030, 1, 1, tzinfo=UTC),
                policy_version="1",
            ),
        ),
        operation=operation,
        lease_id="synthetic-lease",
    )


@pytest.mark.parametrize(("name", "arguments", "operation"), READ_CASES)
def test_explicit_read_projection_resolves_and_requires_permission(
    name: str, arguments: dict[str, JsonValue], operation: str
) -> None:
    from moneybin.mcp.remote.policy import (
        authorize_operation,
        resolve_operation,
        resolve_operations,
    )

    assert resolve_operation(name, arguments) == operation
    assert resolve_operations(name, arguments) == frozenset({operation})
    assert (
        authorize_operation(
            name, arguments, request_for(operation, frozenset({operation}))
        )
        == operation
    )
    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(name, arguments, request_for(operation, frozenset()))
    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(
            name, arguments, request_for("different.read", frozenset({operation}))
        )


@pytest.mark.parametrize(
    "name", sorted(STANDARD_TOOL_NAMES - READ_NAMES - {"taxonomy_set"})
)
def test_all_other_registered_tools_deny_even_if_granted(name: str) -> None:
    from moneybin.mcp.remote.policy import authorize_operation

    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(
            name, {}, request_for(f"{name}.read", frozenset({f"{name}.read"}))
        )


@pytest.mark.parametrize("name", ["accounts", "investments", "taxonomy"])
@pytest.mark.parametrize(
    "view",
    [
        "status",
        "control",
        "credentials",
        "destinations",
        "future_projection",
        "",
        None,
        True,
        1,
    ],
)
def test_unknown_and_wrong_type_read_discriminators_deny(
    name: str, view: JsonValue
) -> None:
    from moneybin.mcp.remote.policy import resolve_operation

    with pytest.raises(RemoteAccessDeniedError):
        resolve_operation(name, {"view": view})


@pytest.mark.parametrize(
    "name",
    [
        "unknown_future_tool",
        "reports_admin",
        "moneybin://future",
        "moneybin://schema?profile=other",
    ],
)
def test_unknown_names_deny(name: str) -> None:
    from moneybin.mcp.remote.policy import resolve_operation

    with pytest.raises(RemoteAccessDeniedError):
        resolve_operation(name, {})


@pytest.mark.parametrize(
    "arguments", [{"profile": "other"}, {"uri": "moneybin://schema"}]
)
def test_curated_schema_resource_accepts_no_arguments(
    arguments: dict[str, JsonValue],
) -> None:
    from moneybin.mcp.remote.policy import resolve_operation

    with pytest.raises(RemoteAccessDeniedError):
        resolve_operation("moneybin://schema", arguments)


@pytest.mark.parametrize("state", ["present", "inactive", "absent"])
def test_each_category_state_is_a_separate_permission(state: str) -> None:
    from moneybin.mcp.remote.policy import authorize_operation, resolve_operation

    item: dict[str, JsonValue] = {"kind": "category", "state": state, "force": False}
    item["category" if state == "present" else "category_id"] = "synthetic-category"
    arguments: dict[str, JsonValue] = {"items": [item]}
    operation = f"taxonomy.category.{state}"
    assert resolve_operation("taxonomy_set", arguments) == operation
    assert (
        authorize_operation(
            "taxonomy_set", arguments, request_for(operation, frozenset({operation}))
        )
        == operation
    )
    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(
            "taxonomy_set",
            arguments,
            request_for(operation, frozenset({"taxonomy.read"})),
        )


def test_mixed_category_batch_requires_every_permission_before_admission() -> None:
    from moneybin.mcp.remote.policy import (
        authorize_operation,
        resolve_operation,
        resolve_operations,
    )

    arguments: dict[str, JsonValue] = {
        "items": [
            {"kind": "category", "state": "present", "category": "Synthetic"},
            {
                "kind": "category",
                "state": "inactive",
                "category_id": "synthetic-inactive",
            },
            {
                "kind": "category",
                "state": "absent",
                "category_id": "synthetic-absent",
                "force": False,
            },
        ]
    }
    permissions = frozenset({
        "taxonomy.category.present",
        "taxonomy.category.inactive",
        "taxonomy.category.absent",
    })
    assert resolve_operations("taxonomy_set", arguments) == permissions
    assert resolve_operation("taxonomy_set", arguments) == "taxonomy.category.absent"
    assert (
        authorize_operation(
            "taxonomy_set",
            arguments,
            request_for("taxonomy.category.absent", permissions),
        )
        == "taxonomy.category.absent"
    )
    for missing in permissions:
        with pytest.raises(RemoteAccessDeniedError):
            authorize_operation(
                "taxonomy_set",
                arguments,
                request_for("taxonomy.category.absent", permissions - {missing}),
            )
    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(
            "taxonomy_set",
            arguments,
            request_for("taxonomy.category.present", permissions),
        )


@pytest.mark.parametrize(
    "bad",
    [
        {
            "kind": "merchant",
            "state": "present",
            "raw_pattern": "Synthetic",
            "canonical_name": "Synthetic",
        },
        {"kind": "merchant", "state": "absent", "merchant_id": "synthetic"},
        *[
            {
                "kind": "source_category",
                "state": state,
                "source_origin": "synthetic",
                "source_category_code": "synthetic",
            }
            for state in ("present", "ignored", "absent")
        ],
        {
            "kind": "category",
            "state": "absent",
            "category_id": "synthetic",
            "force": True,
        },
        {
            "kind": "category",
            "state": "absent",
            "category_id": "synthetic",
            "force": "false",
        },
        {"kind": "category", "state": "absent", "category_id": "synthetic", "force": 0},
        {
            "kind": "category",
            "state": "inactive",
            "category_id": "synthetic",
            "category": None,
        },
        {"kind": "category", "state": "present"},
        {"kind": "category", "state": "present", "category": " "},
        {"kind": "category", "state": "future", "category_id": "synthetic"},
        {
            "kind": "category",
            "state": "present",
            "category": "Synthetic",
            "profile": "other",
        },
        {"kind": True, "state": "present", "category": "Synthetic"},
    ],
)
def test_one_denied_or_invalid_item_denies_the_entire_batch(
    bad: dict[str, JsonValue],
) -> None:
    from moneybin.mcp.remote.policy import authorize_operation

    arguments: dict[str, JsonValue] = {
        "items": [{"kind": "category", "state": "present", "category": "Allowed"}, bad]
    }
    with pytest.raises(RemoteAccessDeniedError):
        authorize_operation(
            "taxonomy_set",
            arguments,
            request_for(
                "taxonomy.category.present",
                frozenset({
                    "taxonomy.category.present",
                    "taxonomy.category.inactive",
                    "taxonomy.category.absent",
                }),
            ),
        )


@pytest.mark.parametrize(
    "arguments",
    [
        {},
        {"items": []},
        {"items": None},
        {"items": {}},
        {"items": [None]},
        {
            "items": [
                {"kind": "category", "state": "present", "category": "Synthetic"}
            ],
            "confirmation_token": True,
        },
    ],
)
def test_malformed_taxonomy_batch_denies(arguments: dict[str, JsonValue]) -> None:
    from moneybin.mcp.remote.policy import resolve_operation

    with pytest.raises(RemoteAccessDeniedError):
        resolve_operation("taxonomy_set", arguments)


def test_public_surface_fixture_and_admitted_projection_coverage() -> None:
    from moneybin.mcp.remote.policy import resolve_operation

    assert {tool["name"] for tool in SURFACE["tools"]} == STANDARD_TOOL_NAMES
    for tool in SURFACE["tools"]:
        if tool["name"] in ("accounts", "investments", "taxonomy"):
            views = tool["definition"]["inputSchema"]["properties"]["view"]["enum"]
            covered_views: set[str] = set()
            for name, arguments, _ in READ_CASES:
                view = arguments.get("view")
                if name == tool["name"] and isinstance(view, str):
                    covered_views.add(view)
            assert set(views) == covered_views
        elif tool["name"] not in READ_NAMES and tool["name"] != "taxonomy_set":
            for field, schema in (
                tool["definition"]["inputSchema"].get("properties", {}).items()
            ):
                for value in schema.get("enum", []):
                    with pytest.raises(RemoteAccessDeniedError):
                        resolve_operation(tool["name"], {field: value})
