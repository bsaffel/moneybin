"""Audit output masks account identifiers; stored evidence stays intact for undo."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from pytest_mock import MockerFixture
from typer.testing import CliRunner

from moneybin.cli.commands.system.audit import app as audit_app
from moneybin.cli.commands.transactions import app as transactions_app
from moneybin.database import get_database
from moneybin.mcp.tools.curation import system_audit
from moneybin.mcp.tools.sql import sql_query
from moneybin.mcp.tools.system import system_audit_coarse, system_audit_get
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.services.audit_service import AuditEvent, AuditService
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService

pytestmark = pytest.mark.usefixtures("mcp_db")

# Synthetic canaries only: ACH test routing number and fabricated account numbers.
ROUTING = "110000000"
ACCOUNT_NUMBER = "000123456789"
SOURCE_NATIVE = f"{ROUTING}:{ACCOUNT_NUMBER}"
SETTINGS_KEY = "98765432109"
CANARIES = (ROUTING, ACCOUNT_NUMBER, SOURCE_NATIVE, SETTINGS_KEY)

runner = CliRunner()


def _seed_link() -> tuple[str, str]:
    """Insert one account link and reverse it; return (audit_id, operation_id)."""
    with get_database(read_only=False) as db:
        with operation():
            event = AccountLinksRepo(db).insert(
                link_id="lnk_canary",
                account_id="acct_canary",
                ref_kind="source_native",
                ref_value=SOURCE_NATIVE,
                source_type="ofx",
                source_origin="synthetic_bank",
                decided_by="user",
                actor="cli",
            )
            AccountLinksRepo(db).reverse(
                link_id="lnk_canary", reversed_by="user", actor="cli"
            )
    return event.audit_id, event.operation_id


def _passthrough_parts(parts: list[object]) -> list[object]:
    return parts


def _assert_masked(text: str) -> None:
    for canary in CANARIES:
        assert canary not in text


def _ref_values(events: list[dict[str, Any]]) -> set[str]:
    values: set[str] = set()
    for event in events:
        for image in (event["before_value"], event["after_value"]):
            if image and "ref_value" in image:
                values.add(image["ref_value"])
    return values


@pytest.mark.unit
class TestCLI:
    """Every CLI read carrying audit images masks them."""

    def test_list_json(self, mcp_db: Path) -> None:
        _seed_link()
        result = runner.invoke(audit_app, ["list", "--output", "json"])
        assert result.exit_code == 0, result.output
        _assert_masked(result.stdout)
        events = json.loads(result.stdout)["data"]
        assert _ref_values(events) == {"****6789"}

    def test_list_text(self, mcp_db: Path) -> None:
        _seed_link()
        result = runner.invoke(audit_app, ["list", "--no-pager"])
        assert result.exit_code == 0, result.output
        _assert_masked(result.stdout)

    @pytest.mark.parametrize("output", ["json", "text"])
    def test_show(self, mcp_db: Path, output: str) -> None:
        audit_id, _ = _seed_link()
        result = runner.invoke(audit_app, ["show", audit_id, "--output", output])
        assert result.exit_code == 0, result.output
        _assert_masked(result.stdout)
        assert "****6789" in result.stdout

    @pytest.mark.parametrize("output", ["json", "text"])
    def test_get(self, mcp_db: Path, output: str) -> None:
        _, operation_id = _seed_link()
        result = runner.invoke(audit_app, ["get", operation_id, "--output", output])
        assert result.exit_code == 0, result.output
        _assert_masked(result.stdout)
        assert "****6789" in result.stdout


@pytest.mark.unit
class TestMCP:
    """Every MCP read carrying audit images masks them."""

    def test_system_audit(self, mcp_db: Path) -> None:
        _seed_link()
        env = system_audit(filters={"action_pattern": "account_link.%"})
        _assert_masked(env.to_json())
        assert _ref_values(env.to_dict()["data"]["events"]) == {"****6789"}

    def test_system_audit_get(self, mcp_db: Path) -> None:
        _, operation_id = _seed_link()
        env = system_audit_get(operation_id)
        _assert_masked(env.to_json())
        assert _ref_values(env.to_dict()["data"]["events"]) == {"****6789"}

    @pytest.mark.parametrize("view", ["events", "detail"])
    async def test_system_audit_coarse(self, mcp_db: Path, view: str) -> None:
        _, operation_id = _seed_link()
        kwargs: dict[str, Any] = {"view": view}
        if view == "detail":
            kwargs["operation_id"] = operation_id
        env = await system_audit_coarse(**kwargs)
        _assert_masked(env.to_json())
        assert "****6789" in env.to_json()


@pytest.mark.unit
def test_stored_evidence_stays_raw_and_undo_restores_it(mcp_db: Path) -> None:
    """Masking is output-only: the log keeps the value undo replays."""
    _, operation_id = _seed_link()
    with get_database(read_only=False) as db:
        stored = db.execute(
            "SELECT after_value FROM app.audit_log WHERE action = ?",
            ["account_link.insert"],
        ).fetchone()
        assert stored is not None
        assert json.loads(stored[0])["ref_value"] == SOURCE_NATIVE

        UndoService(db).undo(operation_id, actor="cli")
        restored = db.execute(
            "SELECT COUNT(*) FROM app.account_links WHERE link_id = ?",
            ["lnk_canary"],
        ).fetchone()
    assert restored == (0,)


@pytest.mark.unit
@pytest.mark.parametrize(
    "query",
    [
        "SELECT before_value, after_value FROM app.audit_log",
        "SELECT after_value ->> '$.ref_value' AS ref FROM app.audit_log",
    ],
)
async def test_sql_query_masks_audit_images(mcp_db: Path, query: str) -> None:
    _seed_link()
    env = await sql_query(query)
    assert env.status == "ok"
    assert env.to_dict()["data"]
    _assert_masked(env.to_json())


@pytest.mark.unit
def test_transactions_audit_masks_images(mcp_db: Path) -> None:
    with get_database(read_only=False) as db:
        AuditService(db).record_audit_event(
            action="note.add",
            target=("app", "transaction_notes", "note_canary"),
            before=None,
            after={"transaction_id": "txn_canary", "ref_value": SOURCE_NATIVE},
            actor="cli",
        )
    result = runner.invoke(
        transactions_app, ["audit", "txn_canary", "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    _assert_masked(result.stdout)
    assert "txn_canary" in result.stdout


@pytest.mark.unit
def test_undo_preview_masks_images(mcp_db: Path, mocker: MockerFixture) -> None:
    _, operation_id = _seed_link()
    policy = mocker.patch("moneybin.cli.commands.system.audit.get_terminal_policy")
    policy.return_value.interactive = True
    emit = mocker.patch("moneybin.cli.commands.system.audit.emit_human_result")
    mocker.patch(
        "moneybin.cli.commands.system.audit.compose_human_result",
        side_effect=_passthrough_parts,
    )
    mocker.patch("moneybin.cli.commands.system.audit.typer.confirm", return_value=False)
    result = runner.invoke(audit_app, ["undo", operation_id])
    assert result.exit_code == 0, result.output
    _assert_masked(repr(emit.call_args))
    assert "****6789" in repr(emit.call_args)


@pytest.mark.unit
class TestMasked:
    """Per-column masking on one event, without a database."""

    def _event(self, **overrides: Any) -> AuditEvent:
        values: dict[str, Any] = {
            "audit_id": "a" * 32,
            "occurred_at": "2026-01-02T03:04:05.000000Z",
            "actor": "cli",
            "action": "x.set",
            "target_schema": "app",
            "target_table": "budgets",
            "target_id": "budget_1",
            "before_value": None,
            "after_value": None,
            "parent_audit_id": None,
            "operation_id": "op_1",
        }
        return AuditEvent(**(values | overrides))

    def test_amounts_and_opaque_values_survive(self) -> None:
        image = {"monthly_amount": "123456789.00", "category": "Dining", "note": None}
        masked = self._event(after_value=image).masked()
        assert masked.after_value == image

    def test_stored_event_is_not_mutated(self) -> None:
        image = {"ref_value": SOURCE_NATIVE}
        event = self._event(
            target_table="account_links", before_value=image, after_value=image
        )
        event.masked()
        assert event.after_value == {"ref_value": SOURCE_NATIVE}

    def test_other_tables_ref_value_keeps_its_own_class(self) -> None:
        masked = self._event(
            target_table="merchant_links", after_value={"ref_value": "AB12"}
        ).masked()
        assert masked.after_value == {"ref_value": "AB12"}

    def test_routing_number_key_masks_whole(self) -> None:
        masked = self._event(
            target_schema="export",
            target_table="run",
            context_json={"nested": [{"routing_number": ROUTING}]},
        ).masked()
        assert masked.context_json == {"nested": [{"routing_number": "*****"}]}

    def test_account_key_in_id_and_recorded_id_columns_is_floored(self) -> None:
        masked = self._event(
            target_table="account_settings",
            target_id=SETTINGS_KEY,
            after_value={"account_id": SETTINGS_KEY},
            context_json={"source": f"account {SETTINGS_KEY}"},
        ).masked()
        _assert_masked(repr(masked))
        assert masked.target_id == "****...2109"
