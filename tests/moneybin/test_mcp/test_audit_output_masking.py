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
from moneybin.privacy.redaction import ACCOUNT_KEYED_AUDIT_TARGETS
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.services.audit_service import AuditEvent, AuditService
from moneybin.services.mutation_context import operation
from moneybin.services.transaction_service import TransactionService
from moneybin.services.undo_service import UndoService

pytestmark = pytest.mark.usefixtures("mcp_db")

# Synthetic canaries only: ACH test routing number and fabricated account numbers.
ROUTING = "110000000"
ACCOUNT_NUMBER = "000123456789"
SOURCE_NATIVE = f"{ROUTING}:{ACCOUNT_NUMBER}"
SETTINGS_KEY = "98765432109"
CANARIES = (ROUTING, ACCOUNT_NUMBER, SOURCE_NATIVE, SETTINGS_KEY)
# A minted id can be all digits; about 6% of 12-hex ids hold an 8-digit run.
DIGIT_ID = "123456789012"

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
def test_digit_heavy_note_id_survives_every_read(
    mcp_db: Path, mocker: MockerFixture
) -> None:
    """A masked record id cannot be passed back to ``--target-id``."""
    ids = mocker.patch("moneybin.services.transaction_service.uuid")
    ids.uuid4.return_value.hex = DIGIT_ID
    with get_database(read_only=False) as db:
        note = TransactionService(db).add_note("T1", "x", actor="cli")
    assert note.note_id == DIGIT_ID

    result = runner.invoke(
        audit_app, ["list", "--target-id", DIGIT_ID, "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    env = system_audit(filters={"action_pattern": "note.%"})
    for events in (
        json.loads(result.stdout)["data"],
        env.to_dict()["data"]["events"],
    ):
        assert [e["target_id"] for e in events] == [DIGIT_ID]
        assert events[0]["after_value"]["note_id"] == DIGIT_ID


@pytest.mark.unit
def test_account_keyed_targets_match_the_schema(mcp_db: Path) -> None:
    """A new table keyed by an account must join the masked set."""
    with get_database(read_only=True) as db:
        rows = db.execute(
            """
            SELECT schema_name, table_name, constraint_column_names
            FROM duckdb_constraints()
            WHERE constraint_type = 'PRIMARY KEY' AND schema_name = 'app'
            """
        ).fetchall()
    keyed = {(s, t) for s, t, cols in rows if any("account" in c for c in cols)}
    assert keyed == ACCOUNT_KEYED_AUDIT_TARGETS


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

    def test_minted_ids_in_images_and_context_survive(self) -> None:
        image = {"note_id": DIGIT_ID, "transaction_id": "ab1234567890cdef"}
        context = {
            "destination_id": DIGIT_ID,
            "new_membership_ids": [DIGIT_ID],
            "new_resolution_ids": [DIGIT_ID],
            "prior_membership_ids": [DIGIT_ID],
            "prior_resolution_ids": [DIGIT_ID],
            "sample_ids": [DIGIT_ID],
            "supersedes_decision_ids": [DIGIT_ID],
            "file_sha256": "12345678" * 8,
        }
        masked = self._event(
            target_table="transaction_notes",
            target_id=DIGIT_ID,
            after_value=image,
            context_json=context,
        ).masked()
        assert masked.target_id == DIGIT_ID
        assert masked.after_value == image
        assert masked.context_json == context

    @pytest.mark.parametrize(
        ("schema", "table"),
        [
            ("export", "run"),
            ("raw", "manual_transactions"),
            ("raw", "manual_investment_transactions"),
        ],
    )
    def test_minted_targets_outside_app_survive(self, schema: str, table: str) -> None:
        masked = self._event(
            target_schema=schema, target_table=table, target_id=DIGIT_ID
        ).masked()
        assert masked.target_id == DIGIT_ID

    def test_exchange_rate_digits_survive(self) -> None:
        image = {"rate": "1.0912345678"}
        masked = self._event(
            target_table="exchange_rate_overrides", after_value=image
        ).masked()
        assert masked.after_value == image

    @pytest.mark.parametrize(
        ("schema", "table", "target_id"),
        [
            ("app", "account_settings", SETTINGS_KEY),
            ("app", "balance_assertions", f"{SETTINGS_KEY}|2026-01-02"),
            ("raw", "pdf_seeds", f"/statements/{SETTINGS_KEY}.pdf"),
            (None, None, SETTINGS_KEY),
        ],
    )
    def test_account_bearing_and_unknown_targets_stay_floored(
        self, schema: str | None, table: str | None, target_id: str
    ) -> None:
        masked = self._event(
            target_schema=schema, target_table=table, target_id=target_id
        ).masked()
        _assert_masked(repr(masked))

    def test_account_and_source_columns_stay_floored(self) -> None:
        masked = self._event(
            target_table="match_decisions",
            after_value={
                "match_id": DIGIT_ID,
                "account_id_b": SETTINGS_KEY,
                "source_transaction_id_a": f"{SETTINGS_KEY}-1",
            },
            context_json={
                "candidate_account_id": SETTINGS_KEY,
                "source_transaction_id": SETTINGS_KEY,
                "unknown_id": SETTINGS_KEY,
                "from_source_transaction_id": SETTINGS_KEY,
                "target_id": SETTINGS_KEY,
            },
        ).masked()
        _assert_masked(repr(masked))
        assert masked.after_value is not None
        assert masked.after_value["match_id"] == DIGIT_ID

    def test_id_like_names_without_an_id_declaration_stay_floored(self) -> None:
        """Statement text and unlisted context keys cannot pass on their name."""
        masked = self._event(
            target_table="pdf_formats",
            after_value={"layout_fingerprint": f"header {SETTINGS_KEY}"},
            context_json={
                "provider_transaction_id": SETTINGS_KEY,
                "provider_link_ids": [SETTINGS_KEY],
            },
        ).masked()
        _assert_masked(repr(masked))

    def test_category_override_id_survives(self) -> None:
        image = {"category_id": DIGIT_ID}
        masked = self._event(
            target_table="category_overrides", after_value=image
        ).masked()
        assert masked.after_value == image

    def test_nested_lot_selection_quantities_survive(self) -> None:
        """The shape ``lot_selections_repo._selections_payload`` records."""
        image = {
            "investment_transaction_id": "txn_canary",
            "selections": [{"lot_id": DIGIT_ID, "quantity": "1.0000000000"}],
        }
        masked = self._event(
            target_table="lot_selections", before_value=image, after_value=image
        ).masked()
        assert masked.before_value == image
        assert masked.after_value == image

    def test_nested_investment_legs_keep_amounts_and_mask_accounts(self) -> None:
        leg = {"account_id": SETTINGS_KEY, "quantity": "41.5000000000"}
        masked = self._event(
            target_table="investment_match_decisions", after_value={"legs": [leg]}
        ).masked()
        assert masked.after_value == {
            "legs": [{"account_id": "****...2109", "quantity": "41.5000000000"}]
        }

    @pytest.mark.parametrize("serialize", [False, True])
    def test_amount_class_does_not_pass_a_nested_snapshot(
        self, serialize: bool
    ) -> None:
        """An amount column can hold nested values, which the class does not pass."""
        snapshot: Any = {
            "accounts": [
                {
                    "source_account_key": SOURCE_NATIVE,
                    "label": f"Savings {SETTINGS_KEY}",
                    "balance": "123456789.00",
                }
            ]
        }
        masked = self._event(
            after_value={
                "monthly_amount": json.dumps(snapshot) if serialize else snapshot
            },
        ).masked()
        _assert_masked(repr(masked))
        if not serialize:
            assert "123456789.00" in repr(masked)

    @pytest.mark.parametrize("serialize", [False, True])
    @pytest.mark.parametrize(
        ("table", "column"),
        [
            ("import_previews", "snapshot_json"),
            ("pdf_formats", "extraction_recipe"),
            ("pdf_formats", "field_mapping"),
            ("tabular_formats", "header_signature"),
            ("tabular_formats", "field_mapping"),
            ("gsheet_connections", "header_signature"),
            ("gsheet_connections", "column_mapping"),
        ],
    )
    def test_composite_json_columns_mask_whole(
        self, table: str, column: str, serialize: bool
    ) -> None:
        """A dashed key passes the digit-run floor, so only the class masks it."""
        document = {"accounts": [{"source_account_key": "1234-5678-9012"}]}
        masked = self._event(
            target_table=table,
            after_value={column: json.dumps(document) if serialize else document},
        ).masked()
        assert masked.after_value == {column: "*****"}

    def test_text_in_an_amount_column_stays_floored(self) -> None:
        masked = self._event(
            after_value={"monthly_amount": f"see {SETTINGS_KEY}"}
        ).masked()
        _assert_masked(repr(masked))
