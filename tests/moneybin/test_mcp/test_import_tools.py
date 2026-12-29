"""Tests for import-tool helpers, including the file-path security boundary."""

from __future__ import annotations

import asyncio
import hashlib
import time
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastmcp.server.elicitation import (
    AcceptedElicitation,
    CancelledElicitation,
    DeclinedElicitation,
)
from jsonschema import Draft202012Validator
from jsonschema import validate as validate_json_schema
from jsonschema.exceptions import ValidationError as JSONSchemaValidationError
from mcp.types import ClientCapabilities
from pytest import MonkeyPatch
from pytest_mock import MockerFixture

import moneybin.mcp.tools.import_tools as import_tools_module
from moneybin import error_codes
from moneybin.errors import RecoveryAction, UserError
from moneybin.extractors.confidence import Confidence
from moneybin.mcp.tools.import_tools import (
    _bridge_confirm_action,  # pyright: ignore[reportPrivateUsage]
    _validate_file_path,  # pyright: ignore[reportPrivateUsage]
    import_confirm,
    import_files,
    import_preview,
    import_revert,
    import_status,
)
from moneybin.metrics.observations import MetricObservations
from moneybin.orchestration.refresh import RefreshResult
from moneybin.services.import_confirmation import (
    BridgePayload,
    Channel,
    ConfirmationRequired,
    ImportConfirmationRequiredError,
    ProposedMapping,
)
from moneybin.services.import_diagnosis import diagnose
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    BridgeApplyResult,
    ImportResult,
    ReviewedTabularPlan,
)
from moneybin.services.inbox_service import InboxService, InboxStop
from tests.import_helpers import sent_options
from tests.moneybin.import_stops import import_stop
from tests.moneybin.pdf_disclosure_helpers import (
    ask_for_account_instead,
    drain_cards_into_pending,
    leave_a_asking_its_account,
    make_inbox_settings,
    name_card_institution,
    statement_account,
)
from tests.moneybin.pdf_statement_fixtures import (
    credits_first_card_bridge_response,
    write_card_statement_pdf,
)
from tests.moneybin.test_mcp.schema_assertions import isolated_server, listed_tool


@pytest.fixture(autouse=True)
def import_refresh(monkeypatch: MonkeyPatch) -> MagicMock:
    """Stand in for the SQLMesh cascade, which costs ~40s per confirmed import."""
    cascade = MagicMock(return_value=RefreshResult(applied=True, duration_seconds=2.5))
    monkeypatch.setattr("moneybin.services.import_service._refresh", cascade)
    return cascade


async def test_import_workflow_registrar_preserves_seven_trust_boundaries() -> None:
    registrar = import_tools_module.register_import_tools
    mcp = isolated_server(registrar)

    tools = await mcp._list_tools()  # pyright: ignore[reportPrivateUsage]
    names = {tool.name for tool in tools}

    assert names == {
        "import_files",
        "import_preview",
        "import_confirm",
        "import_status",
        "import_revert",
        "import_inbox_sync",
        "import_labels_set",
    }
    assert "import_formats" not in names
    assert "import_inbox_pending" not in names
    revert = next(tool for tool in tools if tool.name == "import_revert")
    assert "saved format" in (revert.description or "").lower()
    assert "confirmation" in (revert.description or "").lower()
    assert "system_audit_undo" in (revert.description or "")
    # Reversion has no undo counterpart, so the description must say so against
    # its own branch — a recoverability clause that reads as covering the whole
    # tool is what led an agent to revert 14 batches expecting them recoverable.
    assert "permanent — no revert" in (revert.description or "")
    assert "confirmation_token" in revert.parameters["properties"]
    confirm = next(tool for tool in tools if tool.name == "import_confirm")
    assert "confirmation_token" in confirm.parameters["properties"]
    assert "approved_sign_convention" in confirm.parameters["properties"]


@pytest.fixture
def account_statements(
    mcp_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> list[str]:
    """Same basename and last four, different full numbers and directories."""
    from moneybin.database import get_database
    from moneybin.repositories.account_names_repo import AccountNamesRepo

    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    with get_database(read_only=False) as db:
        db.execute("""
            UPDATE core.dim_accounts SET institution_slug='sample-bank', last_four='1111'
        """)
        names = AccountNamesRepo(db)
        names.rename("ACC001", "Joint Checking", actor="human")
        names.rename("ACC002", "Family Savings", actor="human")
    template = Path("tests/fixtures/ofx/sample_minimal.ofx").read_text()
    paths: list[str] = []
    for index in range(3):
        path = tmp_path / str(index) / "statement.ofx"
        path.parent.mkdir()
        path.write_text(template.replace("<ACCTID>1111", f"<ACCTID>98765{index}1111"))
        paths.append(str(path.resolve()))
    return paths


@pytest.mark.parametrize(
    ("selector", "other"),
    [("Family Savings", "ACC002"), ("family-savings", "ACC002"), ("ACC001", "ACC001")],
)
async def test_batch_routes_each_ref_to_its_explicit_account(
    account_statements: list[str], selector: str, other: str
) -> None:
    from moneybin.database import get_database
    from moneybin.orchestration.refresh import RefreshResult

    first, second, _ = account_statements
    paths = [first, second]
    pending = await import_files(paths=paths, refresh=False)
    assert [row.status for row in pending.data.files] == ["confirmation_required"] * 2
    [retry] = [a for a in pending.actions if "account_bindings_by_path" in a]
    assert all(path in retry for path in paths)
    assert retry.count("@0") == 2
    assert "9876501111" not in pending.to_json()
    assert "9876511111" not in pending.to_json()
    with get_database(read_only=True) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM app.account_links WHERE source_type = 'ofx'"
        ).fetchone() == (0,)

    bindings = {second: {"@0": selector}, first: {"@0": "ACC001"}}
    with patch(
        "moneybin.services.import_service._refresh",
        return_value=RefreshResult(applied=True, duration_seconds=0.1),
    ) as refresh:
        result = await import_files(paths=paths, account_bindings_by_path=bindings)
    assert result.data.imported_count == 2
    assert result.data.transforms_applied
    refresh.assert_called_once()
    with get_database(read_only=True) as db:
        assert db.execute("""
            SELECT ref_value, account_id FROM app.account_links
            WHERE source_type='ofx' AND ref_kind='source_native' AND status='accepted'
            ORDER BY ref_value
        """).fetchall() == [("9876501111", "ACC001"), ("9876511111", other)]

    again = await import_files(
        paths=paths, refresh=False, account_bindings_by_path=bindings
    )
    assert again.error is None
    assert again.data.imported_count == again.data.failed_count == 0
    assert again.data.already_imported_count == 2
    assert [(row.status, row.import_id) for row in again.data.files] == [
        ("already_imported", row.import_id) for row in result.data.files
    ]
    assert all(row.rows_loaded == 0 for row in again.data.files)
    with get_database(read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM raw.ofx_transactions").fetchone() == (
            4,
        )
        assert db.execute("SELECT COUNT(*) FROM app.import_log").fetchone() == (2,)
    forced = await import_files(
        paths=paths, refresh=False, force=True, account_bindings_by_path=bindings
    )
    assert forced.data.imported_count == 2
    assert {row.import_id for row in forced.data.files}.isdisjoint(
        row.import_id for row in result.data.files
    )
    with get_database(read_only=True) as db:
        assert db.execute("SELECT COUNT(*) FROM raw.ofx_transactions").fetchone() == (
            4,
        )
        assert db.execute("SELECT COUNT(*) FROM app.import_log").fetchone() == (4,)


@pytest.mark.parametrize("with_sibling", [False, True])
async def test_batch_ref_cannot_fall_back_to_an_ofx_source_key(
    account_statements: list[str], with_sibling: bool
) -> None:
    from moneybin.database import get_database

    first, second, _ = account_statements
    path = Path(first)
    path.write_text(path.read_text().replace("9876501111", "@9"))
    result = await import_files(
        paths=[first, second] if with_sibling else [first],
        refresh=False,
        account_bindings_by_path={first: {"@9": "ACC001"}},
    )
    assert result.data.files[0].status == "failed"
    assert "proposal_ref" in (result.data.files[0].error or "")
    with get_database(read_only=True) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM app.account_links WHERE source_type = 'ofx'"
        ).fetchone() == (0,)
        assert db.execute("SELECT COUNT(*) FROM app.import_log").fetchone() == (0,)

    # The single-file argument still accepts the institution's raw source key.
    flat = await import_files(
        paths=[first], refresh=False, account_bindings={"@9": "ACC001"}
    )
    assert flat.data.imported_count == 1


async def test_batch_retries_only_pending_accounts(
    account_statements: list[str],
) -> None:
    first, second, third = account_statements
    result = await import_files(
        paths=account_statements,
        refresh=False,
        account_bindings_by_path={first: {"@0": "new"}, second: {"@0": "missing"}},
    )
    created, invalid, pending = result.data.files
    assert created.status == "imported" and len(created.accounts_created) == 1
    assert invalid.status == "failed" and "9876511111" not in str(invalid.error)
    assert pending.status == "confirmation_required"
    [retry] = [a for a in result.actions if "account_bindings" in a]
    assert third in retry and first not in retry and second not in retry
    retried = await import_files(
        paths=[third], refresh=False, account_bindings_by_path={third: {"@0": "ACC002"}}
    )
    assert retried.data.imported_count == 1


@pytest.mark.parametrize(
    "case",
    [
        "mixed",
        "metadata_by_path",
        "metadata_batch",
        "duplicate",
        "symlink",
        "hardlink",
        "alias",
        "unknown",
        "raw",
        "basename",
    ],
)
async def test_invalid_batch_routing_precedes_any_write(
    case: str, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    def unexpected_database(**_kwargs: object) -> None:
        pytest.fail("database opened")

    monkeypatch.setattr(import_tools_module, "get_database", unexpected_database)
    first = tmp_path / "first.ofx"
    first.touch()
    alias = tmp_path / "alias.ofx"
    if case == "hardlink":
        alias.hardlink_to(first)
    else:
        alias.symlink_to(first)
    paths = [str(first)]
    by_path = {str(first): {"@0": "new"}}
    if case == "metadata_batch":
        second = tmp_path / "second.ofx"
        second.touch()
        paths.append(str(second))
    elif case == "duplicate":
        paths *= 2
    elif case in {"symlink", "hardlink"}:
        paths.append(str(alias))
    elif case == "alias":
        by_path[str(alias)] = {"@0": "ACC001"}
    elif case == "unknown":
        by_path[str(tmp_path / "other.ofx")] = {"@0": "new"}
    elif case == "raw":
        by_path[str(first)] = {"9876501111": "new"}
    elif case == "basename":
        monkeypatch.chdir(tmp_path)
        other = tmp_path / "other" / first.name
        other.parent.mkdir()
        other.write_text("different statement")
        paths.append(str(other))
        by_path = {first.name: {"@0": "new"}}
    result = await import_files(
        paths=paths,
        account_bindings={"@0": "new"} if case == "mixed" else None,
        account_bindings_by_path=None if case == "metadata_batch" else by_path,
        account_metadata=(
            {"@0": {"account_name": "Trip Fund"}}
            if case.startswith("metadata_")
            else None
        ),
    )
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_INVALID_INPUT
    assert "9876501111" not in result.to_json()


async def test_batch_routes_explicit_relative_paths_before_content_dedup(
    account_statements: list[str], monkeypatch: MonkeyPatch
) -> None:
    first, second, _ = map(Path, account_statements)
    monkeypatch.chdir(first.parent)
    second.write_bytes(first.read_bytes())
    result = await import_files(
        paths=[first.name, str(second)],
        refresh=False,
        account_bindings_by_path={first.name: {"@0": "ACC001"}},
    )
    first_row, second_row = result.data.files
    assert first_row.status == "imported"
    assert second_row.status == "already_imported"
    assert second_row.import_id == first_row.import_id
    assert second_row.rows_loaded == 0


async def test_import_files_preserves_single_file_account_naming(
    account_statements: list[str],
) -> None:
    from moneybin.database import get_database
    from moneybin.services.account_service import AccountService

    first, *_ = account_statements
    pending = await import_files(paths=[first], refresh=False)
    assert pending.data.files[0].status == "confirmation_required"
    [retry] = [a for a in pending.actions if "account_bindings_by_path" in a]
    assert "account_metadata" in retry
    assert "suggested_name" in retry

    result = await import_files(
        paths=[first],
        refresh=False,
        account_bindings={"@0": "new"},
        account_metadata={"@0": {"account_name": "Trip Fund"}},
    )
    [created] = result.data.files[0].accounts_created
    assert created["account_name"] == "Trip Fund"
    with get_database(read_only=True) as db:
        assert AccountService(db).resolve_account("trip-fund") == created["account_id"]


async def test_import_revert_schema_admits_the_confirmation_token_round_trip() -> None:
    """The advertised schema must accept the token the tool tells clients to send.

    The non-eliciting path issues a token on the first call and requires it on
    the second. A client that validates arguments against ``inputSchema`` before
    dispatch — standard behavior — cannot make that second call unless the
    revert branch admits ``confirmation_token``, leaving the fallback gate
    unusable for exactly the clients it exists to serve.
    """
    mcp = isolated_server(import_tools_module.register_import_tools)
    revert = await listed_tool(mcp, "import_revert")

    Draft202012Validator.check_schema(revert.input_schema)
    validate_json_schema(
        {
            "operation": "revert_import",
            "import_id": "imp_20260809_abc",
            "confirmation_token": "tok_abc",
        },
        revert.input_schema,
        cls=Draft202012Validator,
    )


@pytest.mark.parametrize(
    "arguments",
    [
        {"operation": "revert_import", "import_id": "imp_1", "format_name": "tiller"},
        {"operation": "delete_saved_format", "format_name": "t", "import_id": "imp_1"},
    ],
    ids=["revert_rejects_format_name", "delete_rejects_import_id"],
)
async def test_import_revert_schema_still_forbids_cross_branch_targets(
    arguments: dict[str, str],
) -> None:
    """Admitting the token must not open the branches' target fields to each other."""
    mcp = isolated_server(import_tools_module.register_import_tools)
    revert = await listed_tool(mcp, "import_revert")

    with pytest.raises(JSONSchemaValidationError):
        validate_json_schema(arguments, revert.input_schema, cls=Draft202012Validator)


def test_import_human_confirmation_tools_allow_decision_window() -> None:
    """Every public import tool that can elicit allows the established timeout."""
    assert import_confirm._mcp_timeout_seconds == 180.0  # type: ignore[attr-defined]
    assert import_revert._mcp_timeout_seconds == 180.0  # type: ignore[attr-defined]


async def test_import_files_coarse_preserves_warning_actions(
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.privacy.payloads.imports import ImportFilesPayload, ImportPerFileRow
    from moneybin.protocol.envelope import build_envelope

    response = build_envelope(
        data=ImportFilesPayload(
            imported_count=1,
            failed_count=0,
            total_count=1,
            transforms_applied=False,
            transforms_duration_seconds=None,
            transforms_error="refresh failed",
            files=[
                ImportPerFileRow(
                    path="/Users/example/statement.csv",
                    status="complete",
                    source_type="csv",
                    rows_loaded=1,
                    import_id="imp_warning",
                    error=None,
                )
            ],
        ),
        actions=[
            "Refresh failed after import — call refresh_run to retry",
            "Use import_status(sections=['formats']) to inspect saved layouts",
        ],
    )
    monkeypatch.setattr(
        import_tools_module,
        "_import_batch",
        MagicMock(return_value=response),
    )

    result = await import_files(paths=["/Users/example/statement.csv"])

    assert "Refresh failed after import — call refresh_run to retry" in result.actions
    assert any(
        "import_status(sections=['formats'])" in action for action in result.actions
    )


async def test_import_revert_coarse_preserves_error_recovery(
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.protocol.envelope import build_error_envelope

    recovery = RecoveryAction(
        tool="system_audit_undo",
        arguments={"operation_id": "op_recovery"},
        rationale="Restore the accepted import state.",
        confidence="certain",
        idempotent=False,
    )
    response = build_error_envelope(
        error=UserError(
            "Accepted state blocks revert.",
            code="revert_accepted",
            recovery_actions=[recovery],
        ),
        actions=["Inspect the accepted decision before retrying."],
    )
    monkeypatch.setattr(
        import_tools_module,
        "_revert_import",
        AsyncMock(return_value=response),
    )

    result = await import_revert(import_id="imp_accepted")

    assert result.error is not None
    assert result.actions == ["Inspect the accepted decision before retrying."]
    assert result.recovery_actions == [recovery]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"operation": "revert_import"},
        {
            "operation": "revert_import",
            "import_id": "import_1",
            "format_name": "saved_format",
        },
        {"operation": "delete_saved_format"},
        {
            "operation": "delete_saved_format",
            "import_id": "import_1",
            "format_name": "saved_format",
        },
    ],
)
async def test_import_revert_strictly_discriminates_destructive_targets(
    kwargs: dict[str, str],
) -> None:
    result = (await import_revert(**kwargs)).to_dict()  # type: ignore[arg-type]

    assert result["error"]["code"] == "import_revert_invalid_target"
    assert "exactly" in result["error"]["message"]


async def test_import_revert_deletes_a_saved_format_with_audit(
    mcp_db: Path,
) -> None:
    from moneybin.database import get_database
    from moneybin.extractors.tabular.formats import (
        TabularFormat,
        load_formats_from_db,
        save_format_to_db,
    )

    saved = TabularFormat(
        name="parity_saved",
        institution_name="Parity Bank",
        header_signature=["Date", "Amount"],
        field_mapping={"transaction_date": "Date", "amount": "Amount"},
        sign_convention="negative_is_expense",
        date_format="%m/%d/%Y",
    )
    with get_database(read_only=False) as db:
        save_format_to_db(db, saved, actor="test")

    required = await import_revert(
        operation="delete_saved_format",
        format_name="parity_saved",
    )
    assert required.error is not None
    assert required.error.code == "mutation_confirmation_required"
    assert required.error.details is not None
    assert required.error.details["operation_kind"] == "saved_format_delete"
    assert required.error.details["blast_radius"] == {"saved_formats": 1}

    result = await import_revert(
        operation="delete_saved_format",
        format_name="parity_saved",
        confirmation_token=str(required.error.details["confirmation_token"]),
    )

    assert result.error is None
    assert result.data.format_name == "parity_saved"
    assert result.data.status == "deleted"
    assert result.data.operation_id.startswith("op_")
    recovery = cast(list[RecoveryAction], result.recovery_actions or [])
    assert [action.tool for action in recovery] == [
        "system_audit",
        "system_audit_undo",
    ]
    with get_database(read_only=True) as db:
        assert "parity_saved" not in load_formats_from_db(db)
        audit = db.execute(
            """
            SELECT action, actor, operation_id
            FROM app.audit_log
            WHERE action = 'tabular_format.delete'
            ORDER BY occurred_at DESC
            LIMIT 1
            """
        ).fetchone()
    assert audit == ("tabular_format.delete", "mcp", result.data.operation_id)

    from moneybin.mcp.tools.system import system_audit_undo

    undo = await system_audit_undo(result.data.operation_id)
    assert undo.error is None
    with get_database(read_only=True) as db:
        assert "parity_saved" in load_formats_from_db(db)


async def test_import_revert_rejects_stale_saved_format_confirmation(
    mcp_db: Path,
) -> None:
    from moneybin.database import get_database
    from moneybin.extractors.tabular.formats import (
        TabularFormat,
        load_formats_from_db,
        save_format_to_db,
    )

    original = TabularFormat(
        name="stale_saved",
        institution_name="Before",
        header_signature=["Date", "Amount"],
        field_mapping={"transaction_date": "Date", "amount": "Amount"},
        sign_convention="negative_is_expense",
        date_format="%m/%d/%Y",
    )
    with get_database(read_only=False) as db:
        save_format_to_db(db, original, actor="test")
    required = await import_revert(
        operation="delete_saved_format",
        format_name="stale_saved",
    )
    assert required.error is not None
    assert required.error.details is not None

    changed = original.model_copy(update={"institution_name": "After"})
    with get_database(read_only=False) as db:
        save_format_to_db(db, changed, actor="test")

    result = await import_revert(
        operation="delete_saved_format",
        format_name="stale_saved",
        confirmation_token=str(required.error.details["confirmation_token"]),
    )

    assert result.error is not None
    assert result.error.code == "mutation_confirmation_mismatch"
    with get_database(read_only=True) as db:
        assert "stale_saved" in load_formats_from_db(db)


async def test_import_revert_confirmation_is_bound_to_one_format(
    mcp_db: Path,
) -> None:
    from moneybin.database import get_database
    from moneybin.extractors.tabular.formats import (
        TabularFormat,
        load_formats_from_db,
        save_format_to_db,
    )

    for name in ("bound_a", "bound_b"):
        with get_database(read_only=False) as db:
            save_format_to_db(
                db,
                TabularFormat(
                    name=name,
                    institution_name="Parity",
                    header_signature=["Date", "Amount"],
                    field_mapping={
                        "transaction_date": "Date",
                        "amount": "Amount",
                    },
                    sign_convention="negative_is_expense",
                    date_format="%m/%d/%Y",
                ),
                actor="test",
            )
    required = await import_revert(
        operation="delete_saved_format",
        format_name="bound_a",
    )
    assert required.error is not None
    assert required.error.details is not None

    result = await import_revert(
        operation="delete_saved_format",
        format_name="bound_b",
        confirmation_token=str(required.error.details["confirmation_token"]),
    )

    assert result.error is not None
    assert result.error.code == "mutation_confirmation_mismatch"
    with get_database(read_only=True) as db:
        saved = load_formats_from_db(db)
    assert {"bound_a", "bound_b"} <= set(saved)


async def test_import_revert_refuses_builtin_format_deletion(mcp_db: Path) -> None:
    result = (
        await import_revert(
            operation="delete_saved_format",
            format_name="tiller",
        )
    ).to_dict()

    assert result["error"]["code"] == "import_saved_format_builtin_immutable"


def _seed_revertable_import(*, rows: int = 2) -> str:
    """Create one complete tabular import holding ``rows`` revertable raw rows."""
    from moneybin.database import get_database
    from moneybin.repositories.import_log_repo import ImportLogRepo

    source_file = "/tmp/revert_gate.csv"  # noqa: S108  # test fixture path
    with get_database(read_only=False) as db:
        import_id = ImportLogRepo(db).begin_import(
            source_file=source_file,
            source_type="csv",
            source_origin="tiller",
            account_names=["checking"],
        )
        for index in range(rows):
            db.execute(
                """
                INSERT INTO raw.tabular_transactions (
                    transaction_id, source_account_key, transaction_date, amount,
                    description, source_file, source_type, source_origin,
                    import_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    f"csv_gate_{index}",
                    "checking",
                    "2026-01-01",
                    "-10.00",
                    "Coffee",
                    source_file,
                    "csv",
                    "tiller",
                    import_id,
                ],
            )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=rows,
            rows_imported=rows,
            outcome="imported",
        )
    return import_id


def _supports_elicitation(_context: object) -> bool:
    return True


def _append_raw_row(import_id: str, *, index: int) -> None:
    """Add one more raw row to an existing import, widening its blast radius."""
    from moneybin.database import get_database

    source_file = "/tmp/revert_gate.csv"  # noqa: S108  # test fixture path
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO raw.tabular_transactions (
                transaction_id, source_account_key, transaction_date, amount,
                description, source_file, source_type, source_origin, import_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"csv_gate_{index}",
                "checking",
                "2026-01-02",
                "-25.00",
                "Late arrival",
                source_file,
                "csv",
                "tiller",
                import_id,
            ],
        )


def _surviving_raw_rows(import_id: str) -> int:
    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        row = db.execute(
            "SELECT COUNT(*) FROM raw.tabular_transactions WHERE import_id = ?",
            [import_id],
        ).fetchone()
    return int(row[0]) if row else 0


async def test_import_revert_requires_confirmation_before_deleting_raw_rows(
    mcp_db: Path,
) -> None:
    """The first no-token revert call must propose, never destroy raw rows."""
    import_id = _seed_revertable_import(rows=2)

    required = await import_revert(
        operation="revert_import",
        import_id=import_id,
    )

    assert required.error is not None
    assert required.error.code == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert _surviving_raw_rows(import_id) == 2


async def test_import_revert_deletes_raw_rows_once_confirmed(mcp_db: Path) -> None:
    """The opaque-token round trip a degraded client uses does revert."""
    import_id = _seed_revertable_import(rows=3)

    required = await import_revert(
        operation="revert_import",
        import_id=import_id,
    )

    assert required.error is not None
    assert required.error.details is not None
    assert required.error.details["operation_kind"] == "import_revert"
    blast_radius = cast(dict[str, int], required.error.details["blast_radius"])
    assert blast_radius["total_rows"] == 3
    assert blast_radius["raw.tabular_transactions"] == 3

    result = await import_revert(
        operation="revert_import",
        import_id=import_id,
        confirmation_token=str(required.error.details["confirmation_token"]),
    )

    assert result.error is None
    assert result.data.status == "reverted"
    assert result.data.rows_deleted == 3
    assert _surviving_raw_rows(import_id) == 0


async def test_import_revert_refuses_a_token_bound_to_stale_row_counts(
    mcp_db: Path,
) -> None:
    """A row arriving after approval widens the blast radius, so the token dies."""
    import_id = _seed_revertable_import(rows=2)
    required = await import_revert(
        operation="revert_import",
        import_id=import_id,
    )
    assert required.error is not None
    assert required.error.details is not None

    _append_raw_row(import_id, index=99)

    result = await import_revert(
        operation="revert_import",
        import_id=import_id,
        confirmation_token=str(required.error.details["confirmation_token"]),
    )

    assert result.error is not None
    assert result.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert _surviving_raw_rows(import_id) == 3


async def test_import_revert_confirms_inline_when_the_client_can_elicit(
    mcp_db: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """An elicitation-capable client confirms in one round trip, minting no token."""
    from fastmcp.server.elicitation import AcceptedElicitation

    import_id = _seed_revertable_import(rows=1)
    ctx = SimpleNamespace(
        request_context=SimpleNamespace(protocol_version="2025-11-25"),
        elicit=AsyncMock(return_value=AcceptedElicitation(data=True)),
    )
    monkeypatch.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
    monkeypatch.setattr(
        "moneybin.mcp.confirmation.supports_elicitation",
        _supports_elicitation,
    )

    result = await import_revert(
        operation="revert_import",
        import_id=import_id,
    )

    assert result.error is None
    assert result.data.rows_deleted == 1
    assert _surviving_raw_rows(import_id) == 0
    assert "cannot be undone" in ctx.elicit.await_args.args[0]


async def test_import_revert_declined_elicitation_keeps_every_row(
    mcp_db: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Answering the prompt with false must leave the batch untouched."""
    from fastmcp.server.elicitation import AcceptedElicitation

    import_id = _seed_revertable_import(rows=2)
    ctx = SimpleNamespace(
        request_context=SimpleNamespace(protocol_version="2025-11-25"),
        elicit=AsyncMock(return_value=AcceptedElicitation(data=False)),
    )
    monkeypatch.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
    monkeypatch.setattr(
        "moneybin.mcp.confirmation.supports_elicitation",
        _supports_elicitation,
    )

    result = await import_revert(
        operation="revert_import",
        import_id=import_id,
    )

    assert result.error is not None
    assert result.error.code == error_codes.MUTATION_CONFIRMATION_DECLINED
    assert _surviving_raw_rows(import_id) == 2


async def test_import_revert_does_not_confirm_a_no_op(mcp_db: Path) -> None:
    """An unknown batch deletes nothing, so it must not raise a prompt."""
    result = await import_revert(
        operation="revert_import",
        import_id="00000000-0000-0000-0000-000000000000",
    )

    assert result.error is not None
    assert result.error.code == error_codes.IMPORT_REVERT_NOT_FOUND


def _issue_coarse_preview(
    path: Path,
    *,
    channel: str,
    data: dict[str, object],
) -> str:
    from moneybin.database import get_database
    from moneybin.mcp.tools.import_tools import (
        _file_identity,  # pyright: ignore[reportPrivateUsage]
    )
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    sha256, size = _file_identity(path)  # pyright: ignore[reportPrivateUsage]
    now = datetime.now(UTC)
    with get_database(read_only=False) as db:
        return ImportPreviewsRepo(db).issue(
            file_path=str(path),
            file_sha256=sha256,
            file_size_bytes=size,
            channel=channel,  # type: ignore[arg-type]
            source_bytes=path.read_bytes(),
            snapshot={"data": data, "actions": [], "sensitivity": "medium"},
            issued_at=now,
            expires_at=now + timedelta(minutes=5),
            actor="mcp",
        )


def _valid_bridge_response() -> dict[str, object]:
    """Return a valid recipe shape that reaches PDF extraction."""
    return {
        "recipe": {
            "row_region": {
                "start_anchor": "Transactions",
                "end_anchor": "Total:",
            },
            "row_split": r"\s{2,}",
            "fields": [
                {
                    "name": "Date",
                    "pattern": r"\d{2}/\d{2}/\d{4}",
                    "cast": "date",
                    "date_format": "%m/%d/%Y",
                },
                {"name": "Description", "pattern": r".+", "cast": "str"},
                {
                    "name": "Amount",
                    "pattern": r"-?\$?[\d,]+\.\d{2}",
                    "cast": "decimal",
                },
            ],
            "sign_convention": "negative_is_expense",
            "routing": "transactions",
        },
        "rows": [
            {
                "Date": "01/15/2024",
                "Description": "Coffee",
                "Amount": "-4.50",
            }
        ],
    }


def _coarse_sign_error(
    channel: Channel,
    *,
    evidence: tuple[str, ...] = ("minimum payment", "credit limit"),
) -> ImportConfirmationRequiredError:
    """Return a sign proposal suitable for coarse confirm replay tests."""
    from moneybin.services.import_confirmation import SignConventionProposal

    return ImportConfirmationRequiredError(
        ConfirmationRequired(
            channel=channel,
            confidence=_make_confidence(score=0.75, tier="medium"),
            proposed=SignConventionProposal(
                sign_convention="negative_is_income",
                evidence=evidence,
                sample_rows=[
                    {
                        "description": "COFFEE SHOP",
                        "as_printed": "150.00",
                        "as_recorded": "-150.00",
                    }
                ],
            ),
            reason="sign_convention",
            error_message="This looks like a credit-card statement.",
        )
    )


def _track_completed_rollbacks(
    monkeypatch: MonkeyPatch,
    events: list[str],
) -> None:
    """Append a marker only after the real database rollback returns."""
    from moneybin.database import Database

    real_rollback = Database.rollback

    def observed_rollback(db: Database) -> None:
        real_rollback(db)
        events.append("rollback")

    monkeypatch.setattr(Database, "rollback", observed_rollback)


def _event_counter(events: list[str], event: str) -> MagicMock:
    """Return a counter mock that records each increment in event order."""
    metric = MagicMock()
    metric.labels.return_value.inc.side_effect = lambda: events.append(event)
    return metric


async def test_import_preview_binds_parse_hash_and_storage_to_one_byte_read(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    original = b"Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n"
    replacement = b"Date,Description,Amount\n2026-07-01,Unreviewed Wire,-9000.00\n"
    csv.write_bytes(original)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    from moneybin.extractors.tabular import column_mapper

    real_map = column_mapper.map_columns

    def swap_after_parse(*args: object, **kwargs: object) -> object:
        result = real_map(*args, **kwargs)  # type: ignore[arg-type]
        csv.write_bytes(replacement)
        return result

    monkeypatch.setattr(column_mapper, "map_columns", swap_after_parse)

    response = await import_preview(file_path=str(csv))

    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    preview_id = response.data.preview_id
    with get_database(read_only=True) as db:
        repo = ImportPreviewsRepo(db)
        row = repo.get(preview_id)
        assert row is not None
        assert row["file_sha256"] == hashlib.sha256(original).hexdigest()
        assert row["file_size_bytes"] == len(original)
        assert repo.get_source_bytes(preview_id) == original


async def test_import_preview_coarse_maps_native_date_excel_column_correctly(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A native-date Excel column with unaliased headers must still map right.

    Regression: this preview path has no saved/matched format and no
    date-format parameter, so ``normalize_excel_date_columns_for_detection``
    must run unconditionally before ``map_columns`` here — skipping it
    doesn't just fail to detect the date column, it actively misidentifies
    it as ``description`` while the real description column drops out of
    the mapping entirely (worse than refusing to detect a date at all).
    Headers are deliberately unaliased ("Col1"/"Col2"/"Col3") so
    ``map_columns``'s content-based discovery is what has to get this right,
    not a name-alias shortcut.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Col1", "Col2", "Col3"])
    ws.append([date(2026, 1, 1), 42.50, "Coffee"])
    ws.append([date(2026, 1, 2), 10.00, "Tea"])
    xlsx = tmp_path / "native_dates_unaliased.xlsx"
    wb.save(xlsx)

    response = await import_preview(file_path=str(xlsx))

    assert response.error is None, response.error
    assert response.data.mapping.get("transaction_date") == "Col1"
    assert response.data.mapping.get("description") != "Col1"


async def test_import_preview_coarse_keeps_header_position_warning_with_real_preview_id(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A header-position warning must survive the placeholder-actions rewrite.

    The id is only known once the preview is stored, after the steps are built.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "data_before_header.csv"
    csv.write_text(
        "2026-01-01,42.50,Coffee\n"
        "2026-01-02,10.00,Tea\n"
        "Date,Amount,Description\n"
        "2026-01-03,5.00,Snack\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    assert response.data.header_position_ambiguous is True
    assert response.data.confidence != "low"
    preview_id = response.data.preview_id
    assert any(f"preview_id='{preview_id}'" in action for action in response.actions)

    header_step = next(a for a in response.actions if "balance summary" in a)
    assert f"import_confirm(preview_id='{preview_id}')" in header_step


async def test_import_preview_coarse_discloses_the_disputed_rows(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The preview must show the actual disputed row(s), not just the flag.

    A confirm that asks "is this a transaction?" without showing the row
    it's asking about is functionally silent even though a warning appeared
    (design-principles.md, "Magic stays visible").
    ``data.header_position_ambiguous_rows`` carries the actual cells for
    every column whose identity is known AND whose destination field is on
    the allowlist (``disputed_row_fields`` in import_confirmation.py) --
    here, all three: transaction_date, amount, description.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "data_before_header.csv"
    csv.write_text(
        "2026-01-01,42.50,Coffee\n"
        "2026-01-02,10.00,Tea\n"
        "Date,Amount,Description\n"
        "2026-01-03,5.00,Snack\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    assert response.data.header_position_ambiguous is True
    assert response.data.header_position_ambiguous_rows == [
        {"transaction_date": "2026-01-01", "amount": "42.50", "description": "Coffee"},
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]
    # Same classification path as sample_values (DataClass.DESCRIPTION),
    # confirming the field is actually wired into the sensitivity/consent
    # machinery rather than a plain, unclassified str list.
    assert response.summary.sensitivity == "medium"


async def test_import_preview_coarse_omits_unmapped_disputed_row_cells(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A cell in a column with no allowlisted destination must be OMITTED.

    Any shape-based masker has an irreducible hole -- a short or
    alphanumeric account key (``ACCT-XY9Z``, ``1234``) defeats
    it, and identifiers.md's "Account identifiers" section
    closes the list of surfaces allowed to leak such keys. The fix is a
    destination-field allowlist, not a stronger masker: a disputed row shows
    ONLY cells mapped to transaction_date/post_date/amount/debit_amount/
    credit_amount/description; every other cell is omitted entirely, never
    shown masked or otherwise. Here, ``AccountNumber`` has no allowlisted
    destination, so its account-shaped values never reach the response --
    not raw, not masked.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "data_before_header.csv"
    csv.write_text(
        "2026-01-01,42.50,Coffee,ACCT-XY9Z\n"
        "2026-01-02,10.00,Tea,1234\n"
        "Date,Amount,Description,AccountNumber\n"
        "2026-01-03,5.00,Snack,AB1234C\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        {"transaction_date": "2026-01-01", "amount": "42.50", "description": "Coffee"},
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]
    # The account-shaped cells never made it into the response at all --
    # neither raw nor masked.
    for row in disputed:
        assert "ACCT-XY9Z" not in row.values()
        assert "1234" not in row.values()


async def test_import_preview_coarse_disputed_row_evidence_survives_quoted_header(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A quoted CSV header must not blank out the disputed-row evidence.

    Round 18: ``_detect_header`` tokenized sample lines with a bare
    ``line.split(delimiter)``, while ``pl.read_csv`` is quote-aware. A
    quoted header (``"Date","Amount",...``) produced ``header_cells``
    carrying literal quote characters (``'"Date"'``), which never equals a
    value in ``df.columns`` (``'Date'``) -- so every disputed-row cell's
    column identity looked unresolvable and ``disputed_row_fields`` omitted
    the whole row, even though nothing in it was unsafe to show. This is
    over-omission, not a leak, so no privacy test caught it -- but it
    defeats "Magic stays visible" for one of the most common bank-export
    shapes. Read through the real reader (no hand-built header_cells) to
    prove the fix end-to-end.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "quoted_header.csv"
    csv.write_text(
        '"2026-01-01","42.50","Coffee","ACCT-XY9Z"\n'
        '"2026-01-02","10.00","Tea","1234"\n'
        '"Date","Amount","Description","AccountNumber"\n'
        '"2026-01-03","5.00","Snack","AB1234C"\n',
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        {"transaction_date": "2026-01-01", "amount": "42.50", "description": "Coffee"},
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]
    for row in disputed:
        assert "ACCT-XY9Z" not in row.values()
        assert "1234" not in row.values()


async def test_import_preview_coarse_disputed_row_evidence_survives_fully_quoted_csv(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Same fix, every cell of every row quoted (not just the header).

    Distinct from the quoted-header case: here the disputed rows' OWN
    cells are quoted too, so this also proves the row cells themselves come
    back unquoted (``pl.read_csv`` never shows a caller a literal quote
    character for a plain quoted field either).
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "quoted_all.csv"
    csv.write_text(
        '"2026-01-01","42.50","Coffee","ACCT-XY9Z"\n'
        '"2026-01-02","10.00","Tea","1234"\n'
        '"Date","Amount","Description","AccountNumber"\n'
        '"2026-01-03","5.00","Snack","AB1234C"\n',
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        {"transaction_date": "2026-01-01", "amount": "42.50", "description": "Coffee"},
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]
    # No leftover quote characters -- the row cells themselves were quoted.
    for row in disputed:
        for value in row.values():
            assert '"' not in value
        assert "ACCT-XY9Z" not in row.values()
        assert "1234" not in row.values()


async def test_import_preview_coarse_quoted_description_with_delimiter_not_omitted(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A quoted description containing the delimiter must not length-mismatch.

    Before the fix, a bare ``line.split(",")`` would split
    ``"Coffee, large"`` into TWO cells, making the disputed row longer than
    ``header_cells`` -- a length mismatch that ``disputed_row_fields`` omits
    entirely (fail-closed). The real read (``pl.read_csv``) always counted
    it as one cell, so this was pure over-omission: the row is shown, not
    omitted.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "quoted_description_delimiter.csv"
    csv.write_text(
        '2026-01-01,42.50,"Coffee, large",ACCT-XY9Z\n'
        "2026-01-02,10.00,Tea,1234\n"
        "Date,Amount,Description,AccountNumber\n"
        "2026-01-03,5.00,Snack,AB1234C\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        {
            "transaction_date": "2026-01-01",
            "amount": "42.50",
            "description": "Coffee, large",
        },
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]


async def test_import_preview_coarse_ragged_short_row_shows_its_own_cells(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Round 19: a disputed row shorter than the header is not fully omitted.

    Before the fix, ``disputed_row_fields`` blanked ANY row whose length
    didn't exactly match ``header_cells`` -- including a row that is
    merely SHORTER because it omits a trailing optional cell, a common
    ragged-CSV shape (a transaction with no description, say). That made
    the confirm show "(no displayable fields)" for the very row being
    ratified, even though its date/amount were perfectly alignable. Row
    length now plays no part in the rule at all -- see the sibling
    longer-row test below.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "ragged_short_row.csv"
    csv.write_text(
        "2026-01-01,42.50\n"
        "2026-01-02,10.00,Tea,1234\n"
        "Date,Amount,Description,AccountNumber\n"
        "2026-01-03,5.00,Snack,AB1234C\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        # Shorter row (missing Description, AccountNumber) -- projects
        # only the positions it actually has, not omitted whole.
        {"transaction_date": "2026-01-01", "amount": "42.50"},
        # Full-length row -- AccountNumber still omitted (not allowlisted).
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]


async def test_import_preview_coarse_ragged_long_row_shows_its_aligned_prefix(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Round 20: a disputed row longer than the header is not fully omitted.

    Row length plays no part in the allowlist/identity rule at all -- a
    position past the header's own width simply has no header cell to name
    it, so it never resolves and drops out on its own, exactly like any
    other unresolvable position. This also matches the real read:
    ``pl.read_csv(..., truncate_ragged_lines=True)`` keeps a longer row's
    leading cells in the header's own columns too.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "ragged_long_row.csv"
    csv.write_text(
        "2026-01-01,42.50,Coffee,ACCT-XY9Z\n"
        "2026-01-02,10.00,Tea,1234\n"
        "Date,Amount,Description\n"
        "2026-01-03,5.00,Snack\n",
        encoding="utf-8",
    )

    response = await import_preview(file_path=str(csv))

    assert response.error is None, response.error
    disputed = response.data.header_position_ambiguous_rows
    assert disputed == [
        # Both rows have one extra trailing cell versus the 3-cell header
        # -- the aligned prefix still shows; the extra cell has no header
        # position to name it and is simply absent, never shown.
        {"transaction_date": "2026-01-01", "amount": "42.50", "description": "Coffee"},
        {"transaction_date": "2026-01-02", "amount": "10.00", "description": "Tea"},
    ]
    for row in disputed:
        assert "ACCT-XY9Z" not in row.values()
        assert "1234" not in row.values()


async def test_import_preview_coarse_mapping_scopes_native_date_normalization(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A caller-supplied transaction_date mapping must scope normalization.

    ``_import_preview_tabular``'s one render
    (``normalize_excel_date_columns_after_mapping``) only rewrites the
    columns ``mapped_date_columns(field_mapping)`` names — i.e. whichever
    columns the FINAL mapping assigns to ``transaction_date``/``post_date``
    — never every native-date-shaped column it can find. ``Memo`` here is a
    SECOND, genuinely native-date Excel column (a spreadsheet tool
    auto-typed it, unrelated to the transaction date) that maps to the
    ``memo`` destination by header alias, which is not one of those two
    date-typed fields. With the mapped ``transaction_date`` column
    correctly scoped, ``Memo`` must stay untouched — still the raw
    "<date> 00:00:00" text fastexcel renders for a native date cell —
    because only the mapped date column(s) may be rewritten. An unscoped
    normalization would truncate ``Memo`` too, and the confirm/replay path
    (which always scopes to ``ReviewedTabularPlan.field_mapping``'s actual
    ``transaction_date``) would NOT re-truncate it, so the caller would
    import a different ``memo`` value than the one this preview showed
    them.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Date", "Amount", "Description", "Memo"])
    ws.append([date(2026, 1, 1), -4.50, "Coffee", date(2026, 1, 15)])
    ws.append([date(2026, 1, 2), 100.00, "Salary", date(2026, 1, 16)])
    xlsx = tmp_path / "second_native_date_column.xlsx"
    wb.save(xlsx)

    response = await import_preview(
        file_path=str(xlsx), mapping={"transaction_date": "Date"}
    )

    assert response.error is None, response.error
    assert response.data.mapping.get("transaction_date") == "Date"
    assert response.data.mapping.get("memo") == "Memo"
    assert response.data.sample_values["transaction_date"] == [
        "2026-01-01",
        "2026-01-02",
    ]
    assert response.data.sample_values["memo"] == [
        "2026-01-15 00:00:00",
        "2026-01-16 00:00:00",
    ]


async def test_import_preview_coarse_persists_explicit_optional_omission(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = tmp_path / "geography.csv"
    path.write_text("Date,Amount,Description,State\n2026-01-01,-2,Example,WA\n")
    response = await import_preview(file_path=str(path), omit_fields=["status"])
    assert response.error is None, response.error
    assert "status" not in response.data.mapping

    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        stored = ImportPreviewsRepo(db).get(response.data.preview_id)
        assert stored is not None
        snapshot = stored["snapshot_json"]
        assert "status" not in snapshot["plan"]["field_mapping"]
        rows = db.conn.execute(
            "SELECT count(*) FROM raw.tabular_transactions"
        ).fetchone()
        assert rows is not None and rows[0] == 0


@pytest.mark.parametrize(
    "omitted,mapping",
    [(["amount"], None), (["unknown"], None), (["status"], {"status": "State"})],
)
async def test_import_preview_coarse_rejects_invalid_omission(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    omitted: list[str],
    mapping: dict[str, str] | None,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = tmp_path / "geography.csv"
    path.write_text("Date,Amount,Description,State\n2026-01-01,-2,Example,WA\n")
    response = await import_preview(
        file_path=str(path), omit_fields=omitted, mapping=mapping
    )
    assert response.error is not None


async def test_import_preview_coarse_post_date_matches_what_import_stores(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The previewed post_date sample must match what the import stores.

    All three normalize_excel_date_columns_after_mapping call sites now
    derive their scope from the shared mapped_date_columns helper, so a
    first-contact preview naming both transaction_date and post_date as
    native-Excel-date columns must show the same post_date the later
    import commits — not a still-raw "<date> 00:00:00" sample that
    silently diverges once imported.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Date", "Posted", "Amount", "Description"])
    ws.append([date(2026, 1, 1), date(2026, 1, 3), -4.50, "Coffee"])
    ws.append([date(2026, 1, 2), date(2026, 1, 4), 100.00, "Salary"])
    xlsx = tmp_path / "preview_post_date_native.xlsx"
    wb.save(xlsx)

    preview = await import_preview(
        file_path=str(xlsx),
        mapping={"transaction_date": "Date", "post_date": "Posted"},
    )

    assert preview.error is None, preview.error
    assert preview.data.sample_values["post_date"] == ["2026-01-03", "2026-01-04"]

    from moneybin.database import get_database
    from moneybin.services.import_service import ImportService

    with get_database(read_only=False) as db:
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )

        request = ImportRequest(
            new_account="post_date_preview_test",
            confirm=True,
            overrides={"transaction_date": "Date", "post_date": "Posted"},
            save_format=False,
        )
        try:
            result = ImportService(db).import_file(xlsx, request, refresh=False)
        except ImportConfirmationRequiredError as exc:
            # Incidental to this test: the account resolver's fallback rung
            # always offers mcp_db's seeded accounts as weak candidates for a
            # never-before-seen source, so import_answering_gate can't answer
            # on this test's behalf. Bind explicitly to "new" -- the honest
            # choice for a name that matches nothing but the fallback rung.
            assert exc.outcome.reason == "account_confirmation"
            bindings = {
                proposal["source_account_key"]: "new"
                for proposal in exc.outcome.account_proposals
            }
            result = ImportService(db).import_file(
                xlsx, replace(request, account_bindings=bindings), refresh=False
            )
        assert result.rows_loaded == 2
        stored_post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]

    assert [d.isoformat() for d in stored_post_dates] == preview.data.sample_values[
        "post_date"
    ]


async def test_import_preview_post_date_only_override_matches_what_import_stores(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """D's headline round-14 counterexample, preview vs. replay.

    The caller's ``mapping`` names ONLY ``post_date`` (native); ``Date``
    (transaction_date) is discovered by content as TEXT in "%m/%d/%Y", not
    ISO. If the preview's detection copy ever leaked into what it later
    reports as ``sample_values["post_date"]`` -- or a real import replayed
    from the same bytes rendered post_date differently -- this diverges
    from what the confirm path actually stores.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Date", "Posted", "Amount", "Description"])
    ws.append(["01/01/2026", date(2026, 1, 3), -4.50, "Coffee"])
    ws.append(["01/02/2026", date(2026, 1, 4), 100.00, "Salary"])
    xlsx = tmp_path / "preview_post_date_only_override.xlsx"
    wb.save(xlsx)

    preview = await import_preview(file_path=str(xlsx), mapping={"post_date": "Posted"})

    assert preview.error is None, preview.error
    assert preview.data.mapping.get("transaction_date") == "Date"
    assert preview.data.mapping.get("post_date") == "Posted"
    assert preview.data.date_format == "%m/%d/%Y"
    assert preview.data.sample_values["post_date"] == ["01/03/2026", "01/04/2026"]

    from moneybin.database import get_database
    from moneybin.services.import_service import ImportService

    with get_database(read_only=False) as db:
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )

        request = ImportRequest(
            new_account="post_date_only_preview_test",
            confirm=True,
            overrides={"post_date": "Posted"},
            save_format=False,
        )
        try:
            result = ImportService(db).import_file(xlsx, request, refresh=False)
        except ImportConfirmationRequiredError as exc:
            assert exc.outcome.reason == "account_confirmation"
            bindings = {
                proposal["source_account_key"]: "new"
                for proposal in exc.outcome.account_proposals
            }
            result = ImportService(db).import_file(
                xlsx, replace(request, account_bindings=bindings), refresh=False
            )
        assert result.rows_loaded == 2
        stored_post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]

    assert stored_post_dates == [date(2026, 1, 3), date(2026, 1, 4)]
    assert None not in stored_post_dates


async def test_import_preview_post_date_only_override_with_native_transaction_date(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A native, unmapped date column must not orphan itself.

    The caller's ``mapping`` names ONLY ``post_date`` (native); ``Date``
    (transaction_date) is ALSO native but not in the override. The
    detection copy renders every date-shaped column regardless of mapping
    state, so ``map_columns`` still detects transaction_date's format and
    stages a confirmable plan.
    """
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.append(["Date", "Posted", "Amount", "Description"])
    ws.append([date(2026, 1, 1), date(2026, 1, 3), -4.50, "Coffee"])
    ws.append([date(2026, 1, 2), date(2026, 1, 4), 100.00, "Salary"])
    xlsx = tmp_path / "preview_post_date_only_native_transaction_date.xlsx"
    wb.save(xlsx)

    preview = await import_preview(file_path=str(xlsx), mapping={"post_date": "Posted"})

    assert preview.error is None, preview.error
    assert preview.data.mapping.get("transaction_date") == "Date"
    assert preview.data.mapping.get("post_date") == "Posted"
    assert preview.data.date_format is not None, (
        "map_columns could not detect a format for the native, unmapped "
        "transaction_date column"
    )

    from moneybin.database import get_database
    from moneybin.services.import_service import ImportService

    with get_database(read_only=False) as db:
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )

        request = ImportRequest(
            new_account="e1_native_preview_test",
            confirm=True,
            overrides={"post_date": "Posted"},
            save_format=False,
        )
        try:
            result = ImportService(db).import_file(xlsx, request, refresh=False)
        except ImportConfirmationRequiredError as exc:
            assert exc.outcome.reason == "account_confirmation"
            bindings = {
                proposal["source_account_key"]: "new"
                for proposal in exc.outcome.account_proposals
            }
            result = ImportService(db).import_file(
                xlsx, replace(request, account_bindings=bindings), refresh=False
            )
        assert result.rows_loaded == 2
        stored = db.execute(
            "SELECT transaction_date, post_date FROM raw.tabular_transactions "
            "ORDER BY transaction_date"
        ).fetchall()

    assert [row[0] for row in stored] == [date(2026, 1, 1), date(2026, 1, 2)]
    assert [row[1] for row in stored] == [date(2026, 1, 3), date(2026, 1, 4)]


@pytest.mark.parametrize(
    ("suffix", "limit_field"),
    [
        (".csv", "text_size_limit_mb"),
        (".xlsx", "binary_size_limit_mb"),
    ],
)
async def test_import_preview_rejects_oversized_tabular_before_full_read(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    suffix: str,
    limit_field: str,
) -> None:
    """The configured limit runs before preview materializes the whole file."""
    source = tmp_path / f"oversized{suffix}"
    source.write_bytes(b"x")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    from moneybin.config import get_settings

    settings = get_settings()
    limited_tabular = settings.providers.tabular.model_copy(update={limit_field: 0})
    limited_providers = settings.providers.model_copy(
        update={"tabular": limited_tabular}
    )
    limited_settings = settings.model_copy(update={"providers": limited_providers})
    monkeypatch.setattr(
        "moneybin.config.get_settings",
        lambda: limited_settings,
    )
    with patch.object(Path, "open", autospec=True) as full_open:
        response = await import_preview(file_path=str(source))

    assert response.error is not None
    assert response.error.code == "import_preview_error"
    full_open.assert_not_called()


async def test_import_preview_rejects_oversized_pdf_before_full_read(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The configured PDF snapshot limit runs before any file materialization."""
    source = tmp_path / "oversized.pdf"
    source.write_bytes(b"x")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    from moneybin.config import get_settings

    settings = get_settings()
    limited_import = settings.import_.model_copy(
        update={"pdf_preview_size_limit_mb": 0}
    )
    limited_settings = settings.model_copy(update={"import_": limited_import})
    monkeypatch.setattr(
        "moneybin.config.get_settings",
        lambda: limited_settings,
    )
    with patch.object(Path, "open", autospec=True) as full_open:
        response = await import_preview(file_path=str(source))

    assert response.error is not None
    assert response.error.code == "import_preview_error"
    full_open.assert_not_called()


async def test_import_preview_rejects_pdf_growth_during_bounded_capture(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A PDF growing after stat is read only through expected size plus one."""
    source = tmp_path / "growing.pdf"
    expected = b"%PDF"
    source.write_bytes(expected)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    read_sizes: list[int | None] = []

    class TrackedBytesIO(BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            read_sizes.append(size)
            return super().read(size)

    with patch.object(
        Path,
        "open",
        autospec=True,
        return_value=TrackedBytesIO(expected + b"x"),
    ) as bounded_open:
        response = await import_preview(file_path=str(source))

    assert response.error is not None
    assert response.error.code == "import_preview_changed"
    bounded_open.assert_called_once()
    assert read_sizes == [len(expected) + 1]


async def test_import_preview_rejects_file_growth_during_bounded_capture(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A post-preflight growth race reads at most expected size plus one."""
    source = tmp_path / "growing.csv"
    source_bytes = b"12345"
    source.write_bytes(source_bytes)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    from moneybin.extractors.tabular.format_detector import FormatInfo

    def stale_format(
        _path: Path,
        *,
        no_size_limit: bool = False,
        format_override: str | None = None,
        delimiter_override: str | None = None,
        encoding_override: str | None = None,
    ) -> FormatInfo:
        assert no_size_limit is False
        assert (format_override, delimiter_override, encoding_override) == (
            None,
            None,
            None,
        )
        return FormatInfo(file_type="csv", file_size=4)

    monkeypatch.setattr(
        "moneybin.extractors.tabular.format_detector.detect_format",
        stale_format,
    )
    read_sizes: list[int | None] = []

    class TrackedBytesIO(BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            read_sizes.append(size)
            return super().read(size)

    with patch.object(
        Path,
        "open",
        autospec=True,
        return_value=TrackedBytesIO(source_bytes),
    ) as bounded_open:
        response = await import_preview(file_path=str(source))

    assert response.error is not None
    assert response.error.code == "import_preview_changed"
    bounded_open.assert_called_once()
    assert read_sizes == [5]


async def test_import_confirm_loads_stored_bytes_after_post_hash_swap(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    original = b"Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n"
    replacement = b"Date,Description,Amount\n2026-07-01,Unreviewed Wire,-9000.00\n"
    csv.write_bytes(original)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))

    real_identity = import_tools_module._file_identity  # pyright: ignore[reportPrivateUsage]

    def swap_after_hash(path: Path) -> tuple[str, int]:
        identity = real_identity(path)
        path.write_bytes(replacement)
        return identity

    monkeypatch.setattr(import_tools_module, "_file_identity", swap_after_hash)
    captured: dict[str, object] = {}

    from moneybin.services.import_service import ImportResult

    def capture_import(
        _service: object, path: Path, _request: ImportRequest, **kwargs: object
    ) -> ImportResult:
        captured["live_bytes"] = path.read_bytes()
        captured.update(kwargs)
        return ImportResult(
            file_path=str(path),
            file_type="tabular",
            transactions=1,
            outcome="imported",
            import_id="imp_snapshot",
            field_mapping={
                "transaction_date": "Date",
                "description": "Description",
                "amount": "Amount",
            },
        )

    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        capture_import,
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    assert response.data.import_id == "imp_snapshot"
    assert captured["live_bytes"] == replacement
    assert captured["source_bytes"] == original
    plan = captured["reviewed_plan"]
    assert isinstance(plan, ReviewedTabularPlan)
    assert plan.field_mapping == {
        "transaction_date": "Date",
        "description": "Description",
        "amount": "Amount",
    }
    assert plan.delimiter == ","
    assert plan.encoding == "utf-8"
    assert plan.date_format == "%Y-%m-%d"
    assert plan.sign_convention == "negative_is_expense"
    assert plan.skip_rows == 0
    assert plan.has_header is True


async def test_import_confirm_ignores_format_created_after_preview(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))

    from moneybin.database import get_database
    from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db

    conflicting = TabularFormat(
        name="late_conflict",
        institution_name="Wrong Bank",
        file_type="csv",
        delimiter=",",
        encoding="utf-8",
        header_signature=["Date", "Description", "Amount"],
        field_mapping={
            "transaction_date": "Date",
            "description": "Amount",
            "amount": "Description",
        },
        sign_convention="negative_is_income",
        date_format="%m/%d/%Y",
    )
    with get_database(read_only=False) as db:
        save_format_to_db(db, conflicting, actor="test")

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
        save_format=False,
    )

    assert confirmed.data.status == "complete"
    assert confirmed.data.merged_mapping == {
        "transaction_date": "Date",
        "description": "Description",
        "amount": "Amount",
    }


@pytest.fixture
def previewed_csv(mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch) -> Path:
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    return csv


async def _confirm_csv(path: Path, **kwargs: Any) -> Any:
    preview = await import_preview(file_path=str(path))
    return await import_confirm(
        preview_id=preview.data.preview_id,
        account_bindings={"@0": "new"},
        **kwargs,
    )


@pytest.mark.parametrize("refresh", [True, False])
async def test_import_confirm_refreshes_unless_told_not_to(
    previewed_csv: Path, import_refresh: MagicMock, refresh: bool
) -> None:
    confirmed = await _confirm_csv(
        previewed_csv, new_account="Checking", refresh=refresh
    )

    assert confirmed.data.status == "complete"
    assert import_refresh.call_count == int(refresh)
    assert confirmed.data.transforms_applied is refresh
    assert confirmed.data.transforms_duration_seconds == (2.5 if refresh else None)
    assert any("when ready" in a for a in confirmed.actions) is not refresh


async def test_import_confirm_keeps_the_import_when_its_refresh_fails(
    previewed_csv: Path, import_refresh: MagicMock
) -> None:
    """The rows committed, so the caller still needs the id that reverts them."""
    import_refresh.return_value = RefreshResult(
        applied=False, duration_seconds=0.1, error="transform failed"
    )

    confirmed = await _confirm_csv(previewed_csv, new_account="Checking")

    assert confirmed.error is None
    assert confirmed.data.import_id
    assert confirmed.data.transforms_applied is False
    assert confirmed.data.transforms_error == "transform failed"


async def test_import_confirm_of_a_repeat_is_a_no_op_until_forced(
    previewed_csv: Path,
) -> None:
    first = await _confirm_csv(previewed_csv, new_account="Checking", refresh=False)

    repeat = await _confirm_csv(previewed_csv, refresh=False)
    assert repeat.error is None, repeat.error
    assert repeat.data.kind == repeat.data.status == "already_imported"
    assert repeat.data.import_id == first.data.import_id
    assert any("force=True" in a for a in repeat.actions)
    assert not any("import_revert" in a for a in repeat.actions)

    forced = await _confirm_csv(previewed_csv, refresh=False, force=True)
    assert forced.error is None, forced.error
    assert forced.data.import_id != first.data.import_id


async def test_import_files_reports_a_repeat_as_a_success(
    previewed_csv: Path, tmp_path: Path
) -> None:
    first = await _confirm_csv(previewed_csv, new_account="Checking", refresh=False)
    copy = tmp_path / "statement (1).csv"
    copy.write_bytes(previewed_csv.read_bytes())

    for paths in ([str(copy)], [str(previewed_csv), str(copy)]):
        repeat = await import_files(paths=paths, refresh=False)
        assert repeat.error is None, repeat.error
        assert repeat.data.already_imported_count == len(paths)
        assert repeat.data.imported_count == repeat.data.failed_count == 0
        assert {(f.status, f.import_id) for f in repeat.data.files} == {
            ("already_imported", first.data.import_id)
        }
        assert any("nothing to do" in a for a in repeat.actions)


async def test_preview_hint_asks_for_the_mapping_when_a_field_is_missing(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A date hint cannot answer a plan that is also missing a required field.

    Both unreadable-date recoveries remap the date column or supply a format,
    so with `amount` absent the agent corrects the date, re-previews, and is
    refused again. The service already preferred unknown_layout here; this
    builder decided it separately and did not.
    """
    csv = tmp_path / "no_amount.csv"
    csv.write_text(
        "Date,Description\nnot-a-date,Coffee\nalso-not-a-date,Rent\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))

    hint = " ".join(preview.actions)
    assert "--date-format" not in hint, hint
    assert "'<field>'" in hint, hint


async def test_override_does_not_promote_an_untouched_weak_match(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Correcting one field must not vouch for a different one.

    The tier was asserted as "high" whenever two named red flags were absent,
    so an override that fixed field A promoted a plan whose field B was still
    weakly matched. "high" is the tier eligible for agent self-accept, so that
    walked an unreviewed weak match straight past the confirm gate. Re-scoring
    through score_mapping/tier_for bands a surviving flag at 0.85 →
    medium under the default t_high=0.90.
    """
    csv = tmp_path / "weak_description.csv"
    # "Blurb" matches no description alias, so it is claimed by content
    # discovery — which is what flags a field. The override then corrects a
    # different destination entirely, leaving that flag standing.
    csv.write_text(
        "Date,Amount,Total,Blurb\n"
        "2026-01-05,-4.50,-4.50,Coffee at the corner shop\n"
        "2026-01-06,100.00,100.00,Payroll deposit for January\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    plain = await import_preview(file_path=str(csv))
    assert plain.data.flagged_fields, "fixture must leave a field flagged"

    corrected = await import_preview(
        file_path=str(csv),
        mapping={"amount": "Total"},
    )

    assert corrected.data.confidence != "high", (
        f"promoted to high with {corrected.data.flagged_fields} still flagged"
    )


async def test_preview_override_rereads_number_format_from_the_kept_columns(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """An override that retires `amount` must not keep that column's format.

    map_columns derives number_format from `amount` (falling back only to
    `debit_amount`), so a file whose US-formatted `Amount` column loses to a
    European debit/credit pair staged `us` against `1.234,56` values — a
    silent 1000x error on every row, persisted into the saved format.
    """
    # Each row fills one side only, and the sample window opens on a run of
    # credits — the shape that made a first-present-destination read return
    # the "us" default off a column of blanks.
    csv = tmp_path / "mixed_formats.csv"
    csv.write_text(
        "Date,Amount,Soll,Haben,Description\n"
        '2026-01-05,"1,234.56",,"1.234,56",Refund\n'
        '2026-01-06,"2,500.00",,"2.500,00",Payroll\n'
        '2026-01-07,"3,750.25","3.750,25",,Rent\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    plain = await import_preview(file_path=str(csv))
    assert plain.data.number_format == "us", plain.data.number_format

    corrected = await import_preview(
        file_path=str(csv),
        mapping={"debit_amount": "Soll", "credit_amount": "Haben"},
    )

    assert "amount" not in corrected.data.mapping, corrected.data.mapping
    assert corrected.data.number_format != "us", (
        "number_format still reflects the retired Amount column"
    )
    # The same override necessarily runs coerce_sign_convention's single→split
    # branch. Asserting only the number format left that direction uncovered —
    # the split→single direction is checked end-to-end elsewhere, so this was a
    # one-sided gap, and a regression there would parse every row under a
    # non-split convention with nothing here to catch it.
    assert corrected.data.sign_convention == "split_debit_credit", (
        corrected.data.sign_convention
    )


async def test_import_preview_refuses_a_mapping_override_on_a_pdf(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """`mapping=` is tabular-only; a PDF has no column proposal to override.

    Without this guard the parameter is silently ignored: the PDF branch never
    reads it, so an agent correcting a mapping it believes exists gets an
    unchanged preview back and no signal that its correction was dropped.
    """
    from moneybin import error_codes

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF mapping-guard fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    response = await import_preview(
        file_path=str(pdf),
        mapping={"transaction_date": "Date"},
    )

    assert response.error is not None
    assert response.error.code == error_codes.IMPORT_PREVIEW_CHANNEL_CONFLICT


async def test_import_preview_pdf_bridge_keeps_recipe_inputs_usable(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    service = MagicMock()
    service.pdf_preview.side_effect = _consent_gated_bridge(pdf)

    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=service,
    ):
        first = await import_preview(file_path=str(pdf))
        assert first.data.kind == "pdf_ai_assistance"
        token = first.data.consent_request["confirmation_token"]
        response = await import_preview(file_path=str(pdf), confirmation_token=token)

    from moneybin.privacy.payloads.imports import ImportPdfBridgePreviewPayload

    assert isinstance(response.data, ImportPdfBridgePreviewPayload)
    assert response.summary.sensitivity == "medium"
    assert "description" in (response.classes_returned or [])
    assert response.data.bridge_payload.document_text == (
        "Chase Bank\nDate Description Amount\n05/01 COFFEE SHOP -12.34"
    )
    assert response.data.bridge_payload.tables_preview[0].rows == [
        ["05/01", "COFFEE SHOP", "-12.34"]
    ]
    assert any(
        f"preview_id='{response.data.preview_id}'" in action
        for action in response.actions
    )


@pytest.mark.parametrize("deterministic", [True, False])
async def test_import_preview_pdf_direct_modes_are_typed_and_route_to_import_files(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    deterministic: bool,
) -> None:
    from moneybin.services.import_service import PdfPreviewResult

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF direct fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    service = MagicMock()
    service.pdf_preview.return_value = PdfPreviewResult(
        file_path=str(pdf),
        deterministic=deterministic,
        decision_reason="passed" if deterministic else "no_transaction_table",
        confidence=0.95 if deterministic else 0.2,
        row_count=2 if deterministic else 0,
        fingerprint={"issuer": "example"},
    )

    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=service,
    ):
        response = await import_preview(file_path=str(pdf))

    assert response.data.kind in {"pdf_deterministic", "pdf_seed"}
    assert any("import_files" in action for action in response.actions)
    assert not any("import_confirm(" in action for action in response.actions)
    assert response.classes_returned


async def test_import_preview_pdf_sign_mode_routes_to_human_confirm(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF sign fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    service = MagicMock()
    service.pdf_preview.side_effect = _sign_error()

    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=service,
    ):
        response = await import_preview(file_path=str(pdf))

    assert response.data.kind == "pdf_sign"
    assert response.data.sign_convention == "negative_is_income"
    assert response.data.sign_evidence == ["minimum payment", "credit limit"]
    assert response.data.sign_sample_rows[0].as_printed == "150.00"
    assert response.data.sign_sample_rows[0].as_recorded == "-150.00"
    assert any(
        f"import_confirm(preview_id='{response.data.preview_id}')" in action
        for action in response.actions
    )
    assert "txn_amount" in (response.classes_returned or [])


async def test_import_confirm_coarse_elicits_pdf_sign_then_imports_snapshot(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.privacy.payloads.imports import ImportPdfSignAppliedPayload
    from moneybin.services.import_service import ImportResult

    pdf = tmp_path / "statement.pdf"
    source_bytes = b"%PDF sign fixture"
    pdf.write_bytes(source_bytes)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_service = MagicMock()
    preview_service.pdf_preview.side_effect = _sign_error()
    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=preview_service,
    ):
        preview = await import_preview(file_path=str(pdf))

    apply = MagicMock(
        side_effect=[
            _sign_error(),
            _sign_error(),
            ImportResult(
                file_path=str(pdf),
                file_type="pdf",
                transactions=2,
                outcome="imported",
                import_id="imp_pdf_sign",
            ),
        ]
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        apply,
    )
    confirm = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        confirm,
    )
    threaded: list[str] = []
    real_to_thread = asyncio.to_thread

    async def observed_to_thread(
        func: object,
        /,
        *args: object,
        **kwargs: object,
    ) -> object:
        threaded.append(func.__name__)  # type: ignore[attr-defined]
        return await real_to_thread(func, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(import_tools_module.asyncio, "to_thread", observed_to_thread)

    response = await import_confirm(preview_id=preview.data.preview_id)

    assert response.error is None
    assert isinstance(response.data, ImportPdfSignAppliedPayload)
    assert response.data.kind == "pdf_sign_applied"
    assert response.data.import_id == "imp_pdf_sign"
    confirm.assert_awaited_once()
    assert apply.call_count == 3
    assert sent_options(apply.call_args_list[0])["confirm"] is False
    assert sent_options(apply.call_args_list[1])["confirm"] is False
    assert sent_options(apply.call_args_list[2])["confirm"] is True
    assert apply.call_args_list[2].kwargs["source_bytes"] == source_bytes
    assert [name for name in threaded if name.startswith("_")] == [
        "_load_import_confirm_preview",
        "_run_import_confirm_attempt",
        "_run_import_confirm_attempt",
    ]


async def test_import_confirm_coarse_refuses_changed_pdf_sign_proposal(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF sign fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )
    apply = MagicMock(
        side_effect=[
            _coarse_sign_error("pdf"),
            _coarse_sign_error("pdf", evidence=("account type changed",)),
        ]
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        apply,
    )
    confirm = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        confirm,
    )

    response = await import_confirm(preview_id=preview_id)

    assert response.error is not None
    assert response.error.code == "import_sign_proposal_changed"
    confirm.assert_awaited_once()
    assert [sent_options(call)["confirm"] for call in apply.call_args_list] == [
        False,
        False,
    ]
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        assert ImportPreviewsRepo(db).get(preview_id)["consumed_at"] is None  # type: ignore[index]


async def test_import_confirm_coarse_refuses_disappeared_pdf_sign_proposal(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.services.import_service import ImportResult

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF sign fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )
    apply = MagicMock(
        side_effect=[
            _coarse_sign_error("pdf"),
            ImportResult(
                outcome="imported",
                file_path=str(pdf),
                file_type="pdf",
                transactions=1,
                import_id="must_rollback",
            ),
        ]
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        AsyncMock(return_value=MagicMock()),
    )

    response = await import_confirm(preview_id=preview_id)

    assert response.error is not None
    assert response.error.code == "import_sign_proposal_changed"
    assert [sent_options(call)["confirm"] for call in apply.call_args_list] == [
        False,
        False,
    ]
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        preview = ImportPreviewsRepo(db).get(preview_id)
        assert preview is not None
        assert preview["consumed_at"] is None
        assert preview["import_id"] is None


@pytest.mark.parametrize("channel", ["pdf", "tabular", "bridge"])
@pytest.mark.parametrize("proposal_state", ["changed", "disappeared"])
@pytest.mark.parametrize("direct", [True, False])
async def test_import_confirm_sign_revalidation_rolls_back_all_raw_rows(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    channel: str,
    proposal_state: str,
    direct: bool,
) -> None:
    from moneybin.repositories.import_log_repo import ImportLogRepo
    from moneybin.services.import_service import ImportResult, ImportService

    source = tmp_path / ("statement.csv" if channel == "tabular" else "statement.pdf")
    if channel == "tabular":
        source.write_text("Date,Description,Amount\n2026-07-01,Coffee,4.50\n")
    else:
        source.write_bytes(b"%PDF sign fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    if channel == "tabular":
        preview_id = (await import_preview(file_path=str(source))).data.preview_id
    else:
        preview_id = _issue_coarse_preview(
            source,
            channel="pdf",
            data=(
                {
                    "status": "confirmation_required",
                    "channel": "pdf",
                    "reason": "low_confidence",
                    "bridge_payload": {},
                }
                if channel == "bridge"
                else {
                    "status": "confirmation_required",
                    "channel": "pdf",
                    "reason": "sign_convention",
                }
            ),
        )
    proposal_channel: Channel = "tabular" if channel == "tabular" else "pdf"
    calls = 0

    def apply(service: ImportService, *_args: object, **_kwargs: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise _coarse_sign_error(proposal_channel)
        import_id = ImportLogRepo(
            service._db  # pyright: ignore[reportPrivateUsage]
        ).begin_import(
            source_file=str(source),
            source_type="pdf",
            source_origin="rollback_probe",
            account_names=["rollback_probe"],
        )
        service._db.execute(  # pyright: ignore[reportPrivateUsage]
            "INSERT INTO raw.pdf_seeds "
            "(alias, row_hash, data, source_file, page, import_id) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                "rollback_probe",
                f"probe_{channel}_{proposal_state}",
                "{}",
                str(source),
                1,
                import_id,
            ],
        )
        if proposal_state == "changed":
            raise _coarse_sign_error(
                proposal_channel,
                evidence=("proposal changed after approval",),
            )
        if channel == "bridge":
            return BridgeApplyResult(
                outcome="applied",
                import_id=import_id,
                rows_loaded=1,
                format_name="must_rollback",
                expected_row_count=1,
                actual_row_count=1,
                rows_diverged=False,
                reject_reason=None,
            )
        return ImportResult(
            outcome="imported",
            file_path=str(source),
            file_type="pdf" if channel == "pdf" else "tabular",
            transactions=1,
            import_id=import_id,
        )

    method = "apply_pdf_bridge_response" if channel == "bridge" else "import_file"
    monkeypatch.setattr(
        f"moneybin.services.import_service.ImportService.{method}",
        apply,
    )

    def prepare(*_args: object, **_kwargs: object) -> object:
        nonlocal calls
        calls += 1
        changed = _coarse_sign_error(
            proposal_channel, evidence=("proposal changed after approval",)
        )
        return SimpleNamespace(
            read=None,
            confirmation=changed.outcome if proposal_state == "changed" else None,
        )

    monkeypatch.setattr(ImportService, "prepare_tabular_import", prepare)
    args: dict[str, Any] = {
        "preview_id": preview_id,
        "bridge_response": {"recipe": {"version": 1}, "rows": [{}]}
        if channel == "bridge"
        else None,
        "new_account": "Credit card" if channel == "tabular" else None,
    }
    if direct:
        from fastmcp import Client
        from mcp.types import ElicitResult, InputRequiredResult

        app = isolated_server(import_tools_module.register_import_tools)
        async with Client(app, elicitation_handler=AsyncMock()) as client:
            call = client.session.call_tool
            ask = await call("import_confirm", args, allow_input_required=True)
            assert isinstance(ask, InputRequiredResult) and ask.input_requests
            [key] = ask.input_requests
            resumed = await call(
                "import_confirm",
                args,
                request_state=ask.request_state,
                input_responses={
                    key: ElicitResult(action="accept", content={"value": True})
                },
            )
            assert resumed.structured_content
            assert (
                resumed.structured_content["error"]["code"]
                == "mutation_confirmation_mismatch"
            )
    else:
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
            AsyncMock(return_value=MagicMock()),
        )
        response = await import_confirm(**args)
        assert response.error is not None
        assert response.error.code == "import_sign_proposal_changed"
    assert calls == 2
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        import_log_count = db.execute("SELECT COUNT(*) FROM app.import_log").fetchone()
        seed_count = db.execute("SELECT COUNT(*) FROM raw.pdf_seeds").fetchone()
        assert import_log_count is not None and import_log_count[0] == 0
        assert seed_count is not None and seed_count[0] == 0
        repo = ImportPreviewsRepo(db)
        preview = repo.get(preview_id)
        assert preview is not None and preview["consumed_at"] is None
        assert repo.get_source_bytes(preview_id) == source.read_bytes()


async def test_import_confirm_coarse_revalidates_tabular_sign_inside_write_attempt(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.services.import_service import ImportResult

    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    proposal = _coarse_sign_error("tabular")
    prepare = MagicMock(
        return_value=SimpleNamespace(read=object(), confirmation=proposal.outcome)
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.prepare_tabular_import",
        prepare,
    )
    apply = MagicMock(
        side_effect=[
            proposal,
            ImportResult(
                outcome="imported",
                file_path=str(csv),
                file_type="tabular",
                transactions=1,
                import_id="imp_tabular_sign",
            ),
        ]
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        AsyncMock(return_value=MagicMock()),
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Credit card",
    )

    assert response.error is None
    assert [
        sent_options(call)["human_sign_confirmation"] for call in apply.call_args_list
    ] == [False, True]
    prepare.assert_called_once()
    assert not sent_options(prepare.call_args)["human_sign_confirmation"]
    assert apply.call_args.kwargs["held_read"] is prepare.return_value.read


async def test_confirming_a_tabular_sign_change_reads_the_file_twice(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    mocker: MockerFixture,
) -> None:
    """Once to find the question, once to check the answer still fits and load."""
    from moneybin.extractors.tabular import readers

    csv = tmp_path / "card.csv"
    csv.write_text(
        "Date,Transaction Credit,Description\n"
        "2026-07-01,-2.00,Coffee\n2026-07-02,5.00,Payment\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(
        file_path=str(csv),
        mapping={
            "transaction_date": "Date",
            "amount": "Transaction Credit",
            "description": "Description",
        },
    )
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        AsyncMock(return_value=MagicMock()),
    )
    read = mocker.spy(readers, "read_file")

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Credit card",
        account_bindings={"@0": "new"},
        refresh=False,
    )

    assert response.error is None
    assert response.data.rows_loaded == 2
    assert read.call_count == 2


async def test_import_confirm_coarse_names_the_account_it_created(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Confirming a preview is the likeliest place a new account appears.

    An agent that just answered an account gate lands here, and the accounts
    the import minted are exactly what it needs to report back to the user.
    """
    from moneybin.services.import_service import CreatedAccount, ImportResult

    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        MagicMock(
            return_value=ImportResult(
                outcome="imported",
                file_path=str(csv),
                file_type="tabular",
                transactions=1,
                import_id="imp_tabular_mint",
                accounts_created=(
                    CreatedAccount(
                        account_id="acct00000001",
                        account_name="WF Checking",
                        currency_code="USD",
                    ),
                ),
            )
        ),
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="WF Checking",
    )

    assert response.error is None
    assert response.data.accounts_created == [
        {
            "account_id": "acct00000001",
            "account_name": "WF Checking",
            "currency_code": "USD",
        }
    ]
    joined = " ".join(response.actions or [])
    assert "accounts_set" in joined
    assert "identity_links_decide" in joined


async def test_import_confirm_coarse_revalidates_bridge_sign_inside_write_attempt(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    proposal = _coarse_sign_error("pdf")
    applied = BridgeApplyResult(
        outcome="applied",
        import_id="imp_bridge_sign",
        rows_loaded=1,
        format_name="bridge_recipe",
        expected_row_count=1,
        actual_row_count=1,
        rows_diverged=False,
        reject_reason=None,
    )
    apply = MagicMock(side_effect=[proposal, proposal, applied])
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        AsyncMock(return_value=MagicMock()),
    )

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 1}, "rows": [{}]},
    )

    assert response.error is None
    assert (response.data.outcome, response.data.row_count) == ("imported", 1)
    assert response.data.row_kind == "transactions"
    assert [sent_options(call)["confirm"] for call in apply.call_args_list] == [
        False,
        False,
        True,
    ]


async def test_import_confirm_duration_excludes_human_confirmation_wait(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.services.import_service import ImportResult

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF sign fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )
    starts: list[float] = []

    def attempt(**kwargs: object) -> object:
        starts.append(cast(float, kwargs["started"]))
        if len(starts) == 1:
            raise _coarse_sign_error("pdf")
        return (
            None,
            ImportResult(
                outcome="imported",
                file_path=str(pdf),
                file_type="pdf",
                transactions=1,
                import_id="imp_duration",
            ),
            "imp_duration",
            None,
        )

    monkeypatch.setattr(import_tools_module, "_run_import_confirm_attempt", attempt)
    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
        AsyncMock(return_value=MagicMock()),
    )
    monkeypatch.setattr(
        import_tools_module,
        "time",
        # The call starts, the person is asked, the person answers.
        SimpleNamespace(monotonic=MagicMock(side_effect=[10.0, 20.0, 1000.0])),
    )

    response = await import_confirm(preview_id=preview_id)

    assert response.error is None
    assert starts == [10.0, 1000.0]


@pytest.fixture
def card_preview(mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch) -> str:
    pdf = write_card_statement_pdf(tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    return _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )


def _assert_card_import(preview_id: str, *, committed: bool) -> None:
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        repo = ImportPreviewsRepo(db)
        preview = repo.get(preview_id)
        assert preview and (preview["consumed_at"] is not None) == committed
        assert (repo.get_source_bytes(preview_id) is None) == committed
        counts = db.execute("""
            SELECT (SELECT count(*) FROM app.import_log),
                   (SELECT count(*) FROM raw.tabular_transactions),
                   (SELECT count(*) FROM app.pdf_formats)
        """).fetchone()
        assert counts == ((1, 2, 1) if committed else (0, 0, 0))


@pytest.mark.parametrize(
    ("scenario", "error_code"),
    [
        ("approve", None),
        ("gate_disappeared", error_codes.MUTATION_CONFIRMATION_MISMATCH),
        ("late_failure", error_codes.INFRA_UNCLASSIFIED_ERROR),
    ],
)
async def test_direct_sign_reply_authorizes_one_unchanged_import(
    card_preview: str, monkeypatch: MonkeyPatch, scenario: str, error_code: str | None
) -> None:
    from fastmcp import Client
    from mcp.shared.exceptions import MCPError
    from mcp.types import ElicitResult, InputRequiredResult

    app = isolated_server(import_tools_module.register_import_tools)
    async with Client(app, elicitation_handler=AsyncMock()) as client:
        call = client.session.call_tool
        args = {"preview_id": card_preview, "save_format": True}
        ask = await call("import_confirm", args, allow_input_required=True)
        assert isinstance(ask, InputRequiredResult) and ask.input_requests
        assert ask.request_state
        _assert_card_import(card_preview, committed=False)
        [key] = ask.input_requests
        reply = ElicitResult(action="accept", content={"value": True})

        async def resume(*, save_format: bool = True) -> dict[str, Any]:
            result = await call(
                "import_confirm",
                {**args, "save_format": save_format},
                request_state=ask.request_state,
                input_responses={key: reply},
            )
            assert result.structured_content
            return result.structured_content

        if scenario == "gate_disappeared":
            # A recognized layout now loads without asking. The pending answer
            # must roll back that load before the transaction commits.
            def skip_gate(
                _service: object, decision: object, **kwargs: object
            ) -> object:
                return decision

            monkeypatch.setattr(
                "moneybin.services.import_service.ImportService._gate_pdf_sign_convention",
                skip_gate,
            )
        elif scenario == "late_failure":
            monkeypatch.setattr(
                "moneybin.repositories.import_previews_repo.ImportPreviewsRepo.record_result",
                MagicMock(side_effect=RuntimeError("synthetic post-load failure")),
            )
        else:
            with pytest.raises(MCPError, match="requestState"):
                await resume(save_format=False)
            _assert_card_import(card_preview, committed=False)

        result = await resume()
        if error_code:
            assert result["error"]["code"] == error_code
            assert "confirmation_token" not in str(result)
        else:
            assert result["status"] == "ok" and result["data"]["rows_loaded"] == 2
        _assert_card_import(card_preview, committed=error_code is None)
        replay = await resume()
        assert replay["error"]["code"] == error_codes.MUTATION_CONFIRMATION_REPLAYED
        _assert_card_import(card_preview, committed=error_code is None)


def _foreground_context(capabilities: dict[str, Any]) -> MagicMock:
    ctx = MagicMock(is_background_task=False)
    ctx.request_context.protocol_version = "2025-11-25"
    ctx.session.can_send_request = True
    ctx.session.client_capabilities = ClientCapabilities.model_validate(capabilities)
    return ctx


async def test_sign_token_alone_cannot_approve_an_inversion(card_preview: str) -> None:
    required = await import_confirm(preview_id=card_preview)
    assert required.error and required.error.details
    refused = await import_confirm(
        preview_id=card_preview,
        confirmation_token=required.error.details["confirmation_token"],
    )
    assert refused.error and refused.error.code == error_codes.MUTATION_INVALID_INPUT


@pytest.mark.parametrize("capabilities", [{}, {"elicitation": {"url": {}}}])
async def test_sign_relay_names_the_proposal_and_retention(
    card_preview: str, monkeypatch: MonkeyPatch, capabilities: dict[str, Any]
) -> None:
    ctx = _foreground_context(capabilities)
    ctx.elicit = AsyncMock(side_effect=AssertionError("no form support"))
    monkeypatch.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
    required = await import_confirm(preview_id=card_preview, save_format=False)
    assert required.error and required.error.details
    details = required.error.details
    assert details["sign_convention"] == "negative_is_income"
    assert details["save_format"] is False
    assert "expenses" in details["approval_request"]
    assert "approved_sign_convention" in (required.error.hint or "")
    confirmed = await import_confirm(
        preview_id=card_preview,
        save_format=False,
        confirmation_token=details["confirmation_token"],
        approved_sign_convention="negative_is_income",
    )
    assert confirmed.error is None and confirmed.data.rows_loaded > 0


@pytest.mark.parametrize("mode", [{}, {"form": {}}])
async def test_sign_prompt_cannot_be_bypassed_with_a_relay_token(
    card_preview: str, monkeypatch: MonkeyPatch, mode: dict[str, Any]
) -> None:
    required = await import_confirm(preview_id=card_preview)
    assert required.error and required.error.details
    ctx = _foreground_context({"elicitation": mode})
    ctx.elicit = AsyncMock(return_value=AcceptedElicitation(data=True))
    monkeypatch.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
    refused = await import_confirm(
        preview_id=card_preview,
        confirmation_token=required.error.details["confirmation_token"],
        approved_sign_convention="negative_is_income",
    )
    assert refused.error and refused.error.code == error_codes.MUTATION_INVALID_INPUT
    confirmed = await import_confirm(preview_id=card_preview)
    assert confirmed.error is None and confirmed.data.rows_loaded > 0
    ctx.elicit.assert_awaited_once()
    message = ctx.elicit.await_args.args[0]
    assert "negative_is_income" in message and "save" in message.lower()


@pytest.mark.parametrize(
    "answer",
    [
        AcceptedElicitation(data=False),
        DeclinedElicitation(),
        CancelledElicitation(),
        TimeoutError(),
        RuntimeError("transport failed"),
    ],
)
async def test_unapproved_sign_prompt_leaves_preview_pending_without_token(
    card_preview: str, monkeypatch: MonkeyPatch, answer: object
) -> None:
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    ctx = _foreground_context({"elicitation": {"form": {}}})
    ctx.elicit = AsyncMock(side_effect=[answer])
    monkeypatch.setattr("moneybin.mcp.confirmation._active_context", lambda: ctx)
    refused = await import_confirm(preview_id=card_preview)
    assert refused.error and "confirmation_token" not in (refused.error.details or {})
    if not isinstance(answer, RuntimeError):
        assert refused.error.code == error_codes.MUTATION_CONFIRMATION_DECLINED
    with get_database(read_only=True) as db:
        preview = ImportPreviewsRepo(db).get(card_preview)
        assert preview and preview["consumed_at"] is None


async def test_sign_convention_alone_cannot_approve(card_preview: str) -> None:
    refused = await import_confirm(
        preview_id=card_preview, approved_sign_convention="negative_is_income"
    )
    assert refused.error and refused.error.code == error_codes.MUTATION_INVALID_INPUT


@pytest.mark.parametrize("change", ["convention", "retention", "account"])
async def test_changed_sign_approval_is_rejected_and_spends_token(
    card_preview: str, change: str
) -> None:
    required = await import_confirm(preview_id=card_preview)
    assert required.error and required.error.details
    token = required.error.details["confirmation_token"]
    refused = await import_confirm(
        preview_id=card_preview,
        confirmation_token=token,
        approved_sign_convention=(
            "negative_is_expense" if change == "convention" else "negative_is_income"
        ),
        save_format=change != "retention",
        account_bindings={"@0": "new"} if change == "account" else None,
    )
    assert (
        refused.error
        and refused.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    )
    replay = await import_confirm(
        preview_id=card_preview,
        confirmation_token=token,
        approved_sign_convention="negative_is_income",
    )
    assert (
        replay.error and replay.error.code == error_codes.MUTATION_CONFIRMATION_REPLAYED
    )


async def test_import_confirm_bridge_sign_degraded_client_retries_with_opaque_token(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    proposal = _coarse_sign_error("pdf")
    applied = BridgeApplyResult(
        outcome="applied",
        import_id="imp_bridge_token",
        rows_loaded=1,
        format_name="bridge_recipe",
        expected_row_count=1,
        actual_row_count=1,
        rows_diverged=False,
        reject_reason=None,
    )
    apply = MagicMock(side_effect=[proposal, proposal, proposal, applied])
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation._active_context",
        MagicMock(return_value=None),
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation.supports_elicitation",
        MagicMock(return_value=False),
    )
    bridge_response = {"recipe": {"version": 1}, "rows": [{}]}

    required = await import_confirm(
        preview_id=preview_id,
        bridge_response=bridge_response,
    )

    assert required.error is not None
    assert required.error.details is not None
    assert required.error.details["outcome"] == "needs_decision"
    token = str(required.error.details["confirmation_token"])
    assert "bridge_response" not in required.error.details
    assert "COFFEE SHOP" not in required.to_json()
    confirmed = await import_confirm(
        preview_id=preview_id,
        bridge_response=bridge_response,
        confirmation_token=token,
        approved_sign_convention="negative_is_income",
    )

    assert confirmed.error is None
    assert confirmed.data.import_id == "imp_bridge_token"
    assert [sent_options(call)["confirm"] for call in apply.call_args_list] == [
        False,
        False,
        False,
        True,
    ]
    replayed = await import_confirm(
        preview_id=preview_id,
        bridge_response=bridge_response,
        confirmation_token=token,
        approved_sign_convention="negative_is_income",
    )
    assert replayed.error is not None
    assert replayed.error.code == "mutation_confirmation_replayed"


async def test_import_confirm_token_reconstructs_an_approved_sign_proposal(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:

    pdf = write_card_statement_pdf(tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation._active_context",
        MagicMock(return_value=None),
    )

    # The sign grant is bound to the canonical arguments, so the binding rides
    # both calls. The positional ref is stable even though the PDF's opaque document key depends on its exact bytes.
    bindings = {"@0": "new"}
    required = await import_confirm(preview_id=preview_id, account_bindings=bindings)

    assert required.error is not None
    assert required.error.details is not None
    confirmed = await import_confirm(
        preview_id=preview_id,
        confirmation_token=str(required.error.details["confirmation_token"]),
        approved_sign_convention="negative_is_income",
        account_bindings=bindings,
    )

    assert confirmed.error is None


async def test_import_confirm_bridge_token_without_reconstructed_proposal_is_mismatch(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin import error_codes

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    proposal = _coarse_sign_error("pdf")
    invalid = SimpleNamespace(
        outcome="invalid",
        import_id=None,
        rows_loaded=0,
        format_name=None,
        expected_row_count=1,
        actual_row_count=0,
        rows_diverged=True,
        reject_reason="reconciliation_failed",
        diagnosis=diagnose("reconciliation_failed"),
    )
    apply = MagicMock(side_effect=[proposal, invalid])
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation._active_context",
        MagicMock(return_value=None),
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation.supports_elicitation",
        MagicMock(return_value=False),
    )
    bridge_response = {"recipe": {"version": 1}, "rows": [{}]}
    required = await import_confirm(
        preview_id=preview_id,
        bridge_response=bridge_response,
    )
    assert required.error is not None
    assert required.error.details is not None

    retried = await import_confirm(
        preview_id=preview_id,
        bridge_response=bridge_response,
        confirmation_token=str(required.error.details["confirmation_token"]),
        approved_sign_convention="negative_is_income",
    )

    assert retried.error is not None
    assert retried.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert [sent_options(call)["confirm"] for call in apply.call_args_list] == [
        False,
        False,
    ]


async def test_import_confirm_bridge_token_is_bound_to_exact_response(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin import error_codes

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    proposal = _coarse_sign_error("pdf")
    apply = MagicMock(side_effect=[proposal, proposal, proposal])
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation._active_context",
        MagicMock(return_value=None),
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation.supports_elicitation",
        MagicMock(return_value=False),
    )
    original_response = {"recipe": {"version": 1}, "rows": [{}]}
    required = await import_confirm(
        preview_id=preview_id,
        bridge_response=original_response,
    )
    assert required.error is not None
    assert required.error.details is not None

    changed = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 2}, "rows": [{}]},
        confirmation_token=str(required.error.details["confirmation_token"]),
        approved_sign_convention="negative_is_income",
    )

    assert changed.error is not None
    assert changed.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert all(sent_options(call)["confirm"] is False for call in apply.call_args_list)
    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        import_log_count = db.execute("SELECT COUNT(*) FROM app.import_log").fetchone()
        assert import_log_count is not None and import_log_count[0] == 0


async def test_import_confirm_coarse_preserves_sign_warning(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.services.import_service import ImportResult

    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        MagicMock(
            return_value=ImportResult(
                outcome="imported",
                file_path=str(csv),
                file_type="tabular",
                transactions=1,
                import_id="imp_sign_warning",
                sign_correction_suggested=True,
            )
        ),
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    assert any(
        "Sign convention may be inverted" in action for action in response.actions
    )


async def test_import_confirm_coarse_applies_pdf_bridge_by_preview_id(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {"layout_fingerprint": {"issuer": "Example"}},
        },
    )
    applied = BridgeApplyResult(
        outcome="applied",
        import_id="imp_pdf",
        rows_loaded=2,
        format_name="example_pdf",
        expected_row_count=2,
        actual_row_count=2,
        rows_diverged=False,
        reject_reason=None,
    )
    apply = MagicMock(return_value=applied)
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 1}, "rows": [{}, {}]},
    )

    assert response.data.import_id == "imp_pdf"
    apply.assert_called_once()
    assert apply.call_args.kwargs["in_outer_txn"] is True
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        assert ImportPreviewsRepo(db).get(preview_id)["import_id"] == "imp_pdf"  # type: ignore[index]


async def test_import_confirm_coarse_keeps_pdf_preview_live_when_bridge_is_invalid(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    invalid = SimpleNamespace(
        outcome="invalid",
        import_id=None,
        rows_loaded=0,
        format_name=None,
        expected_row_count=1,
        actual_row_count=0,
        rows_diverged=True,
        reject_reason="reconciliation_failed",
        diagnosis=diagnose("reconciliation_failed"),
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        MagicMock(return_value=invalid),
    )

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 1}, "rows": [{}]},
    )

    assert response.data.status == "invalid"
    assert (response.data.outcome, response.data.row_count) == ("needs_help", 0)
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        assert ImportPreviewsRepo(db).get(preview_id)["consumed_at"] is None  # type: ignore[index]


async def test_import_confirm_invalid_bridge_flushes_observation_once_after_rollback(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    metric = MagicMock()

    def invalid_with_observation(
        _service: object,
        _path: Path,
        _response: dict[str, object],
        _request: ImportRequest,
        **kwargs: object,
    ) -> object:
        observations = kwargs["observations"]
        assert isinstance(observations, MetricObservations)
        observations.counter(
            metric,
            labels={"outcome": "invalid"},
            disposition="rollback",
        )
        return SimpleNamespace(
            outcome="invalid",
            import_id=None,
            rows_loaded=0,
            format_name=None,
            expected_row_count=1,
            actual_row_count=0,
            rows_diverged=True,
            reject_reason="reconciliation_failed",
            diagnosis=diagnose("reconciliation_failed"),
        )

    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        invalid_with_observation,
    )

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 1}, "rows": [{}]},
    )

    assert response.data.status == "invalid"
    assert (response.data.outcome, response.data.row_count) == ("needs_help", 0)
    metric.labels.assert_called_once_with(outcome="invalid")
    metric.labels.return_value.inc.assert_called_once_with()


async def test_import_confirm_late_failure_discards_success_observations(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    metric = MagicMock()

    from moneybin.services.import_service import ImportResult

    def observed_import(
        _service: object,
        path: Path,
        _request: ImportRequest,
        **kwargs: object,
    ) -> ImportResult:
        observations = kwargs["observations"]
        assert isinstance(observations, MetricObservations)
        observations.counter(metric, labels={"outcome": "accepted"})
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            transactions=1,
            import_id="imp_late_failure",
            field_mapping={
                "transaction_date": "Date",
                "description": "Description",
                "amount": "Amount",
            },
        )

    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        observed_import,
    )
    monkeypatch.setattr(
        "moneybin.repositories.import_previews_repo.ImportPreviewsRepo.record_result",
        MagicMock(side_effect=RuntimeError("late failure")),
    )

    from moneybin import error_codes

    result = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_UNCLASSIFIED_ERROR

    metric.labels.assert_not_called()


async def test_import_confirm_success_flushes_observations_exactly_once(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Reviewed Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    counter = MagicMock()
    histogram = MagicMock()

    from moneybin.services.import_service import ImportResult

    def observed_import(
        _service: object,
        path: Path,
        _request: ImportRequest,
        **kwargs: object,
    ) -> ImportResult:
        observations = kwargs["observations"]
        assert isinstance(observations, MetricObservations)
        observations.counter(counter, labels={"outcome": "accepted"})
        observations.observe(histogram, 0.25, labels={"source_type": "tabular"})
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            transactions=1,
            import_id="imp_success",
            field_mapping={
                "transaction_date": "Date",
                "description": "Description",
                "amount": "Amount",
            },
        )

    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        observed_import,
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    assert response.data.status == "complete"
    counter.labels.assert_called_once_with(outcome="accepted")
    counter.labels.return_value.inc.assert_called_once_with()
    histogram.labels.assert_called_once_with(source_type="tabular")
    histogram.labels.return_value.observe.assert_called_once_with(0.25)


async def test_import_confirm_malformed_bridge_rolls_back(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF malformed bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    events: list[str] = []
    _track_completed_rollbacks(monkeypatch, events)

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response={"rows": []},
    )

    assert response.error is not None
    assert response.error.code == "infra_invalid_input"
    assert events == ["rollback"]


async def test_import_confirm_bridge_extraction_failure_observed_after_rollback(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    from moneybin.extractors.pdf.ir import PdfDocument

    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF extraction failure fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    events: list[str] = []
    failure = _event_counter(events, "failure")
    success = MagicMock()

    from moneybin.metrics import registry

    class FailingExtractor:
        def extract(
            self,
            _path: Path,
            *,
            source_bytes: bytes | None = None,
        ) -> PdfDocument:
            del source_bytes
            raise ValueError("could not extract text from PDF")

    _track_completed_rollbacks(monkeypatch, events)
    monkeypatch.setattr(
        "moneybin.extractors.pdf.extractor.PDFExtractor",
        FailingExtractor,
    )
    monkeypatch.setattr("moneybin.services.import_service.IMPORT_ERRORS_TOTAL", failure)
    monkeypatch.setattr(registry, "IMPORT_RECORDS_TOTAL", success)

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response=_valid_bridge_response(),
    )

    assert response.error is not None
    assert response.error.code == "infra_invalid_input"
    assert events == ["rollback", "failure"]
    failure.labels.assert_called_once_with(source_type="pdf", error_type="read")
    success.labels.assert_not_called()


async def test_import_confirm_tabular_transform_failures_observed_after_rollback(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,-4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    events: list[str] = []
    transform_failure = _event_counter(events, "transform_failure")
    success = MagicMock()

    from moneybin.metrics import registry

    def fail_transform(**_kwargs: object) -> object:
        raise ValueError("bad transform")

    _track_completed_rollbacks(monkeypatch, events)
    monkeypatch.setattr(
        "moneybin.extractors.tabular.transforms.transform_dataframe",
        fail_transform,
    )
    monkeypatch.setattr(
        "moneybin.services.import_service.IMPORT_ERRORS_TOTAL",
        transform_failure,
    )
    monkeypatch.setattr(registry, "IMPORT_RECORDS_TOTAL", success)

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
    )

    assert response.error is not None
    assert response.error.code == "infra_invalid_input"
    assert events == ["rollback", "transform_failure"]
    transform_failure.labels.assert_called_once_with(
        source_type="csv",
        error_type="transform",
    )
    success.labels.assert_not_called()


async def test_import_confirm_coarse_rejects_pdf_without_confirmation_gate(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "preview",
            "channel": "pdf",
            "deterministic": True,
        },
    )

    response = await import_confirm(preview_id=preview_id)

    assert response.error is not None
    assert response.error.code == "import_preview_direct_import_required"


def _sign_payload(**overrides: Any) -> dict[str, Any]:
    """A sign-confirmation payload as confirmation_payload_dict emits one."""
    payload: dict[str, Any] = {
        "sign_evidence": ["Amount"],
        "sign_sample_rows": [],
        "sign_convention": "negative_is_income",
        "sign_prior_convention": None,
    }
    payload.update(overrides)
    return payload


def test_the_elicitation_prompt_describes_the_flip_that_will_apply() -> None:
    """A self-healed recipe must not be described with first-contact wording.

    `_sign_confirmation_message` is the last thing a human reads before a
    ledger-wide sign change. On the `sign_prior_convention` branch the flip is
    a *repair* that can un-invert; the credit-card wording describes the
    opposite of what approving does, so they would ratify the reverse.
    """
    from moneybin.mcp.tools.import_tools import (
        _sign_confirmation_message,  # pyright: ignore[reportPrivateUsage]
    )

    message = _sign_confirmation_message(
        _sign_payload(
            sign_convention="negative_is_expense",
            sign_prior_convention="negative_is_income",
        ),
        source="PDF statement",
        save_format=True,
    )

    assert "credit card" not in message.lower()
    assert "negative_is_income" in message
    assert "negative_is_expense" in message


def test_the_elicitation_prompt_keeps_card_framing_on_first_contact() -> None:
    """With no prior convention, "is this a credit card?" is the real question."""
    from moneybin.mcp.tools.import_tools import (
        _sign_confirmation_message,  # pyright: ignore[reportPrivateUsage]
    )

    message = _sign_confirmation_message(
        _sign_payload(), source="PDF statement", save_format=False
    )

    assert "credit card" in message.lower()
    assert "Approve this sign inversion?" in message


async def test_import_confirm_coarse_answers_the_pdf_account_gate(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A PDF confirm must be able to answer the account gate it just raised.

    PDF now stops before load on an unratified account identity, and
    import_confirm is the tool that surfaces that stop for a previewed PDF. If
    it also refuses account_bindings the agent is in a loop it cannot exit —
    the only escape would be abandoning the preview for import_files.
    """
    pdf = write_card_statement_pdf(tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    # An existing Chase ...1234 account, so this statement's identity is a real
    # question. Candidates are what gate: a mint with nothing to merge into
    # proceeds and is reported instead.
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        db.conn.execute(
            "INSERT INTO core.dim_accounts "  # test fixture
            "(account_id, account_name, institution_slug, last_four) "
            "VALUES (?, ?, ?, ?)",
            ["acct_twin01", "Chase Card", "chase", "1234"],
        )
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "sign_convention",
        },
    )
    monkeypatch.setattr(
        "moneybin.mcp.confirmation._active_context",
        MagicMock(return_value=None),
    )

    # 1. Learn the account key. The sign gate fires first, so this call answers
    #    nothing; it reports which account is unratified.
    sign = await import_confirm(preview_id=preview_id)
    assert sign.error is not None and sign.error.details is not None
    gated = await import_confirm(
        preview_id=preview_id,
        confirmation_token=str(sign.error.details["confirmation_token"]),
        approved_sign_convention="negative_is_income",
    )
    assert gated.data.status == "confirmation_required"
    # The envelope masks source_account_key — it is an ACCOUNT_IDENTIFIER
    # (CRITICAL) — so the key is not what an agent binds on. proposal_ref is:
    # it rides the same proposal and stays readable, which is what makes this
    # gate answerable from the response alone.
    [masked_key] = [p["source_account_key"] for p in gated.data.account_proposals]
    assert masked_key.startswith("****")
    assert [p["proposal_ref"] for p in gated.data.account_proposals] == ["@0"]
    [suggested] = [p["suggested_name"] for p in gated.data.account_proposals]
    assert suggested
    assert any("suggested_name" in a and suggested not in a for a in gated.actions)

    # 2. Re-approve with the answer in hand. The sign grant is bound to the
    #    canonical arguments, so adding a binding to the old token is a
    #    mismatch by design — the caller re-runs the gate with the binding
    #    supplied, and that token covers it.
    bindings = {"@0": "new"}
    metadata = {"@0": {"account_name": "Road Trips"}}
    resign = await import_confirm(
        preview_id=preview_id, account_bindings=bindings, account_metadata=metadata
    )
    assert resign.error is not None and resign.error.details is not None
    answered = await import_confirm(
        preview_id=preview_id,
        confirmation_token=str(resign.error.details["confirmation_token"]),
        approved_sign_convention="negative_is_income",
        account_bindings=bindings,
        account_metadata=metadata,
    )
    assert answered.error is None, answered.error
    assert answered.data.kind == "pdf_sign_applied"
    assert [a["account_name"] for a in answered.data.accounts_created] == ["Road Trips"]
    # Rows, not just a clean envelope: the binding has to survive all the way
    # into the load, which is the hop that silently dropped it.
    assert answered.data.rows_loaded > 0


async def test_import_confirm_coarse_forwards_bindings_to_the_bridge_apply(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The bridge branch forwards the binding too, not only the sign branch.

    Both PDF rungs raise the same account gate, so a binding honored on one and
    dropped on the other leaves the bridge path unanswerable.
    """
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "confirmation_required",
            "channel": "pdf",
            "reason": "low_confidence",
            "bridge_payload": {},
        },
    )
    applied = BridgeApplyResult(
        outcome="applied",
        import_id="imp_bridge_bound",
        rows_loaded=1,
        format_name="bridge_recipe",
        expected_row_count=1,
        actual_row_count=1,
        rows_diverged=False,
        reject_reason=None,
    )
    apply = MagicMock(return_value=applied)
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
        apply,
    )

    confirmed = await import_confirm(
        preview_id=preview_id,
        bridge_response={"recipe": {"version": 1}, "rows": [{}]},
        account_bindings={"chase_1234": "new"},
        account_metadata={"@0": {"account_name": "Road Trips"}},
    )

    assert confirmed.error is None, confirmed.error
    assert sent_options(apply.call_args)["account_bindings"] == {"chase_1234": "new"}
    assert sent_options(apply.call_args)["account_metadata"] == {
        "@0": {"account_name": "Road Trips"}
    }


async def test_import_confirm_coarse_rejects_new_account_for_pdf(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """``new_account`` still bottoms out in a tabular-only service argument."""
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview_id = _issue_coarse_preview(
        pdf,
        channel="pdf",
        data={
            "status": "preview",
            "channel": "pdf",
            "deterministic": True,
        },
    )

    response = await import_confirm(preview_id=preview_id, new_account="Checking")

    assert response.error is not None
    assert response.error.code == "import_account_signal_unsupported"


async def test_import_preview_coarse_keeps_ofx_on_direct_import_surface(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    ofx = tmp_path / "statement.ofx"
    ofx.write_text("OFXHEADER:100\n<OFX>")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    response = await import_preview(file_path=str(ofx))

    assert response.error is not None
    assert response.error.code == "import_preview_direct_import_required"


async def test_import_preview_coarse_mapping_override_corrects_swapped_columns(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """mapping= on import_preview overrides the auto-detected column mapping.

    The mapping-override capability lives on import_preview (Option A), not
    import_confirm — staged previews are immutable (Req 8 in
    smart-import-confirmation.md), so a mapping correction builds a fresh
    preview rather than mutating the confirm call.
    """
    csv = tmp_path / "swapped.csv"
    csv.write_text(
        "Date,Amount,Description\n"
        "2026-07-01,Coffee purchase,-4.50\n"
        "2026-07-02,Salary deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(
        file_path=str(csv),
        mapping={"amount": "Description", "description": "Amount"},
    )

    assert preview.data.mapping["amount"] == "Description"
    assert preview.data.mapping["description"] == "Amount"

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
    )
    assert confirmed.data.status == "complete"
    assert confirmed.data.rows_loaded == 2


async def test_mapping_override_to_single_amount_retires_the_split_sign_rule(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """Overriding a split layout to one amount column must move the sign rule too.

    The detector sees Debit/Credit and infers ``split_debit_credit``. Carrying
    that convention onto a single-``amount`` mapping makes ``_extract_amounts``
    take the split branch, find no debit_amount, and reject every row — the
    confirm then reports ``complete`` with ``rows_loaded: 0`` and no error,
    which is exactly the silent failure the confirm gate exists to prevent.
    """
    csv = tmp_path / "split.csv"
    csv.write_text(
        "Date,Debit,Credit,Net,Description\n"
        "2026-07-01,4.50,,-4.50,Coffee\n"
        "2026-07-02,,100.00,100.00,Salary\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    baseline = await import_preview(file_path=str(csv))
    assert baseline.data.sign_convention == "split_debit_credit"

    preview = await import_preview(file_path=str(csv), mapping={"amount": "Net"})

    assert preview.data.mapping["amount"] == "Net"
    assert "debit_amount" not in preview.data.mapping
    assert preview.data.sign_convention != "split_debit_credit"
    # A dropped destination must not keep advertising samples.
    assert "debit_amount" not in preview.data.sample_values
    assert "credit_amount" not in preview.data.sample_values

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
    )
    assert confirmed.data.status == "complete"
    assert confirmed.data.rows_loaded == 2


async def test_headerless_excel_previews_and_confirms_cleanly(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A headerless Excel file must preview and confirm like CSV/Parquet (MB-449).

    Excel used to always consume row 0 as the header with no headerless
    detection, forcing a structural red flag on every first-contact preview
    that no mapping override could clear (`import_preview` never threads an
    explicit skip_rows, so auto-detection is the only path this MCP surface
    ever takes). Excel now shares `_classify_header_rows` with CSV/Parquet:
    the file previews with no red flag and both transactions load on confirm.
    """
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    # No header row — every row is a real transaction (date + amount).
    ws.append(["2026-07-01", -4.50, "Coffee"])
    ws.append(["2026-07-02", 100.00, "Salary"])
    xlsx = tmp_path / "headerless.xlsx"
    wb.save(xlsx)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(xlsx))

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
    )
    assert confirmed.data.status == "complete"
    assert confirmed.data.rows_loaded == 2


async def test_import_preview_coarse_rejects_invalid_mapping_override(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """An override naming a nonexistent source column raises, not silently drops."""
    csv = tmp_path / "basic.csv"
    csv.write_text("Date,Amount,Description\n2026-07-01,-4.50,Coffee\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    response = await import_preview(
        file_path=str(csv),
        mapping={"description": "NoSuchColumn"},
    )

    assert response.error is not None
    assert response.error.code == "import_preview_mapping_invalid"
    assert "NoSuchColumn" in response.error.message


async def test_import_preview_coarse_rejects_an_unknown_destination_field(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A misspelled destination is refused, not merged as a new field.

    The sibling case covers an unknown *source* column; a typo on the left of
    the pair is the failure an agent is likelier to author.
    """
    csv = tmp_path / "basic.csv"
    csv.write_text("Date,Amount,Description\n2026-07-01,-4.50,Coffee\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    response = await import_preview(
        file_path=str(csv),
        mapping={"descrption": "Description"},
    )

    assert response.error is not None
    assert response.error.code == "import_preview_mapping_invalid"
    assert "descrption" in response.error.message


async def test_import_preview_confirm_status_coarse_workflow(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    csv = tmp_path / "statement.csv"
    csv.write_text(
        "Date,Description,Amount\n2026-07-01,Coffee,-4.50\n2026-07-02,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    assert any(
        f"preview_id='{preview.data.preview_id}'" in action
        for action in preview.actions
    )
    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
        account_bindings={"checking": "new"},
    )
    status = await import_status(
        sections=["imports"],
        import_id=confirmed.data.import_id,
    )

    assert confirmed.data.status == "complete"
    assert status.data.sections[0].records[0]["status"] == "complete"


async def test_import_confirm_coarse_surfaces_account_confirmation_instead_of_crashing(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A bare single-account CSV surfaces account_confirmation, not a crash.

    Regression test for the crash reported live: import_preview tells
    the caller to call import_confirm(preview_id=...), but a bare
    single-account file (no account_name/account_id, no account-identifying
    column) used to raise an unhandled ImportConfirmationRequiredError
    instead of surfacing the account_confirmation proposal.
    """
    from moneybin.privacy.payloads.imports import ImportConfirmRequiredPayload

    csv = tmp_path / "statement.csv"
    csv.write_text(
        "Date,Description,Amount\n2026-07-01,Coffee,-4.50\n2026-07-02,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    confirmed = await import_confirm(preview_id=preview.data.preview_id)

    assert confirmed.error is None
    data = confirmed.data
    assert isinstance(data, ImportConfirmRequiredPayload)
    assert data.status == "confirmation_required"
    assert data.reason == "account_confirmation"
    assert data.account_proposals
    # import_confirm is dynamic_classification=True, so the decorator does not
    # redact for it. source_account_key is ACCOUNT_IDENTIFIER (CRITICAL) — a
    # raw-dict envelope shipped it verbatim.
    key = data.account_proposals[0].get("source_account_key", "")
    assert key.startswith("****"), key
    assert confirmed.classes_returned is not None
    assert "account_identifier" in confirmed.classes_returned


async def test_import_confirm_coarse_gates_low_confidence_reviewed_plan(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A low-confidence preview must not silently succeed with 0 rows at confirm.

    Regression test: the reviewed_plan confirm path never checked confidence
    tier at all. import_preview persists a plan with confidence='low',
    but import_confirm loaded it unconditionally — the transform step
    then dropped every row it couldn't parse, "succeeding" with rows_loaded=0
    and no error (spec Requirement 4: low is never auto-acceptable).
    """
    from moneybin.privacy.payloads.imports import ImportConfirmRequiredPayload

    csv = tmp_path / "notes.csv"
    csv.write_text(
        "Notes,Reference\n"
        "Some transaction narrative text here,REF001\n"
        "Another narrative description entry,REF002\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    assert preview.data.confidence == "low"

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    assert confirmed.error is None
    data = confirmed.data
    assert isinstance(data, ImportConfirmRequiredPayload)
    assert data.status == "confirmation_required"
    assert data.reason == "unknown_layout"
    # The recovery hint tells the agent to send mapping={dest: source_column},
    # so between the proposal and the unmapped list the envelope must name
    # every column in the file — otherwise the agent has nothing to fill in.
    named = set(data.proposed_mapping.values()) | set(data.unmapped_columns)
    assert named == {"Notes", "Reference"}
    assert data.samples, "samples must show what each mapped column contains"


async def test_refusing_an_unreadable_date_reports_the_tier_the_preview_showed(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A medium plan refused for its date column stays medium in the refusal.

    Regression: the refusal hardcoded tier="low" and a low Confidence. An
    undetected date format alone scores 0.75 (medium), so the confirm response
    contradicted the preview the agent was holding and dropped a medium failure
    into the low calibration bucket the confidence bands are tuned from.
    """
    from moneybin.privacy.payloads.imports import ImportConfirmRequiredPayload

    csv = tmp_path / "unreadable_dates.csv"
    csv.write_text(
        "Date,Description,Amount\n"
        "not-a-date,Coffee,-4.50\n"
        "also-not-a-date,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    assert preview.data.confidence == "medium", preview.data.confidence

    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    data = confirmed.data
    assert isinstance(data, ImportConfirmRequiredPayload)
    # A mapped date column whose values nothing parsed — distinct from the
    # generic unknown layout, because a mapping retry alone may not recover it.
    assert data.reason == "unreadable_date"
    assert data.tier == "medium", data.tier


async def test_confirm_refusal_names_both_recoveries_for_an_unreadable_date(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The confirm-side actions must not send the agent on a mapping loop.

    Only `account_confirmation` was special-cased, so an unreadable date fell
    into the generic "build a corrected preview via mapping=" hint. That is a
    dead end for the half of this reason where the column is already right:
    the corrected preview restages the same unconfirmable plan.
    """
    csv = tmp_path / "unreadable_dates.csv"
    csv.write_text(
        "Date,Description,Amount\n"
        "not-a-date,Coffee,-4.50\n"
        "also-not-a-date,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    hint = " ".join(confirmed.actions)
    assert "mapping={'transaction_date'" in hint, hint
    assert "date_format='<strptime>'" in hint, hint
    # The generic hint's dead-end phrasing must not be what the agent reads.
    assert "'<dest_field>'" not in hint, hint


def _two_sheet_workbook(tmp_path: Path) -> Path:
    import openpyxl

    wb = openpyxl.Workbook()
    big = wb.active
    assert big is not None
    big.title = "Everyday"
    big.append(["Date", "Description", "Amount"])
    for day in range(1, 6):
        big.append([f"2026-01-0{day}", f"Everyday {day}", "-1.00"])
    small = wb.create_sheet("Savings")
    small.append(["Date", "Description", "Amount"])
    small.append(["2026-02-01", "Savings one", "-20.00"])
    small.append(["2026-02-02", "Savings two", "-30.00"])
    path = tmp_path / "two_sheets.xlsx"
    wb.save(path)
    return path


def _stored_rows() -> list[tuple[Any, ...]]:
    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        return db.execute(
            "SELECT transaction_date, description, amount "
            "FROM raw.tabular_transactions ORDER BY transaction_date"
        ).fetchall()


async def test_the_chosen_sheet_is_the_one_imported(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = str(_two_sheet_workbook(tmp_path))

    default = await import_preview(file_path=path)
    assert (default.data.sheet, default.data.other_sheets) == ("Everyday", ["Savings"])
    assert any("sheet=<name>" in action for action in default.actions)

    chosen = await import_preview(file_path=path, sheet="Savings")
    assert (chosen.data.sheet, chosen.data.other_sheets) == ("Savings", ["Everyday"])
    assert chosen.data.rows_read == 2
    confirmed = await import_confirm(
        preview_id=chosen.data.preview_id,
        account_bindings={"@0": "new"},
        refresh=False,
    )

    assert confirmed.data.kind == "tabular_complete", confirmed.data
    assert [row[1] for row in _stored_rows()] == ["Savings one", "Savings two"]


async def test_the_chosen_date_and_number_formats_are_the_ones_imported(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Every value reads either way, so only the caller's choice settles it."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = tmp_path / "ambiguous.csv"
    path.write_text(
        "Date,Description,Amount\n03/04/2026,Coffee,-1.234\n05/04/2026,Tea,-2.345\n"
    )

    preview = await import_preview(
        file_path=str(path), date_format="%d/%m/%Y", number_format="european"
    )
    assert preview.data.date_format == "%d/%m/%Y"
    assert preview.data.number_format == "european"
    assert (preview.data.sheet, preview.data.other_sheets) == (None, [])
    confirmed = await import_confirm(
        preview_id=preview.data.preview_id,
        account_bindings={"@0": "new"},
        refresh=False,
    )

    assert confirmed.data.kind == "tabular_complete", confirmed.data
    assert _stored_rows() == [
        (date(2026, 4, 3), "Coffee", Decimal("-1234.00")),
        (date(2026, 4, 5), "Tea", Decimal("-2345.00")),
    ]


async def test_a_date_format_that_reads_nothing_asks_for_another(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = str(_two_sheet_workbook(tmp_path))

    preview = await import_preview(
        file_path=path, sheet="Savings", date_format="%d/%m/%Y"
    )

    hint = " ".join(preview.actions)
    assert "import_confirm(" not in hint, hint
    assert "sheet='Savings', date_format='<strptime>'" in hint, hint


async def test_an_unknown_sheet_is_refused(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    response = await import_preview(
        file_path=str(_two_sheet_workbook(tmp_path)), sheet="Missing"
    )
    assert response.error is not None
    assert "No sheet named 'Missing'" in response.error.message


@pytest.mark.parametrize(
    "option", [{"sheet": "A"}, {"date_format": "%d"}, {"number_format": "us"}]
)
async def test_a_pdf_preview_refuses_spreadsheet_options(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch, option: dict[str, Any]
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    path = tmp_path / "statement.pdf"
    path.write_bytes(b"%PDF-1.4")
    response = await import_preview(file_path=str(path), **option)
    assert response.error is not None
    assert response.error.code == "import_preview_channel_conflict"


async def test_recovery_calls_repeat_the_options_already_given(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Dropping the sheet would silently send the retry to another one."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    import openpyxl

    wb = openpyxl.load_workbook(_two_sheet_workbook(tmp_path))
    for cell in ("A2", "A3"):
        wb["Savings"][cell] = "not-a-date"
    path = tmp_path / "unreadable.xlsx"
    wb.save(path)

    preview = await import_preview(
        file_path=str(path),
        sheet="Savings",
        number_format="us",
        mapping={"description": "Description"},
    )
    confirmed = await import_confirm(
        preview_id=preview.data.preview_id, new_account="Checking"
    )

    for actions in (preview.actions, confirmed.actions):
        calls = [action for action in actions if "import_preview(file_path" in action]
        assert len(calls) == 2, actions
        for call in calls:
            assert "'description': 'Description'" in call
            assert "sheet='Savings'" in call
            assert "number_format='us'" in call


@pytest.mark.parametrize("unreadable_date", [False, True])
@pytest.mark.parametrize("omit_status", [False, True])
async def test_confirm_recovery_retains_optional_omissions(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    unreadable_date: bool,
    omit_status: bool,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "confirm-recovery.csv"
    csv.write_text(
        "Date,Description,Amount,State\nnot-a-date,Coffee,-4.50,WA\n"
        if unreadable_date
        else "Notes,Reference,Unmapped,State\nCoffee,-4.50,2026-01-01,WA\n"
    )
    preview = await import_preview(
        file_path=str(csv), omit_fields=["status"] if omit_status else None
    )
    from moneybin.database import get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    with get_database(read_only=True) as db:
        stored = ImportPreviewsRepo(db).get(preview.data.preview_id)
        assert stored is not None
        assert stored["snapshot_json"].get("omit_fields") == (
            ["status"] if omit_status else None
        )
    confirmed = await import_confirm(
        preview_id=preview.data.preview_id, new_account="Checking"
    )
    hint = " ".join(confirmed.actions)
    assert ("omit_fields=['status']" in hint) is omit_status, hint
    import ast
    import re

    command = re.search(r"import_preview\((.*?)\)", hint)
    assert command is not None
    call = ast.parse("import_preview(" + command.group(1) + ")", mode="eval").body
    assert isinstance(call, ast.Call)
    arguments: dict[str, Any] = {}
    for keyword in call.keywords:
        assert keyword.arg is not None
        arguments[keyword.arg] = ast.literal_eval(keyword.value)
    arguments["mapping"] = (
        {"transaction_date": "Date"}
        if unreadable_date
        else {
            "transaction_date": "Unmapped",
            "amount": "Reference",
            "description": "Notes",
        }
    )
    retried = await import_preview(**arguments)
    assert retried.error is None
    assert ("status" not in retried.data.mapping) is omit_status


@pytest.mark.parametrize("unreadable_date", [False, True])
async def test_preview_recovery_retains_optional_omissions(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    unreadable_date: bool,
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    csv = tmp_path / "recovery.csv"
    csv.write_text(
        "Date,Description,Amount,State\nnot-a-date,Coffee,-4.50,WA\n"
        if unreadable_date
        else "Notes,Reference,Unmapped,State\nCoffee,-4.50,2026-01-01,WA\n"
    )
    preview = await import_preview(file_path=str(csv), omit_fields=["status"])
    hint = " ".join(preview.actions)
    assert "omit_fields=['status']" in hint, hint

    # Follow the executable MCP restaging call with an actual source column.
    import ast
    import re

    command = re.search(r"import_preview\((.*?)\)", hint)
    assert command is not None
    call = ast.parse("import_preview(" + command.group(1) + ")", mode="eval").body
    assert isinstance(call, ast.Call)
    arguments: dict[str, Any] = {}
    for keyword in call.keywords:
        assert keyword.arg is not None
        arguments[keyword.arg] = ast.literal_eval(keyword.value)
    arguments["mapping"] = (
        {"transaction_date": "Date"}
        if unreadable_date
        else {
            "transaction_date": "Unmapped",
            "amount": "Reference",
            "description": "Notes",
        }
    )
    retried = await import_preview(**arguments)
    assert retried.error is None
    assert "status" not in retried.data.mapping


async def test_preview_keeps_the_correction_hint_for_an_unconfirmable_plan(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The preview_id rewrite must not discard the correction hint.

    Regression: the final ImportTabularPreviewCoarsePayload branch rebuilt
    actions[] unconditionally so it could name the real preview_id, overwriting
    the correction hint with "Use import_confirm(preview_id=...)" — the one call
    confirm is guaranteed to refuse for this plan. The agent burned a round trip
    plus a full re-parse to be told what the preview already knew.
    """
    csv = tmp_path / "notes.csv"
    csv.write_text(
        "Notes,Reference\n"
        "Some transaction narrative text here,REF001\n"
        "Another narrative description entry,REF002\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))

    assert preview.data.confidence == "low"
    hint = " ".join(preview.actions)
    assert "import_preview(" in hint, hint
    assert "mapping=" in hint, hint
    assert "import_confirm(" not in hint, hint


async def test_override_keeps_the_detector_tier_when_the_date_is_unreadable(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A ratified override must not claim `high` while the dates stay unreadable.

    An override answers a column question; it cannot make detect_date_format
    read the date column's values. The plan is exactly as unconfirmable as the
    baseline, and this same envelope says so in actions[] — reporting `high`
    beside that hint hands the agent two contradictory confidence signals for
    one plan.
    """
    csv = tmp_path / "unreadable-date.csv"
    csv.write_text(
        "Date,Description,Amount,Memo\n"
        "not-a-date,Coffee,-4.50,Latte\n"
        "also-not-a-date,Deposit,100.00,Payroll\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    baseline = await import_preview(file_path=str(csv))
    assert baseline.data.date_format is None

    preview = await import_preview(
        file_path=str(csv),
        mapping={"description": "Memo"},
    )

    assert preview.data.mapping["description"] == "Memo"
    assert preview.data.date_format is None
    assert preview.data.confidence != "high"
    assert preview.data.confidence == baseline.data.confidence
    hint = " ".join(preview.actions)
    assert "No date could be read" in hint, hint


async def test_unreadable_date_hint_names_a_recovery_that_can_change_the_format(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A mapping= retry cannot change date_format, so it must not be the only hint.

    When the date column is already mapped correctly but carries a real format
    the detector has no candidate for (%Y%m%d), every mapping= retry restages
    the same unconfirmable preview. Naming the format is what works.
    """
    csv = tmp_path / "compact-dates.csv"
    csv.write_text(
        "Date,Description,Amount\n20260105,Coffee,-4.50\n20260212,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))

    assert preview.data.date_format is None
    hint = " ".join(preview.actions)
    assert "date_format='<strptime>'" in hint, hint
    # Confirming the staged preview cannot change its date format.
    assert "import_confirm(" not in hint, hint

    named = await import_preview(file_path=str(csv), date_format="%Y%m%d")
    assert named.data.date_format == "%Y%m%d"
    assert "import_confirm(" in " ".join(named.actions)


async def test_headerless_excel_hint_carries_no_structural_warning(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """A correctly-detected headerless Excel sheet gets no red-flag hint (MB-449).

    Before this fix, a headerless Excel sheet always tripped the structural
    red flag on first contact, and the hint it earned named no real recovery
    ("fix the header row" for a file that already has none). Detection now
    matches CSV/Parquet, so this same fixture previews with no red flag and
    carries no such hint.
    """
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    # No header row — every row is a real transaction (date + amount).
    ws.append(["2026-07-01", -4.50, "Coffee"])
    ws.append(["2026-07-02", 100.00, "Salary"])
    xlsx = tmp_path / "headerless.xlsx"
    wb.save(xlsx)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(xlsx))

    hint = " ".join(preview.actions)
    assert "header row" not in hint, hint


async def test_account_confirmation_hint_never_names_the_raw_source_key(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """actions[] is not redacted, so it must not carry ACCOUNT_IDENTIFIER.

    Regression: the hint interpolated account_bindings={<raw source key>: ...}
    built from the unredacted outcome. _import_dynamic_envelope calls
    redact_typed on `data` only, so the native OFX/Plaid key shipped verbatim in
    prose beside its own masked copy in data.account_proposals[].
    """
    from moneybin.privacy.payloads.imports import ImportConfirmRequiredPayload

    csv = tmp_path / "statement.csv"
    csv.write_text(
        "Date,Description,Amount\n2026-07-01,Coffee,-4.50\n2026-07-02,Deposit,100.00\n"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    preview = await import_preview(file_path=str(csv))
    confirmed = await import_confirm(preview_id=preview.data.preview_id)

    data = confirmed.data
    assert isinstance(data, ImportConfirmRequiredPayload)
    assert data.reason == "account_confirmation"
    joined = " ".join(confirmed.actions)
    # The old hint embedded a literal dict keyed by the raw source key. A
    # bindings literal is not itself the leak — what it is keyed by is. Every
    # one in this prose must open on a positional ref, which discloses nothing
    # beyond how many accounts a file the caller already holds contains.
    for fragment in joined.split("account_bindings={")[1:]:
        assert fragment.startswith(("'@", '"@')), joined
    masked = data.account_proposals[0].get("source_account_key", "")
    last_four = masked.removeprefix("****")
    assert last_four, f"fixture gave no maskable key: {masked!r}"
    assert last_four not in joined, joined


async def test_import_status_coarse_defaults_to_all_sections(
    mcp_db: object,
) -> None:
    response = await import_status()

    assert [section.kind for section in response.data.sections] == [
        "imports",
        "formats",
        "inbox",
    ]


async def test_import_status_coarse_normalizes_selected_section_order(
    mcp_db: object,
) -> None:
    response = await import_status(
        sections=["inbox", "imports", "formats"],
    )

    assert [section.kind for section in response.data.sections] == [
        "imports",
        "formats",
        "inbox",
    ]


@pytest.mark.parametrize(
    ("sections", "import_id", "limit", "cursor", "code"),
    [
        ([], None, 100, None, "import_sections_required"),
        (
            ["imports", "imports"],
            None,
            100,
            None,
            "import_sections_duplicate",
        ),
        (
            ["imports", "formats"],
            "imp_1",
            100,
            None,
            "import_id_not_allowed",
        ),
        (None, "imp_1", 100, None, "import_id_not_allowed"),
        (
            ["formats"],
            None,
            10,
            None,
            "import_pagination_not_allowed",
        ),
        (
            ["inbox"],
            None,
            100,
            "opaque",
            "import_pagination_not_allowed",
        ),
    ],
)
async def test_import_status_coarse_rejects_incompatible_arguments(
    sections: list[str] | None,
    import_id: str | None,
    limit: int,
    cursor: str | None,
    code: str,
) -> None:
    response = await import_status(  # type: ignore[arg-type]
        sections=sections,
        import_id=import_id,
        limit=limit,
        cursor=cursor,
    )

    assert response.error is not None
    assert response.error.code == code


async def test_import_status_coarse_paginates_exactly_with_total_order(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        for import_id in ("imp_a", "imp_b", "imp_c"):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [
                    import_id,
                    f"/home/test/imports/{import_id}.csv",
                    "2099-01-01 00:00:00+00:00",
                ],
            )

    first = await import_status(sections=["imports"], limit=2)
    first_section = first.data.sections[0]
    assert [row["import_id"] for row in first_section.records] == [
        "imp_c",
        "imp_b",
    ]
    assert first.summary.total_count == 3
    assert first.summary.returned_count == 2
    assert first.summary.has_more is True
    assert first.next_cursor is not None
    assert any(
        "sections=['imports']" in action
        and "limit=2" in action
        and first.next_cursor in action
        for action in first.actions
    )

    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.import_log (
                import_id, source_file, source_type, source_origin,
                account_names, status, started_at
            ) VALUES (
                'imp_new', '/tmp/new.csv', 'csv', 'test', '[]', 'complete',
                '2100-01-01 00:00:00+00:00'
            )
            """
        )

    second = await import_status(
        sections=["imports"],
        limit=2,
        cursor=first.next_cursor,
    )
    assert [row["import_id"] for row in second.data.sections[0].records] == ["imp_a"]
    assert second.summary.total_count == 3
    assert second.summary.returned_count == 1
    assert second.summary.has_more is False

    wrong_filter = await import_status(
        sections=["imports", "formats"],
        limit=2,
        cursor=first.next_cursor,
    )
    assert wrong_filter.error is not None
    assert wrong_filter.error.code == "import_cursor_invalid"


async def test_import_status_mixed_cursor_carries_full_initial_total(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database
    from moneybin.protocol.pagination import decode_keyset_cursor

    with get_database(read_only=False) as db:
        for import_id in ("imp_a", "imp_b"):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (
                    ?, ?, 'csv', 'test', '[]', 'complete',
                    '2099-01-01 00:00:00+00:00'
                )
                """,
                [import_id, f"/home/test/imports/{import_id}.csv"],
            )

    first = await import_status(
        sections=["imports", "formats"],
        limit=1,
    )
    assert first.next_cursor is not None
    position = decode_keyset_cursor(
        first.next_cursor,
        namespace="import_status.imports",
        scope={
            "import_id": None,
            "sections": ["imports", "formats"],
            "temporal_contract": 2,
        },
    )

    assert first.summary.total_count > 2
    assert position.total == first.summary.total_count
    assert position.snapshot[2] == 2
    assert position.after[2] == 2


async def test_import_status_coarse_allows_multiple_canonical_prepends(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        for import_id, started_at in (
            ("imp_a", "2099-01-01 00:00:00+00:00"),
            ("imp_b", "2099-02-01 00:00:00+00:00"),
            ("imp_c", "2099-03-01 00:00:00+00:00"),
        ):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [import_id, f"/home/test/imports/{import_id}.csv", started_at],
            )

    first = await import_status(sections=["imports"], limit=1)
    assert [row["import_id"] for row in first.data.sections[0].records] == ["imp_c"]
    assert first.next_cursor is not None

    with get_database(read_only=False) as db:
        for import_id, started_at in (
            ("imp_new_1", "2100-01-01 00:00:00+00:00"),
            ("imp_new_2", "2100-02-01 00:00:00+00:00"),
        ):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [import_id, f"/home/test/imports/{import_id}.csv", started_at],
            )

    second = await import_status(
        sections=["imports"],
        limit=1,
        cursor=first.next_cursor,
    )
    assert [row["import_id"] for row in second.data.sections[0].records] == ["imp_b"]
    assert second.next_cursor is not None

    third = await import_status(
        sections=["imports"],
        limit=1,
        cursor=second.next_cursor,
    )
    assert [row["import_id"] for row in third.data.sections[0].records] == ["imp_a"]
    assert third.next_cursor is None


async def test_import_status_coarse_allows_prepends_tied_with_snapshot_head(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        for import_id in ("imp_a", "imp_b", "imp_c"):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [
                    import_id,
                    f"/home/test/imports/{import_id}.csv",
                    "2099-01-01 00:00:00+00:00",
                ],
            )

    first = await import_status(sections=["imports"], limit=1)
    assert [row["import_id"] for row in first.data.sections[0].records] == ["imp_c"]
    assert first.next_cursor is not None

    with get_database(read_only=False) as db:
        for import_id in ("imp_y", "imp_z"):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [
                    import_id,
                    f"/home/test/imports/{import_id}.csv",
                    "2099-01-01 00:00:00+00:00",
                ],
            )

    second = await import_status(
        sections=["imports"],
        limit=2,
        cursor=first.next_cursor,
    )
    assert [row["import_id"] for row in second.data.sections[0].records] == [
        "imp_b",
        "imp_a",
    ]
    assert second.next_cursor is None


async def test_import_status_coarse_survives_removal_and_prepend_without_skipping(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        for import_id, started_at in (
            ("imp_a", "2099-01-01 00:00:00+00:00"),
            ("imp_b", "2099-02-01 00:00:00+00:00"),
            ("imp_c", "2099-03-01 00:00:00+00:00"),
        ):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [import_id, f"/home/test/imports/{import_id}.csv", started_at],
            )

    first = await import_status(sections=["imports"], limit=1)
    assert first.next_cursor is not None

    with get_database(read_only=False) as db:
        db.execute("DELETE FROM app.import_log WHERE import_id = 'imp_c'")
        db.execute(
            """
            INSERT INTO app.import_log (
                import_id, source_file, source_type, source_origin,
                account_names, status, started_at
            ) VALUES (
                'imp_new', '/tmp/imp_new.csv', 'csv', 'test', '[]', 'complete',
                '2100-01-01 00:00:00+00:00'
            )
            """
        )

    response = await import_status(
        sections=["imports"],
        limit=1,
        cursor=first.next_cursor,
    )
    assert [row["import_id"] for row in response.data.sections[0].records] == ["imp_b"]
    assert response.summary.total_count == 3
    assert response.next_cursor is not None


async def test_import_status_coarse_survives_unserved_row_removal_without_duplication(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        for import_id in ("imp_a", "imp_b", "imp_c"):
            db.execute(
                """
                INSERT INTO app.import_log (
                    import_id, source_file, source_type, source_origin,
                    account_names, status, started_at
                ) VALUES (?, ?, 'csv', 'test', '[]', 'complete', ?)
                """,
                [
                    import_id,
                    f"/home/test/imports/{import_id}.csv",
                    "2099-01-01 00:00:00+00:00",
                ],
            )

    first = await import_status(sections=["imports"], limit=1)
    assert first.next_cursor is not None

    with get_database(read_only=False) as db:
        db.execute("DELETE FROM app.import_log WHERE import_id = 'imp_b'")

    response = await import_status(
        sections=["imports"],
        limit=2,
        cursor=first.next_cursor,
    )
    assert [row["import_id"] for row in response.data.sections[0].records] == ["imp_a"]
    assert response.summary.total_count == 3
    assert response.next_cursor is None


async def test_import_status_coarse_rejects_invalid_key_types_before_data_access(
    mcp_db: object,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from moneybin.protocol.pagination import encode_keyset_cursor

    invalid_cursor = encode_keyset_cursor(
        namespace="import_status.imports",
        scope={"import_id": None, "sections": ["imports"], "temporal_contract": 2},
        snapshot=(123, "imp_b", 2),
        after=(123, "imp_b", 2),
        total=2,
    )
    accessed = False

    def fail_if_accessed(*args: object, **kwargs: object) -> object:
        nonlocal accessed
        accessed = True
        raise AssertionError("data access must follow cursor validation")

    monkeypatch.setattr(
        "moneybin.repositories.import_log_repo.ImportLogRepo.get_import_history_page",
        fail_if_accessed,
    )

    response = await import_status(sections=["imports"], limit=1, cursor=invalid_cursor)
    assert response.error is not None
    assert response.error.code == "import_cursor_invalid"
    assert accessed is False


async def test_import_status_coarse_import_id_returns_one_exact_record(
    mcp_db: object,
) -> None:
    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.import_log (
                import_id, source_file, source_type, source_origin,
                account_names, status
            ) VALUES ('imp_exact', '/tmp/exact.csv', 'csv', 'test', '[]', 'complete')
            """
        )

    response = await import_status(
        sections=["imports"],
        import_id="imp_exact",
    )

    assert response.summary.total_count == 1
    assert response.summary.returned_count == 1
    assert response.data.sections[0].records[0]["import_id"] == "imp_exact"


def test_valid_path_within_home_returns_resolved_path(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Paths inside the user's home directory resolve and are returned."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    target = tmp_path / "statements" / "bank.csv"
    target.parent.mkdir(parents=True)
    target.touch()

    assert _validate_file_path(str(target)) == target


def test_path_outside_home_raises_user_error(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Absolute paths outside the home directory are rejected."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")

    with pytest.raises(UserError) as excinfo:
        _validate_file_path("/etc/passwd")

    assert excinfo.value.code == "import_invalid_file_path"


def test_symlink_escaping_home_raises_user_error(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """Symlinks inside home that resolve outside home are rejected."""
    home = tmp_path / "home"
    home.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    target = outside / "secret.csv"
    target.touch()
    link = home / "link.csv"
    link.symlink_to(target)

    monkeypatch.setattr(Path, "home", lambda: home)

    with pytest.raises(UserError) as excinfo:
        _validate_file_path(str(link))

    assert excinfo.value.code == "import_invalid_file_path"


def test_bridge_confirm_action_names_the_preview_id_workflow() -> None:
    """The bridge hint ratifies a staged preview, never a raw file path.

    A path-keyed confirm signature no longer exists; suggesting one sends the
    agent at a call that cannot be made.
    """
    hint = _bridge_confirm_action(payload_ref="bridge_payload")

    assert "import_confirm(preview_id=..., bridge_response=" in hint
    assert "file_path=" not in hint
    # Consent replaced the transparency notice; the hint states the redaction scope.
    assert "transparency_notice" not in hint
    assert "consented" in hint
    assert "routing numbers and SSNs MoneyBin identified" in hint


# ---------------------------------------------------------------------------
# Helpers shared by the new test classes
# ---------------------------------------------------------------------------


def _make_confidence(
    score: float = 0.4,
    tier: str = "medium",
    flagged: tuple[str, ...] = (),
    missing_required: tuple[str, ...] = (),
) -> Confidence:
    return Confidence(
        score=score,
        tier=tier,  # type: ignore[arg-type]
        flagged=flagged,
        missing_required=missing_required,
    )


def _make_confirmation_error(
    *,
    tier: str = "medium",
    score: float = 0.4,
    field_mapping: dict[str, str] | None = None,
    flagged: tuple[str, ...] = (),
    missing_required: tuple[str, ...] = (),
    reason: str = "unknown_layout",
    account_proposals: list[dict[str, object]] | None = None,
    channel: str = "tabular",
) -> ImportConfirmationRequiredError:
    proposed = ProposedMapping(
        field_mapping=field_mapping or {"transaction_date": "Date", "amount": "Amount"},
        sample_values={"Date": ["2024-01-01"], "Amount": ["-50.00"]},
        unmapped_columns=("Notes",),
    )
    outcome = ConfirmationRequired(
        channel=channel,  # type: ignore[arg-type]
        confidence=_make_confidence(
            score=score, tier=tier, flagged=flagged, missing_required=missing_required
        ),
        proposed=proposed,
        reason=reason,  # type: ignore[arg-type]
        samples={"Date": ["2024-01-01"], "Amount": ["-50.00"]},
        account_proposals=account_proposals or [],  # type: ignore[arg-type]
    )
    return ImportConfirmationRequiredError(outcome)


@contextmanager
def _fake_database(**_kw: object):  # type: ignore[misc]
    yield MagicMock()


# ---------------------------------------------------------------------------
# TestImportFilesConfirmationRequired
# ---------------------------------------------------------------------------


class TestImportFilesConfirmationRequired:
    """import_files emits confirmation_required envelope on unknown layouts."""

    async def test_unknown_layout_returns_confirmation_required_envelope(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """import_files returns confirmation_required when service raises the error."""
        csv_file = tmp_path / "statements" / "unknown.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        error = _make_confirmation_error(tier="medium", score=0.4)
        mock_service = MagicMock()
        mock_service.import_file.side_effect = error

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        # Uniform shape: single-file confirmation_required is one entry in
        # data.files[] (mirrors the multi-file path) — callers branch on
        # data.files[i].status, not on payload shape.
        data = result.data
        from moneybin.privacy.payloads.imports import ImportFilesPayload

        assert isinstance(data, ImportFilesPayload)
        assert len(data.files) == 1
        row = data.files[0]
        assert row.status == "confirmation_required"
        payload = row.confirmation_payload
        assert payload is not None
        assert payload.get("channel") == "tabular"
        assert payload.get("tier") == "medium"
        assert "score" in payload
        # The tier comes from the payload type, which can carry account proposals.
        assert result.summary.sensitivity == "critical"

    async def test_ofx_account_gate_names_the_tool_that_can_answer_it(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """An OFX account gate must not route the agent to a tool that refuses OFX.

        ``import_preview`` raises IMPORT_PREVIEW_DIRECT_IMPORT_REQUIRED on
        .ofx/.qfx/.qbo, and so does ``import_confirm``. The account gate carries
        no ``error_message``, so the unconditional preview hint was the ONLY
        action the envelope had — the agent's every route refused the file and
        the one parameter that answers the gate, ``account_bindings``, was never
        named. That is the loop ``import_files``' own single-file guard exists to
        prevent, arriving through the hints instead of through a dropped answer.
        """
        ofx_file = tmp_path / "statements" / "statement.ofx"
        ofx_file.parent.mkdir(parents=True)
        ofx_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )
        mock_service = MagicMock()
        mock_service.import_file.side_effect = _make_confirmation_error(
            channel="ofx",
            reason="account_confirmation",
            tier="high",
            score=1.0,
            account_proposals=[
                {
                    "source_account_key": "1111",
                    "proposal_ref": "@0",
                    "proposed_account_id": "prev01",
                    "is_new": True,
                    "adopted_via": None,
                    "requires_confirm": True,
                    "candidates": [],
                }
            ],
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(ofx_file)])

        actions = " ".join(result.actions)
        assert "import_preview" not in actions
        assert "account_bindings" in actions
        # Bind by the positional referent: source_account_key is CRITICAL and is
        # masked out of `data`, so it can never be echoed in prose.
        assert "@0" in actions
        assert "1111" not in actions

    async def test_account_bindings_reach_the_service(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """import_files carries the gate answer through to the service.

        OFX and PDF have no staged preview, so import_confirm cannot take their
        account confirmation — it requires a preview_id, refuses channel "ofx"
        outright, and rejects account_bindings for PDF. import_files is
        therefore the answer path for both, and the parameter has to reach
        ImportService or the agent's answer is silently dropped.
        """
        ofx_file = tmp_path / "statements" / "statement.ofx"
        ofx_file.parent.mkdir(parents=True)
        ofx_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )
        mock_service = MagicMock()
        mock_service.import_file.return_value = ImportResult(
            file_path=str(ofx_file), file_type="ofx", transactions=2
        )
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            await import_files(
                paths=[str(ofx_file)],
                refresh=False,
                account_bindings={"1111": "new"},
            )
        assert sent_options(mock_service.import_file.call_args)["account_bindings"] == {
            "1111": "new"
        }

    async def test_account_bindings_refused_for_a_multi_path_batch(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A source key is unambiguous only within one file — refuse, don't drop.

        Flat answers have no path. Silently ignoring them would hand the
        agent the same account_confirmation back on every retry.
        """
        first = tmp_path / "statements" / "a.ofx"
        first.parent.mkdir(parents=True)
        first.touch()
        second = tmp_path / "statements" / "b.ofx"
        second.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)

        result = await import_files(
            paths=[str(first), str(second)],
            account_bindings={"1111": "new"},
        )
        assert result.error is not None
        assert "single path" in result.error.message

    async def test_confirmation_actions_route_through_the_staged_preview(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A pending file is corrected via import_preview, never a path-keyed confirm.

        import_confirm takes a preview_id only. A hint naming file_path=,
        accept=, or mapping= on the confirm call sends the agent at a signature
        that does not exist.
        """
        csv_file = tmp_path / "statements" / "unknown.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        error = _make_confirmation_error()
        mock_service = MagicMock()
        mock_service.import_file.side_effect = error

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        joined = " ".join(result.actions or [])
        assert f"import_preview(file_path='{csv_file}')" in joined
        assert "import_confirm(file_path=" not in joined
        assert "accept=True" not in joined

    async def test_import_files_coarse_forwards_account_bindings(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The registered tool must accept the account answer, not just the builder.

        ``import_files`` is what the MCP surface registers as
        ``import_files``; the inner ``import_files`` is an unregistered builder.
        A parameter added only to the builder is invisible to every caller and
        absent from the published schema, so an agent that hits an account gate
        on the one tool that raises it has no way to answer.
        """
        csv_file = tmp_path / "statements" / "txns.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        mock_service = MagicMock()
        mock_service.import_file.return_value = ImportResult(
            file_path=str(csv_file), file_type="csv", transactions=2
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            await import_files(
                paths=[str(csv_file)],
                account_bindings={"checking": "new"},
                account_metadata={"checking": {"account_name": "Road Trips"}},
            )

        assert sent_options(mock_service.import_file.call_args)["account_bindings"] == {
            "checking": "new"
        }
        assert sent_options(mock_service.import_file.call_args)["account_metadata"] == {
            "checking": {"account_name": "Road Trips"}
        }

    async def test_import_files_coarse_names_the_account_it_created(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The agent gets the mint as data plus the two ways to correct it.

        A first-contact mint no longer raises a gate, so this row is the only
        place an agent learns an account came into existence. Prose in
        ``actions`` would not survive an agent that branches on the payload, and
        the row alone would not tell it what to do if the account is wrong.
        """
        from moneybin.services.import_service import CreatedAccount

        csv_file = tmp_path / "statements" / "txns.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        mock_service = MagicMock()
        mock_service.import_file.return_value = ImportResult(
            file_path=str(csv_file),
            file_type="csv",
            transactions=2,
            accounts_created=(
                CreatedAccount(
                    account_id="acct00000001",
                    account_name="WF Checking",
                    currency_code="USD",
                ),
            ),
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        assert result.data.files[0].accounts_created == [
            {
                "account_id": "acct00000001",
                "account_name": "WF Checking",
                "currency_code": "USD",
            }
        ]
        joined = " ".join(result.actions or [])
        assert "accounts_set" in joined
        assert "identity_links_decide" in joined

    async def test_the_created_account_action_names_a_merge_the_agent_can_run(
        self,
    ) -> None:
        """Every step of the merge recovery is a tool the agent can call.

        The first version of this action said the merge was "CLI-only today"
        and sent the agent to a terminal for the one correction it could have
        made itself. The mistake was reading ``accounts_links_run`` — then
        unregistered, and registered since — as the only way to propose a
        merge: ``refresh_run(steps=["identity"])`` calls the same
        ``AccountLinksService.run()``, and ``reviews`` +
        ``identity_links_decide`` finish the loop.

        Asserted against the live registry rather than a literal, because the
        claim is about which tools a client can reach, not about the sentence.
        """
        from moneybin.mcp.surface import STANDARD_TOOL_NAMES
        from moneybin.mcp.tools.import_tools import (
            accounts_created_action,  # pyright: ignore[reportPrivateUsage]
        )

        action = accounts_created_action(1)

        assert action is not None
        for tool in ("refresh_run", "reviews", "identity_links_decide"):
            assert tool in action
            assert tool in STANDARD_TOOL_NAMES
        # No CLI escape hatch: naming one here is what the bug looked like.
        assert "moneybin " not in action

    async def test_the_created_account_action_names_the_no_signal_fallback(
        self,
    ) -> None:
        """The sweep it points at cannot find every duplicate an import makes.

        ``refresh_run(steps=["identity"])`` proposes only what a signal reaches
        — same institution and last four, a fuzzy name, a reissue. A duplicate
        that shares none of those is exactly what the user notices and the
        sweep does not, and an agent following this action alone reaches an
        empty review queue and stops. The named-pair form of
        ``accounts_links_run`` is the recovery, so the action has to say so
        before the agent concludes there is nothing to merge.

        The parameter name is read off the live tool rather than written as a
        literal: the claim is that the action names a call the agent can
        actually make.
        """
        import inspect

        from moneybin.mcp.surface import STANDARD_TOOL_NAMES
        from moneybin.mcp.tools.accounts import accounts_links_run
        from moneybin.mcp.tools.import_tools import (
            accounts_created_action,  # pyright: ignore[reportPrivateUsage]
        )

        action = accounts_created_action(1)

        assert action is not None
        assert "accounts_links_run" in action
        assert "accounts_links_run" in STANDARD_TOOL_NAMES
        pair_params = inspect.signature(inspect.unwrap(accounts_links_run)).parameters
        for param in ("account", "candidate_account"):
            assert param in pair_params
            assert param in action

    async def test_the_registered_inbox_tool_keeps_the_minted_account_hint(
        self, monkeypatch: MonkeyPatch
    ) -> None:
        """The registered tool is the coarse one, so it is the one that must say it.

        ``import_inbox_sync`` builds the mint hint, but generic clients never
        call it — ``import_inbox_sync`` is what the standard registry
        exposes, and it rebuilt ``actions`` from scratch. So an agent draining
        the inbox received ``accounts_created`` in the payload with no
        instruction to report or correct the account, while every other import
        surface carries one. An unattended drain is where an unannounced
        account is *least* likely to be noticed.

        The hint is recomputed from the response's own ``processed`` rows
        through the same helper the narrow tool uses, rather than string-matched
        out of ``actions`` — the wrapper deliberately drops the narrow tool's
        other hints, and a filter would have to know which sentence to keep.
        """
        from moneybin.mcp.tools.import_tools import import_inbox_sync

        sync_result = SimpleNamespace(
            processed=[
                {
                    "filename": "statement.csv",
                    "transactions": 2,
                    "accounts_created": [
                        {"account_id": "acct_new01", "account_name": "Checking"}
                    ],
                }
            ],
            failed=[],
            explanations={},
            pending=[
                {
                    "filename": "statement.ofx",
                    "reason": "account_confirmation",
                    "channel": "ofx",
                    "tier": "high",
                }
            ],
            stops={
                "statement.ofx": InboxStop(
                    Path("pending/statement.ofx"),
                    import_stop("account_confirmation", channel="ofx"),
                    ImportRequest(),
                )
            },
            skipped=[],
            ignored=[],
            transforms_applied=True,
            transforms_duration_seconds=0.1,
            transforms_error=None,
            transfers_retired=0,
            refresh_steps=None,
        )
        service = MagicMock()
        service.sync.return_value = sync_result

        def _fake_inbox_service(**_kw: object) -> MagicMock:
            return service

        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.InboxService", _fake_inbox_service
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.get_database", _fake_database
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox._uncategorized_count", lambda: 0
        )

        result = await import_inbox_sync(refresh=False)

        actions = " ".join(result.actions or [])
        assert "created 1 new account" in actions, result.actions
        # The recovery for a file the drain parked in pending/. `import_status`
        # cannot substitute: it enumerates inbox/, not pending/, and offers no
        # way to answer a proposal — so dropping this strands the agent on the
        # one outcome that needs it, and invites a re-import of the pending path
        # that never archives.
        assert "--account-binding" in actions, result.actions
        # The wrapper's own staged-import hint is not lost to the merge.
        assert "import_status" in actions, result.actions
        # ...and the hint that named a tool nobody registered is gone from the
        # narrow tool entirely, rather than being filtered out here.
        assert "transactions.search" not in actions, result.actions

    async def test_import_files_that_created_nothing_hints_nothing(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The re-import case is the common one — it must not carry the hint.

        An ``actions`` entry about correcting a new account, emitted on every
        import, trains the agent to ignore it on the one import that means it.
        """
        csv_file = tmp_path / "statements" / "txns.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        mock_service = MagicMock()
        mock_service.import_file.return_value = ImportResult(
            file_path=str(csv_file), file_type="csv", transactions=2
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        assert result.data.files[0].accounts_created == []
        assert "created 1 new account" not in " ".join(result.actions or [])

    async def test_import_files_builds_no_confirm_hint_of_its_own(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The unregistered builder must not mint a path-keyed confirm hint.

        ``import_confirm`` takes a preview id, so the file is previewed first.
        """
        from moneybin.mcp.tools.import_tools import import_files

        csv_file = tmp_path / "statements" / "unknown.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        mock_service = MagicMock()
        mock_service.import_file.side_effect = _make_confirmation_error()
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        joined = " ".join(result.actions or [])
        assert "import_confirm(file_path=" not in joined
        assert "import_preview(" in joined
        assert "accept=True" not in joined
        assert "account_bindings=" not in joined
        assert "mapping={" not in joined

    async def test_low_tier_envelope_includes_missing_required(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """Envelope data includes missing_required when detector flags them."""
        csv_file = tmp_path / "statements" / "low.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        error = _make_confirmation_error(
            tier="low",
            score=0.15,
            missing_required=("description",),
        )
        mock_service = MagicMock()
        mock_service.import_file.side_effect = error

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(csv_file)])

        from moneybin.privacy.payloads.imports import ImportFilesPayload

        data = result.data
        assert isinstance(data, ImportFilesPayload)
        payload = data.files[0].confirmation_payload
        assert payload is not None
        assert "description" in payload["missing_required"]  # type: ignore[operator]

    async def test_actor_kind_agent_passed_to_service(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """import_files passes actor_kind='agent' to ImportService.import_file."""
        csv_file = tmp_path / "statements" / "test.csv"
        csv_file.parent.mkdir(parents=True)
        csv_file.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        mock_service = MagicMock()
        # Simulate a successful import (no confirmation required) to see the call kwargs
        from moneybin.services.import_service import ImportResult

        mock_service.import_file.return_value = ImportResult(
            file_path=str(csv_file),
            file_type="tabular",
            transactions=5,
            import_id="abc123",
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            await import_files(paths=[str(csv_file)])

        mock_service.import_file.assert_called_once()
        _args, kwargs = mock_service.import_file.call_args
        assert kwargs.get("actor_kind") == "agent"

    async def test_sign_override_replay_reaches_the_agent(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A replayed `--sign` override must be visible on the MCP surface too.

        The agent is the user's only narrator here: the saved override disarms the
        credit-card detector for this format, so the row carries the fact and
        actions[] tells the agent to say so. MCP has no `sign` parameter — the hint
        must point at the CLI flag that can change it.
        """
        pdf = tmp_path / "statements" / "card.pdf"
        pdf.parent.mkdir(parents=True)
        pdf.touch()

        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database",
            _fake_database,
        )

        from moneybin.services.import_service import ImportResult

        mock_service = MagicMock()
        mock_service.import_file.return_value = ImportResult(
            file_path=str(pdf),
            file_type="pdf",
            transactions=2,
            import_id="abc123",
            sign_override_replayed=True,
        )

        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(pdf)])

        from moneybin.privacy.payloads.imports import ImportFilesPayload

        data = result.data
        assert isinstance(data, ImportFilesPayload)
        assert data.files[0].sign_override_replayed is True
        joined = " ".join(result.actions or [])
        assert "saved" in joined and "--sign" in joined


# ---------------------------------------------------------------------------
# PDF bridge wire-in: import_files escalation, import_preview, import_confirm
# ---------------------------------------------------------------------------


def _bridge_error(reason: str = "unknown_layout") -> ImportConfirmationRequiredError:
    """A confirmation error whose proposal is a PDF BridgePayload."""
    payload = BridgePayload(
        payload={
            "source_file": "chase.pdf",
            "document_text": (
                "Chase Bank\nDate Description Amount\n05/01 COFFEE SHOP -12.34"
            ),
            "tables_preview": [
                {
                    "page": 1,
                    "header": ["Date", "Description", "Amount"],
                    "rows": [["05/01", "COFFEE SHOP", "-12.34"]],
                }
            ],
            "fingerprint": {"issuer": "chase", "headers": ["Date"], "page_bucket": "1"},
            "request_kind": "propose_recipe",
            "saved_recipe_for_re_derive": None,
        }
    )
    outcome = ConfirmationRequired(
        channel="pdf",
        confidence=_make_confidence(score=0.4, tier="low"),
        proposed=payload,
        reason=reason,  # type: ignore[arg-type]
    )
    return ImportConfirmationRequiredError(outcome)


def _consent_gated_bridge(pdf: Path) -> Any:
    """pdf_preview stub: content-free without consent, the bridge payload with it."""
    from moneybin.services.import_confirmation import AIAssistanceRequired

    def _preview(*_args: object, **kwargs: object) -> None:
        if kwargs.get("disclosure_consent") is not None:
            raise _bridge_error()
        raise ImportConfirmationRequiredError(
            ConfirmationRequired(
                channel="pdf",
                confidence=_make_confidence(score=0.4, tier="low"),
                proposed=AIAssistanceRequired(
                    file_path=str(pdf),
                    file_sha256="0" * 64,
                    decision_reason="low_confidence",
                    request_kind="propose_recipe",
                ),
                reason="ai_assistance_required",
            )
        )

    return _preview


def _sign_error() -> ImportConfirmationRequiredError:
    """A confirmation error whose proposal is a PDF SignConventionProposal."""
    from moneybin.services.import_confirmation import SignConventionProposal

    outcome = ConfirmationRequired(
        channel="pdf",
        confidence=_make_confidence(score=0.75, tier="medium"),
        proposed=SignConventionProposal(
            sign_convention="negative_is_income",
            evidence=("minimum payment", "credit limit"),
            sample_rows=[
                {
                    "description": "COFFEE SHOP",
                    "as_printed": "150.00",
                    "as_recorded": "-150.00",
                }
            ],
        ),
        reason="sign_convention",
        error_message="This looks like a credit-card statement.",
    )
    return ImportConfirmationRequiredError(outcome)


class TestImportFilesPdfBridge:
    """import_files surfaces the bridge payload when a PDF escalates."""

    async def test_pdf_escalation_returns_bridge_payload(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        pdf = tmp_path / "statements" / "chase.pdf"
        pdf.parent.mkdir(parents=True)
        pdf.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_file.side_effect = _bridge_error()
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(pdf)])

        from moneybin.privacy.payloads.imports import ImportFilesPayload

        data = result.data
        assert isinstance(data, ImportFilesPayload)
        row = data.files[0]
        assert row.status == "confirmation_required"
        payload = row.confirmation_payload
        assert payload is not None
        assert payload.get("channel") == "pdf"
        bridge = payload.get("bridge_payload")
        assert isinstance(bridge, dict)
        assert bridge.get("request_kind") == "propose_recipe"
        assert "transparency_notice" not in bridge
        assert bridge.get("document_text") == (
            "Chase Bank\nDate Description Amount\n05/01 COFFEE SHOP -12.34"
        )
        assert bridge.get("tables_preview") == [
            {
                "page": 1,
                "header": ["Date", "Description", "Amount"],
                "rows": [["05/01", "COFFEE SHOP", "-12.34"]],
            }
        ]

    async def test_pdf_escalation_routes_through_the_staged_preview(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A bridge escalation sends the agent to import_preview, not a raw confirm.

        The bridge_response ratification needs a preview_id, so the hint that
        names bridge_response belongs on the preview envelope
        (_bridge_confirm_action); import_files only opens the workflow.
        """
        pdf = tmp_path / "statements" / "chase.pdf"
        pdf.parent.mkdir(parents=True)
        pdf.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_file.side_effect = _bridge_error()
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(pdf)])

        joined = " ".join(result.actions)
        assert f"import_preview(file_path='{pdf}')" in joined
        # No dead confirm signature, and no tabular mapping hint on a PDF.
        assert "import_confirm(file_path=" not in joined
        assert "mapping={" not in joined


class TestImportFilesPdfSign:
    """import_files surfaces the credit-card sign confirmation with CLI recovery."""

    async def test_card_statement_action_directs_to_cli_not_import_confirm(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A card through the import path gets the honest terminal recovery.

        The service raises a sign_convention confirmation (exactly what a real
        card statement produces — see test_import_pdf_transactions). MCP cannot
        ratify a sign inversion in place yet, so the actions[] must point at the
        CLI, not at the broken Task 6 hints (`import_confirm(sign=...)` /
        `import_confirm(accept=True)`) that cannot ratify a sign flip.
        """
        pdf = tmp_path / "statements" / "chase_card.pdf"
        pdf.parent.mkdir(parents=True)
        pdf.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_file.side_effect = _sign_error()
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(pdf)])

        from moneybin.privacy.payloads.imports import ImportFilesPayload

        data = result.data
        assert isinstance(data, ImportFilesPayload)
        row = data.files[0]
        assert row.status == "confirmation_required"
        payload = row.confirmation_payload
        assert payload is not None
        assert payload.get("reason") == "sign_convention"
        assert payload.get("sign_convention") == "negative_is_income"

        actions = " ".join(result.actions)
        # The in-MCP human gate leads; the terminal CLI stays as the fallback,
        # both branches named.
        assert "import_confirm(preview_id=...)" in actions
        assert "moneybin import confirm" in actions
        assert "--accept" in actions
        assert "--sign negative_is_expense" in actions
        # Dead ends must stay gone: import_confirm has no sign= or file_path=
        # parameter, and a sign confirmation is NOT a bridge, so no hint may leak.
        assert "sign='negative_is_expense'" not in actions
        assert "import_confirm(file_path=" not in actions
        assert "bridge_response" not in actions
        # A sign proposal is not a validation failure — no misleading prefix.
        assert "Validation failed" not in actions


@pytest.mark.parametrize(
    ("content", "has_header"),
    [
        ("Date,Amount,Description\n2026-01-01,42.50,Coffee\n", True),
        (
            '"04/16/2026","150.00","*","","RECURRING TRANSFER FROM ACME"\n'
            '"04/15/2026","-150.00","*","","RECURRING TRANSFER TO ACME"\n',
            False,
        ),
    ],
)
async def test_preview_says_whether_a_row_was_consumed_as_the_header(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    content: str,
    has_header: bool,
) -> None:
    """Without this a first transaction read as a header disappears unnoticed."""
    from moneybin.privacy.payloads.imports import ImportTabularPreviewCoarsePayload

    csv_file = tmp_path / "basic.csv"
    csv_file.write_text(content)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)

    data = (await import_preview(file_path=str(csv_file))).data

    assert isinstance(data, ImportTabularPreviewCoarsePayload)
    assert data.has_header is has_header
    assert data.skip_rows == 0
    assert data.rows_in_file == 2


async def test_pdf_text_released_without_consent_fails_closed(
    mcp_db: object, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """A BridgePayload raised without consent is never forwarded."""
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF bridge fixture")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    service = MagicMock()
    service.pdf_preview.side_effect = _bridge_error()

    with patch("moneybin.services.import_service.ImportService", return_value=service):
        response = await import_preview(file_path=str(pdf))

    assert response.error is not None
    assert "COFFEE" not in response.to_json()


# ---------------------------------------------------------------------------
# Per-file failure detail: classified message + code, and total-failure status
# ---------------------------------------------------------------------------


class TestImportFilesFailureDetail:
    """A failed file reports WHY it failed, and a total failure isn't 'ok'."""

    @staticmethod
    def _locked_csv(tmp_path: Path, name: str = "locked.csv") -> Path:
        target = tmp_path / name
        target.write_text("date,amount\n2026-01-01,1.00\n")
        target.chmod(0o000)
        return target

    async def test_failure_carries_classified_message_and_code(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A failed file reports WHY, not just the exception class name."""
        target = self._locked_csv(tmp_path)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )
        try:
            envelope = await import_files(paths=[str(target)])
        finally:
            target.chmod(0o644)

        entry = envelope.data.files[0]
        assert entry.status == "failed"
        assert entry.error_code == error_codes.INFRA_PERMISSION_DENIED
        assert entry.error != "PermissionError"
        assert entry.error is not None
        assert "chmod" in entry.error or "permission" in entry.error.lower()

    async def test_failure_carries_actionable_hint(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The classified hint reaches the agent — the fix, not just the code."""
        target = self._locked_csv(tmp_path)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )
        try:
            envelope = await import_files(paths=[str(target)])
        finally:
            target.chmod(0o644)

        entry = envelope.data.files[0]
        assert entry.hint is not None
        assert "chmod" in entry.hint
        # The batch-level error carries it too, so an agent reading only the
        # envelope's error still gets the recovery step.
        assert envelope.error is not None
        assert envelope.error.hint == entry.hint

    async def test_unclassified_failure_carries_no_hint(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """No classification means no advice — never invent one from str(e)."""
        target = tmp_path / "boom.csv"
        target.write_text("x")
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        with patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=RuntimeError("account 1234567890 balance $50"),
        ):
            envelope = await import_files(paths=[str(target)])

        entry = envelope.data.files[0]
        assert entry.hint is None
        assert envelope.error is not None
        assert envelope.error.hint is None
        # The unclassified batch falls back to the domain code, per spec.
        assert envelope.error.code == error_codes.IMPORT_PARSE_ERROR
        assert "1234567890" not in str(envelope.to_dict())

    async def test_all_failed_names_count_and_keeps_distinct_codes(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """Two files, two causes: the batch counts, the rows keep their own."""
        locked = self._locked_csv(tmp_path)
        missing = tmp_path / "nope.csv"  # never created — FileNotFoundError
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )
        try:
            envelope = await import_files(
                paths=[str(locked), str(missing)], refresh=False
            )
        finally:
            locked.chmod(0o644)

        assert envelope.to_dict()["status"] == "error"
        assert envelope.error is not None
        # Names the count rather than hoisting one file's cause over both.
        assert "all 2 file(s)" in envelope.error.message
        by_path = {f.path: f for f in envelope.data.files}
        locked_row = by_path[str(locked)]
        missing_row = by_path[str(missing)]
        assert locked_row.error_code == error_codes.INFRA_PERMISSION_DENIED
        assert missing_row.error_code == error_codes.INFRA_FILE_NOT_FOUND
        # Each row keeps its own advice: the mode denial is fixable, the
        # missing file has no recovery step to offer.
        assert locked_row.hint is not None
        assert "chmod" in locked_row.hint
        assert missing_row.hint is None

    async def test_unclassified_failure_keeps_class_name_only(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """Unclassified exceptions stay opaque on purpose — str(e) may embed PII."""
        target = tmp_path / "boom.csv"
        target.write_text("x")
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        with patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=RuntimeError("account 1234567890 balance $50"),
        ):
            envelope = await import_files(paths=[str(target)])

        entry = envelope.data.files[0]
        assert entry.error == "RuntimeError"
        assert entry.error_code is None
        assert "1234567890" not in str(envelope.to_dict())

    async def test_reports_error_status_when_no_file_succeeds(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """Zero successes is a failure, not an 'ok' envelope with sad contents."""
        target = self._locked_csv(tmp_path)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )
        try:
            envelope = await import_files(paths=[str(target)])
        finally:
            target.chmod(0o644)

        assert envelope.to_dict()["status"] == "error"
        assert envelope.error is not None
        assert envelope.error.code == error_codes.INFRA_PERMISSION_DENIED

    async def test_partial_success_stays_ok(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """One bad file among good ones is partial success, not total failure."""
        good = tmp_path / "good.csv"
        good.write_text("date,amount\n2026-01-01,1.00\n")
        bad = self._locked_csv(tmp_path)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        def _one(path: Path, _request: ImportRequest, **_kw: object) -> ImportResult:
            # The locked file raises the real OS error the batch loop sees;
            # only the *successful* half is stubbed, so the failure path
            # under test stays genuine.
            if Path(path) == bad:
                raise PermissionError(13, "Permission denied", str(bad))
            return ImportResult(
                file_path=str(path), file_type="tabular", outcome="imported"
            )

        try:
            with patch(
                "moneybin.services.import_service.ImportService._import_one",
                side_effect=_one,
            ):
                envelope = await import_files(
                    paths=[str(good), str(bad)], refresh=False
                )
        finally:
            bad.chmod(0o644)

        assert envelope.to_dict()["status"] == "ok"
        statuses = {f.status for f in envelope.data.files}
        assert statuses == {"imported", "failed"}
        # The service's own batch loop — not the MCP single-file path — built
        # this failure row, so assert its content, not just its status.
        failed_row = next(f for f in envelope.data.files if f.status == "failed")
        assert failed_row.error_code == error_codes.INFRA_PERMISSION_DENIED
        assert failed_row.error is not None
        assert failed_row.error != "PermissionError"
        assert "Permission denied" in failed_row.error
        assert failed_row.hint is not None
        assert "chmod" in failed_row.hint
        # Partial success stays a success envelope — no batch-level error.
        assert envelope.error is None


@pytest.mark.unit
class TestEmbeddedRefreshRecoveryActions:
    """The refresh an import runs on the user's behalf owes its own remedies."""

    async def test_import_files_offers_the_embedded_refresh_its_retries(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A crashed step inside the import must name the re-run that fixes it.

        The payload fields alone are not the remedy on this surface: MCP has no
        stderr warning to carry one the way the CLI's ``warn_refresh_steps``
        does, so without a recovery action the crash reaches the agent as a
        string with nothing executable beside it.
        """
        from moneybin.mcp.tools.import_tools import import_files
        from moneybin.services.import_service import BatchImportResult, PerFileResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome, StageOutcome

        first = tmp_path / "a.csv"
        second = tmp_path / "b.csv"
        for path in (first, second):
            path.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(path),
                    status="imported",
                    source_type="csv",
                    rows_loaded=1,
                )
                for path in (first, second)
            ],
            transforms_applied=True,
            transforms_duration_seconds=0.1,
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(
                stages=(
                    StageOutcome(
                        step="categorize", ran=True, error="categorizer blew up"
                    ),
                    StageOutcome(step="rates", ran=True, error="rates blew up"),
                ),
            ),
        )
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(first), str(second)])

        steps = [
            action.arguments.get("steps")
            for action in cast(list[RecoveryAction], result.recovery_actions or [])
        ]
        assert ["categorize"] in steps
        assert ["rates"] in steps
        # The matcher did not crash, so nothing must offer to re-run it.
        assert ["match"] not in steps

    async def test_import_files_withholds_retries_when_the_apply_failed(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """A step that crashed beside a failed apply is the symptom, not the blocker.

        ``refresh_run`` has always suppressed this. The embedded surfaces hold the
        apply outcome in ``transforms_error`` rather than in
        ``RefreshStepOutcome``, so nothing about the step data itself tells the
        shared builder to stay quiet — the caller has to say so.
        """
        from moneybin.mcp.tools.import_tools import import_files
        from moneybin.services.import_service import BatchImportResult, PerFileResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome, StageOutcome

        # Two paths, matching the sibling test above: a single path routes
        # through a different envelope that never reaches the batch payload, so
        # a one-file fixture here asserts nothing about the retries.
        first = tmp_path / "a.csv"
        second = tmp_path / "b.csv"
        for path in (first, second):
            path.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(path),
                    status="imported",
                    source_type="csv",
                    rows_loaded=1,
                )
                for path in (first, second)
            ],
            transforms_applied=False,
            transforms_duration_seconds=0.1,
            transforms_error="sqlmesh apply blew up",
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(
                stages=(
                    StageOutcome(step="match", ran=True, error="matcher blew up"),
                    StageOutcome(
                        step="categorize", ran=True, error="categorizer blew up"
                    ),
                ),
            ),
        )
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(first), str(second)])

        match_stage = next(
            (row for row in result.data.stages if row.step == "match"), None
        )
        assert match_stage is not None and match_stage.error == "matcher blew up", (
            "guard: the fixture must reach the batch payload, or the assertion "
            "below passes on an envelope that never saw the crashed step"
        )
        assert not result.recovery_actions, (
            "the failed apply is the blocker; step retries would run against the "
            "same broken warehouse"
        )

    async def test_import_files_names_the_manual_remedy_for_an_unpublished_pair(
        self, tmp_path: Path, monkeypatch: MonkeyPatch
    ) -> None:
        """The gap a retry cannot close still owes the agent a next step."""
        from moneybin.mcp.tools.import_tools import import_files
        from moneybin.services.import_service import BatchImportResult, PerFileResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome

        first = tmp_path / "a.csv"
        second = tmp_path / "b.csv"
        for path in (first, second):
            path.touch()
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.get_database", _fake_database
        )

        mock_service = MagicMock()
        mock_service.import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(path),
                    status="imported",
                    source_type="csv",
                    rows_loaded=1,
                )
                for path in (first, second)
            ],
            transforms_applied=True,
            transforms_duration_seconds=0.1,
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(rate_pairs_unsupported=("XBT/USD",)),
        )
        with patch(
            "moneybin.services.import_service.ImportService",
            return_value=mock_service,
        ):
            result = await import_files(paths=[str(first), str(second)])

        assert result.data.rate_pairs_unsupported == ["XBT/USD"], (
            "guard: the fixture must reach the batch payload"
        )
        assert any("fx set" in action for action in result.actions)
        assert not result.recovery_actions, "the futile retry stays withheld"

    async def test_inbox_drain_withholds_retries_when_the_apply_failed(
        self, monkeypatch: MonkeyPatch
    ) -> None:
        """Same suppression on the unattended surface."""
        from moneybin.mcp.tools.import_inbox import import_inbox_sync
        from moneybin.services.inbox_service import InboxSyncResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome, StageOutcome

        service = MagicMock()
        service.sync.return_value = InboxSyncResult(
            processed=[],
            failed=[],
            pending=[],
            skipped=[],
            ignored=[],
            transforms_applied=False,
            transforms_duration_seconds=0.1,
            transforms_error="sqlmesh apply blew up",
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(
                stages=(StageOutcome(step="match", ran=True, error="matcher blew up"),)
            ),
        )

        def _fake_inbox_service(**_kw: object) -> MagicMock:
            return service

        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.InboxService", _fake_inbox_service
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.get_database", _fake_database
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox._uncategorized_count", lambda: 0
        )

        result = await import_inbox_sync(refresh=True)

        assert not result.recovery_actions

    async def test_inbox_drain_names_the_manual_remedy_for_an_unpublished_pair(
        self, monkeypatch: MonkeyPatch
    ) -> None:
        """Same gap, same remedy, on the surface nobody is watching."""
        from moneybin.mcp.tools.import_inbox import import_inbox_sync
        from moneybin.services.inbox_service import InboxSyncResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome

        service = MagicMock()
        service.sync.return_value = InboxSyncResult(
            processed=[],
            failed=[],
            pending=[],
            skipped=[],
            ignored=[],
            transforms_applied=True,
            transforms_duration_seconds=0.1,
            transforms_error=None,
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(rate_pairs_unsupported=("XBT/USD",)),
        )

        def _fake_inbox_service(**_kw: object) -> MagicMock:
            return service

        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.InboxService", _fake_inbox_service
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.get_database", _fake_database
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox._uncategorized_count", lambda: 0
        )

        result = await import_inbox_sync(refresh=True)

        assert any("fx set" in action for action in result.actions)
        assert not result.recovery_actions, "the futile retry stays withheld"

    async def test_inbox_drain_offers_the_embedded_refresh_its_retries(
        self, monkeypatch: MonkeyPatch
    ) -> None:
        """Same contract on the unattended surface, where nobody is watching."""
        from moneybin.mcp.tools.import_inbox import import_inbox_sync
        from moneybin.services.inbox_service import InboxSyncResult
        from moneybin.services.refresh_outcome import RefreshStepOutcome, StageOutcome

        service = MagicMock()
        service.sync.return_value = InboxSyncResult(
            processed=[],
            failed=[],
            pending=[],
            skipped=[],
            ignored=[],
            transforms_applied=True,
            transforms_duration_seconds=0.1,
            transforms_error=None,
            transfers_retired=0,
            refresh_steps=RefreshStepOutcome(
                stages=(
                    StageOutcome(step="match", ran=True, error="matcher blew up"),
                    StageOutcome(step="rates", ran=True),
                )
            ),
        )

        def _fake_inbox_service(**_kw: object) -> MagicMock:
            return service

        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.InboxService", _fake_inbox_service
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox.get_database", _fake_database
        )
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_inbox._uncategorized_count", lambda: 0
        )

        result = await import_inbox_sync(refresh=True)

        steps = [
            action.arguments.get("steps")
            for action in cast(list[RecoveryAction], result.recovery_actions or [])
        ]
        assert ["match"] in steps


async def test_import_files_surfaces_the_assumed_sign_with_revert_first(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """An agent gets the guessed sign as data plus the recovery, revert first.

    The service now records an ambiguous sign on the result instead of
    logging a WARNING, so this row and action are the only signal an agent
    has that expenses may have loaded as income. Reverting comes before
    re-importing because the import has committed: rows without source ids
    would double-load and rows with source ids would keep the wrong sign.
    """
    csv_file = tmp_path / "statements" / "txns.csv"
    csv_file.parent.mkdir(parents=True)
    csv_file.touch()
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr("moneybin.mcp.tools.import_tools.get_database", _fake_database)
    mock_service = MagicMock()
    mock_service.import_file.return_value = ImportResult(
        file_path=str(csv_file),
        file_type="csv",
        transactions=2,
        import_id="imp_assumed",
        sign_assumed="negative_is_expense",
    )

    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=mock_service,
    ):
        result = await import_files(paths=[str(csv_file)])

    assert result.data.files[0].sign_assumed == "negative_is_expense"
    joined = " ".join(result.actions or [])
    assert "Sign convention assumed: negative_is_expense" in joined
    assert "import_revert(import_id='imp_assumed')" in joined
    assert "--sign negative_is_income" in joined
    assert joined.index("import_revert") < joined.index("--sign negative_is_income")


async def test_import_files_carries_no_assumed_sign_when_it_was_never_guessed(
    tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    csv_file = tmp_path / "statements" / "txns.csv"
    csv_file.parent.mkdir(parents=True)
    csv_file.touch()
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr("moneybin.mcp.tools.import_tools.get_database", _fake_database)
    mock_service = MagicMock()
    mock_service.import_file.return_value = ImportResult(
        file_path=str(csv_file), file_type="csv", transactions=2, import_id="imp_plain"
    )

    with patch(
        "moneybin.services.import_service.ImportService",
        return_value=mock_service,
    ):
        result = await import_files(paths=[str(csv_file)])

    assert result.data.files[0].sign_assumed is None
    assert not any("Sign convention assumed" in a for a in result.actions or [])


async def test_import_confirm_coarse_surfaces_the_assumed_sign(
    mcp_db: object,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> None:
    """The confirm path has the same blind spot as import_files; same action."""
    csv = tmp_path / "statement.csv"
    csv.write_text("Date,Description,Amount\n2026-07-01,Coffee,4.50\n")
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    preview = await import_preview(file_path=str(csv))
    monkeypatch.setattr(
        "moneybin.services.import_service.ImportService.import_file",
        MagicMock(
            return_value=ImportResult(
                file_path=str(csv),
                file_type="tabular",
                transactions=1,
                outcome="imported",
                import_id="imp_assumed",
                sign_assumed="negative_is_expense",
            )
        ),
    )

    response = await import_confirm(
        preview_id=preview.data.preview_id,
        new_account="Checking",
    )

    joined = " ".join(response.actions or [])
    assert "Sign convention assumed: negative_is_expense" in joined
    assert "import_revert(import_id='imp_assumed')" in joined


async def test_batch_asks_one_sign_question_for_one_card_layout(
    mcp_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """One actions[] block per question, stating how many files wait on it."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    paths: list[str] = []
    for name in ("a", "b", "c"):
        directory = tmp_path / name
        directory.mkdir()
        paths.append(str(write_card_statement_pdf(directory).resolve()))

    response = await import_files(paths=paths, refresh=False)

    waiting = [
        (row.confirmation_payload or {"files_waiting": 0}).get("files_waiting")
        for row in response.data.files
    ]
    assert waiting == [3, 3, 3]
    text = "\n".join(response.actions)
    assert text.count("3 files are waiting on this same question") == 1
    assert "Then import the others again" in text
    assert text.count("--sign negative_is_expense") == 1
    assert text.count("import_preview(") == 1


def _use_inbox(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    settings = make_inbox_settings(tmp_path)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setattr("moneybin.config.get_settings", lambda: settings)
    monkeypatch.setattr(import_tools_module, "get_settings", lambda: settings)


@pytest.fixture
def waiting_cards(
    mcp_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> InboxService:
    """Three inbox statements of one layout, each waiting on its sign question."""
    from moneybin.database import get_database

    _use_inbox(tmp_path, monkeypatch)
    with get_database(read_only=False) as db:
        return drain_cards_into_pending(
            db,
            tmp_path,
            {name: (str(1000 + i), "01") for i, name in enumerate("abc")},
        )


@pytest.fixture
def same_card_waiting(
    mcp_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> InboxService:
    """Three waiting statements: ``a`` and ``b`` print one card, ``c`` another."""
    from moneybin.database import get_database

    name_card_institution(monkeypatch)
    _use_inbox(tmp_path, monkeypatch)
    with get_database(read_only=False) as db:
        return drain_cards_into_pending(
            db,
            tmp_path,
            {"a": ("1234", "01"), "b": ("1234", "03"), "c": ("5678", "01")},
        )


def _grant(monkeypatch: MonkeyPatch) -> tuple[AsyncMock, MagicMock]:
    """Approve every prompt; the prompt mock and the grant record their bindings."""
    grant = MagicMock()
    prompt = AsyncMock(return_value=grant)
    monkeypatch.setattr(import_tools_module, "grant_confirmation_or_raise", prompt)
    return prompt, grant


@pytest.mark.integration
async def test_import_confirm_retries_the_files_waiting_on_the_layout(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch, import_refresh: MagicMock
) -> None:
    """The person sees what one yes loads, then every retried file is listed."""
    prompt, grant = _grant(monkeypatch)
    path = waiting_cards.pending_dir / "2026-05" / "a.pdf"
    preview = await import_preview(file_path=str(path))

    response = await import_confirm(preview_id=preview.data.preview_id)

    assert response.error is None
    asked = prompt.await_args.kwargs  # type: ignore[union-attr]
    assert "2 other files" in asked["message"]
    assert "b.pdf, c.pdf" in asked["message"]
    binding = asked["binding"]
    assert binding.arguments["files_waiting"] == 2
    assert binding.arguments["waiting_files"] == [
        "pending/2026-05/b.pdf",
        "pending/2026-05/c.pdf",
    ]
    assert binding.blast_radius["imports"] == 3
    grant.verify.assert_called_once_with(binding)

    data = response.data
    assert data.kind == "pdf_sign_applied"
    assert [(f["filename"], f["status"]) for f in data.retried_files] == [
        ("b.pdf", "imported"),
        ("c.pdf", "imported"),
    ]
    assert data.files_still_waiting == 0
    assert data.transforms_applied
    import_refresh.assert_called_once()
    assert not [p for p in waiting_cards.pending_dir.rglob("*") if p.is_file()]
    created = "\n".join(response.actions)
    assert "3 new account" in created


@pytest.mark.integration
async def test_a_confirmed_bridge_recipe_retries_the_waiting_files(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch, import_refresh: MagicMock
) -> None:
    """A layout saved from an AI recipe answers the waiting files too."""
    prompt, _ = _grant(monkeypatch)
    path = waiting_cards.pending_dir / "2026-05" / "a.pdf"
    preview_id = _issue_coarse_preview(
        path,
        channel="pdf",
        data={"status": "confirmation_required", "bridge_payload": {}},
    )

    response = await import_confirm(
        preview_id=preview_id, bridge_response=credits_first_card_bridge_response()
    )

    assert response.error is None
    asked = prompt.await_args.kwargs["message"]  # type: ignore[union-attr]
    assert "PDF bridge recipe" in asked
    assert "Files: b.pdf, c.pdf." in asked
    data = response.data
    assert data.kind == "pdf_bridge_applied"
    assert [(f["filename"], f["status"]) for f in data.retried_files] == [
        ("b.pdf", "imported"),
        ("c.pdf", "imported"),
    ]
    import_refresh.assert_called_once()
    assert not [p for p in waiting_cards.pending_dir.rglob("*") if p.is_file()]


@pytest.mark.integration
async def test_import_confirm_does_not_charge_the_retries_for_the_persons_wait(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch
) -> None:
    """A slow yes still retries: only machine work uses up the budget."""
    prompt, grant = _grant(monkeypatch)
    real_monotonic = time.monotonic
    waited = 0.0
    monkeypatch.setattr(
        import_tools_module,
        "time",
        SimpleNamespace(monotonic=lambda: real_monotonic() + waited),
    )

    async def person_answers_late(**_kwargs: object) -> MagicMock:
        nonlocal waited
        waited = 600.0
        return grant

    prompt.side_effect = person_answers_late
    path = waiting_cards.pending_dir / "2026-05" / "a.pdf"
    preview = await import_preview(file_path=str(path))

    response = await import_confirm(preview_id=preview.data.preview_id)

    assert [f["status"] for f in response.data.retried_files] == ["imported"] * 2


@pytest.mark.integration
async def test_import_confirm_without_saving_the_format_covers_one_file(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch
) -> None:
    prompt, _ = _grant(monkeypatch)
    path = waiting_cards.pending_dir / "2026-05" / "a.pdf"
    preview = await import_preview(file_path=str(path))

    response = await import_confirm(
        preview_id=preview.data.preview_id, save_format=False
    )

    asked = prompt.await_args.kwargs  # type: ignore[union-attr]
    assert "other files" not in asked["message"]
    assert asked["binding"].arguments["files_waiting"] == 0
    assert response.data.retried_files == []
    left = {p.name for p in waiting_cards.pending_dir.rglob("*.pdf")}
    assert left == {"b.pdf", "c.pdf"}


@pytest.mark.integration
async def test_import_confirm_binds_the_approval_to_the_files_it_named(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch
) -> None:
    """A file that leaves after the question makes the approval stale."""
    prompt, grant = _grant(monkeypatch)
    folder = waiting_cards.pending_dir / "2026-05"

    async def person_answers(**_kwargs: object) -> MagicMock:
        (folder / "c.pdf").rename(folder.parent.parent / "c.pdf")
        return grant

    prompt.side_effect = person_answers
    preview = await import_preview(file_path=str(folder / "a.pdf"))

    await import_confirm(preview_id=preview.data.preview_id)

    assert grant.verify.call_args.args[0] != prompt.await_args.kwargs["binding"]  # type: ignore[union-attr]


@pytest.mark.integration
@pytest.mark.parametrize("a_file_left", [False, True])
async def test_a_relayed_approval_names_and_holds_to_the_waiting_files(
    waiting_cards: InboxService, a_file_left: bool
) -> None:
    """Without a form, the text to relay lists the files the token covers."""
    folder = waiting_cards.pending_dir / "2026-05"
    preview = await import_preview(file_path=str(folder / "a.pdf"))
    preview_id = preview.data.preview_id

    asked = await import_confirm(preview_id=preview_id)

    assert asked.error is not None and asked.error.details is not None
    assert "Files: b.pdf, c.pdf." in asked.error.details["approval_request"]
    if a_file_left:
        (folder / "c.pdf").rename(waiting_cards.root / "c.pdf")

    answered = await import_confirm(
        preview_id=preview_id,
        confirmation_token=asked.error.details["confirmation_token"],
        approved_sign_convention="negative_is_income",
    )

    if a_file_left:
        assert answered.error is not None
        assert answered.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
        assert (folder / "a.pdf").exists()
    else:
        assert answered.error is None
        assert [f["status"] for f in answered.data.retried_files] == ["imported"] * 2


@pytest.mark.integration
async def test_import_files_finishes_a_retry_that_stopped(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch, import_refresh: MagicMock
) -> None:
    """A run out of time names the call that finishes it, and that call does."""
    _grant(monkeypatch)
    folder = waiting_cards.pending_dir / "2026-05"
    preview = await import_preview(file_path=str(folder / "a.pdf"))
    budget = import_tools_module._RETRY_BUDGET_SECONDS  # pyright: ignore[reportPrivateUsage]  # the budget itself
    assert budget < 90  # the refresh after it can take most of a minute
    monkeypatch.setattr(import_tools_module, "_RETRY_BUDGET_SECONDS", 0.0)

    stopped = await import_confirm(preview_id=preview.data.preview_id)

    assert stopped.error is None
    assert [(f["filename"], f["status"]) for f in stopped.data.retried_files] == [
        ("b.pdf", "waiting"),
        ("c.pdf", "waiting"),
    ]
    assert stopped.data.files_still_waiting == 2
    resume = f"import_files(paths=[{str(folder / 'b.pdf')!r}])"
    assert any(resume in action for action in stopped.actions)

    monkeypatch.setattr(import_tools_module, "_RETRY_BUDGET_SECONDS", budget)
    import_refresh.reset_mock()
    finished = await import_files(paths=[str(folder / "b.pdf")])

    assert finished.error is None
    assert finished.data.files[0].status == "imported"
    assert [(f["filename"], f["status"]) for f in finished.data.retried_files] == [
        ("c.pdf", "imported")
    ]
    assert finished.data.transforms_applied
    import_refresh.assert_called_once()
    assert not [p for p in waiting_cards.pending_dir.rglob("*") if p.is_file()]


@pytest.mark.integration
async def test_import_files_charges_the_preflight_to_the_retries(
    waiting_cards: InboxService, monkeypatch: MonkeyPatch
) -> None:
    """The preflight counts toward the tool's limit, so it uses up the budget."""
    _grant(monkeypatch)
    folder = waiting_cards.pending_dir / "2026-05"
    preview = await import_preview(file_path=str(folder / "a.pdf"))
    with monkeypatch.context() as patched:
        patched.setattr(import_tools_module, "_RETRY_BUDGET_SECONDS", 0.0)
        await import_confirm(preview_id=preview.data.preview_id)
    real_monotonic = time.monotonic
    spent = 0.0

    def slow_preflight(*_args: object, **_kwargs: object) -> None:
        nonlocal spent
        spent = 600.0

    monkeypatch.setattr(
        import_tools_module,
        "time",
        SimpleNamespace(monotonic=lambda: real_monotonic() + spent),
    )
    monkeypatch.setattr(import_tools_module, "supports_direct_input", lambda: True)
    monkeypatch.setattr(import_tools_module, "_import_preview_pdf", slow_preflight)

    response = await import_files(paths=[str(folder / "b.pdf")])

    assert response.data.files[0].status == "imported"
    assert [(f["filename"], f["status"]) for f in response.data.retried_files] == [
        ("c.pdf", "waiting")
    ]


@pytest.mark.integration
async def test_import_files_counts_the_inbox_files_one_answer_covers(
    waiting_cards: InboxService,
) -> None:
    path = waiting_cards.pending_dir / "2026-05" / "a.pdf"

    response = await import_files(paths=[str(path)])

    assert any(
        "2 other files in the inbox's pending folder" in a for a in response.actions
    )


_SAME_CARD = "1 of them prints the same institution and account ending"


@pytest.mark.integration
@pytest.mark.parametrize(("asked_of", "stated"), [("a", True), ("c", False)])
async def test_import_files_counts_the_files_that_share_the_account(
    same_card_waiting: InboxService, asked_of: str, stated: bool
) -> None:
    path = same_card_waiting.pending_dir / "2026-05" / f"{asked_of}.pdf"

    response = await import_files(paths=[str(path)])

    counted = [a for a in response.actions if "2 other files" in a]
    assert len(counted) == 1
    assert (_SAME_CARD in counted[0]) is stated
    assert ("same institution" in counted[0]) is stated


@pytest.mark.integration
@pytest.mark.parametrize("bridge", [False, True])
async def test_one_approval_loads_the_same_card_into_one_account(
    same_card_waiting: InboxService,
    monkeypatch: MonkeyPatch,
    bridge: bool,
) -> None:
    """The prompt counts the shared account, is bound to it, and keeps to it."""
    from moneybin.database import get_database

    prompt, grant = _grant(monkeypatch)
    path = same_card_waiting.pending_dir / "2026-05" / "a.pdf"
    if bridge:
        preview_id = _issue_coarse_preview(
            path,
            channel="pdf",
            data={"status": "confirmation_required", "bridge_payload": {}},
        )
    else:
        preview_id = (await import_preview(file_path=str(path))).data.preview_id

    response = await import_confirm(
        preview_id=preview_id,
        bridge_response=credits_first_card_bridge_response() if bridge else None,
    )

    assert response.error is None
    asked = prompt.await_args.kwargs  # type: ignore[union-attr]
    # The list names every waiting file, so it comes before the narrower count.
    assert f"Files: b.pdf, c.pdf. {_SAME_CARD}" in asked["message"]
    binding = asked["binding"]
    assert binding.arguments["files_same_card"] == 1
    grant.verify.assert_called_once_with(binding)
    rows = {f["filename"]: f for f in response.data.retried_files}
    assert rows["b.pdf"]["status"] == "imported"
    bound = rows["b.pdf"]["bound_account"]
    assert bound.items() <= response.data.accounts_created[0].items()
    assert bound["account_id"]
    assert "bound_account" not in rows["c.pdf"]
    with get_database(read_only=True) as db:
        assert statement_account(db, "b.pdf") == statement_account(db, "a.pdf")


@pytest.mark.integration
@pytest.mark.parametrize(
    ("save_format", "covered"), [(True, ["b.pdf", "c.pdf"]), (False, ["b.pdf"])]
)
async def test_an_approval_covers_the_files_asking_for_its_account(
    same_card_waiting: InboxService,
    monkeypatch: MonkeyPatch,
    save_format: bool,
    covered: list[str],
) -> None:
    """``b`` asks which account the card is, so the answer retries it either way."""
    prompt, _ = _grant(monkeypatch)
    folder = same_card_waiting.pending_dir / "2026-05"
    ask_for_account_instead(folder / "b.pdf")
    preview = await import_preview(file_path=str(folder / "a.pdf"))

    response = await import_confirm(
        preview_id=preview.data.preview_id, save_format=save_format
    )

    assert response.error is None
    binding = prompt.await_args.kwargs["binding"]  # type: ignore[union-attr]
    named = [Path(name).name for name in binding.arguments["waiting_files"]]
    assert named == covered
    assert binding.arguments["files_waiting"] == len(covered)
    assert binding.arguments["files_same_card"] == 1
    assert binding.blast_radius["imports"] == 1 + len(covered)
    assert sorted(f["filename"] for f in response.data.retried_files) == covered


@pytest.mark.integration
@pytest.mark.parametrize("tool", ["import_files", "import_confirm"])
@pytest.mark.parametrize(("c_last_four", "count"), [("1234", 1), ("5678", 0)])
async def test_the_account_question_counts_the_files_its_answer_retries(
    same_card_waiting: InboxService,
    monkeypatch: MonkeyPatch,
    tool: str,
    c_last_four: str,
    count: int,
) -> None:
    from moneybin.database import get_database

    _grant(monkeypatch)
    folder = same_card_waiting.pending_dir / "2026-05"
    preview = await import_preview(file_path=str(folder / "a.pdf"))
    preview_id = preview.data.preview_id
    with get_database(read_only=False) as db:
        path = leave_a_asking_its_account(
            db, folder, c_asks="account", c_last_four=c_last_four
        )

    if tool == "import_files":
        response = await import_files(paths=[str(path)])
        reason = response.data.files[0].confirmation_payload["reason"]
    else:
        response = await import_confirm(preview_id=preview_id)
        reason = response.data.reason

    assert reason == "account_confirmation"
    counted = [a for a in response.actions if "1 other file in the inbox" in a]
    assert len(counted) == count
    assert not any("c.pdf" in a for a in response.actions)


@pytest.mark.integration
@pytest.mark.parametrize("card_changed", [False, True])
async def test_a_relayed_approval_holds_to_the_same_card_count(
    same_card_waiting: InboxService, card_changed: bool
) -> None:
    """The same files with another count is a statement the person never saw."""
    folder = same_card_waiting.pending_dir / "2026-05"
    preview_id = (await import_preview(file_path=str(folder / "a.pdf"))).data.preview_id
    asked = await import_confirm(preview_id=preview_id)
    assert asked.error is not None and asked.error.details is not None
    assert _SAME_CARD in asked.error.details["approval_request"]
    if card_changed:
        sidecar = folder / "c.pdf.pending.yml"
        sidecar.write_text(sidecar.read_text().replace("5678", "1234"))

    answered = await import_confirm(
        preview_id=preview_id,
        confirmation_token=asked.error.details["confirmation_token"],
        approved_sign_convention="negative_is_income",
    )

    if card_changed:
        assert answered.error is not None
        assert answered.error.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
        assert (folder / "a.pdf").exists()
    else:
        assert answered.error is None


@pytest.mark.integration
async def test_import_files_refreshes_an_ofx_file_named_pdf(
    mcp_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    """The channel comes from the content, so the refresh must follow it too."""
    path = tmp_path / "statement.pdf"
    path.write_bytes(Path("tests/fixtures/ofx/sample_minimal.ofx").read_bytes())
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    cascade = MagicMock(return_value=RefreshResult(applied=True, duration_seconds=2.5))
    monkeypatch.setattr("moneybin.orchestration.refresh.refresh", cascade)

    response = await import_files(paths=[str(path)])

    assert response.error is None
    assert response.data.files[0].source_type == "ofx"
    assert response.data.files[0].status == "imported"
    cascade.assert_called_once()
    assert response.data.transforms_applied
