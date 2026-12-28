"""CLI tests for `moneybin privacy` consent commands (grant/revoke/status/log)."""

from __future__ import annotations

import json
import re
from collections.abc import Generator
from pathlib import Path

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.config import RemoteMCPConfig, clear_settings_cache, set_current_profile
from moneybin.database import Database
from moneybin.privacy.log import (
    build_tool_call_event,
    read_privacy_events,
    write_privacy_event,
)
from tests.moneybin.test_cli._curation_helpers import make_curation_db, patch_db


@pytest.fixture(autouse=True)
def _outside_agent_shell(monkeypatch: pytest.MonkeyPatch) -> None:
    """The suite may itself run inside an agent shell; --recipient refuses that."""
    monkeypatch.delenv("CLAUDECODE", raising=False)


@pytest.fixture()
def db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    database = make_curation_db(tmp_path)
    patch_db(monkeypatch, database)
    # Isolate the privacy log to tmp_path — grant/revoke/log all append events,
    # and the real profile dir is shared across tests + xdist workers.
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: tmp_path / "privacy_log",
    )
    yield database
    database.close()


def _set_backend(monkeypatch: pytest.MonkeyPatch, backend: str = "anthropic") -> None:
    monkeypatch.setenv("MONEYBIN_AI__DEFAULT_BACKEND", backend)
    clear_settings_cache()
    set_current_profile("test")


def _interactive_policy(*, height: int = 4) -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=True,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=80,
        height=height,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )


def _interactive_policy_factory(**_: object) -> TerminalPolicy:
    return _interactive_policy()


def test_cli_grant_then_status_json(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    result = runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    assert result.exit_code == 0, result.output
    db.execute(
        "UPDATE app.ai_consent_grants SET granted_at = "
        "TIMESTAMPTZ '2025-11-02 01:30:00.123456-04:00'"
    )
    status = runner.invoke(app, ["privacy", "status", "--output", "json"])
    assert status.exit_code == 0, status.output
    body = json.loads(status.stdout)["data"]
    assert body["default_backend"] == "anthropic"
    cats = {g["feature_category"] for g in body["active_grants"]}
    assert "mcp-data-sharing" in cats
    assert body["active_grants"][0]["granted_at"] == "2025-11-02T05:30:00.123456Z"
    db.execute(
        "UPDATE app.profile_settings SET reporting_timezone = 'America/New_York'"
    )
    text = runner.invoke(app, ["privacy", "status", "--no-pager"])
    assert text.exit_code == 0, text.output
    assert "-04:00" in text.output and "America/New_York" in text.output


def test_cli_revoke(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    result = runner.invoke(app, ["privacy", "revoke", "mcp-data-sharing", "--yes"])
    assert result.exit_code == 0, result.output
    status = runner.invoke(app, ["privacy", "status", "--output", "json"])
    assert json.loads(status.stdout)["data"]["active_grants"] == []


def test_cli_status_json_empty(runner: CliRunner, db: Database) -> None:
    result = runner.invoke(app, ["privacy", "status", "--output", "json"])
    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)["data"]
    assert data["active_grants"] == []
    # No configured backend → null, not a "(none)" sentinel that could be fed
    # back into grant/revoke as a real backend.
    assert data["default_backend"] is None


def test_cli_revoke_all(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    runner.invoke(app, ["privacy", "grant", "ml-categorization", "--yes"])
    result = runner.invoke(app, ["privacy", "revoke-all", "--yes"])
    assert result.exit_code == 0, result.output
    status = runner.invoke(app, ["privacy", "status", "--output", "json"])
    assert json.loads(status.stdout)["data"]["active_grants"] == []


def test_cli_revoke_all_preview_names_the_same_grants_it_confirms(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A human sees the category/backend/mode selection before approving it."""
    _set_backend(monkeypatch)
    runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    runner.invoke(
        app,
        ["privacy", "grant", "ml-categorization", "--backend", "openai", "--yes"],
    )
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy._presentation.get_terminal_policy",
        _interactive_policy_factory,
    )

    ledger = "SELECT * FROM app.ai_consent_grants ORDER BY feature_category, backend"
    before = db.execute(ledger).fetchall()
    assert len(before) == 2
    result = runner.invoke(app, ["privacy", "revoke-all"], input="y\nn\n")

    assert result.exit_code == 0, result.output
    assert "mcp-data-sharing | anthropic | persistent" in result.output
    assert "ml-categorization | openai | persistent" in result.output
    assert "Consent revoke cancelled" in result.output
    assert db.execute(ledger).fetchall() == before


def test_cli_log_after_grant(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    result = runner.invoke(app, ["privacy", "log", "--last", "20"])
    assert result.exit_code == 0, result.output
    assert "consent.grant" in result.output


def test_cli_privacy_log_pages_the_same_complete_answer_as_no_pager(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pager receives every selected event and its privacy framing."""
    from moneybin.cli import pager

    for index in range(8):
        write_privacy_event(
            build_tool_call_event(
                actor="tool",
                sensitivity="low",
                classes_returned=[f"CLASS_{index}"],
                row_count=index,
            )
        )
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy.log.get_terminal_policy",
        _interactive_policy_factory,
    )
    paged: list[str] = []

    def capture_page(text: str, *, color: bool, wide: bool) -> bool:
        paged.append(text)
        return True

    monkeypatch.setattr(
        pager,
        "page_text",
        capture_page,
    )

    # Each run logs itself, so the filter keeps the two answers the same.
    args = ["privacy", "log", "--last", "8", "--actor", "tool"]
    page_result = runner.invoke(app, args)
    direct_result = runner.invoke(app, [*args, "--no-pager"])

    assert page_result.exit_code == 0, page_result.output
    assert direct_result.exit_code == 0, direct_result.output
    assert paged and "CLASS_0" in paged[0] and "CLASS_7" in paged[0]
    assert (
        paged[0].replace("\n\nq return to shell\n", "").rstrip()
        == direct_result.output.rstrip()
    )


def test_cli_privacy_log_pager_fallback_prints_the_complete_answer(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing pager never drops a selected privacy event."""
    from moneybin.cli import pager

    for index in range(8):
        write_privacy_event(
            build_tool_call_event(
                actor=f"tool-{index}",
                sensitivity="low",
                classes_returned=[f"CLASS_{index}"],
                row_count=index,
            )
        )
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy.log.get_terminal_policy",
        _interactive_policy_factory,
    )

    def unavailable_pager(text: str, *, color: bool, wide: bool) -> bool:
        return False

    monkeypatch.setattr(pager, "page_text", unavailable_pager)

    result = runner.invoke(app, ["privacy", "log", "--last", "8"])

    assert result.exit_code == 0, result.output
    assert "CLASS_0" in result.output
    assert "CLASS_7" in result.output


def test_cli_privacy_log_caps_limit_keeps_tool_call_details_and_names_filtered_empty_scope(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The text log preserves complete tool-call facts without inventing totals.

    Width pinned to 80 columns, the narrowest the log is read at. A class name
    is a word the reader looks up, so none may split across lines the way
    `TXN_A` / `MOUNT` used to in a table column.
    """
    monkeypatch.setenv("COLUMNS", "80")
    classes = [
        "ACCOUNT_ID",
        "TXN_AMOUNT",
        "MERCHANT_NAME",
        "CATEGORY",
        "TXN_DATE",
        "CURRENCY",
        "INSTITUTION",
    ]
    write_privacy_event(
        build_tool_call_event(
            actor="tool-actor",
            sensitivity="critical",
            classes_returned=classes,
            row_count=1234,
        )
    )

    detailed = runner.invoke(app, ["privacy", "log", "--last", "1001", "--no-pager"])
    empty = runner.invoke(
        app, ["privacy", "log", "--actor", "no-such-actor", "--no-pager"]
    )

    assert detailed.exit_code == 0, detailed.output
    assert "Showing last 1,000 events" in detailed.output
    words = detailed.output.replace(",", " ").split()
    assert all(name in words for name in classes)
    assert re.search(r"Sensitivity:\s+critical", detailed.output)
    assert re.search(r"Rows:\s+1,234", detailed.output)
    assert "total matching events unknown" in detailed.output
    assert empty.exit_code == 0, empty.output
    assert "No events matched actor=no-such-actor." in empty.output


def test_cli_privacy_mutation_receipt_never_uses_the_pager(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A completed mutation is a receipt, even if terminal paging is enabled."""
    from moneybin.cli import pager

    _set_backend(monkeypatch)
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy._presentation.get_terminal_policy",
        _interactive_policy_factory,
    )

    def unexpected_page(text: str, *, color: bool, wide: bool) -> bool:
        pytest.fail("receipt must not open pager")

    monkeypatch.setattr(
        pager,
        "page_text",
        unexpected_page,
    )

    result = runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])

    assert result.exit_code == 0, result.output
    assert "Consent granted" in result.output


def test_cli_privacy_grant_cancelled_text_has_no_mutation_or_privacy_event(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Declining the text confirmation leaves both durable ledgers untouched."""
    _set_backend(monkeypatch)
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy._presentation.get_terminal_policy",
        _interactive_policy_factory,
    )

    before_audit = db.execute(
        "SELECT * FROM app.audit_log ORDER BY audit_id"
    ).fetchall()
    result = runner.invoke(app, ["privacy", "grant", "mcp-data-sharing"], input="n\n")

    assert result.exit_code == 0, result.output
    assert "Consent grant cancelled" in result.output
    assert read_privacy_events({}, max_rows=20) == []
    assert (
        json.loads(
            runner.invoke(app, ["privacy", "status", "--output", "json"]).stdout
        )["data"]["active_grants"]
        == []
    )
    assert (
        db.execute("SELECT * FROM app.audit_log ORDER BY audit_id").fetchall()
        == before_audit
    )


def test_cli_privacy_grant_noninteractive_text_refusal_has_no_mutation_or_event(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Redirected text requires --yes rather than treating EOF as approval."""
    _set_backend(monkeypatch)
    before_audit = db.execute(
        "SELECT * FROM app.audit_log ORDER BY audit_id"
    ).fetchall()

    result = runner.invoke(app, ["privacy", "grant", "mcp-data-sharing"])

    assert result.exit_code == 1, result.output
    assert "--yes" in result.output
    assert (
        db.execute("SELECT * FROM app.audit_log ORDER BY audit_id").fetchall()
        == before_audit
    )
    assert read_privacy_events({}, max_rows=20) == []


def test_cli_one_time_grant_receipt_retains_enforcement_limitation(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    result = runner.invoke(
        app,
        [
            "privacy",
            "grant",
            "mcp-data-sharing",
            "--mode",
            "one-time",
            "--yes",
            "--quiet",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Consent granted" in result.output
    assert "persists until you" in result.output
    assert "revoke it" in result.output


@pytest.mark.parametrize(
    ("command", "actor"),
    [
        (["privacy", "grant", "mcp-data-sharing", "--output", "json"], "privacy_grant"),
        (
            ["privacy", "revoke", "mcp-data-sharing", "--output", "json"],
            "privacy_revoke",
        ),
        (["privacy", "revoke-all", "--output", "json"], "privacy_revoke_all"),
    ],
)
def test_cli_privacy_mutation_json_requires_yes_without_prompting(
    runner: CliRunner,
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
    command: list[str],
    actor: str,
) -> None:
    _set_backend(monkeypatch)
    result = runner.invoke(app, command)
    assert result.exit_code == 1, result.output
    body = json.loads(result.stdout)
    assert body["error"]["code"] == "mutation_confirmation_required"
    assert "--yes" in body["error"]["hint"]


def test_cli_privacy_status_and_log_accept_complete_read_presentation_controls(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _set_backend(monkeypatch)
    runner.invoke(app, ["privacy", "grant", "mcp-data-sharing", "--yes"])
    status = runner.invoke(app, ["privacy", "status", "--quiet", "--no-pager"])
    log = runner.invoke(app, ["privacy", "log", "--last", "1", "--quiet", "--no-pager"])
    assert status.exit_code == 0, status.output
    assert "Category" in status.output
    assert log.exit_code == 0, log.output
    assert "Showing last 1 event" in log.output


def test_cli_grant_recipient_requires_tty(runner: CliRunner, db: Database) -> None:
    result = runner.invoke(
        app, ["privacy", "grant", "smart-import-parsing", "--recipient", "claude-code"]
    )
    assert result.exit_code == 2, result.output
    assert "interactive" in result.output
    assert db.execute("SELECT COUNT(*) FROM app.ai_consent_grants").fetchone() == (0,)


def test_cli_grant_recipient_and_backend_exclusive(
    runner: CliRunner, db: Database
) -> None:
    result = runner.invoke(
        app,
        [
            "privacy",
            "grant",
            "smart-import-parsing",
            "--recipient",
            "claude-code",
            "--backend",
            "anthropic",
        ],
    )
    assert result.exit_code == 2, result.output


def test_cli_grant_unknown_recipient_lists_known_names(
    runner: CliRunner, db: Database
) -> None:
    result = runner.invoke(
        app, ["privacy", "grant", "smart-import-parsing", "--recipient", "nope"]
    )
    assert result.exit_code == 2, result.output
    assert "claude-code" in result.output and "cursor" in result.output


def test_cli_grant_and_revoke_recipient_round_trip(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CLAUDECODE", raising=False)
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy.grant._stdin_is_tty", lambda: True
    )
    granted = runner.invoke(
        app,
        ["privacy", "grant", "smart-import-parsing", "--recipient", "claude-code"],
        input="y\n",
    )
    assert granted.exit_code == 0, granted.output
    row = db.execute(
        "SELECT recipient_kind, backend, approved_via, consent_mode "
        "FROM app.ai_consent_grants WHERE revoked_at IS NULL"
    ).fetchone()
    assert row == ("ai_host", "local:claude-code", "cli_prompt", "persistent")
    # The person is told, and the grant records, that stored PDF rows open too.
    assert "with nothing redacted, account numbers included" in granted.output

    status = runner.invoke(app, ["privacy", "status", "--output", "json"])
    assert status.exit_code == 0, status.output
    grants = json.loads(status.output)["data"]["active_grants"]
    assert grants[0]["recipient_kind"] == "ai_host"
    assert grants[0]["approved_via"] == "cli_prompt"
    assert grants[0]["terms_version"]

    revoked = runner.invoke(
        app,
        [
            "privacy",
            "revoke",
            "smart-import-parsing",
            "--recipient",
            "claude-code",
            "--yes",
        ],
    )
    assert revoked.exit_code == 0, revoked.output
    assert db.execute(
        "SELECT COUNT(*) FROM app.ai_consent_grants WHERE revoked_at IS NULL"
    ).fetchone() == (0,)


def test_cli_grant_recipient_refused_inside_agent_shell(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CLAUDECODE", "1")
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy.grant._stdin_is_tty", lambda: True
    )
    result = runner.invoke(
        app,
        ["privacy", "grant", "smart-import-parsing", "--recipient", "claude-code"],
        input="y\n",
    )
    assert result.exit_code == 2, result.output
    assert "own terminal" in result.output
    assert db.execute("SELECT COUNT(*) FROM app.ai_consent_grants").fetchone() == (0,)


@pytest.mark.parametrize("verb", ["grant", "revoke"])
def test_cli_recipient_rejects_a_category_no_app_grant_governs(
    runner: CliRunner, db: Database, verb: str
) -> None:
    result = runner.invoke(
        app,
        ["privacy", verb, "ml-categorization", "--recipient", "claude-code", "--yes"],
    )
    assert result.exit_code == 2, result.output
    assert "mcp-data-sharing" in result.output


def test_cli_sharing_consent_names_the_app_over_a_network(
    runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy.grant._stdin_is_tty", lambda: True
    )
    active = (
        "SELECT feature_category, recipient_kind, backend FROM app.ai_consent_grants "
        "WHERE revoked_at IS NULL"
    )
    granted = runner.invoke(
        app,
        ["privacy", "grant", "mcp-data-sharing", "--recipient", "claude-ai"],
        input="y\n",
    )
    assert granted.exit_code == 0, granted.output
    assert "amounts, balances, dates, merchants" in granted.output
    assert "cannot pull it back" in granted.output
    # This consent never opens stored PDF rows, so it must not claim to.
    assert "raw.pdf_" not in granted.output
    assert db.execute(active).fetchall() == [
        ("mcp-data-sharing", "ai_host", "remote:claude-ai")
    ]

    revoked = runner.invoke(
        app,
        ["privacy", "revoke", "mcp-data-sharing", "--recipient", "claude-ai", "--yes"],
    )
    assert revoked.exit_code == 0, revoked.output
    assert db.execute(active).fetchall() == []


@pytest.mark.parametrize("extra", [[], ["--yes"], ["--output", "json"]])
def test_cli_sharing_consent_needs_a_person_at_a_terminal(
    runner: CliRunner, db: Database, extra: list[str]
) -> None:
    result = runner.invoke(
        app,
        ["privacy", "grant", "mcp-data-sharing", "--recipient", "claude-ai", *extra],
        input="y\n",
    )
    assert result.exit_code == 2, result.output
    assert db.execute("SELECT COUNT(*) FROM app.ai_consent_grants").fetchone() == (0,)


def test_cli_revoke_recipient_and_backend_exclusive(
    runner: CliRunner, db: Database
) -> None:
    result = runner.invoke(
        app,
        [
            "privacy",
            "revoke",
            "smart-import-parsing",
            "--recipient",
            "claude-code",
            "--backend",
            "anthropic",
            "--yes",
        ],
    )
    assert result.exit_code == 2, result.output


@pytest.mark.parametrize(
    ("command", "args"),
    [
        ("revoke", ["mcp-data-sharing"]),
        ("revoke", ["mcp-data-sharing", "--recipient", "claude-ai"]),
        ("revoke-all", []),
    ],
)
def test_cli_withdraws_remote_before_unavailable_database(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, command: str, args: list[str]
) -> None:
    """A locked or broken ledger cannot keep remote disclosure authority alive."""
    import importlib
    from contextlib import contextmanager

    from moneybin.errors import UserError
    from moneybin.privacy.revocation import RemoteWithdrawalReceipt

    module = importlib.import_module(
        "moneybin.cli.commands.privacy." + command.replace("-", "_")
    )
    _set_backend(monkeypatch)
    monkeypatch.setenv(
        "MONEYBIN_MCP__REMOTE__RESOURCE_URL", "https://mcp.example.com/mcp"
    )
    clear_settings_cache()
    set_current_profile("test")
    state = {"withdrawn": False, "opens": 0}

    async def withdraw(
        profile: str, config: RemoteMCPConfig
    ) -> RemoteWithdrawalReceipt:
        assert profile == "test"
        assert config.resource_url == "https://mcp.example.com/mcp"
        state["withdrawn"] = True
        return RemoteWithdrawalReceipt(profile=profile, withdrawn=True)

    @contextmanager
    def unavailable(**kwargs: object) -> Generator[Database, None, None]:
        state["opens"] += 1
        assert state["withdrawn"], "database opened before remote withdrawal"
        raise UserError("Synthetic ledger unavailable.", code="database_locked")
        yield

    monkeypatch.setattr(module, "withdraw_remote_access", withdraw, raising=False)
    monkeypatch.setattr(module, "get_database", unavailable)
    result = runner.invoke(app, ["privacy", command, *args, "--yes"])
    assert result.exit_code == 1, result.output
    assert state == {"withdrawn": True, "opens": 1}
    assert "Remote access withdrawn" in result.output
    assert "ledger update incomplete" in result.output


@pytest.mark.parametrize(
    ("command", "args"),
    [
        ("revoke", ["mcp-data-sharing"]),
        ("revoke", ["mcp-data-sharing", "--recipient", "claude-ai"]),
        ("revoke-all", []),
    ],
)
def test_cli_cancel_prevents_database_open_and_remote_withdrawal(
    runner: CliRunner, monkeypatch: pytest.MonkeyPatch, command: str, args: list[str]
) -> None:
    import importlib

    module = importlib.import_module(
        "moneybin.cli.commands.privacy." + command.replace("-", "_")
    )
    _set_backend(monkeypatch)
    monkeypatch.setattr(
        "moneybin.cli.commands.privacy._presentation.get_terminal_policy",
        _interactive_policy_factory,
    )

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("cancelled command touched remote authority or ledger")

    monkeypatch.setattr(module, "withdraw_remote_access", forbidden, raising=False)
    monkeypatch.setattr(module, "get_database", forbidden)
    result = runner.invoke(app, ["privacy", command, *args], input="n\n")
    assert result.exit_code == 0, result.output
    assert "cancelled" in result.output
    assert "all remote access" in result.output
