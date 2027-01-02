"""The name a CLI command gets in the privacy log.

`handle_cli_errors` and `render_or_json` both stamp `actor="cli.<name>"` onto a
`privacy.log.jsonl` row. The name is the command path the user typed, with the
program name dropped and the rest joined by underscores, hyphens normalized
(`moneybin mcp list-tools` -> `mcp_list_tools`).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, patch

import pytest
import typer
import typer.main
from typer._click import Command
from typer.core import TyperGroup
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.output import OutputFormat, output_option, render_or_json
from moneybin.cli.utils import handle_cli_errors
from moneybin.database import DatabaseLockError
from moneybin.protocol.envelope import build_envelope

if TYPE_CHECKING:
    from collections.abc import Iterator

runner = CliRunner()


# --------------------------------------------------------------- the rule ---


def _leaf_commands() -> Iterator[tuple[str, Command]]:
    """Every command in the real CLI that has a body, keyed by its command path.

    Groups are yielded too when they carry a callback of their own: an
    ``invoke_without_command=True`` group (``moneybin import inbox``) is a
    command that audits like any other, and a walk that recursed past it left
    one real divergence outside every check here.
    """
    root = typer.main.get_command(app)

    def walk(cmd: Command, path: list[str]) -> Iterator[tuple[str, Any]]:
        if cmd.callback is not None and path != ["moneybin"]:
            yield " ".join(path), cmd
        if isinstance(cmd, TyperGroup):
            for name in sorted(cmd.commands):
                yield from walk(cmd.commands[name], [*path, name])

    yield from walk(root, ["moneybin"])


def _expected_actor(command_path: str) -> str:
    """The actor the rule should produce for ``command_path``.

    Spelled out here rather than reusing the production helper: a test that
    calls the implementation to compute its own expectation asserts nothing.
    """
    return "_".join(command_path.split(" ")[1:]).replace("-", "_")


def test_every_command_derives_a_usable_actor() -> None:
    """No command falls back to ``unknown``, and no two share a derived name.

    A duplicate would make the audit trail ambiguous in exactly the way
    ``cli.unknown`` already did, only harder to spot.
    """
    derived = {path: _expected_actor(path) for path, _ in _leaf_commands()}
    assert derived
    assert all(a and a != "unknown" for a in derived.values())
    assert all(a.replace("_", "").isalnum() for a in derived.values())
    assert len(set(derived.values())) == len(derived)


# --------------------------------------------------------- behaviour: CLI ---

probe_app = typer.Typer()
probe_group = typer.Typer()
probe_app.add_typer(probe_group, name="probe-group")


@probe_group.command("bare-command")
def probe_bare(output: OutputFormat = output_option) -> None:
    """Fails through the error handler."""
    with handle_cli_errors():
        raise DatabaseLockError("busy")


@probe_group.command("rendered")
def probe_rendered(output: OutputFormat = output_option) -> None:
    """Succeeds through the renderer."""
    render_or_json(build_envelope(data=[]), output)


def _read_events(log_dir: Path) -> list[dict[str, Any]]:
    lines = (log_dir / "privacy.log.jsonl").read_text().splitlines()
    return [json.loads(line) for line in lines]


@pytest.fixture
def privacy_log_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    log_dir = tmp_path / "profile"
    log_dir.mkdir(mode=0o700)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: log_dir
    )
    return log_dir


def test_bare_error_path_audits_the_command_path(privacy_log_dir: Path) -> None:
    result = runner.invoke(
        probe_app,
        ["probe-group", "bare-command", "--output", "json"],
        prog_name="moneybin",
    )
    assert result.exit_code == 1
    assert _read_events(privacy_log_dir)[0]["actor"] == "cli.probe_group_bare_command"


def test_the_program_name_never_reaches_the_actor(privacy_log_dir: Path) -> None:
    """argv[0] is the one part of the command path a caller chooses.

    Every other segment is a name the CLI registered — click resolves a
    subcommand by exact lookup in ``Group.commands`` and no
    ``token_normalize_func`` is configured — but the root context's
    ``info_name`` is whatever the binary was invoked as. The derivation drops
    it by position, so an alias or an odd path cannot reach privacy.log.jsonl.
    """
    result = runner.invoke(
        probe_app,
        ["probe-group", "bare-command", "--output", "json"],
        prog_name="/opt/odd path/mb-alias",
    )
    assert result.exit_code == 1
    assert _read_events(privacy_log_dir)[0]["actor"] == "cli.probe_group_bare_command"


def test_render_or_json_audits_the_command_path_without_an_actor(
    privacy_log_dir: Path,
) -> None:
    result = runner.invoke(
        probe_app,
        ["probe-group", "rendered", "--output", "json"],
        prog_name="moneybin",
    )
    assert result.exit_code == 0, result.output
    assert _read_events(privacy_log_dir)[0]["actor"] == "cli.probe_group_rendered"


def test_handle_cli_errors_outside_a_click_context_still_audits(
    privacy_log_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No context is not an error path of its own — it falls back to unknown."""
    monkeypatch.setattr("moneybin.cli.utils._flags.output", OutputFormat.JSON)
    with pytest.raises(typer.Exit), handle_cli_errors():
        raise DatabaseLockError("busy")
    assert _read_events(privacy_log_dir)[0]["actor"] == "cli.unknown"


@pytest.mark.parametrize(
    "command,fail", [("confirm", False), ("confirm", True), ("files", True)]
)
def test_import_completion_audits_as_the_calling_command(
    privacy_log_dir: Path,
    tmp_path: Path,
    mocker: Any,
    command: str,
    fail: bool,
) -> None:
    from moneybin.extractors.confidence import Confidence
    from moneybin.services.import_confirmation import (
        ConfirmationRequired,
        ImportConfirmationRequiredError,
        ProposedMapping,
    )
    from moneybin.services.import_service import ImportResult

    file_path = tmp_path / "statement.csv"
    file_path.write_text("Date,Amount,Description\n2026-01-01,-1,Example\n")
    mocker.patch("moneybin.database.get_database", return_value=MagicMock())
    completion = (
        DatabaseLockError("busy")
        if fail
        else ImportResult(
            file_path=str(file_path),
            file_type="tabular",
            transactions=1,
            import_id="example",
            outcome="imported",
        )
    )
    outcomes: list[Exception | ImportResult] = [completion]
    if command == "files":
        outcomes.insert(
            0,
            ImportConfirmationRequiredError(
                ConfirmationRequired(
                    channel="tabular",
                    confidence=Confidence(
                        score=0.8, tier="medium", flagged=(), missing_required=()
                    ),
                    proposed=ProposedMapping(
                        {
                            "transaction_date": "Date",
                            "amount": "Amount",
                            "description": "Description",
                        },
                        {},
                        (),
                    ),
                    reason="unknown_layout",
                )
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                output="text",
                width=80,
                height=24,
                page=False,
                color=False,
                style=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", return_value="accept"
        )
    mocker.patch(
        "moneybin.services.import_service.ImportService.import_file",
        side_effect=outcomes,
    )
    mocker.patch(
        "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
        return_value=MagicMock(),
    )
    flags = (
        ["--accept", "--output", "json"] if command == "confirm" else ["--no-refresh"]
    )
    result = runner.invoke(
        app, ["import", command, str(file_path), *flags], prog_name="moneybin"
    )
    assert result.exit_code == int(fail), result.output
    if command == "files":
        # Text-mode failures deliberately emit no privacy audit event.
        assert not (privacy_log_dir / "privacy.log.jsonl").exists()
        return
    assert {event["actor"] for event in _read_events(privacy_log_dir)} == {
        f"cli.import_{command}"
    }


# ------------------------------------------------- behaviour: real command ---


@patch("moneybin.cli.commands.gsheet._build_connection_service")
def test_gsheet_list_failure_audits_as_gsheet_list(
    mock_build: MagicMock, privacy_log_dir: Path
) -> None:
    """A real command's failure row names that command."""
    service = MagicMock()
    service.list_connections.side_effect = DatabaseLockError("busy")
    mock_build.return_value.__enter__.return_value = service

    result = runner.invoke(app, ["gsheet", "list", "--output", "json"])

    assert result.exit_code == 1
    assert _read_events(privacy_log_dir)[0]["actor"] == "cli.gsheet_list"
