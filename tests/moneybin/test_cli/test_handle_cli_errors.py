"""Tests for the shared CLI error handler."""

from typing import Any

import duckdb
import pytest
import typer
from _pytest.logging import LogCaptureFixture
from pytest_mock import MockerFixture

from moneybin import error_codes
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.database import DatabaseKeyError


def test_handle_cli_errors_yields_none() -> None:
    """handle_cli_errors() is a pure error handler — it yields None, not a Database."""
    from moneybin.cli.utils import handle_cli_errors

    with handle_cli_errors() as value:
        assert value is None


def test_handle_cli_errors_translates_key_error_to_exit(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """DatabaseKeyError raised inside the block is caught, printed, and converted to typer.Exit(1)."""
    from moneybin.cli.utils import handle_cli_errors

    with pytest.raises(typer.Exit) as exc_info:
        with handle_cli_errors():
            raise DatabaseKeyError("locked")
    assert exc_info.value.exit_code == 1
    err = capsys.readouterr().err
    assert "locked" in err


def test_handle_cli_errors_uses_ascii_failure_marker_when_requested(
    capsys: pytest.CaptureFixture[str], mocker: Any
) -> None:
    """Text-mode errors must respect an ASCII-only terminal policy."""
    from moneybin.cli.utils import handle_cli_errors

    mocker.patch(
        "moneybin.cli.utils.get_terminal_policy",
        return_value=TerminalPolicy(
            output="text",
            interactive=False,
            page=False,
            color=False,
            style=False,
            animate_progress=False,
            stage_chatter=False,
            ascii=True,
            width=80,
            height=24,
            symbols=TerminalSymbols(
                success="OK", attention="!", failure="X", action=">"
            ),
            minus="-",
        ),
    )

    with pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise DatabaseKeyError("locked")

    err = capsys.readouterr().err

    assert "X locked" in err
    assert "❌" not in err


def test_cli_failure_marker_uses_terminal_policy_and_strips_controls(
    mocker: Any,
) -> None:
    """Shared failure text stays readable in ASCII terminals without escapes."""
    from moneybin.cli.utils import format_cli_failure

    mocker.patch(
        "moneybin.cli.utils.get_terminal_policy",
        return_value=TerminalPolicy(
            output="text",
            interactive=False,
            page=False,
            color=False,
            style=False,
            animate_progress=False,
            stage_chatter=False,
            ascii=True,
            width=80,
            height=24,
            symbols=TerminalSymbols(
                success="OK", attention="!", failure="X", action=">"
            ),
            minus="-",
        ),
    )

    message = format_cli_failure("DuckDB failed: bad" + chr(27) + "[31m input")

    assert message == "X DuckDB failed: bad input"


def test_handle_cli_errors_hint_reaches_console_not_log(
    capsys: pytest.CaptureFixture[str],
    caplog: LogCaptureFixture,
) -> None:
    """A UserError's hint is rendered to the user but never written to the log.

    `sql_query`'s hint can carry the head of a DuckDB binder/catalog message,
    which — unlike every other hint in the codebase — may include text the
    caller typed into the query (see
    tests/privacy/test_sql_query.py::test_binder_error_head_without_a_line_marker_can_carry_caller_text).
    The file log handler is unfiltered (`_ConsoleNoiseFilter` only guards the
    console handler, per its own docstring), so a hint routed through
    `logger.info` would persist to the durable `cli_YYYY-MM-DD.log`.

    `DatabaseLockError`'s hint is a static, safe string — deliberately chosen
    over `sql_query`'s dynamic one so this test isolates the DELIVERY
    MECHANISM (does a hint reach the console without touching the log?) from
    the content-masking question `test_sql_query.py` already covers.
    """
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.database import DatabaseLockError

    hint_text = "Run 'moneybin db ps' for details or wait and retry"
    with caplog.at_level("INFO"), pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise DatabaseLockError("busy")

    assert hint_text not in caplog.text
    assert hint_text in capsys.readouterr().err


def test_an_unmatched_account_number_is_printed_but_never_logged(
    capsys: pytest.CaptureFixture[str],
    caplog: LogCaptureFixture,
) -> None:
    """A refusal quoting what the caller typed stays out of the log file."""
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.services.account_service import AccountNotFoundError

    with caplog.at_level("DEBUG"), pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise AccountNotFoundError("987654321098", [])

    assert "987654321098" in capsys.readouterr().err
    assert "987654321098" not in caplog.text
    assert "AccountNotFoundError" in caplog.text


def test_handle_cli_errors_translates_file_not_found_in_block(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """FileNotFoundError raised inside the block is classified and exits 1."""
    from moneybin.cli.utils import handle_cli_errors

    with pytest.raises(typer.Exit) as exc_info:
        with handle_cli_errors():
            raise FileNotFoundError("missing.csv")
    assert exc_info.value.exit_code == 1
    err = capsys.readouterr().err
    assert "missing.csv" in err


def test_handle_cli_errors_lets_other_exceptions_propagate() -> None:
    """Non-classified exceptions raised inside the block pass through."""
    from moneybin.cli.utils import handle_cli_errors

    with pytest.raises(RuntimeError, match="boom"):
        with handle_cli_errors():
            raise RuntimeError("boom")


def test_sqlmesh_command_failure_omits_engine_error_text(
    mocker: MockerFixture,
    caplog: LogCaptureFixture,
) -> None:
    """An unrecognized failure reaches the log without the engine's message."""
    from moneybin.cli.utils import sqlmesh_command

    mocker.patch("moneybin.database.get_database")

    with caplog.at_level("DEBUG"), pytest.raises(typer.Exit):
        with sqlmesh_command("Seed materialization"):
            raise duckdb.ConversionException("bad 'SYNTHETIC CAFE ZQ7X'")

    assert "SYNTHETIC CAFE" not in caplog.text
    assert "ZQ7X" not in caplog.text
    assert "Seed materialization failed: ConversionException at" in caplog.text


def test_handle_cli_errors_json_mode_emits_envelope_on_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """With JSON output mode active, classified errors emit a JSON envelope to stdout."""
    import json

    from moneybin.cli.output import OutputFormat
    from moneybin.cli.utils import handle_cli_errors, set_output_flag

    set_output_flag(OutputFormat.JSON)
    with pytest.raises(typer.Exit) as exc_info:
        with handle_cli_errors():
            raise FileNotFoundError("missing.csv")

    assert exc_info.value.exit_code == 1
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "error"
    assert out["error"]["code"] == error_codes.INFRA_FILE_NOT_FOUND
    assert "missing.csv" in out["error"]["message"]


def test_handle_cli_errors_json_mode_no_log_output(
    capsys: pytest.CaptureFixture[str],
    caplog: LogCaptureFixture,
) -> None:
    """With JSON output mode active, error goes to stdout envelope — not to stderr log."""
    from moneybin.cli.output import OutputFormat
    from moneybin.cli.utils import handle_cli_errors, set_output_flag

    set_output_flag(OutputFormat.JSON)
    with caplog.at_level("ERROR"), pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise FileNotFoundError("gone.csv")

    assert "gone.csv" not in caplog.text
    captured = capsys.readouterr()
    assert captured.out.strip()


def test_handle_cli_errors_text_mode_unchanged(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Text mode (default) still prints to stderr and does not emit JSON."""
    from moneybin.cli.output import OutputFormat
    from moneybin.cli.utils import handle_cli_errors, set_output_flag

    set_output_flag(OutputFormat.TEXT)
    with pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise FileNotFoundError("also.csv")

    err = capsys.readouterr().err

    assert "also.csv" in err


def test_error_audit_classification_defaults_high_without_payload_type() -> None:
    """No payload type → conservative HIGH default (never under-report a failure)."""
    from moneybin.cli.utils import (
        _error_audit_classification,  # pyright: ignore[reportPrivateUsage]
    )

    sensitivity, classes = _error_audit_classification(None)
    assert sensitivity == "high"
    assert classes == []


def test_error_audit_classification_falls_back_high_for_an_unclassified_type() -> None:
    """A payload declaring no classes must not audit as 'low'.

    The classification primitive fails closed on an empty class set, and the
    error path has to absorb that rather than raise out of the handler it is
    reporting — a JSON-mode failure must still produce an audit row.
    """
    from moneybin.cli.utils import (
        _error_audit_classification,  # pyright: ignore[reportPrivateUsage]
    )

    assert _error_audit_classification(dict) == ("high", [])


def test_error_audit_classification_derives_critical_from_payload() -> None:
    """A CRITICAL payload type derives 'critical' + its data classes."""
    from moneybin.cli.utils import (
        _error_audit_classification,  # pyright: ignore[reportPrivateUsage]
    )
    from moneybin.privacy.payloads.accounts import AccountDetail

    sensitivity, classes = _error_audit_classification(AccountDetail)
    assert sensitivity == "critical"
    # AccountDetail is CRITICAL via routing_number (account_id is RECORD_ID per D6).
    assert "routing_number" in classes


def test_a_refused_caller_key_reaches_the_console_not_the_log(
    capsys: pytest.CaptureFixture[str],
    caplog: LogCaptureFixture,
) -> None:
    """The log records only the refusal's kind; the terminal shows the key."""
    from moneybin.cli.utils import handle_cli_errors
    from moneybin.services.import_service import CallerKeyRefusalError

    with caplog.at_level("DEBUG"), pytest.raises(typer.Exit):
        with handle_cli_errors():
            raise CallerKeyRefusalError(
                "account_bindings references unknown source key(s).",
                keys=["1234567"],
            )

    assert "CallerKeyRefusalError" in caplog.text
    assert "1234567" not in caplog.text
    err = capsys.readouterr().err
    assert "unknown source key" in err
    assert "1234567" in err


def test_a_refused_caller_key_is_still_a_value_error() -> None:
    """Callers that catch ValueError keep catching the refusal."""
    from moneybin.services.import_service import CallerKeyRefusalError

    assert issubclass(CallerKeyRefusalError, ValueError)
