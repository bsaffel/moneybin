"""`moneybin import diagnose` says why a file would fail, and writes nothing.

smart-import-recovery.md Requirements 12 to 15 and "Security and privacy".
"""

from __future__ import annotations

import json
import socket
from pathlib import Path
from typing import Any

import pytest
from pytest import MonkeyPatch
from pytest_mock import MockerFixture
from typer.testing import CliRunner, Result

from moneybin.cli.commands.import_cmd import app
from moneybin.cli.main import app as root_app
from moneybin.database import (
    DatabaseKeyError,
    DatabaseNotInitializedError,
    get_database,
    register_model_rebuild_hook,
)
from moneybin.metrics.registry import IMPORT_NEEDS_HELP_TOTAL
from moneybin.migrations import record_version
from tests.moneybin.pdf_statement_fixtures import (
    write_credits_first_card_statement_pdf,
    write_holdings_pdf,
    write_scanned_statement_pdf,
)
from tests.moneybin.test_services.test_import_diagnosis import (
    _BAD_AMOUNT_CSV,  # pyright: ignore[reportPrivateUsage]  # synthetic files
    _BAD_DATE_CSV,  # pyright: ignore[reportPrivateUsage]  # synthetic file
    _BAD_DATE_XLSX,  # pyright: ignore[reportPrivateUsage]  # synthetic file
    _CASES,  # pyright: ignore[reportPrivateUsage]  # same files, same reasons
    _GOOD_CSV,  # pyright: ignore[reportPrivateUsage]  # synthetic file
    Writer,
    _text,  # pyright: ignore[reportPrivateUsage]  # synthetic files
)
from tests.moneybin.test_services.test_inbox_outcomes import (
    _balances_only_ofx,  # pyright: ignore[reportPrivateUsage]  # synthetic statement
)

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def resolved_profile(mocker: MockerFixture) -> Any:
    """Stand in for profile resolution, which the sub-app tests do not set up."""
    return mocker.patch("moneybin.cli.utils.resolve_profile")


@pytest.fixture
def profile(consent_db: Path, tmp_path: Path) -> Path:
    """An isolated profile database and an empty folder for its files."""
    folder = tmp_path / "statements"
    folder.mkdir()
    return folder


def _unplaced_pdf(folder: Path) -> Path:
    return write_credits_first_card_statement_pdf(folder, unplaced_row=True)


def _diagnose(path: Path, *flags: str) -> Result:
    return CliRunner().invoke(app, ["diagnose", str(path), *flags])


def _data(result: Result) -> dict[str, Any]:
    return json.loads(result.stdout)["data"]


def _row_counts() -> dict[str, int]:
    with get_database(read_only=True) as db:
        tables = db.execute(
            "SELECT schema_name, table_name FROM duckdb_tables()"
        ).fetchall()
        counts: dict[str, int] = {}
        for schema, table in tables:
            row = db.execute(
                f'SELECT COUNT(*) FROM "{schema}"."{table}"'  # noqa: S608  # catalog names
            ).fetchone()
            assert row is not None
            counts[f"{schema}.{table}"] = row[0]
        return counts


def _listing(folder: Path) -> dict[str, bytes]:
    return {p.name: p.read_bytes() for p in folder.iterdir()}


def _plain_terminal(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.delenv("CLAUDECODE", raising=False)
    monkeypatch.delenv("CODEX_SANDBOX", raising=False)


def _interactive(mocker: MockerFixture, interactive: bool) -> None:
    mocker.patch(
        "moneybin.cli.commands.import_cmd.get_terminal_policy"
    ).return_value.interactive = interactive


def _refuse_network(*_: Any, **__: Any) -> None:
    raise AssertionError("diagnose opened a network connection")


@pytest.mark.parametrize(("write", "reason", "stage", "file_type", "offers"), _CASES)
def test_diagnose_gives_the_reason_an_import_would_and_writes_nothing(
    profile: Path,
    monkeypatch: MonkeyPatch,
    write: Writer,
    reason: str,
    stage: str,
    file_type: str,
    offers: list[str],
) -> None:
    source = write(profile)
    monkeypatch.setattr(socket.socket, "connect", _refuse_network)
    rows_before, files_before = _row_counts(), _listing(profile)
    count = IMPORT_NEEDS_HELP_TOTAL.labels(file_type=file_type, reason=reason)
    before = count._value.get()  # pyright: ignore[reportPrivateUsage]  # no public read

    result = _diagnose(source, "-o", "json")

    assert result.exit_code == 1, result.output
    data = _data(result)
    assert data["outcome"] == "needs_help"
    assert (data["diagnosis"]["reason"], data["diagnosis"]["stage"]) == (reason, stage)
    assert [c["kind"] for c in data["choices"]] == [*offers, "leave"]
    assert _row_counts() == rows_before
    assert _listing(profile) == files_before
    # A diagnosis is not an import result.
    assert count._value.get() == before  # pyright: ignore[reportPrivateUsage]  # no public read


def test_text_output_states_the_reason_and_the_choices(
    profile: Path,
) -> None:
    source = _text("header.csv", "Date,Amount,Description\n")(profile)

    result = _diagnose(source)

    assert result.exit_code == 1
    assert f"{source}: needs help" in result.stdout
    assert "No transaction rows were found." in result.stdout
    assert "1. " in result.stdout
    assert "moneybin import files DOWNLOADED_FILE" in result.stdout


@pytest.mark.parametrize(
    ("write", "outcome", "exit_code"),
    [
        pytest.param(_GOOD_CSV, "imported", 0, id="good-csv"),
        pytest.param(
            write_credits_first_card_statement_pdf,
            "needs_decision",
            0,
            id="card-sign-question",
        ),
        pytest.param(write_holdings_pdf, "kept_as_tables", 0, id="not-a-statement"),
        pytest.param(write_scanned_statement_pdf, "unsupported", 1, id="scan"),
        pytest.param(_text("notes.xyz", "no\n"), "unsupported", 1, id="unknown-type"),
    ],
)
def test_the_other_outcomes(
    profile: Path,
    write: Writer,
    outcome: str,
    exit_code: int,
) -> None:
    source = write(profile)
    rows_before = _row_counts()

    result = _diagnose(source, "-o", "json")
    text = _diagnose(source)

    assert (result.exit_code, text.exit_code) == (exit_code, exit_code), result.output
    assert _data(result)["outcome"] == outcome
    assert outcome in text.stdout
    assert _row_counts() == rows_before
    # The prediction is what the import then reports.
    imported = CliRunner().invoke(
        app, ["files", str(source), "--no-refresh", "-o", "json"]
    )
    data = json.loads(imported.stdout)["data"]
    # A single file that stops to ask reports the question itself.
    [row] = data.get("files", [data])
    assert row["outcome"] == outcome


def test_without_a_database_a_bad_file_still_gets_its_reason(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    mocker.patch(
        "moneybin.services.import_service.get_database",
        side_effect=DatabaseNotInitializedError("no database"),
    )
    bad = _text("header.csv", "Date,Amount,Description\n")(tmp_path)

    result = _diagnose(bad, "-o", "json")
    good = _diagnose(_GOOD_CSV(tmp_path), "-o", "json")

    assert result.exit_code == 1, result.output
    assert _data(result)["diagnosis"]["reason"] == "no_rows"
    # Accounts cannot be checked, so nothing is promised.
    assert _data(good)["outcome"] == "needs_decision"


@pytest.mark.parametrize(
    ("write", "reason"),
    [
        pytest.param(_BAD_DATE_CSV, "date_format_mismatch", id="csv-dates"),
        pytest.param(_BAD_DATE_XLSX, "date_format_mismatch", id="xlsx-dates"),
        pytest.param(_BAD_AMOUNT_CSV, "rows_rejected", id="csv-amounts"),
    ],
)
def test_without_a_database_bad_values_still_get_their_reason(
    tmp_path: Path, mocker: MockerFixture, write: Writer, reason: str
) -> None:
    mocker.patch(
        "moneybin.services.import_service.get_database",
        side_effect=DatabaseNotInitializedError("no database"),
    )

    result = _diagnose(write(tmp_path), "-o", "json")

    assert result.exit_code == 1, result.output
    assert _data(result)["diagnosis"]["reason"] == reason


def test_diagnosing_an_ofx_file_creates_no_data_folder(
    profile: Path, mocker: MockerFixture
) -> None:
    data_folder = profile.parent / "raw"
    mocker.patch("moneybin.config.get_raw_data_path", return_value=data_folder)
    source = _text("balances.ofx", _balances_only_ofx())(profile)

    result = _diagnose(source, "-o", "json")

    assert _data(result)["diagnosis"]["reason"] == "balances_only"
    assert not data_folder.exists()


def test_a_file_already_imported_says_so(
    profile: Path,
) -> None:
    source = _GOOD_CSV(profile)
    imported = CliRunner().invoke(
        app,
        [
            "confirm",
            str(source),
            "--accept",
            "--new-account",
            "Jam Jar",
            "--no-refresh",
        ],
    )
    assert imported.exit_code == 0, imported.output
    rows_before = _row_counts()

    result = _diagnose(source, "-o", "json")

    assert result.exit_code == 0, result.output
    assert _data(result)["outcome"] == "already_imported"
    assert _row_counts() == rows_before


@pytest.mark.parametrize(
    ("write", "own_line"),
    [
        pytest.param(_BAD_AMOUNT_CSV, "-7319.53canary", id="csv"),
        pytest.param(_unplaced_pdf, "ANNUAL FEE", id="pdf"),
    ],
)
def test_only_a_plain_terminal_shows_the_unreadable_line(
    profile: Path,
    monkeypatch: MonkeyPatch,
    mocker: MockerFixture,
    write: Writer,
    own_line: str,
) -> None:
    source = write(profile)
    _plain_terminal(monkeypatch)
    _interactive(mocker, False)
    piped = _diagnose(source)
    _interactive(mocker, True)

    terminal = _diagnose(source)
    as_json = _diagnose(source, "-o", "json")
    monkeypatch.setenv("CLAUDECODE", "1")
    agent = _diagnose(source)

    assert _data(as_json)["diagnosis"]["rows_not_placed"] >= 1
    assert own_line in terminal.stdout
    assert own_line not in as_json.output
    # An unrecognized AI app reads a pipe, not a terminal.
    assert own_line not in piped.output
    assert own_line not in agent.output
    assert "could not be placed" in agent.stdout


def test_an_imported_file_is_not_read_again(
    profile: Path, mocker: MockerFixture
) -> None:
    source = _GOOD_CSV(profile)
    imported = CliRunner().invoke(
        app,
        [
            "confirm",
            str(source),
            "--accept",
            "--new-account",
            "Jam Jar",
            "--no-refresh",
        ],
    )
    assert imported.exit_code == 0, imported.output
    # As for a file that only imports with read options such as --delimiter.
    mocker.patch(
        "moneybin.services.import_service._read_tabular",
        side_effect=ValueError("unreadable by detection alone"),
    )

    result = _diagnose(source, "-o", "json")

    assert result.exit_code == 0, result.output
    assert _data(result)["outcome"] == "already_imported"


def test_text_output_says_why_a_file_was_not_opened(profile: Path) -> None:
    missing = profile / "nowhere.csv"

    result = _diagnose(missing)
    data = _data(_diagnose(missing, "-o", "json"))

    assert data["diagnosis"]["reason"] == "file_not_opened"
    assert f"Error: {data['error']}" in result.stdout


def test_a_locked_database_promises_no_question(
    tmp_path: Path, mocker: MockerFixture
) -> None:
    mocker.patch(
        "moneybin.services.import_service.get_database",
        side_effect=DatabaseKeyError("locked"),
    )

    good = _diagnose(_GOOD_CSV(tmp_path))
    bad = _diagnose(_text("header.csv", "Date,Amount,Description\n")(tmp_path))

    assert good.exit_code != 0
    assert "needs_decision" not in good.stdout
    # A file that cannot be read still gets its reason.
    assert "No transaction rows were found." in bad.stdout


def test_diagnose_refuses_an_outdated_profile_instead_of_upgrading_it(
    profile: Path, mocker: MockerFixture
) -> None:
    with get_database(read_only=False) as db:
        record_version(db, "moneybin", "0.0.0-older")
    rebuild = mocker.Mock()
    register_model_rebuild_hook(rebuild)
    mocker.patch("moneybin.database._migration_check_done", set[Path]())
    upgrade = mocker.patch("moneybin.database._upgrade_then_reopen_read_only")
    source = _GOOD_CSV(profile)

    try:
        result = _diagnose(source, "-o", "json")
    finally:
        register_model_rebuild_hook(None)

    assert result.exit_code == 1, result.output
    assert "db migrate apply" in result.stdout
    rebuild.assert_not_called()
    upgrade.assert_not_called()


def test_diagnose_without_a_profile_starts_no_setup(
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    mocker: MockerFixture,
    resolved_profile: Any,
) -> None:
    mocker.stop(resolved_profile)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    monkeypatch.delenv("MONEYBIN_PROFILE", raising=False)
    mocker.patch("moneybin.config._current_profile", None)
    mocker.patch("moneybin.config._current_settings", None)
    setup = mocker.patch("moneybin.cli.utils.ensure_default_profile")

    result = CliRunner().invoke(
        root_app, ["import", "diagnose", str(_GOOD_CSV(tmp_path)), "-o", "json"]
    )

    assert result.exit_code == 1, result.output
    assert "No profile selected" in result.stdout
    setup.assert_not_called()
    assert not (home / "profiles").exists()
