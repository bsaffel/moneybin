"""Every import command and MCP import tool reports what a file came to.

smart-import-recovery.md Requirements 1, 3 and 24: the same outcome, row count
and row kind on the CLI and MCP, equal to ``app.import_log`` where a row exists.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from pytest import MonkeyPatch
from pytest_mock import MockerFixture
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.config import (
    clear_settings_cache,
    get_current_profile,
    get_settings,
    set_current_profile,
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp.tools.import_tools import (
    import_confirm_coarse,
    import_files_coarse,
    import_preview_coarse,
)
from moneybin.orchestration.refresh import RefreshResult
from moneybin.services.import_service import (
    ImportResult,
    ImportService,
    confirm_outcome_errors,
)
from tests.moneybin.pdf_disclosure_helpers import use_mcp_host
from tests.moneybin.pdf_statement_fixtures import (
    write_canary_statement_pdf,
    write_card_statement_pdf,
    write_card_text_only_pdf,
    write_checking_statement_pdf,
    write_holdings_pdf,
    write_plain_text_pdf,
    write_scanned_statement_pdf,
)
from tests.moneybin.test_services.test_import_binding import (
    _MINIMAL_OFX,  # pyright: ignore[reportPrivateUsage]  # shared gate fixture
    _OFX_TWIN,  # pyright: ignore[reportPrivateUsage]
    _seed_twin,  # pyright: ignore[reportPrivateUsage]
)
from tests.moneybin.test_services.test_inbox_outcomes import (
    _SAMPLE_OFX,  # pyright: ignore[reportPrivateUsage]  # synthetic sample statement
    _balances_only_ofx,  # pyright: ignore[reportPrivateUsage]  # the same synthetic file the drain is tested with
)

pytestmark = pytest.mark.integration

# filename -> (outcome, row_kind, error_code)
_EXPECTED: dict[str, tuple[str, str, str | None]] = {
    "checking.pdf": ("imported", "transactions", None),
    "holdings.pdf": ("kept_as_tables", "table_rows", None),
    "mystery.csv": ("needs_decision", "transactions", None),
    "corrupt.ofx": ("needs_help", "transactions", "infra_invalid_input"),
    "balances-only.ofx": (
        "needs_help",
        "transactions",
        "no_transactions_balances_loaded",
    ),
    "plain-text.pdf": ("unsupported", "transactions", "import_pdf_no_tables"),
    "scanned.pdf": ("unsupported", "transactions", "import_pdf_no_text_layer"),
    "notes.xyz": ("unsupported", "transactions", "unsupported_file_type"),
}
_EXIT_1 = [
    name
    for name, (outcome, _, _) in _EXPECTED.items()
    if outcome in ("needs_help", "unsupported")
]
_COUNTS = {
    "imported": 1,
    "needs_decision": 1,
    "needs_help": 2,
    "kept_as_tables": 1,
    "unsupported": 3,
}

Import = Callable[[list[Path]], Awaitable[dict[str, Any]]]

# A built-in (Tiller) layout: imports without a confirmation step.
_KNOWN_LAYOUT_CSV = (
    "Date,Description,Category,Amount,Account,Account #,Institution,Transaction ID\n"
    "01/05/2026,Coffee,Dining,-4.50,Everyday,1234,Example Bank,t-1\n"
    "01/06/2026,Paycheck,Income,100.00,Everyday,1234,Example Bank,t-2\n"
)

# filename -> (predicted outcome, row_kind)
_PREVIEWS: dict[str, tuple[str, str]] = {
    "checking.pdf": ("imported", "transactions"),
    "known.csv": ("imported", "transactions"),
    "sample.ofx": ("imported", "transactions"),
    "holdings.pdf": ("kept_as_tables", "table_rows"),
    "mystery.csv": ("needs_decision", "transactions"),
    "card.pdf": ("needs_decision", "transactions"),
    "header-only.csv": ("needs_help", "transactions"),
    "card-text.pdf": ("needs_help", "transactions"),
    "unknown-layout.pdf": ("needs_help", "transactions"),
    "corrupt.ofx": ("needs_help", "transactions"),
    "balances-only.ofx": ("needs_help", "transactions"),
    "plain-text.pdf": ("unsupported", "transactions"),
    "scanned.pdf": ("unsupported", "transactions"),
    "notes.xyz": ("unsupported", "transactions"),
}


# An unsaved layout with no account named: only `import confirm` can load it.
_NEW_LAYOUT_CSV = (
    "Date,Amount,Description\n2026-01-05,-4.50,Coffee\n2026-01-06,-10.00,Tea\n"
)


@pytest.fixture
def files(consent_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch) -> Path:
    """A folder holding one synthetic file per case, in an isolated profile."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)
    folder = tmp_path / "statements"
    folder.mkdir()
    for name, writer in (
        ("checking.pdf", write_checking_statement_pdf),
        ("holdings.pdf", write_holdings_pdf),
        ("plain-text.pdf", write_plain_text_pdf),
        ("scanned.pdf", write_scanned_statement_pdf),
        ("card.pdf", write_card_statement_pdf),
        ("card-text.pdf", write_card_text_only_pdf),
        ("unknown-layout.pdf", write_canary_statement_pdf),
    ):
        build = tmp_path / name.removesuffix(".pdf")
        build.mkdir()
        shutil.copy(writer(build), folder / name)
    (folder / "mystery.csv").write_text("foo,bar,baz\n1,2,3\n")
    (folder / "corrupt.ofx").write_text("OFXHEADER:100\nnot an ofx body\n")
    (folder / "balances-only.ofx").write_text(_balances_only_ofx())
    (folder / "notes.xyz").write_text("just notes\n")
    (folder / "header-only.csv").write_text("Date,Description,Amount\n")
    (folder / "known.csv").write_text(_KNOWN_LAYOUT_CSV)
    (folder / "sample.ofx").write_text(_SAMPLE_OFX.read_text())
    (folder / "new.csv").write_text(_NEW_LAYOUT_CSV)
    return folder


def _cli(paths: list[Path]) -> tuple[int, dict[str, Any]]:
    result = CliRunner().invoke(
        app, ["files", *map(str, paths), "--no-refresh", "-o", "json"]
    )
    return result.exit_code, json.loads(result.stdout)


@pytest.fixture(params=["cli", "mcp"])
def import_paths(request: pytest.FixtureRequest) -> Import:
    """Import paths through the named surface; return the response envelope."""

    async def _run_cli(paths: list[Path]) -> dict[str, Any]:
        return _cli(paths)[1]

    async def _run_mcp(paths: list[Path]) -> dict[str, Any]:
        env = await import_files_coarse(paths=[str(p) for p in paths], refresh=False)
        return json.loads(env.to_json())

    return {"cli": _run_cli, "mcp": _run_mcp}[request.param]


def _log_row(source: Path) -> tuple[str, int] | None:
    with get_database(read_only=True) as db:
        rows = db.execute(
            "SELECT outcome, rows_imported FROM app.import_log "
            "WHERE source_file IN (?, ?)",
            [str(source), str(source.resolve())],
        ).fetchall()
    assert len(rows) <= 1
    return rows[0] if rows else None


def _assert_row(row: dict[str, Any], source: Path) -> None:
    outcome, row_kind, error_code = _EXPECTED[source.name]
    assert (row["outcome"], row["row_kind"], row.get("error_code")) == (
        outcome,
        row_kind,
        error_code,
    ), source.name
    logged = _log_row(source)
    if logged is not None:
        assert logged == (row["outcome"], row["row_count"]), source.name
    if outcome in ("imported", "kept_as_tables"):
        assert row["status"] == "imported"
        assert row["row_count"] == row["rows_loaded"] > 0
    else:
        assert row["row_count"] == 0
        expected = "confirmation_required" if outcome == "needs_decision" else "failed"
        assert row["status"] == expected, source.name


async def test_a_batch_continues_past_each_outcome_and_sums_them_up(
    files: Path, import_paths: Import
) -> None:
    paths = [files / name for name in _EXPECTED]

    body = await import_paths(paths)

    rows = body["data"]["files"]
    assert [Path(r["path"]).name for r in rows] == list(_EXPECTED)
    for row, source in zip(rows, paths, strict=True):
        _assert_row(row, source)
    data = body["data"]
    assert data["outcome_counts"] == _COUNTS
    assert (data["imported_count"], data["failed_count"]) == (2, 5)


@pytest.mark.parametrize("name", _EXPECTED)
async def test_one_file_reports_the_same_outcome(
    files: Path, import_paths: Import, name: str
) -> None:
    body = await import_paths([files / name])

    data = body["data"]
    if "files" not in data:  # the CLI's flat confirmation envelope for one file
        assert data["status"] == "confirmation_required"
        _assert_row(data, files / name)
        return
    [row] = data["files"]
    _assert_row(row, files / name)
    assert data["outcome_counts"] == {row["outcome"]: 1}


@pytest.mark.parametrize("name", _EXIT_1)
def test_cli_exits_1_when_a_file_needs_help_or_is_unsupported(
    files: Path, name: str
) -> None:
    exit_code, body = _cli([files / name])

    assert exit_code == 1
    assert body["status"] == "error"
    assert body["data"]["imported_count"] == 0


def test_cli_text_never_words_a_file_with_no_rows_as_imported(files: Path) -> None:
    result = CliRunner().invoke(
        app, ["files", str(files / "balances-only.ofx"), "--no-refresh"]
    )

    assert result.exit_code == 1
    text = " ".join(result.output.split())  # the receipt wraps long lines
    assert "0 of 1 imported" in text
    assert "needs_help, 0 transactions" in text


@pytest.mark.parametrize(
    ("name", "phrase"),
    [
        ("checking.pdf", "imported, "),
        ("holdings.pdf", "kept_as_tables, "),
        ("mystery.csv", "needs_decision, 0 transactions"),
    ],
)
def test_cli_text_names_the_outcome_and_row_kind_of_one_file(
    files: Path, name: str, phrase: str
) -> None:
    result = CliRunner().invoke(app, ["files", str(files / name), "--no-refresh"])

    text = " ".join(result.output.split())
    assert phrase in text
    if name == "holdings.pdf":
        assert "table rows" in text


def test_cli_text_batch_ends_with_an_outcome_summary(files: Path) -> None:
    result = CliRunner().invoke(
        app, ["files", *(str(files / name) for name in _EXPECTED), "--no-refresh"]
    )

    assert result.exit_code == 1
    text = " ".join(result.stdout.split())  # the receipt wraps long lines
    for name, count in _COUNTS.items():
        assert f"{count} {name}" in text


def _result_fields(body: dict[str, Any]) -> dict[str, Any]:
    """Where a result names its outcome: its data, or its error's details."""
    return body["data"] if body["status"] == "ok" else body["error"]["details"]


def _outcome(row: dict[str, Any]) -> tuple[str, int, str]:
    return row["outcome"], row["row_count"], row["row_kind"]


Preview = Callable[[Path], Awaitable[dict[str, Any]]]
_REPEAT_CAVEAT = "Preview does not check whether this file was already imported."


def _cli_preview(path: Path) -> tuple[int, dict[str, Any]]:
    result = CliRunner().invoke(app, ["preview", str(path), "-o", "json"])
    return result.exit_code, json.loads(result.stdout)


@pytest.fixture(params=["cli", "mcp"])
def preview_path(request: pytest.FixtureRequest) -> Preview:
    """Preview one file through the named surface; return the response envelope."""

    async def _run_cli(path: Path) -> dict[str, Any]:
        return _cli_preview(path)[1]

    async def _run_mcp(path: Path) -> dict[str, Any]:
        env = await import_preview_coarse(file_path=str(path))
        return json.loads(env.to_json())

    return {"cli": _run_cli, "mcp": _run_mcp}[request.param]


@pytest.mark.parametrize("name", _PREVIEWS)
async def test_preview_predicts_what_the_import_then_reports(
    files: Path, preview_path: Preview, name: str
) -> None:
    outcome, row_kind = _PREVIEWS[name]
    source = files / name

    predicted = _result_fields(await preview_path(source))

    assert (predicted["outcome"], predicted["row_kind"]) == (outcome, row_kind)
    assert (predicted["row_count"] > 0) == (outcome in ("imported", "kept_as_tables"))
    assert _log_row(source) is None  # a preview saves nothing

    imported = await import_files_coarse(paths=[str(source)], refresh=False)
    [row] = json.loads(imported.to_json())["data"]["files"]
    assert _outcome(row) == _outcome(predicted)


@pytest.mark.parametrize("name", _PREVIEWS)
def test_cli_preview_exit_code_and_wording(files: Path, name: str) -> None:
    outcome, _ = _PREVIEWS[name]

    exit_code, _ = _cli_preview(files / name)
    text = CliRunner().invoke(app, ["preview", str(files / name)])

    # OFX has no preview step, so asking for one is refused whatever it holds.
    failed = outcome in ("needs_help", "unsupported") or name.endswith(".ofx")
    assert (exit_code, text.exit_code) == ((1, 1) if failed else (0, 0))
    words = " ".join(text.output.split())
    assert f"Would import: {outcome}, " in words
    # Only a prediction that rows would land can be wrong about a repeat file.
    assert (_REPEAT_CAVEAT in words) == (outcome in ("imported", "kept_as_tables"))


@pytest.mark.parametrize("name", _PREVIEWS)
async def test_mcp_preview_says_repeat_files_are_not_checked(
    files: Path, name: str
) -> None:
    outcome, _ = _PREVIEWS[name]

    env = await import_preview_coarse(file_path=str(files / name))

    assert (_REPEAT_CAVEAT in env.to_json()) == (
        outcome in ("imported", "kept_as_tables")
    )


@dataclass(frozen=True)
class Confirm:
    """Confirm one file through a surface, giving only the answers passed."""

    surface: str

    async def __call__(
        self,
        path: Path,
        *,
        account: str | None = None,
        new_account: str | None = None,
        sign: bool = False,
    ) -> dict[str, Any]:
        if self.surface == "cli":
            args = ["confirm", str(path), "--accept", "-o", "json"]
            args += ["--account", account] if account else []
            args += ["--new-account", new_account] if new_account else []
            result = CliRunner().invoke(app, args)
            body = json.loads(result.stdout)
            assert result.exit_code == (body["status"] == "error"), result.output
            return body
        preview = await import_preview_coarse(file_path=str(path))
        preview_id = json.loads(preview.to_json())["data"]["preview_id"]
        env = await import_confirm_coarse(
            preview_id, account=account, new_account=new_account
        )
        body = json.loads(env.to_json())
        details: dict[str, Any] = body.get("error", {}).get("details", {})
        if sign and "confirmation_token" in details:  # a person said yes
            env = await import_confirm_coarse(
                preview_id,
                new_account=new_account,
                confirmation_token=details["confirmation_token"],
                approved_sign_convention=details["sign_convention"],
            )
            body = json.loads(env.to_json())
        return body


@pytest.fixture(params=["cli", "mcp"])
def confirm(request: pytest.FixtureRequest) -> Confirm:
    return Confirm(request.param)


async def test_confirm_reports_what_it_saved(files: Path, confirm: Confirm) -> None:
    source = files / "new.csv"

    body = await confirm(source, new_account="Test Checking")

    assert body["status"] == "ok"
    assert _outcome(body["data"]) == ("imported", 2, "transactions")
    assert _log_row(source) == ("imported", 2)


async def test_confirm_that_still_needs_an_answer_needs_decision(
    files: Path, confirm: Confirm
) -> None:
    source = files / "new.csv"

    body = await confirm(source)

    assert body["data"]["status"] == "confirmation_required"
    assert _outcome(body["data"]) == ("needs_decision", 0, "transactions")
    assert _log_row(source) is None


async def test_confirm_reports_a_sign_gate_and_then_the_import(files: Path) -> None:
    # MCP only: on the CLI, --accept is itself the person's answer for a PDF.
    confirm, source = Confirm("mcp"), files / "card.pdf"

    stopped = _result_fields(await confirm(source))

    assert _outcome(stopped) == ("needs_decision", 0, "transactions")
    assert _log_row(source) is None

    body = await confirm(source, sign=True)

    assert body["status"] == "ok"
    saved = _outcome(body["data"])
    assert (saved[0], saved[2]) == ("imported", "transactions")
    assert _log_row(source) == saved[:2]


async def test_confirm_never_reports_a_file_with_no_rows_as_imported(
    files: Path, confirm: Confirm
) -> None:
    source = files / "header-only.csv"

    body = await confirm(source, new_account="Test Checking")

    assert body["status"] == "error"
    fields = _result_fields(body)
    assert _outcome(fields) == ("needs_help", 0, "transactions")
    logged = _log_row(source)
    assert logged is None or logged == ("needs_help", 0)


async def test_confirm_that_lands_no_rows_is_an_error(
    files: Path, confirm: Confirm, mocker: MockerFixture
) -> None:
    source = files / "new.csv"
    mocker.patch.object(
        ImportService,
        "import_file",
        return_value=ImportResult(
            file_path=str(source),
            file_type="csv",
            import_id="saved-import",
            outcome="needs_help",
        ),
    )

    body = await confirm(source, new_account="Test Checking")

    assert body["status"] == "error"
    assert body["error"]["code"] == "import_no_transactions_imported"
    details = body["error"]["details"]
    assert details["reason"] == "no_transactions_imported"
    assert _outcome(details) == ("needs_help", 0, "transactions")


async def test_confirm_naming_an_unknown_account_still_needs_a_decision(
    files: Path, confirm: Confirm
) -> None:
    source = files / "new.csv"

    body = await confirm(source, account="No Such Account")

    assert body["status"] == "error"
    assert _outcome(body["error"]["details"]) == ("needs_decision", 0, "transactions")
    assert _log_row(source) is None


def test_cli_confirm_of_a_scan_reports_the_logged_outcome(files: Path) -> None:
    source = files / "scanned.pdf"
    result = CliRunner().invoke(app, ["confirm", str(source), "--accept", "-o", "json"])

    assert result.exit_code == 1
    fields = _result_fields(json.loads(result.stdout))
    assert _outcome(fields) == ("unsupported", 0, "transactions")
    assert _log_row(source) == ("unsupported", 0)


def test_cli_confirm_text_names_the_outcome(files: Path) -> None:
    runner = CliRunner()
    source = str(files / "new.csv")

    stopped = runner.invoke(app, ["confirm", source, "--accept"])
    unknown = runner.invoke(
        app, ["confirm", source, "--accept", "--account", "No Such Account"]
    )
    saved = runner.invoke(
        app, ["confirm", source, "--accept", "--new-account", "Test Checking"]
    )

    assert (stopped.exit_code, unknown.exit_code, saved.exit_code) == (1, 1, 0)
    for result, phrase in (
        (stopped, "needs_decision, 0 transactions"),
        (unknown, "needs_decision, 0 transactions"),
        (saved, "imported, 2 transactions"),
    ):
        assert phrase in " ".join(result.output.split())


def _fail_the_refresh(mocker: MockerFixture) -> None:
    mocker.patch(
        "moneybin.services.import_service._refresh",
        return_value=RefreshResult(
            applied=False, duration_seconds=0.1, error="apply reported no plan"
        ),
    )


def test_cli_reports_the_saved_file_when_the_refresh_after_it_fails(
    files: Path, mocker: MockerFixture
) -> None:
    _fail_the_refresh(mocker)
    source = files / "known.csv"

    result = CliRunner().invoke(app, ["files", str(source), "-o", "json"])

    assert result.exit_code == 1
    data = json.loads(result.stdout)["data"]
    [row] = data["files"]
    assert _outcome(row) == ("imported", 2, "transactions")
    assert row["status"] == "imported"
    assert _log_row(source) == ("imported", 2)
    with get_database(read_only=True) as db:
        [(import_id,)] = db.execute("SELECT import_id FROM app.import_log").fetchall()
    assert row["import_id"] == import_id
    assert data["transforms_error"] == "apply reported no plan"
    assert data["transforms_applied"] is False


def test_cli_text_reports_the_saved_file_when_the_refresh_after_it_fails(
    files: Path, mocker: MockerFixture
) -> None:
    _fail_the_refresh(mocker)

    result = CliRunner().invoke(app, ["files", str(files / "known.csv")])

    assert result.exit_code == 1
    text = " ".join(result.output.split())
    assert "imported, 2 transactions" in text
    assert "apply reported no plan" in text


@pytest.mark.parametrize("name", ["corrupt.pdf", "plain-text.pdf", "scanned.pdf"])
async def test_an_unreadable_pdf_gets_a_row_when_the_client_answers_prompts(
    files: Path, mocker: MockerFixture, name: str
) -> None:
    mocker.patch(
        "moneybin.mcp.tools.import_tools.supports_direct_input", return_value=True
    )
    (files / "corrupt.pdf").write_text("%PDF-1.7\nnot a pdf\n")
    source = files / name
    expected = "needs_help" if name == "corrupt.pdf" else "unsupported"

    env = await import_files_coarse(paths=[str(source)], refresh=False)

    [row] = json.loads(env.to_json())["data"]["files"]
    assert (row["status"], *_outcome(row)) == ("failed", expected, 0, "transactions")
    assert _log_row(source) == (expected, 0)


async def test_an_oversize_pdf_refusal_names_needs_help(
    files: Path, mocker: MockerFixture
) -> None:
    mocker.patch(
        "moneybin.mcp.tools.import_tools.supports_direct_input", return_value=True
    )
    settings = get_settings()
    limited = settings.import_.model_copy(update={"pdf_preview_size_limit_mb": 0})
    mocker.patch(
        "moneybin.config.get_settings",
        return_value=settings.model_copy(update={"import_": limited}),
    )

    env = await import_files_coarse(paths=[str(files / "plain-text.pdf")])

    assert env.error is not None
    assert env.error.details == {
        "outcome": "needs_help",
        "row_count": 0,
        "row_kind": "transactions",
    }


_MISSING = ("needs_help", 0, "transactions")


def test_cli_files_reports_a_missing_file_as_needs_help(files: Path) -> None:
    exit_code, body = _cli([files / "gone.csv"])

    assert exit_code == 1
    assert body["status"] == "error"
    [row] = body["data"]["files"]
    assert _outcome(row) == _MISSING
    assert (row["status"], row["error_code"]) == ("failed", "infra_file_not_found")


@pytest.mark.parametrize("command", [["confirm", "--accept"], ["preview"]])
def test_cli_refusal_of_a_missing_file_names_needs_help(
    files: Path, command: list[str]
) -> None:
    result = CliRunner().invoke(app, [*command, str(files / "gone.csv"), "-o", "json"])

    assert result.exit_code == 1
    error = json.loads(result.stdout)["error"]
    assert error["code"] == "infra_file_not_found"
    assert _outcome(error["details"]) == _MISSING


_REPEAT = ("already_imported", 0, "transactions")


@pytest.mark.parametrize("name", ["known.csv", "sample.ofx", "checking.pdf"])
async def test_a_repeat_file_is_already_imported_and_logs_nothing(
    files: Path, import_paths: Import, name: str
) -> None:
    source = files / name
    first = (await import_paths([source]))["data"]["files"][0]
    logged = _log_row(source)

    body = await import_paths([source])

    [row] = body["data"]["files"]
    assert body["status"] == "ok"
    assert (row["status"], *_outcome(row)) == ("already_imported", *_REPEAT)
    assert row["import_id"] == first["import_id"]  # the row that holds the file
    assert body["data"]["outcome_counts"] == {"already_imported": 1}
    assert _log_row(source) == logged == ("imported", first["row_count"])


async def test_confirming_a_repeat_file_is_already_imported(
    files: Path, confirm: Confirm
) -> None:
    source = files / "new.csv"
    await confirm(source, new_account="Test Checking")

    body = await confirm(source, account="Test Checking")

    assert body["status"] == "ok"
    assert body["data"]["status"] == "already_imported"
    assert _outcome(body["data"]) == _REPEAT
    assert _log_row(source) == ("imported", 2)


def test_cli_text_says_a_repeat_file_was_already_imported(files: Path) -> None:
    source = str(files / "known.csv")
    runner = CliRunner()
    runner.invoke(app, ["files", source, "--no-refresh"])

    result = runner.invoke(app, ["files", source, "--no-refresh"])

    assert result.exit_code == 0
    text = " ".join(result.output.split())
    assert "Already imported, nothing to do" in text
    assert "already_imported, 0 transactions" in text


async def test_a_missing_pdf_gets_a_row_when_the_client_answers_prompts(
    files: Path, mocker: MockerFixture
) -> None:
    mocker.patch(
        "moneybin.mcp.tools.import_tools.supports_direct_input", return_value=True
    )

    env = await import_files_coarse(paths=[str(files / "gone.pdf")], refresh=False)

    [row] = json.loads(env.to_json())["data"]["files"]
    assert (row["status"], *_outcome(row)) == ("failed", *_MISSING)
    assert row["error_code"] == "infra_file_not_found"


def test_confirm_error_keeps_the_logged_row_count() -> None:
    attempt = MagicMock(logged=MagicMock(return_value=("imported", 3)))

    with pytest.raises(UserError) as caught, confirm_outcome_errors(attempt):
        raise UserError("boom", code="mutation_invalid_input")

    assert caught.value.details == {
        "outcome": "imported",
        "row_count": 3,
        "row_kind": "transactions",
    }


def test_cli_json_preview_flags_a_disputed_header(files: Path) -> None:
    source = files / "data-before-header.csv"
    source.write_text(
        "2026-01-01,42.50,Coffee\n"
        "2026-01-02,10.00,Tea\n"
        "Date,Amount,Description\n"
        "2026-01-03,5.00,Snack\n"
    )

    _, body = _cli_preview(source)

    assert body["data"]["header_position_ambiguous"] is True
    assert body["data"]["header_position_ambiguous_rows"]


@pytest.mark.parametrize(("bad_rows", "outcome"), [(1, "imported"), (2, "needs_help")])
async def test_preview_does_not_count_rows_the_import_rejects(
    files: Path, preview_path: Preview, bad_rows: int, outcome: str
) -> None:
    source = files / "known.csv"
    text = source.read_text()
    for good in ["01/05/2026", "01/06/2026"][:bad_rows]:
        text = text.replace(good, "13/45/2026")
    source.write_text(text)

    predicted = _result_fields(await preview_path(source))

    imported = await import_files_coarse(paths=[str(source)], refresh=False)
    [row] = json.loads(imported.to_json())["data"]["files"]
    assert (row["outcome"], row["row_count"]) == (outcome, 2 - bad_rows)
    assert _outcome(predicted) == _outcome(row)


async def test_ofx_preview_predicts_the_account_stop(
    files: Path, preview_path: Preview
) -> None:
    with get_database(read_only=False) as db:
        _seed_twin(db, _OFX_TWIN)
    source = files / "twin.ofx"
    shutil.copy(_MINIMAL_OFX, source)

    predicted = _result_fields(await preview_path(source))

    imported = await import_files_coarse(paths=[str(source)], refresh=False)
    [row] = json.loads(imported.to_json())["data"]["files"]
    assert row["outcome"] == "needs_decision"
    assert _outcome(predicted) == _outcome(row)


async def test_preview_of_an_unconvertible_amount_needs_help(
    files: Path, preview_path: Preview
) -> None:
    source = files / "known.csv"
    source.write_text(source.read_text().replace("-4.50", "-99999999999999999.99"))

    predicted = _result_fields(await preview_path(source))

    imported = await import_files_coarse(paths=[str(source)], refresh=False)
    [row] = json.loads(imported.to_json())["data"]["files"]
    assert row["outcome"] == "needs_help"
    assert _outcome(predicted) == _outcome(row)


async def test_mcp_preview_predicts_an_agent_self_accept(
    files: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setenv("MONEYBIN_IMPORT___SELF_ACCEPT_HIGH", "true")
    profile = get_current_profile()
    clear_settings_cache()
    set_current_profile(profile)
    assert get_settings().import_.self_accept_high is True
    source = files / "unseen.csv"
    source.write_text(
        "Transaction Date,Description,Amount,Account,Account #\n"
        "01/13/2026,Coffee,-4.50,Everyday,1234\n"
        "01/14/2026,Paycheck,100.00,Everyday,1234\n"
    )

    env = await import_preview_coarse(file_path=str(source))
    predicted = _result_fields(json.loads(env.to_json()))

    imported = await import_files_coarse(paths=[str(source)], refresh=False)
    [row] = json.loads(imported.to_json())["data"]["files"]
    assert row["outcome"] == "imported"
    assert _outcome(predicted) == _outcome(row)
