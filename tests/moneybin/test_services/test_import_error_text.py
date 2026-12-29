"""No import or refresh error repeats text that can come from the file."""

from __future__ import annotations

import json
import logging
import shutil
from collections.abc import Callable
from decimal import InvalidOperation
from pathlib import Path
from typing import Any

import openpyxl
import pytest
from typer.testing import CliRunner, Result

from moneybin.cli.commands.import_cmd import app
from moneybin.database import get_database
from moneybin.extractors.ofx.extractor import OFXExtractor
from moneybin.matching.engine import TransactionMatcher
from moneybin.mcp.tools.import_tools import import_confirm, import_files, import_preview
from moneybin.orchestration.refresh import refresh
from moneybin.services.categorization.orchestrator import CategorizationOrchestrator
from moneybin.services.import_service import ImportService

pytestmark = pytest.mark.integration

_CANARY = "CANARY-PAYEE-QX7731"
_SAMPLE_OFX = Path(__file__).parents[2] / "fixtures" / "sample_statement.qfx"


@pytest.fixture
def folder(consent_db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    folder = tmp_path / "statements"
    folder.mkdir()
    return folder


def _csv(folder: Path) -> Path:
    path = folder / "rows.csv"
    path.write_text(f"Date,Amount,{_CANARY}\n2026-01-02,-1.00,one\n")
    return path


def _ofx_org(folder: Path) -> Path:
    """An institution name with no letter a-z, so no identifier comes of it."""
    text = _SAMPLE_OFX.read_text()
    start = text.index("<ORG>") + len("<ORG>")
    end = min(i for i in (text.find("<", start), text.find("\n", start)) if i > 0)
    path = folder / "statement.qfx"
    path.write_text(text[:start] + "銀行カナリア" + text[end:])
    return path


def _xlsx(folder: Path) -> Path:
    book = openpyxl.Workbook()
    sheet = book.active
    assert sheet is not None
    sheet.title = _CANARY
    sheet.append(["Date", "Amount", "Description"])
    sheet.append(["2026-01-02", -1.0, "one"])
    path = folder / "book.xlsx"
    book.save(path)
    return path


def _cli(*args: str) -> Result:
    return CliRunner().invoke(app, list(args))


def _said(result: Result) -> str:
    """Everything a run said, an escaping exception included."""
    return result.output + ("" if result.exception is None else repr(result.exception))


async def _mcp(call: Any) -> str:
    """An MCP response, or the error envelope the tool boundary builds."""
    return (await call).to_json()


_CANARIES = (_CANARY, "銀行カナリア", "\\u9280")


def _assert_absent(*said: str) -> None:
    for text in said:
        for canary in _CANARIES:
            assert canary not in text


# A confirmation also shows the file's columns and samples as the proposal to
# decide on. That is its job; only the words of the refusal are held to account.


@pytest.mark.parametrize("command", ["files", "confirm"])
def test_a_wrong_column_override_refusal_does_not_list_the_files_headers(
    folder: Path, command: str, caplog: pytest.LogCaptureFixture
) -> None:
    flag = "--override" if command == "files" else "--mapping"
    with caplog.at_level(logging.DEBUG):
        result = _cli(
            command,
            str(_csv(folder)),
            flag,
            "description=Nope",
            "--no-refresh",
            "-o",
            "json",
        )

    body = json.loads(result.stdout)
    said = json.dumps([body["data"]["error_message"], body["actions"]])
    assert "Nope" in said  # the caller's own value stays readable
    _assert_absent(said, caplog.text)


async def test_preview_with_a_wrong_column_override_does_not_list_the_headers(
    folder: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.DEBUG):
        said = await _mcp(
            import_preview(str(_csv(folder)), mapping={"description": "Nope"})
        )

    assert json.loads(said)["status"] == "error"
    _assert_absent(json.dumps(json.loads(said)["error"]), caplog.text)


@pytest.mark.parametrize("output", ["text", "json"])
async def test_an_institution_name_from_the_file_is_not_repeated(
    folder: Path, output: str, caplog: pytest.LogCaptureFixture
) -> None:
    source = _ofx_org(folder)
    with caplog.at_level(logging.DEBUG):
        cli = _cli("files", str(source), "--no-refresh", "-o", output)
        mcp = await _mcp(import_files([str(source)], refresh=False))

    # The file declares a single-byte charset, so the name reaches an error
    # garbled; hold the whole message to MoneyBin's words instead.
    for said in (_said(cli), mcp):
        assert "has no letters a-z or digits" in " ".join(said.split())
        assert "Institution name '" not in said
    _assert_absent(_said(cli), mcp, caplog.text)


def test_a_missing_sheet_does_not_list_the_workbooks_sheets(
    folder: Path, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.DEBUG):
        result = _cli(
            "files", str(_xlsx(folder)), "--sheet", "Nope", "--no-refresh", "-o", "json"
        )

    assert result.exit_code == 1
    [failed] = json.loads(result.stdout)["data"]["files"]
    assert failed["error"] == "No sheet named 'Nope' in this workbook."
    _assert_absent(_said(result), caplog.text)


# Stand-ins, for code a real file cannot be made to fail in.
_ERRORS: list[Callable[[], Exception]] = [
    lambda: ValueError(f"bad value {_CANARY}"),
    lambda: LookupError(f"no entry {_CANARY}"),
    lambda: OSError(f"short read {_CANARY}"),
    lambda: InvalidOperation(f"bad amount {_CANARY}"),
    lambda: RuntimeError(f"bad row {_CANARY}"),
]


def _fail(
    monkeypatch: pytest.MonkeyPatch,
    owner: type,
    name: str,
    make: Callable[[], Exception],
) -> list[Exception]:
    """Make ``owner.name`` raise, and record that each surface reached it."""
    raised: list[Exception] = []

    def _raise(*_: object, **__: object) -> None:
        raised.append(make())
        raise raised[-1]

    monkeypatch.setattr(owner, name, _raise)
    return raised


@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize("make", _ERRORS)
async def test_a_loader_error_message_reaches_no_import_surface(
    folder: Path,
    batch: bool,
    make: Callable[[], Exception],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    raised = _fail(monkeypatch, OFXExtractor, "load", make)
    source = folder / "statement.qfx"
    shutil.copy(_SAMPLE_OFX, source)
    paths = [str(source)]
    if batch:
        paths.append(str(folder / "missing.qfx"))

    with caplog.at_level(logging.DEBUG):
        text = _cli("files", *paths, "--no-refresh")
        as_json = _cli("files", *paths, "--no-refresh", "--force", "-o", "json")
        mcp = await _mcp(import_files(paths, refresh=False, force=True))

    assert len(raised) == 3
    _assert_absent(_said(text), _said(as_json), mcp, caplog.text)


@pytest.mark.parametrize("make", _ERRORS[:4])
async def test_a_load_error_message_reaches_no_confirm_surface(
    folder: Path,
    make: Callable[[], Exception],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    raised = _fail(monkeypatch, ImportService, "_load_tabular_plan", make)
    source = folder / "rows.csv"
    source.write_text("Date,Amount,Description\n2026-01-02,-1.00,one\n")

    with caplog.at_level(logging.DEBUG):
        previewed = json.loads(await _mcp(import_preview(str(source))))
        mcp = await _mcp(
            import_confirm(
                previewed["data"]["preview_id"],
                account_bindings={"@0": "new"},
                account_metadata={"@0": {"account_name": "Everyday"}},
                refresh=False,
            )
        )
        cli = _cli(
            "confirm",
            str(source),
            "--accept",
            "--account-binding",
            "@0=new",
            "--account-meta",
            "@0:account_name=Everyday",
            "--no-refresh",
            "-o",
            "json",
        )

    assert json.loads(mcp)["status"] == "error"
    assert cli.exit_code == 1
    assert len(raised) == 2
    _assert_absent(mcp, _said(cli), caplog.text)


@pytest.mark.parametrize("make", _ERRORS)
def test_a_refresh_step_error_does_not_repeat_the_message(
    folder: Path,
    make: Callable[[], Exception],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _run(*_: object, **__: object) -> None:
        raise make()

    monkeypatch.setattr(TransactionMatcher, "run", _run)
    with caplog.at_level(logging.DEBUG), get_database(read_only=False) as db:
        result = refresh(db, steps=["match"])

    [stage] = result.stages
    assert stage.error == "Matching failed — the cause is in the local log"
    _assert_absent(str(stage.error), caplog.text)


@pytest.mark.parametrize(
    ("args", "said"),
    [
        (["files", "--format", "nope"], "Unknown format 'nope'"),
        (["files", "--encoding", "nope-8"], "Unknown encoding: 'nope-8'"),
        (
            ["confirm", "--accept", "--account-meta", "@0:currency_code=dollars"],
            "3 uppercase letters",
        ),
        (["confirm", "--accept", "--account-meta", "@0:colour=blue"], "colour"),
    ],
    ids=["format", "encoding", "currency", "field"],
)
def test_moneybins_own_advice_stays_readable(
    folder: Path, args: list[str], said: str
) -> None:
    source = folder / "rows.csv"
    source.write_text("Date,Amount,Description\n2026-01-02,-1.00,one\n")

    command, *options = args
    result = _cli(command, str(source), *options, "--no-refresh", "-o", "json")

    assert result.exit_code != 0
    assert said in _said(result)


@pytest.mark.parametrize("make", _ERRORS)
def test_a_failed_refresh_after_an_import_does_not_repeat_the_message(
    folder: Path,
    make: Callable[[], Exception],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    raised = _fail(monkeypatch, CategorizationOrchestrator, "categorize_pending", make)
    source = folder / "statement.qfx"
    shutil.copy(_SAMPLE_OFX, source)

    with caplog.at_level(logging.DEBUG):
        result = _cli("files", str(source), "-o", "json")

    assert raised
    [stage] = [
        stage
        for stage in json.loads(result.stdout)["data"]["stages"]
        if stage["step"] == "categorize"
    ]
    assert stage["error"] == "Categorization failed — the cause is in the local log"
    _assert_absent(_said(result), caplog.text)
