"""A file MoneyBin tried to read and could not leaves one ``failed`` log row.

smart-import-recovery.md Requirement 3, on ``import files``, ``import_files``,
``import confirm`` and the inbox drain alike. A file MoneyBin never had to read
(missing, locked, wrong type, already imported), one refused for a size or row
limit, and one waiting for an answer leave none.
"""

from __future__ import annotations

import json
import re
import shutil
import zipfile
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import openpyxl
import pytest
from pytest import MonkeyPatch
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.config import get_settings
from moneybin.database import Database, get_database
from moneybin.mcp.tools.import_tools import (
    import_confirm,
    import_files,
    import_preview,
)
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services.import_service import ImportService
from moneybin.services.inbox_service import InboxService
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings, use_mcp_host
from tests.moneybin.pdf_statement_fixtures import (
    CANARY_RECIPE,
    CANARY_ROWS,
    write_canary_statement_pdf,
    write_card_statement_pdf,
    write_scanned_statement_pdf,
)

pytestmark = pytest.mark.integration

Surface = Callable[[Path], Awaitable[None]]

_SAMPLE_OFX = Path(__file__).parents[2] / "fixtures" / "sample_statement.qfx"
# A built-in layout, so every surface loads it without stopping to ask.
_GOOD_CSV = (
    "Date,Description,Category,Amount,Account,Account #,Institution,Transaction ID\n"
    "01/05/2026,Coffee Stand,Food,-12.34,Everyday Checking,1234,Test Bank,t1\n"
    "01/06/2026,Bagel Shop,Food,-8.00,Everyday Checking,1234,Test Bank,t2\n"
    "01/07/2026,Payroll Deposit,Income,1500.00,Everyday Checking,1234,Test Bank,t3\n"
)
_NEEDS_HELP = ("failed", "needs_help", 0)


def _import_log() -> list[tuple[Any, ...]]:
    with get_database(read_only=True) as db:
        return db.execute(
            "SELECT status, outcome, rows_imported FROM app.import_log"
        ).fetchall()


def _count(table: str) -> int:
    with get_database(read_only=True) as db:
        row = db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()  # noqa: S608  # test constant
    assert row is not None
    return row[0]


def _text(name: str, content: str) -> Callable[[Path], Path]:
    def _write(tmp_path: Path) -> Path:
        path = tmp_path / name
        path.write_text(content)
        return path

    return _write


def _binary(name: str, content: bytes) -> Callable[[Path], Path]:
    def _write(tmp_path: Path) -> Path:
        path = tmp_path / name
        path.write_bytes(content)
        return path

    return _write


def _workbook(name: str, *rows: list[str]) -> Callable[[Path], Path]:
    def _write(tmp_path: Path) -> Path:
        path = tmp_path / name
        book = openpyxl.Workbook()
        sheet = book.active
        assert sheet is not None
        for row in rows:
            sheet.append(row)
        book.save(path)
        return path

    return _write


def _zip_without_workbook(name: str, *parts: tuple[str, str]) -> Callable[[Path], Path]:
    """A zip that opens and has no workbook part; openpyxl raises ``OSError``."""

    def _write(tmp_path: Path) -> Path:
        path = tmp_path / name
        overrides = "".join(
            f'<Override PartName="/{part}" ContentType="{content_type}"/>'
            for part, content_type in parts
        )
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr(
                "[Content_Types].xml",
                '<?xml version="1.0" encoding="UTF-8"?><Types xmlns='
                '"http://schemas.openxmlformats.org/package/2006/content-types">'
                f"{overrides}</Types>",
            )
            for part, _ in parts:
                archive.writestr(part, "<document/>")
        return path

    return _write


_WORD_AS_XLSX = _zip_without_workbook(
    "letter.xlsx",
    (
        "word/document.xml",
        "application/vnd.openxmlformats-officedocument.wordprocessingml"
        ".document.main+xml",
    ),
)

_CORRUPT_OFX = _text("corrupt.ofx", "OFXHEADER:100\nnot an ofx body\n")

_UNREADABLE = [
    pytest.param(_CORRUPT_OFX, _NEEDS_HELP, id="corrupt-ofx"),
    pytest.param(_text("empty.csv", ""), _NEEDS_HELP, id="empty-csv"),
    pytest.param(
        _text("header.csv", "Date,Amount,Description\n"),
        _NEEDS_HELP,
        id="header-only-csv",
    ),
    pytest.param(_workbook("empty.xlsx"), _NEEDS_HELP, id="empty-xlsx"),
    pytest.param(
        _workbook("header.xlsx", ["Date", "Amount", "Description"]),
        _NEEDS_HELP,
        id="header-only-xlsx",
    ),
    pytest.param(
        _binary("corrupt.xlsx", b"not a workbook"), _NEEDS_HELP, id="corrupt-xlsx"
    ),
    pytest.param(_WORD_AS_XLSX, _NEEDS_HELP, id="word-document-as-xlsx"),
    pytest.param(
        _zip_without_workbook("bare.xlsx"), _NEEDS_HELP, id="xlsx-without-workbook"
    ),
    pytest.param(
        write_scanned_statement_pdf, ("failed", "unsupported", 0), id="scanned-pdf"
    ),
    pytest.param(
        _binary("corrupt.pdf", b"%PDF-1.4\nnot a pdf body\n"),
        _NEEDS_HELP,
        id="corrupt-pdf",
    ),
]


@pytest.fixture
def profile(consent_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch) -> Path:
    """An isolated profile with no MCP host consent."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)
    return tmp_path


@pytest.fixture(params=["cli", "cli-batch", "mcp", "mcp-batch", "inbox"])
def surface(request: pytest.FixtureRequest, profile: Path) -> Surface:
    """Import one file through the named surface."""
    # A second path that leaves no row of its own, to take the batch route.
    companion = _text("companion.xyz", "not an importable type\n")(profile)

    async def _cli(*paths: Path) -> None:
        CliRunner().invoke(app, ["files", *map(str, paths), "--no-refresh"])

    async def _mcp(*paths: Path) -> None:
        await import_files(paths=[str(p) for p in paths], refresh=False)

    async def _cli_batch(path: Path) -> None:
        await _cli(path, companion)

    async def _mcp_batch(path: Path) -> None:
        await _mcp(path, companion)

    async def _inbox(path: Path) -> None:
        with get_database(read_only=False) as db:
            svc = InboxService(db=db, settings=make_inbox_settings(profile))
            svc.ensure_layout()
            shutil.copy(path, svc.inbox_dir)
            svc.sync(year_month="2026-05", refresh=False)

    return {
        "cli": _cli,
        "cli-batch": _cli_batch,
        "mcp": _mcp,
        "mcp-batch": _mcp_batch,
        "inbox": _inbox,
    }[request.param]


@pytest.mark.parametrize(("write", "row"), _UNREADABLE)
async def test_an_unreadable_file_leaves_one_failed_row(
    surface: Surface,
    tmp_path: Path,
    write: Callable[[Path], Path],
    row: tuple[str, str, int],
) -> None:
    await surface(write(tmp_path))

    assert _import_log() == [row]


async def test_retrying_an_unreadable_file_is_not_a_duplicate(
    surface: Surface, tmp_path: Path
) -> None:
    source = _CORRUPT_OFX(tmp_path)

    await surface(source)
    await surface(source)

    assert _import_log() == [_NEEDS_HELP, _NEEDS_HELP]


@pytest.mark.parametrize(
    "write",
    [
        pytest.param(_text("notes.xyz", "just notes\n"), id="unsupported-type"),
        pytest.param(
            _text("mystery.csv", "foo,bar,baz\n1,2,3\n"), id="waiting-for-answer"
        ),
        # Readable, but names no institution: the stop asks for --institution.
        pytest.param(
            _text(
                "download.qfx",
                re.sub(r"<FI>.*?</FI>", "", _SAMPLE_OFX.read_text(), flags=re.S),
            ),
            id="ofx-needs-institution",
        ),
    ],
)
async def test_a_file_not_read_or_awaiting_an_answer_leaves_no_row(
    surface: Surface, tmp_path: Path, write: Callable[[Path], Path]
) -> None:
    await surface(write(tmp_path))

    assert _import_log() == []


async def test_a_duplicate_adds_no_row(surface: Surface, tmp_path: Path) -> None:
    source = _text("statement.qfx", _SAMPLE_OFX.read_text())(tmp_path)
    await surface(source)
    first = _import_log()
    assert len(first) == 1

    await surface(source)

    assert _import_log() == first


@pytest.mark.parametrize(
    "name", ["locked.csv", "locked.xlsx", "locked.ofx", "locked.pdf"]
)
@pytest.mark.parametrize("command", ["cli", "mcp"])
async def test_a_missing_or_locked_file_leaves_no_row(
    profile: Path, command: str, name: str
) -> None:
    locked = _text(name, "unread\n")(profile)
    locked.chmod(0)
    missing = profile / f"missing-{name}"

    try:
        for path in (locked, missing):
            if command == "cli":
                CliRunner().invoke(app, ["files", str(path), "--no-refresh"])
            else:
                await import_files(paths=[str(path)], refresh=False)
    finally:
        locked.chmod(0o600)

    assert _import_log() == []


def _fail_loading(monkeypatch: MonkeyPatch, table: str) -> None:
    """Make the write to ``table`` raise, as a mid-load failure would."""
    real = Database.ingest_dataframe

    def _ingest(self: Database, target: str, df: Any, **kwargs: Any) -> int:
        if target == table:
            raise RuntimeError("disk full")
        return real(self, target, df, **kwargs)

    monkeypatch.setattr(Database, "ingest_dataframe", _ingest)


@pytest.mark.parametrize("table", ["raw.tabular_transactions", "raw.tabular_accounts"])
async def test_a_load_failing_partway_leaves_one_failed_row_and_no_rows_loaded(
    surface: Surface, tmp_path: Path, monkeypatch: MonkeyPatch, table: str
) -> None:
    source = _text("statement.csv", _GOOD_CSV)(tmp_path)
    with monkeypatch.context() as patch:
        _fail_loading(patch, table)
        await surface(source)

    assert _import_log() == [_NEEDS_HELP]
    assert _count("raw.tabular_transactions") == 0

    await surface(source)

    assert sorted(_import_log()) == [("complete", "imported", 3), _NEEDS_HELP]


async def test_a_confirm_failing_partway_leaves_one_failed_row(
    profile: Path, monkeypatch: MonkeyPatch
) -> None:
    source = _text("statement.csv", _GOOD_CSV)(profile)
    preview = await import_preview(file_path=str(source))
    _fail_loading(monkeypatch, "raw.tabular_accounts")

    response = await import_confirm(preview_id=preview.data.preview_id)

    assert response.to_dict()["status"] == "error"
    assert _import_log() == [_NEEDS_HELP]
    assert _count("raw.tabular_transactions") == 0


def test_a_cli_confirm_failing_partway_leaves_one_failed_row(
    profile: Path, monkeypatch: MonkeyPatch
) -> None:
    source = _text("statement.csv", _GOOD_CSV)(profile)
    _fail_loading(monkeypatch, "raw.tabular_accounts")

    result = CliRunner().invoke(app, ["confirm", str(source), "--accept"])

    assert result.exit_code != 0
    assert _import_log() == [_NEEDS_HELP]
    assert _count("raw.tabular_transactions") == 0


@pytest.mark.parametrize(("write", "row"), _UNREADABLE)
def test_a_cli_confirm_of_an_unreadable_file_leaves_one_failed_row(
    profile: Path, write: Callable[[Path], Path], row: tuple[str, str, int]
) -> None:
    source = write(profile)
    args = ["--accept"]
    if source.suffix == ".pdf":
        bridge = _text(
            "bridge.json", json.dumps({"recipe": CANARY_RECIPE, "rows": CANARY_ROWS})
        )(profile)
        args = ["--bridge-response", str(bridge), "--confirm"]

    result = CliRunner().invoke(app, ["confirm", str(source), *args])

    assert result.exit_code == 1
    assert _import_log() == [row]


@pytest.mark.parametrize("channel", ["pdf-sign", "pdf-bridge"])
async def test_a_pdf_confirm_failing_partway_leaves_one_failed_row(
    profile: Path, monkeypatch: MonkeyPatch, channel: str
) -> None:
    if channel == "pdf-sign":
        source = write_card_statement_pdf(profile)
        preview = await import_preview(file_path=str(source))
        preview_id = preview.data.preview_id
        answer: dict[str, Any] = {}
        monkeypatch.setattr(
            "moneybin.mcp.tools.import_tools.grant_confirmation_or_raise",
            AsyncMock(return_value=MagicMock()),
        )
    else:
        source = write_canary_statement_pdf(profile)

        async def _files(**kwargs: Any) -> dict[str, Any]:
            env = await import_files(paths=[str(source)], refresh=False, **kwargs)
            return json.loads(env.to_json())["data"]

        asked = await _files()
        released = await _files(
            confirmation_token=asked["consent_request"]["confirmation_token"]
        )
        preview_id = released["files"][0]["preview_id"]
        answer = {
            "bridge_response": {"recipe": CANARY_RECIPE, "rows": CANARY_ROWS},
            "account_bindings": {"@0": "new"},
        }
    # A bridge-eligible statement already logged the reads that could not finish.
    before = _import_log()
    _fail_loading(monkeypatch, "raw.tabular_accounts")

    response = await import_confirm(preview_id=preview_id, **answer)

    assert response.to_dict()["status"] == "error"
    assert _import_log() == [*before, _NEEDS_HELP]
    assert _count("raw.tabular_transactions") == 0


def _lower_limit(monkeypatch: MonkeyPatch, limit: str, value: int) -> None:
    """Lower one tabular limit so a small fixture is over it."""
    settings = get_settings()
    tabular = settings.providers.tabular.model_copy(update={limit: value})
    providers = settings.providers.model_copy(update={"tabular": tabular})
    limited = settings.model_copy(update={"providers": providers})
    monkeypatch.setattr("moneybin.config.get_settings", lambda: limited)


_LIMITS = [
    pytest.param("row_refuse_threshold", 1, id="row-limit"),
    pytest.param("text_size_limit_mb", 0, id="size-limit"),
]


@pytest.mark.parametrize(("limit", "value"), _LIMITS)
async def test_a_file_over_a_limit_leaves_no_row(
    surface: Surface,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
    limit: str,
    value: int,
) -> None:
    source = _text("statement.csv", _GOOD_CSV)(tmp_path)
    with monkeypatch.context() as patch:
        _lower_limit(patch, limit, value)
        await surface(source)

    assert _import_log() == []

    await surface(source)

    # The same file loads once the limit allows it, so the refusal was the limit.
    assert _import_log() == [("complete", "imported", 3)]


@pytest.mark.parametrize(
    ("command", "limit", "value"),
    [
        ("cli", "row_refuse_threshold", 1),
        ("cli", "text_size_limit_mb", 0),
        # MCP confirm replays the previewed plan: only the row limit applies again.
        ("mcp", "row_refuse_threshold", 1),
    ],
)
async def test_a_confirm_over_a_limit_leaves_no_row(
    profile: Path, monkeypatch: MonkeyPatch, command: str, limit: str, value: int
) -> None:
    source = _text("statement.csv", _GOOD_CSV)(profile)
    preview = await import_preview(file_path=str(source))
    _lower_limit(monkeypatch, limit, value)

    if command == "cli":
        CliRunner().invoke(app, ["confirm", str(source), "--accept"])
    else:
        await import_confirm(preview_id=preview.data.preview_id)

    assert _import_log() == []


_GOOD_WORKBOOK = _workbook(
    "statement.xlsx", *(str(line).split(",") for line in _GOOD_CSV.splitlines())
)
_COMMANDS = [
    pytest.param(["files", "--no-refresh"], id="files"),
    pytest.param(["confirm", "--accept"], id="confirm"),
]


def _run(command: list[str], source: Path, option: list[str]) -> int:
    name, *flags = command
    return CliRunner().invoke(app, [name, str(source), *flags, *option]).exit_code


@pytest.mark.parametrize("command", _COMMANDS)
@pytest.mark.parametrize(
    ("write", "option"),
    [
        pytest.param(_GOOD_WORKBOOK, ["--sheet", "Nope"], id="missing-sheet"),
        pytest.param(
            _text("statement.csv", _GOOD_CSV),
            ["--encoding", "nope"],
            id="unknown-codec",
        ),
        pytest.param(
            _text("statement.csv", _GOOD_CSV),
            ["--delimiter", ";;"],
            id="malformed-delimiter",
        ),
        pytest.param(
            _text("statement.csv", _GOOD_CSV.replace("Coffee", "Café")),
            ["--encoding", "ascii"],
            id="wrong-codec",
        ),
    ],
)
def test_a_mistyped_option_on_a_readable_file_leaves_no_row(
    profile: Path,
    command: list[str],
    write: Callable[[Path], Path],
    option: list[str],
) -> None:
    source = write(profile)

    assert _run(command, source, option) != 0
    assert _import_log() == []

    # The same file loads without the option, so the refusal was the option.
    assert _run(command, source, []) == 0
    assert _import_log() == [("complete", "imported", 3)]


@pytest.mark.parametrize("command", _COMMANDS)
@pytest.mark.parametrize(
    ("write", "option"),
    [
        pytest.param(_text("empty.csv", ""), ["--encoding", "nope"], id="empty-csv"),
        pytest.param(_WORD_AS_XLSX, ["--sheet", "Sheet1"], id="word-document-as-xlsx"),
    ],
)
def test_an_unreadable_file_with_an_option_still_leaves_one_failed_row(
    profile: Path,
    command: list[str],
    write: Callable[[Path], Path],
    option: list[str],
) -> None:
    assert _run(command, write(profile), option) != 0
    assert _import_log() == [_NEEDS_HELP]


@pytest.mark.parametrize(
    "write",
    [
        pytest.param(_CORRUPT_OFX, id="ofx"),
        pytest.param(_text("empty.csv", ""), id="csv"),
        pytest.param(_binary("corrupt.pdf", b"%PDF-1.4\nnot a pdf\n"), id="pdf"),
        pytest.param(write_scanned_statement_pdf, id="scanned-pdf"),
    ],
)
def test_a_failed_log_write_keeps_the_original_error(
    profile: Path, monkeypatch: MonkeyPatch, write: Callable[[Path], Path]
) -> None:
    source = write(profile)

    def _error() -> tuple[type[BaseException], str]:
        with get_database(read_only=False) as db:
            with pytest.raises(Exception) as raised:  # compared below
                ImportService(db).import_file(source, refresh=False)
        return type(raised.value), str(raised.value)

    expected = _error()
    monkeypatch.setattr(
        ImportLogRepo,
        "begin_import",
        MagicMock(side_effect=RuntimeError("log write failed")),
    )

    assert _error() == expected


def _good_ofx(folder: Path) -> Path:
    return Path(shutil.copy(_SAMPLE_OFX, folder))


@pytest.mark.parametrize(
    ("source", "failing_step", "expected"),
    [
        pytest.param(
            _text("good.csv", _GOOD_CSV),
            "moneybin.extractors.tabular.transforms.transform_dataframe",
            "Transform failed: ValueError",
            id="csv-transform",
        ),
        pytest.param(
            _text("good.csv", _GOOD_CSV),
            "moneybin.services.import_service.ImportService._write_tabular_rows",
            "import broke",
            id="csv-load",
        ),
        pytest.param(
            _good_ofx,
            "moneybin.extractors.ofx.OFXExtractor.load",
            "import broke",
            id="ofx-load",
        ),
        pytest.param(
            _good_ofx,
            "moneybin.services.import_service.AccountResolver.resolve",
            "import broke",
            id="ofx-account-matching",
        ),
    ],
)
def test_failing_to_mark_an_import_failed_keeps_the_original_error(
    profile: Path,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    source: Callable[[Path], Path],
    failing_step: str,
    expected: str,
) -> None:
    path = source(profile)
    mark_failed = MagicMock(side_effect=RuntimeError("log write broke on -1357.90"))
    monkeypatch.setattr(ImportLogRepo, "finalize_import", mark_failed)
    monkeypatch.setattr(failing_step, MagicMock(side_effect=ValueError("import broke")))

    with get_database(read_only=False) as db:
        with pytest.raises(ValueError) as raised:
            ImportService(db).import_file(path, refresh=False)

    assert str(raised.value) == expected
    mark_failed.assert_called_once()
    assert "finalize_import(failed) raised for import_id=" in caplog.text
    assert "-1357.90" not in caplog.text
