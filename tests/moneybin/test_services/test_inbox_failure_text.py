"""A failed drain says why from closed lists, never from an exception message."""

from __future__ import annotations

import json
import logging
import re
import shutil
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.main import app
from moneybin.config import get_settings
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.extractors.ofx.extractor import OFXExtractor
from moneybin.mcp.tools.import_inbox import import_inbox_sync
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services.import_service import ImportResult, ImportService
from moneybin.services.inbox_service import InboxService, InboxSyncResult
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings
from tests.moneybin.pdf_statement_fixtures import write_debit_credit_statement_pdf

_SAMPLE_OFX = Path(__file__).parents[2] / "fixtures" / "sample_statement.qfx"
_CANARY = "CANARY-PAYEE-QX7731"


def _surfaces(
    monkeypatch: pytest.MonkeyPatch, result: InboxSyncResult, root: Path
) -> None:
    """Point the CLI and MCP adapters at a finished drain."""
    fake = MagicMock()
    fake.root = root
    fake.sync.return_value = result

    @contextmanager
    def _get_database(**_: object) -> Generator[object]:
        yield MagicMock()

    for module in ("cli.commands.import_inbox", "mcp.tools.import_inbox"):
        monkeypatch.setattr(
            f"moneybin.{module}.InboxService", MagicMock(return_value=fake)
        )
    monkeypatch.setattr("moneybin.database.get_database", _get_database)
    monkeypatch.setattr("moneybin.mcp.tools.import_inbox.get_database", _get_database)


@pytest.mark.integration
@pytest.mark.parametrize("error_class", [RuntimeError, ValueError])
async def test_a_loader_error_message_reaches_no_surface(
    error_class: type[Exception],
    db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def _load(*_: object, **__: object) -> None:
        raise error_class(f"bad row: {_CANARY}")

    monkeypatch.setattr(OFXExtractor, "load", _load)
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    shutil.copy(_SAMPLE_OFX, svc.inbox_dir / "statement.qfx")

    with caplog.at_level(logging.DEBUG):
        result = svc.sync(year_month="2026-05", refresh=False)
        [entry] = result.failed
        _surfaces(monkeypatch, result, svc.root)
        as_json = CliRunner().invoke(app, ["import", "inbox", "--output", "json"])
        as_text = CliRunner().invoke(app, ["import", "inbox"])
        envelope = await import_inbox_sync()

    sidecar_text = (svc.root / str(entry["sidecar"])).read_text()
    for said in (
        sidecar_text,
        caplog.text,
        as_json.output,
        as_text.output,
        envelope.to_json(),
    ):
        assert _CANARY not in said

    sidecar = yaml.safe_load(sidecar_text)
    [row] = json.loads(as_json.stdout)["data"]["failed"]
    [over_mcp] = json.loads(envelope.to_json())["data"]["failed"]
    reason = sidecar["diagnosis"]["reason"]
    assert row["diagnosis"]["reason"] == over_mcp["diagnosis"]["reason"] == reason
    kinds = [c["kind"] for c in sidecar["choices"]]
    assert kinds[-1] == "leave"
    assert [c["kind"] for c in row["choices"]] == kinds
    assert [c["kind"] for c in over_mcp["choices"]] == kinds


@pytest.mark.integration
async def test_an_unread_statement_lists_its_choices_in_order_and_starts_none(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    shutil.copy(write_debit_credit_statement_pdf(tmp_path), svc.inbox_dir)

    result = svc.sync(year_month="2026-05", refresh=False)

    [entry] = result.failed
    moved = str(svc.root / str(entry["moved_to"]))
    sidecar = yaml.safe_load((svc.root / str(entry["sidecar"])).read_text())
    assert [(c["kind"], c["command"]) for c in sidecar["choices"]] == [
        ("download", "moneybin import files DOWNLOADED_FILE"),
        ("ai_help", f"moneybin import preview {moved}"),
        ("leave", None),
    ]

    _surfaces(monkeypatch, result, svc.root)
    as_text = CliRunner().invoke(app, ["import", "inbox"]).stdout
    assert as_text.index("1. ") < as_text.index("2. ") < as_text.index("3. ")
    assert f"import preview {moved}" in as_text
    envelope = await import_inbox_sync()
    [over_mcp] = json.loads(envelope.to_json())["data"]["failed"]
    assert over_mcp["choices"][1]["call"] == f"import_preview(file_path={moved!r})"
    assert any("data.failed[].choices" in action for action in envelope.actions)


def test_a_failed_move_does_not_repeat_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _import_file(*_: object, **__: object) -> ImportResult:
        return ImportResult(file_path="x", outcome="imported", file_type="tabular")

    def _move(*_: object, **__: object) -> Path:
        raise OSError(_CANARY)

    monkeypatch.setattr(ImportService, "import_file", _import_file)
    monkeypatch.setattr(InboxService, "move_to_outcome", _move)
    svc = InboxService(db=MagicMock(), settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    (svc.inbox_dir / "x.csv").write_text("a\n1\n")

    result = svc.sync(year_month="2026-05", refresh=False)

    assert _CANARY not in str(result.failed)
    assert result.failed[0]["stage"] == "move_file"


def test_a_crashed_refresh_after_a_confirm_reports_only_its_class(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _refresh(*_: object) -> None:
        raise ValueError(_CANARY)

    monkeypatch.setattr(ImportService, "refresh_import", _refresh)
    svc = InboxService(db=MagicMock(), settings=make_inbox_settings(tmp_path))
    imported = ImportResult(
        file_path="x.pdf",
        outcome="imported",
        file_type="pdf",
        details={"transactions_extracted": 1},
    )
    assert imported.needs_refresh

    svc.finish_confirmed_import(tmp_path / "x.pdf", imported, save_format=False)

    assert imported.transforms_error == "ValueError"


def _limit_tabular(monkeypatch: pytest.MonkeyPatch, **limits: int) -> None:
    settings = get_settings()
    tabular = settings.providers.tabular.model_copy(update=limits)
    providers = settings.providers.model_copy(update={"tabular": tabular})
    lowered = settings.model_copy(update={"providers": providers})
    monkeypatch.setattr("moneybin.config.get_settings", lambda: lowered)


def _over_the_row_limit(
    svc: InboxService, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _limit_tabular(monkeypatch, row_refuse_threshold=1)
    (svc.inbox_dir / "rows.csv").write_text(
        "Date,Amount,Description\n2026-01-02,-1.00,one\n2026-01-03,-2.00,two\n"
    )


def _over_the_size_limit(
    svc: InboxService, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    _limit_tabular(monkeypatch, text_size_limit_mb=0)
    (svc.inbox_dir / "big.csv").write_text("Date,Amount,Description\n")


def _names_no_institution(
    svc: InboxService, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    text = re.sub(r"<FI>.*?</FI>\n?", "", _SAMPLE_OFX.read_text(), flags=re.DOTALL)
    assert "<FI>" not in text
    (svc.inbox_dir / "statement.qfx").write_text(text)


def _interrupted_earlier(
    svc: InboxService, db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = svc.inbox_dir / "statement.qfx"
    shutil.copy(_SAMPLE_OFX, source)
    ImportLogRepo(db).begin_import(
        source_file=str(source.resolve()),
        source_type="ofx",
        source_origin="test_bank",
        account_names=[],
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("arrange", "flag"),
    [
        (_over_the_row_limit, "--no-row-limit"),
        (_over_the_size_limit, "--no-size-limit"),
        (_names_no_institution, "--institution <name>"),
        (_interrupted_earlier, "--force"),
    ],
)
def test_a_refusal_names_its_recovery(
    arrange: Callable[[InboxService, Database, pytest.MonkeyPatch], None],
    flag: str,
    db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    arrange(svc, db, monkeypatch)

    result = svc.sync(year_month="2026-05", refresh=False)

    [entry] = result.failed
    sidecar = yaml.safe_load((svc.root / str(entry["sidecar"])).read_text())
    assert f"moneybin import files <file> {flag}" in str(entry["suggestion"])
    assert sidecar["suggestion"] == entry["suggestion"]


def test_a_saved_date_format_refusal_names_its_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _import_file(*_: object, **__: object) -> ImportResult:
        raise UserError(_CANARY, code=error_codes.IMPORT_INVALID_DATE_FORMAT)

    monkeypatch.setattr(ImportService, "import_file", _import_file)
    svc = InboxService(db=MagicMock(), settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    (svc.inbox_dir / "x.csv").write_text("a\n1\n")

    [entry] = svc.sync(year_month="2026-05", refresh=False).failed

    assert "moneybin import files <file> --date-format" in str(entry["suggestion"])
    assert _CANARY not in str(entry)
