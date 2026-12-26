"""Importing a file twice is a successful no-op on every file channel."""

import shutil
from pathlib import Path
from unittest.mock import patch

import openpyxl
import pytest

from moneybin.database import Database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportResult, ImportService
from moneybin.services.transform_service import TransformFreshness, TransformService
from moneybin.utils.file import file_sha256
from tests.import_helpers import import_answering_gate
from tests.moneybin.pdf_statement_fixtures import write_card_statement_pdf

pytestmark = pytest.mark.integration

_FIXTURES = Path(__file__).parents[2] / "fixtures"


def _batches(db: Database) -> int:
    row = db.execute("SELECT COUNT(*) FROM app.import_log").fetchone()
    assert row is not None
    return int(row[0])


def _load(
    channel: str, service: ImportService, path: Path, *, force: bool = False
) -> ImportResult:
    if channel == "pdf":
        return import_answering_gate(
            service,
            path,
            ImportRequest(sign="negative_is_expense", force=force),
            refresh=False,
        )
    return import_answering_gate(
        service, path, ImportRequest(confirm=True, force=force), refresh=False
    )


@pytest.mark.parametrize("channel", ["csv", "pdf", "ofx"])
def test_a_repeated_file_succeeds_and_writes_nothing(
    db: Database, tmp_path: Path, channel: str
) -> None:
    service = ImportService(db)
    if channel == "pdf":
        path = write_card_statement_pdf(tmp_path)
    else:
        source = {
            "csv": _FIXTURES / "tabular" / "standard.csv",
            "ofx": _FIXTURES / "ofx" / "sample_minimal.ofx",
        }[channel]
        path = tmp_path / source.name
        shutil.copy(source, path)
    first = _load(channel, service, path)
    assert first.import_id is not None
    before = _batches(db)
    renamed = tmp_path / f"renamed{path.suffix}"
    shutil.copy(path, renamed)

    for repeat in (path, renamed):
        # Straight to the service: a repeat must not ask anything first.
        again = service.import_file(repeat, refresh=False)
        assert again.already_imported
        assert again.import_id == first.import_id
        assert again.rows_loaded == 0
        assert "already imported, nothing to do" in again.summary()
    assert _batches(db) == before

    batch = service.import_files([path, renamed], refresh=False)
    assert [r.status for r in batch.per_file] == ["already_imported"] * 2
    assert (batch.already_imported_count, batch.imported_count) == (2, 0)
    assert batch.failed_count == 0
    assert _batches(db) == before

    assert _load(channel, service, path, force=True).outcome == "imported"
    assert _batches(db) == before + 1


def test_a_repeated_file_needs_no_read_options(db: Database, tmp_path: Path) -> None:
    path = tmp_path / "piped.txt"
    path.write_text((_FIXTURES / "tabular" / "standard.csv").read_text())
    service = ImportService(db)
    first = import_answering_gate(
        service, path, ImportRequest(confirm=True, delimiter=","), refresh=False
    )

    assert service.import_file(path, refresh=False).import_id == first.import_id


def test_each_sheet_of_a_workbook_imports_once(db: Database, tmp_path: Path) -> None:
    path = tmp_path / "accounts.xlsx"
    workbook = openpyxl.Workbook()
    workbook.remove(workbook.active)  # type: ignore[arg-type]  # a new workbook has one
    for sheet, rows in (("Checking", 6), ("Savings", 4)):
        ws = workbook.create_sheet(sheet)
        ws.append(["Date", "Description", "Amount"])
        for day in range(1, rows + 1):
            ws.append([f"2026-03-{day:02d}", f"{sheet} payment {day}", -day])
    workbook.save(path)
    service = ImportService(db)

    def load(sheet: str | None) -> ImportResult:
        return import_answering_gate(
            service, path, ImportRequest(confirm=True, sheet=sheet), refresh=False
        )

    largest = load(None)
    other = load("Savings")
    assert not other.already_imported
    assert (largest.rows_loaded, other.rows_loaded) == (6, 4)

    # Naming the default sheet, and leaving out the name, reach the same batch.
    for sheet, first in ((None, largest), ("Checking", largest), ("Savings", other)):
        again = service.import_file(path, ImportRequest(sheet=sheet), refresh=False)
        assert (again.already_imported, again.import_id) == (True, first.import_id)


@pytest.mark.parametrize("pending", [True, False])
def test_a_repeat_refreshes_only_what_an_earlier_refresh_left_behind(
    db: Database, tmp_path: Path, pending: bool
) -> None:
    path = tmp_path / "standard.csv"
    shutil.copy(_FIXTURES / "tabular" / "standard.csv", path)
    service = ImportService(db)
    _load("csv", service, path)
    freshness = TransformFreshness(
        pending=pending, last_apply_at=None, latest_import_at=None
    )
    with (
        patch.object(TransformService, "freshness", return_value=freshness),
        patch(
            "moneybin.services.import_service._refresh",
            return_value=RefreshResult(applied=True, duration_seconds=2.5),
        ) as refresh,
    ):
        assert service.import_file(path).core_tables_rebuilt is pending
        batch = service.import_files([path])
    assert batch.transforms_applied is pending
    assert refresh.call_count == (2 if pending else 0)


def test_an_unfinished_import_is_not_called_done(db: Database, tmp_path: Path) -> None:
    path = tmp_path / "standard.csv"
    shutil.copy(_FIXTURES / "tabular" / "standard.csv", path)
    ImportLogRepo(db).begin_import(
        source_file=str(path),
        source_type="csv",
        source_origin="test",
        account_names=[],
        file_sha256=file_sha256(path),
    )

    with pytest.raises(ValueError, match="in-progress or was interrupted"):
        ImportService(db).import_file(path, refresh=False)


def test_a_path_match_with_no_digest_is_not_called_done(
    db: Database, tmp_path: Path
) -> None:
    path = tmp_path / "standard.csv"
    shutil.copy(_FIXTURES / "tabular" / "standard.csv", path)
    log = ImportLogRepo(db)
    import_id = log.begin_import(
        source_file=str(path),
        source_type="csv",
        source_origin="test",
        account_names=[],
    )
    log.finalize_import(
        import_id, status="complete", rows_total=1, rows_imported=1, outcome="imported"
    )

    with pytest.raises(ValueError, match="recorded no fingerprint"):
        ImportService(db).import_file(path, refresh=False)


def test_a_reverted_file_imports_again_without_force(
    db: Database, tmp_path: Path
) -> None:
    path = tmp_path / "standard.csv"
    shutil.copy(_FIXTURES / "tabular" / "standard.csv", path)
    service = ImportService(db)
    first = _load("csv", service, path)
    assert first.import_id is not None
    service.revert_confirmed(first.import_id, verify=lambda _live: None)

    assert _load("csv", service, path).transactions == first.transactions


def test_a_single_file_refresh_reports_its_duration(
    db: Database, tmp_path: Path
) -> None:
    path = tmp_path / "standard.csv"
    shutil.copy(_FIXTURES / "tabular" / "standard.csv", path)
    with patch(
        "moneybin.services.import_service._refresh",
        return_value=RefreshResult(applied=True, duration_seconds=2.5),
    ):
        result = import_answering_gate(
            ImportService(db), path, ImportRequest(confirm=True), refresh=True
        )
    assert result.core_tables_rebuilt is True
    assert result.transforms_duration_seconds == 2.5
