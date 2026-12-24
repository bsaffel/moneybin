"""A file some live batch already holds is refused on every file channel."""

import shutil
from pathlib import Path
from unittest.mock import patch

import pytest

from moneybin.database import Database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.services.import_service import ImportResult, ImportService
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
            refresh=False,
            sign="negative_is_expense",
            force=force,
        )
    return import_answering_gate(
        service, path, refresh=False, confirm=True, force=force
    )


@pytest.mark.parametrize("channel", ["csv", "pdf", "ofx"])
def test_a_repeated_file_is_refused_with_one_message_shape(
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

    expected = (
        rf"^File already imported \(import_id {first.import_id[:8]}\.\.\.\)\. "
        r"Use --force to re-import\.$"
    )
    for repeat in (path, renamed):
        with pytest.raises(ValueError, match=expected):
            _load(channel, service, repeat)
    assert _batches(db) == before

    _load(channel, service, path, force=True)
    assert _batches(db) == before + 1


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
            ImportService(db), path, refresh=True, confirm=True
        )
    assert result.core_tables_rebuilt is True
    assert result.transforms_duration_seconds == 2.5
