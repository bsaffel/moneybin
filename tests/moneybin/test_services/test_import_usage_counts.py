"""Each ending of an import records its usage counts once."""

from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest
from prometheus_client import REGISTRY

from moneybin.database import Database
from moneybin.metrics.observations import MetricObservations
from moneybin.services.import_confirmation import ImportConfirmationRequiredError
from moneybin.services.import_service import ImportRequest, ImportService
from tests.import_helpers import import_answering_gate
from tests.moneybin.pdf_statement_fixtures import write_checking_statement_pdf

_CSV = "Date,Description,Amount\n2026-01-05,Coffee,-4.50\n2026-01-06,Payroll,100.00\n"


def _counts() -> dict[str, float]:
    """Every import counter and histogram count, by name and labels."""
    return {
        " ".join([sample.name, *sorted(sample.labels.values())]): sample.value
        for metric in REGISTRY.collect()
        for sample in metric.samples
        if "import" in sample.name and sample.name.endswith(("_total", "_count"))
    }


def _recorded(work: Callable[[], object]) -> dict[str, float]:
    """What ``work`` added to the import metrics."""
    before = _counts()
    work()
    return {
        name: value - before.get(name, 0)
        for name, value in _counts().items()
        if value != before.get(name, 0)
    }


@pytest.fixture
def csv(tmp_path: Path) -> Path:
    path = tmp_path / "statement.csv"
    path.write_text(_CSV, encoding="utf-8")
    return path


def _request() -> ImportRequest:
    return ImportRequest(new_account="test", confirm=True, save_format=False)


def test_successful_import(db: Database, csv: Path) -> None:
    recorded = _recorded(
        lambda: ImportService(db).import_file(csv, _request(), refresh=False)
    )

    assert recorded == {
        "moneybin_import_records_total csv": 2,
        "moneybin_import_duration_seconds_count csv": 1,
    }


def test_pdf_import(db: Database, tmp_path: Path) -> None:
    pdf = write_checking_statement_pdf(tmp_path)
    request = ImportRequest(confirm=True, save_format=False)

    recorded = _recorded(
        lambda: import_answering_gate(ImportService(db), pdf, request, refresh=False)
    )

    rows = db.execute("SELECT COUNT(*) FROM raw.tabular_transactions").fetchone()
    assert rows is not None and rows[0] > 0
    assert recorded == {
        "moneybin_import_records_total pdf": rows[0],
        "moneybin_import_duration_seconds_count pdf": 1,
    }


def test_refused_import(db: Database, tmp_path: Path) -> None:
    undated = tmp_path / "undated.csv"
    undated.write_text(_CSV.replace("2026-01-0", "someday "), encoding="utf-8")

    def run() -> None:
        with pytest.raises(ImportConfirmationRequiredError):
            ImportService(db).import_file(undated, _request(), refresh=False)

    assert _recorded(run) == {}


def test_failed_import(db: Database, csv: Path) -> None:
    def run() -> None:
        with (
            patch(
                "moneybin.extractors.tabular.extractor.TabularExtractor.load_transactions",
                side_effect=RuntimeError("load failed"),
            ),
            pytest.raises(RuntimeError, match="load failed"),
        ):
            ImportService(db).import_file(csv, _request(), refresh=False)

    assert _recorded(run) == {
        "moneybin_import_errors_total csv load": 1,
    }


def test_preview_records_nothing(db: Database, csv: Path) -> None:
    recorded = _recorded(
        lambda: ImportService(db).prepare_tabular_import(
            csv, _request(), source_bytes=csv.read_bytes()
        )
    )

    assert recorded == {}


def _import_in_caller_transaction(
    db: Database, csv: Path, observations: MetricObservations
) -> None:
    ImportService(db).import_file(
        csv,
        _request(),
        refresh=False,
        in_outer_txn=True,
        observations=observations,
    )


def test_committed_caller_transaction(db: Database, csv: Path) -> None:
    """The caller counts the rows itself, so the import leaves them out."""
    observations = MetricObservations()

    def run() -> None:
        with db.transaction():
            _import_in_caller_transaction(db, csv, observations)
        observations.flush("commit")

    assert _recorded(run) == {}


def test_rolled_back_import_counts_nothing(db: Database, csv: Path) -> None:
    observations = MetricObservations()

    def run() -> None:
        with pytest.raises(RuntimeError, match="late failure"), db.transaction():
            _import_in_caller_transaction(db, csv, observations)
            raise RuntimeError("late failure")
        observations.flush("rollback")

    assert _recorded(run) == {}
