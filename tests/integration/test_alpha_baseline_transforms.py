"""A post-baseline migration keeps transforms and reports working on both paths."""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.migrations import check_baseline_support, load_alpha_baseline
from moneybin.services.transform_service import TransformService
from moneybin.synthetic.engine import GeneratorEngine
from moneybin.synthetic.writer import SyntheticWriter
from tests.integration.conftest import make_secret_store
from tests.moneybin.db_helpers import start_with_migrations

pytestmark = [pytest.mark.integration, pytest.mark.slow]

_TOTAL = "SELECT COUNT(*), SUM(amount) FROM core.fct_transactions"


def _open(path: Path, monkeypatch: pytest.MonkeyPatch) -> Database:
    settings = MagicMock()
    settings.database.path = path
    settings.database.no_auto_upgrade = False
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    return Database(path, secret_store=make_secret_store(), read_only=False)


@pytest.mark.parametrize(
    "path_kind,expected_path",
    [("fresh", "fresh-baseline"), ("ladder", "absorbed-ladder")],
)
def test_next_migration_then_transform_and_report(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    path_kind: str,
    expected_path: str,
) -> None:
    path = tmp_path / f"{path_kind}.duckdb"
    db = _open(path, monkeypatch)
    if path_kind == "ladder":
        baseline = load_alpha_baseline()
        db.execute("DELETE FROM app.schema_migrations")
        db.executemany(
            "INSERT INTO app.schema_migrations (version, filename, checksum) "
            "VALUES (?, ?, ?)",
            [
                [version, filename, checksum]
                for version, (filename, checksum) in baseline.absorbed.items()
            ],
        )
    SyntheticWriter(db).write(GeneratorEngine("basic", seed=42, years=1).generate())
    assert TransformService(db).apply().applied
    before = db.execute(_TOTAL).fetchone()
    assert before is not None and before[0] > 0
    db.close()

    ladder = tmp_path / "ladder"
    ladder.mkdir()
    (ladder / "V083__add_probe.sql").write_text(
        "ALTER TABLE raw.ofx_accounts ADD COLUMN probe VARCHAR;"
    )
    start_with_migrations(monkeypatch, ladder)

    db = _open(path, monkeypatch)
    try:
        assert check_baseline_support(db) == expected_path
        assert db.execute(
            "SELECT success FROM app.schema_migrations WHERE version = 83"
        ).fetchone() == (True,)
        assert TransformService(db).apply().applied
        assert db.execute(_TOTAL).fetchone() == before
        reports = db.execute(
            "SELECT view_name FROM duckdb_views() WHERE schema_name = 'reports' "
            "ORDER BY view_name"
        ).fetchall()
        assert reports, "transform published no report views"
        for (view,) in reports:
            db.execute(f'SELECT COUNT(*) FROM reports."{view}"')  # noqa: S608  # catalog-owned identifier
    finally:
        db.close()
