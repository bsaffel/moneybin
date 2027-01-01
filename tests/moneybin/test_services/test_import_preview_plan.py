"""A preview shows the plan the import then loads."""

from pathlib import Path
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    ImportService,
    ReviewedTabularPlan,
    TabularPreview,
    _preview_tabular,  # pyright: ignore[reportPrivateUsage]
)

_FIXTURES = Path(__file__).parents[2] / "fixtures" / "tabular"


def _preview(db: Database, path: Path, request: ImportRequest) -> TabularPreview:
    return _preview_tabular(db, path, request, path.read_bytes(), "human")


def _import(
    db: Database,
    path: Path,
    request: ImportRequest,
    plan: ReviewedTabularPlan | None = None,
) -> list[tuple[Any, ...]]:
    """The rows this import stored."""
    result = ImportService(db).import_file(
        path, request, reviewed_plan=plan, refresh=False
    )
    return db.conn.execute(
        """
        SELECT transaction_date, amount, description
        FROM raw.tabular_transactions WHERE import_id = ?
        ORDER BY ALL
        """,
        [result.import_id],
    ).fetchall()


def _table_counts(db: Database) -> dict[str, int]:
    tables = db.conn.execute(
        """
        SELECT table_schema || '.' || table_name FROM information_schema.tables
        WHERE table_schema IN ('raw', 'app') AND table_type = 'BASE TABLE'
        """
    ).fetchall()
    return {
        name: db.conn.execute(f"SELECT count(*) FROM {name}").fetchall()[0][0]  # noqa: S608  # catalog names, not input
        for (name,) in tables
    }


@pytest.mark.parametrize("name", sorted(p.name for p in _FIXTURES.iterdir()))
def test_importing_the_previewed_plan_stores_what_a_plain_import_stores(
    db: Database, name: str
) -> None:
    path = _FIXTURES / name
    request = ImportRequest(
        new_account="test",
        confirm=True,
        save_format=False,
        # Detection knows no dotted dates, so a person has to name this one.
        date_format="%d.%m.%Y" if name == "european_amounts.csv" else None,
    )
    before = _table_counts(db)

    preview = _preview(db, path, request)

    assert _table_counts(db) == before
    stored = _import(db, path, request)
    assert preview.outcome == "imported"
    assert preview.importable_rows == len(stored) > 0
    replayed = ImportRequest(account="test", force=True, save_format=False)
    if preview.plan.is_multi_account:
        replayed = ImportRequest(force=True, save_format=False)
    assert _import(db, path, replayed, preview.plan) == stored


@pytest.fixture
def flipped(db: Database, tmp_path: Path) -> Path:
    """A file whose saved format reads its dates and signs unlike detection would."""
    path = tmp_path / "flipped.csv"
    path.write_text(
        "When,What,How much\n03/04/2026,Coffee,4.50\n05/06/2026,Refund,-9.00\n",
        encoding="utf-8",
    )
    save_format_to_db(
        db,
        TabularFormat(
            name="flipped",
            institution_name="Test",
            file_type="csv",
            header_signature=["When", "What", "How much"],
            field_mapping={
                "transaction_date": "When",
                "description": "What",
                "amount": "How much",
                "memo": "A column this file lacks",
            },
            sign_convention="negative_is_income",
            date_format="%d/%m/%Y",
        ),
        actor="test",
    )
    return path


@pytest.mark.parametrize("format_name", [None, "flipped"])
def test_preview_uses_the_saved_format_the_import_would(
    db: Database, flipped: Path, format_name: str | None
) -> None:
    request = ImportRequest(
        new_account="test", format_name=format_name, save_format=False
    )

    preview = _preview(db, flipped, request)

    assert preview.plan.date_format == "%d/%m/%Y"
    assert preview.plan.sign_convention == "negative_is_income"
    assert preview.outcome == "imported"
    assert [
        (str(when), str(amount)) for when, amount, _ in _import(db, flipped, request)
    ] == [("2026-04-03", "-4.50"), ("2026-06-05", "9.00")]


def test_a_preview_from_a_saved_format_can_be_confirmed(
    db: Database, flipped: Path
) -> None:
    request = ImportRequest(new_account="test", save_format=False)

    preview = _preview(db, flipped, request)

    assert len(_import(db, flipped, request, plan=preview.plan)) == 2


def test_a_mapping_override_outranks_a_format_matched_by_its_headers(
    db: Database, flipped: Path
) -> None:
    request = ImportRequest(
        new_account="test",
        confirm=True,
        overrides={"description": "What"},
        save_format=False,
    )

    preview = _preview(db, flipped, request)

    assert preview.proposal.matched_format is None
    assert _import(db, flipped, request) == _import(
        db, flipped, ImportRequest(account="test", force=True), preview.plan
    )


def test_preview_carries_the_import_s_open_question(
    db: Database, tmp_path: Path
) -> None:
    path = tmp_path / "statement.csv"
    path.write_text(
        "Date,Description,Amount\n2026-01-05,Coffee,-4.50\n", encoding="utf-8"
    )

    preview = _preview(db, path, ImportRequest(confirm=True))

    assert preview.outcome == "needs_decision"
    assert preview.confirmation is not None
    assert preview.confirmation.reason == "account_confirmation"
