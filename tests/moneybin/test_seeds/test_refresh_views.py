"""``refresh_views`` over the shapes ``seeds.categories`` can have at open."""

from __future__ import annotations

from datetime import UTC, datetime

from moneybin.database import Database
from moneybin.seeds import (
    refresh_views,
)
from tests.moneybin.migration_helpers import column_exists


def test_refresh_views_derives_class_for_a_placeholder_without_the_column(
    db: Database,
) -> None:
    """A placeholder an earlier release made has no ``class`` until a transform.

    Every open rebuilds the views first, so assuming the column would refuse
    the open that has to happen before that transform can run.
    """
    db.execute("DROP TABLE seeds.categories")
    db.execute(
        "CREATE TABLE seeds.categories ("
        "category_id VARCHAR PRIMARY KEY, category VARCHAR, "
        "subcategory VARCHAR, description VARCHAR, plaid_detailed VARCHAR)"
    )
    db.execute(
        "INSERT INTO seeds.categories (category_id, category) VALUES "
        "('INC-TST', 'Income'), ('TRN-TST', 'Transfer'), "
        "('LNP-TST', 'Loan Payments'), ('FND-TST', 'Food & Drink')"
    )

    refresh_views(db)

    assert not column_exists(db, "seeds", "categories", "class")
    assert dict(
        db.execute(
            "SELECT category_id, class FROM core.dim_categories "
            "WHERE category_id LIKE '%-TST'"
        ).fetchall()
    ) == {
        "INC-TST": "income",
        "TRN-TST": "transfer",
        "LNP-TST": "debt",
        "FND-TST": "expense",
    }


def test_refresh_views_preserves_category_freshness_and_seed_nulls(
    db: Database,
) -> None:
    db.execute(
        "INSERT INTO seeds.categories (category_id, category, description) VALUES "
        "('FND-UTC-plain', 'Plain', ''), ('FND-UTC-override', 'Override', '')"
    )
    db.execute(
        "INSERT INTO app.category_overrides (category_id, is_active, updated_at) VALUES "
        "('FND-UTC-override', false, TIMESTAMPTZ '2025-11-02T01:30:00.123456-04:00')"
    )
    db.execute(
        "INSERT INTO app.user_categories "
        "(category_id, category, created_at, updated_at) VALUES "
        "('user-utc-category', 'User', TIMESTAMPTZ '2025-11-02T01:15:00-04:00', "
        "TIMESTAMPTZ '2025-11-02T01:45:00.654321-04:00')"
    )
    expected = [
        ("FND-UTC-override", None, datetime(2025, 11, 2, 5, 30, 0, 123456, tzinfo=UTC)),
        ("FND-UTC-plain", None, None),
        (
            "user-utc-category",
            datetime(2025, 11, 2, 5, 15, tzinfo=UTC),
            datetime(2025, 11, 2, 5, 45, 0, 654321, tzinfo=UTC),
        ),
    ]
    for _ in range(2):
        refresh_views(db)
        assert (
            db.execute(
                "SELECT category_id, created_at, updated_at FROM core.dim_categories "
                "WHERE category_id IN ('FND-UTC-plain', 'FND-UTC-override', 'user-utc-category') "
                "ORDER BY category_id"
            ).fetchall()
            == expected
        )
