"""A blank category counts as absent everywhere the pipeline reads one.

``stg_plaid__accounts.sql`` already states the rule for its own free-text
columns: ``''`` passes a NULL check while rendering as a malformed label.
``stg_tabular__transactions`` applied it to ``currency`` and not to
``category``, and ``stg_manual__transactions`` applied it to nothing, so a cell
holding only spaces survived as a term. A source's category text stops at
``prep.int_transactions__merged`` — ``core.fct_transactions.category`` takes
only MoneyBin's categorizations — so these assert there, where the text is the
term ``categories mappings pending`` offers and a mapping matches.

Seeds ``raw.*`` directly (mirrors ``test_int_unioned_currency.py``) to isolate
the staging SQL from the importer path.
"""

from __future__ import annotations

import pytest

from moneybin.database import Database, sqlmesh_context
from tests.moneybin.db_helpers import link_raw_accounts

pytestmark = pytest.mark.integration


def _insert_tabular_transaction(
    db: Database,
    *,
    txn_id: str,
    category: str | None,
    subcategory: str | None = None,
) -> None:
    db.execute(
        """
        INSERT INTO raw.tabular_transactions
            (transaction_id, source_account_key, transaction_date, amount, description,
             source_file, source_type, source_origin, import_id, category,
             subcategory)
        VALUES (?, 'acct_blank_cat', '2026-07-01'::DATE, -10.00, 'Test Payee',
                '/tmp/blank_cat.csv', 'csv', 'test_bank',
                '00000000-0000-0000-0000-0000000000b1', ?, ?)
        """,  # test fixture, not executing user SQL
        [txn_id, category, subcategory],
    )


def _insert_manual_transaction(
    db: Database,
    *,
    txn_id: str,
    category: str | None,
    subcategory: str | None = None,
) -> None:
    db.execute(
        """
        INSERT INTO raw.manual_transactions
            (source_transaction_id, import_id, account_id, transaction_date,
             amount, description, created_by, category, subcategory)
        VALUES (?, 'manual_blank_cat', 'acct_blank_cat', '2026-07-01'::DATE,
                -10.00, 'Test Manual Entry', 'cli', ?, ?)
        """,  # test fixture, not executing user SQL
        [txn_id, category, subcategory],
    )


def _source_category(db: Database, description: str) -> tuple[str | None, ...] | None:
    return db.execute(
        "SELECT category FROM prep.int_transactions__merged WHERE description = ?",
        [description],
    ).fetchone()


def _source_pair(db: Database, description: str) -> tuple[str | None, ...] | None:
    return db.execute(
        """
        SELECT category, subcategory FROM prep.int_transactions__merged
        WHERE description = ?
        """,
        [description],
    ).fetchone()


@pytest.mark.slow
def test_a_whitespace_category_from_a_csv_is_absent_as_a_term(
    db: Database,
) -> None:
    """A CSV cell holding only spaces is not a category a person wrote.

    Left raw, it would reach ``categories mappings pending`` as a term of
    spaces — one nobody can read, offered for a mapping nobody wants.
    """
    _insert_tabular_transaction(db, txn_id="csv_blank", category="   ")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_category(db, "Test Payee")
    assert row is not None
    assert row[0] is None


@pytest.mark.slow
def test_a_whitespace_category_from_a_manual_entry_is_absent_as_a_term(
    db: Database,
) -> None:
    """The manual arm trims nothing at all, so it has the same gap."""
    _insert_manual_transaction(db, txn_id="manual_blank", category="   ")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_category(db, "Test Manual Entry")
    assert row is not None
    assert row[0] is None


@pytest.mark.slow
def test_a_non_breaking_space_category_is_absent_as_a_term(
    db: Database,
) -> None:
    """Blank means what the service means by it, not what ASCII space means.

    A non-breaking space is what copying a cell out of a spreadsheet produces,
    and an ideographic space is ordinary CJK input. Both render as an empty
    cell and both are refused on the write path, so a character-list trim that
    happened to omit them would leave the import path disagreeing with the
    validator on the likeliest real input.
    """
    _insert_tabular_transaction(db, txn_id="csv_nbsp", category="\xa0　")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_category(db, "Test Payee")
    assert row is not None
    assert row[0] is None


@pytest.mark.slow
def test_a_blanked_category_takes_its_subcategory_with_it(db: Database) -> None:
    """Nulling the two columns independently manufactures an orphan.

    A subcategory is a child of a category here: ``resolve_category_id`` short-
    circuits to NULL the moment ``category`` is NULL, so no lone subcategory can
    ever resolve to a ``category_id``. ``core.fct_transaction_lines`` then
    coalesces the two columns independently, rendering this row's subcategory
    beside the *parent's* category. ``SplitTarget`` refuses the shape on MCP and
    the service now refuses it on every write path, so the import path must not
    be the one place that still creates it.
    """
    _insert_tabular_transaction(
        db, txn_id="csv_orphan", category="   ", subcategory="Coffee"
    )

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_pair(db, "Test Payee")
    assert row is not None
    assert row == (None, None)


@pytest.mark.slow
def test_a_blanked_category_takes_its_subcategory_with_it_on_the_manual_arm(
    db: Database,
) -> None:
    """The manual arm carries the same pair, so it carries the same rule."""
    _insert_manual_transaction(
        db, txn_id="manual_orphan", category="   ", subcategory="Coffee"
    )

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_pair(db, "Test Manual Entry")
    assert row is not None
    assert row == (None, None)


@pytest.mark.slow
def test_a_blank_subcategory_leaves_its_category_standing(db: Database) -> None:
    """The cascade runs one way only.

    A category with a blank subcategory is a real, resolvable state — 17 of the
    seeded categories are top-level with a NULL subcategory. Nulling the parent
    too would discard a categorization the user made.
    """
    _insert_tabular_transaction(
        db, txn_id="csv_blank_sub", category="Groceries", subcategory="   "
    )

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_pair(db, "Test Payee")
    assert row is not None
    assert row == ("Groceries", None)


@pytest.mark.slow
def test_a_category_a_person_wrote_survives_the_trim(db: Database) -> None:
    """The restraint half: only blank becomes absent, and padding is stripped.

    Without this the fix could pass by nulling the column outright — the defect
    #515 removed from the Plaid arm, reintroduced one source over.
    """
    _insert_tabular_transaction(db, txn_id="csv_real", category="  Groceries  ")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    row = _source_category(db, "Test Payee")
    assert row is not None
    assert row[0] == "Groceries"


@pytest.mark.slow
def test_a_category_the_source_supplied_never_reaches_the_fact(db: Database) -> None:
    """Source text is an input to a mapping, never a passed-through value.

    ``Groceries`` is a seeded MoneyBin category, so an exact name match is the
    likeliest shortcut back to pass-through; with no mapping the row stays
    uncategorized and in the queue.
    """
    _insert_tabular_transaction(db, txn_id="csv_term", category="Groceries")

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    assert _source_category(db, "Test Payee") == ("Groceries",)
    row = db.execute(
        """
        SELECT category, subcategory, categorized_by
        FROM core.fct_transactions WHERE description = ?
        """,
        ["Test Payee"],
    ).fetchone()
    assert row == (None, None, None)
