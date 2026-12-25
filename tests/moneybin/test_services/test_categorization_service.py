"""Tests for the categorization service.

Covers merchant normalization, pattern matching, rule engine, merchant
matching, prompt construction, and response parsing.
"""

import logging
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
import yaml

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.seeds import refresh_views
from moneybin.services._text import normalize_description
from moneybin.services.categorization import (
    CategorizationItem,
    CategorizationService,
    score_match_shape,
)
from moneybin.services.categorization.assist import (
    _amount_sign_label,  # pyright: ignore[reportPrivateUsage]  # tested directly
)
from moneybin.services.categorization.queries import CategorizationQueries
from tests.moneybin.db_helpers import (
    create_core_tables,
    derive_is_categorizable,
    seed_categories_view,
    simulate_pre_refresh_fct_transactions,
)


def create_merchant(db: Database, *args: object, **kwargs: object) -> str:
    """Test shim — delegates to CategorizationService.create_merchant."""
    return CategorizationService(db).create_merchant(*args, **kwargs)  # type: ignore[arg-type]


def match_merchant(
    db: Database, description: str, *, memo: str | None = None
) -> dict[str, str | None] | None:
    """Test shim — delegates to CategorizationService.match_merchant."""
    return CategorizationService(db).match_merchant(description, memo=memo)


def apply_rules(db: Database) -> int:
    """Test shim — delegates to CategorizationService.apply_rules.

    ``apply_rules`` returns the set of applied ``transaction_id``s; tests
    historically assert on the count, so wrap with ``len``.
    """
    return len(CategorizationService(db).apply_rules())


def apply_merchant_categories(db: Database) -> int:
    """Test shim — delegates to CategorizationService.apply_merchant_categories."""
    return CategorizationService(db).apply_merchant_categories()


def apply_plaid_categories(db: Database) -> int:
    """Test shim — delegates to CategorizationService.apply_plaid_categories."""
    return CategorizationService(db).apply_plaid_categories()


def categorize_pending(db: Database) -> dict[str, int]:
    """Test shim — delegates to CategorizationService.categorize_pending."""
    return CategorizationService(db).categorize_pending()


def get_categorization_stats(db: Database) -> dict[str, int | float]:
    """Test shim — delegates to CategorizationService.categorization_stats."""
    return CategorizationService(db).categorization_stats()


def get_active_categories(db: Database) -> list[dict[str, str | bool | None]]:
    """Test shim — delegates to CategorizationService.get_active_categories."""
    return CategorizationService(db).get_active_categories()


def test_list_merchants_carries_category_id_from_the_core_view(db: Database) -> None:
    """The merchant category label remains joinable by its stable category ID."""
    db.execute(
        """
        CREATE OR REPLACE VIEW core.dim_merchants AS
        SELECT 'merchant-1' AS merchant_id,
               'COFFEE' AS raw_pattern,
               'contains' AS match_type,
               'Coffee Shop' AS canonical_name,
               'cat_food_coffee' AS category_id,
               'Food' AS category,
               'Coffee' AS subcategory
        """
    )

    merchants = CategorizationQueries(db).list_merchants().merchants

    assert len(merchants) == 1
    assert merchants[0].category == "Food"
    assert merchants[0].category_id == "cat_food_coffee"


@pytest.fixture(autouse=True)
def _core_tables(db: Database) -> None:  # pyright: ignore[reportUnusedFunction]
    create_core_tables(db)


def _reflect_categorizations_into_fact(db: Database) -> None:
    """Mirror app.transaction_categories onto the fact table's category column.

    core.fct_transactions is a SQLMesh view in production, and its category
    column COALESCEs the categorization join — so a row in
    app.transaction_categories (NOT NULL category) always shows up there. The
    unit-test stand-in is a plain table with no such join, so a categorization
    written through a production code path leaves the fact column NULL and
    anything reading it sees an uncategorized row. This performs the join the
    view would have.
    """
    db.execute(
        """
        UPDATE core.fct_transactions AS t
        SET category = c.category
        FROM app.transaction_categories AS c
        WHERE c.transaction_id = t.transaction_id AND t.category IS NULL
        """  # test input, not user data
    )


@pytest.fixture()
def db_with_transactions(db: Database) -> Database:
    """DB with sample transactions in core.fct_transactions."""
    # The accounts these transactions belong to, and an explicit is_transfer.
    # Coverage is scoped to is_categorizable (resolved, unarchived account and
    # `NOT is_transfer`). The fixture defaults the column to TRUE, so rows count
    # either way; the accounts and explicit is_transfer keep the data realistic.
    db.conn.execute("""
        INSERT INTO core.dim_accounts (account_id, account_name, archived)
        VALUES ('ACC001', 'Checking', false), ('ACC002', 'Savings', false)
    """)
    db.conn.execute("""
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, transaction_date, amount,
            amount_absolute, transaction_direction, description, memo,
            transaction_type, is_pending, currency_code, source_type,
            is_transfer, source_extracted_at, loaded_at,
            transaction_year, transaction_month, transaction_day,
            transaction_day_of_week, transaction_year_month,
            transaction_year_quarter
        ) VALUES
        ('TXN001', 'ACC001', '2025-06-15', -4.50, 4.50, 'expense',
         'SQ *STARBUCKS #1234 SEATTLE WA', 'Coffee', 'DEBIT', false,
         'USD', 'ofx', false, '2025-01-24', CURRENT_TIMESTAMP,
         2025, 6, 15, 0, '2025-06', '2025-Q2'),
        ('TXN002', 'ACC001', '2025-06-20', 3000.00, 3000.00, 'income',
         'ACME CORP PAYROLL', 'Payroll', 'CREDIT', false, 'USD', 'ofx', false,
         '2025-01-24', CURRENT_TIMESTAMP,
         2025, 6, 20, 5, '2025-06', '2025-Q2'),
        ('TXN003', 'ACC001', '2025-06-25', -52.13, 52.13, 'expense',
         'AMZN MKTP US*ABC123', 'Amazon order', 'DEBIT', false, 'USD', 'ofx', false,
         '2025-01-24', CURRENT_TIMESTAMP,
         2025, 6, 25, 3, '2025-06', '2025-Q2'),
        ('TXN004', 'ACC002', '2025-06-26', -150.00, 150.00, 'expense',
         'WHOLEFDS MKT 10234 AUSTIN TX 78701', 'Groceries', 'DEBIT', false,
         'USD', 'ofx', false, '2025-01-24', CURRENT_TIMESTAMP,
         2025, 6, 26, 4, '2025-06', '2025-Q2')
    """)
    return db


# ---------------------------------------------------------------------------
# Merchant name normalization
# ---------------------------------------------------------------------------

_FIXTURES_DIR = Path(__file__).parent / "fixtures"


def _load_normalize_cases(
    path: Path | None = None,
) -> list[dict[str, Any]]:
    """Load and validate normalize_description golden cases from YAML."""
    if path is None:
        path = _FIXTURES_DIR / "normalize_description_cases.yaml"
    raw = yaml.safe_load(path.read_text())
    cases = raw["cases"]
    counts = Counter(c["id"] for c in cases)
    duplicates = sorted(i for i, n in counts.items() if n > 1)
    if duplicates:
        raise ValueError(f"Duplicate case ids: {duplicates}")
    for c in cases:
        if not isinstance(c.get("raw"), str) or not isinstance(c.get("expected"), str):
            raise ValueError(
                f"Case {c.get('id')!r}: 'raw' and 'expected' must be strings"
            )
    return cases


class TestNormalizeDescriptionGoldens:
    """Parametrized golden-case tests for normalize_description()."""

    @pytest.mark.unit
    @pytest.mark.parametrize("case", _load_normalize_cases(), ids=lambda c: c["id"])
    def test_case(self, case: dict[str, Any]) -> None:
        assert normalize_description(case["raw"]) == case["expected"]

    @pytest.mark.unit
    def test_loader_rejects_duplicate_ids(self, tmp_path: Path) -> None:
        """The loader must surface duplicate ids loudly at collection time."""
        bad_yaml = tmp_path / "dup.yaml"
        bad_yaml.write_text(
            "cases:\n"
            '  - {id: a, raw: "x", expected: "x"}\n'
            '  - {id: a, raw: "y", expected: "y"}\n'
        )

        with pytest.raises(ValueError, match="Duplicate case ids"):
            _load_normalize_cases(bad_yaml)


# ---------------------------------------------------------------------------
# OP_SCORES specificity helper
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_score_match_shape_oneof_and_exact_tie_at_10() -> None:
    assert score_match_shape("oneOf") == 10
    assert score_match_shape("exact") == 10


@pytest.mark.unit
def test_score_match_shape_contains_and_regex_score_zero() -> None:
    assert score_match_shape("contains") == 0
    assert score_match_shape("regex") == 0


@pytest.mark.unit
def test_score_match_shape_unknown_returns_zero() -> None:
    """An unknown match type defaults to lowest specificity (forward-compat)."""
    assert score_match_shape("nonexistent_type") == 0
    assert score_match_shape("") == 0


# ---------------------------------------------------------------------------
# amount_sign labelling
# ---------------------------------------------------------------------------


@pytest.mark.unit
def test_amount_sign_label_signs_real_amounts() -> None:
    assert _amount_sign_label(-12.34) == "-"
    assert _amount_sign_label(12.34) == "+"


@pytest.mark.unit
def test_amount_sign_label_zero_and_null_collapse_to_zero() -> None:
    """Zero and NULL must surface as ``"0"`` — not ``"+"``.

    Defaulting to ``"+"`` biases the LLM toward income-side categories on
    balance adjustments, voided rows, and rows with missing amounts (which
    are neither income nor expense).
    """
    assert _amount_sign_label(0) == "0"
    assert _amount_sign_label(0.0) == "0"
    assert _amount_sign_label(None) == "0"


# ---------------------------------------------------------------------------
# Pattern matching
# ---------------------------------------------------------------------------


class TestMatchesPattern:
    """Tests for _matches_pattern() via match_merchant."""

    @pytest.mark.unit
    def test_exact_match(self, db: Database) -> None:
        create_merchant(
            db,
            "starbucks",
            "Starbucks",
            match_type="exact",
            category="Food & Drink",
        )
        result = match_merchant(db, "starbucks")
        assert result is not None
        assert result["canonical_name"] == "Starbucks"

    @pytest.mark.unit
    def test_exact_case_insensitive(self, db: Database) -> None:
        create_merchant(
            db,
            "STARBUCKS",
            "Starbucks",
            match_type="exact",
            category="Food & Drink",
        )
        result = match_merchant(db, "starbucks")
        assert result is not None

    @pytest.mark.unit
    def test_contains_match(self, db: Database) -> None:
        create_merchant(
            db,
            "AMZN",
            "Amazon",
            match_type="contains",
            category="Shopping",
        )
        result = match_merchant(db, "AMZN MKTP US*ABC123")
        assert result is not None
        assert result["canonical_name"] == "Amazon"

    @pytest.mark.unit
    def test_regex_match(self, db: Database) -> None:
        create_merchant(
            db,
            r"UBER\s*(TRIP|EATS)",
            "Uber",
            match_type="regex",
            category="Transportation",
        )
        result = match_merchant(db, "UBER TRIP")
        assert result is not None
        assert result["canonical_name"] == "Uber"

    @pytest.mark.unit
    def test_no_match_returns_none(self, db: Database) -> None:
        create_merchant(db, "STARBUCKS", "Starbucks", match_type="exact")
        result = match_merchant(db, "DUNKIN DONUTS")
        assert result is None

    @pytest.mark.unit
    def test_exact_takes_priority_over_contains(self, db: Database) -> None:
        create_merchant(
            db,
            "AMZN",
            "Amazon General",
            match_type="contains",
            category="Shopping",
            subcategory="Online Marketplaces",
        )
        create_merchant(
            db,
            "amzn mktp",
            "Amazon Marketplace",
            match_type="exact",
            category="Shopping",
            subcategory="Online Marketplaces",
        )
        result = match_merchant(db, "AMZN MKTP")
        assert result is not None
        # exact match should win
        assert result["canonical_name"] == "Amazon Marketplace"

    @pytest.mark.unit
    def test_exact_matches_description_when_memo_present(self, db: Database) -> None:
        r"""Regression: exact patterns must hit the field, not the concat.

        With ``match_text = description + "\n" + memo`` an exact pattern
        ``"STARBUCKS"`` would never equal ``"STARBUCKS\nREF123"``. The matcher
        compares each candidate text (match_text, normalized description,
        normalized memo) so user-authored exact patterns keep working when
        OFX/aggregator rows carry a non-empty memo.
        """
        create_merchant(db, "STARBUCKS", "Starbucks", match_type="exact")
        result = match_merchant(db, "STARBUCKS", memo="REF123")
        assert result is not None
        assert result["canonical_name"] == "Starbucks"

    @pytest.mark.unit
    def test_anchored_regex_matches_memo_when_description_unrelated(
        self, db: Database
    ) -> None:
        """Anchored regex on memo must hit even though description differs."""
        create_merchant(
            db,
            r"^GOOGLE\s+YOUTUBE$",
            "YouTube",
            match_type="regex",
            category="Entertainment",
        )
        result = match_merchant(db, "PAYPAL INST XFER", memo="GOOGLE YOUTUBE")
        assert result is not None
        assert result["canonical_name"] == "YouTube"


# ---------------------------------------------------------------------------
# Rule engine
# ---------------------------------------------------------------------------


class TestApplyRules:
    """Tests for rule-based categorization."""

    @pytest.mark.unit
    def test_basic_rule(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, category, subcategory,
             priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Starbucks -> Coffee', 'STARBUCKS', 'contains',
                    'Food & Drink', 'Coffee Shops', 10, true, 'user',
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        count = apply_rules(db)
        assert count >= 1

        # Verify the categorization was applied
        row = db.execute("""
            SELECT category, subcategory, categorized_by, rule_id
            FROM app.transaction_categories
            WHERE transaction_id = 'TXN001'
        """).fetchone()
        assert row is not None
        assert row[0] == "Food & Drink"
        assert row[1] == "Coffee Shops"
        assert row[2] == "rule"
        assert row[3] == "R001"

    @pytest.mark.unit
    def test_rule_priority_ordering(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        # Two rules match TXN003 (Amazon), but lower priority wins
        db.execute("""
            INSERT INTO app.categorization_rules
              (rule_id, name, merchant_pattern, match_type,
               min_amount, max_amount, account_id,
               category, subcategory,
               priority, is_active, created_by,
               created_at, updated_at)
            VALUES
            ('R001', 'Amazon General', 'AMZN', 'contains', NULL, NULL,
             NULL, 'Shopping', 'Other Shopping', 100, true, 'user',
             CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
            ('R002', 'Amazon Electronics', 'AMZN', 'contains', NULL, NULL,
             NULL, 'Shopping', 'Electronics', 10, true, 'user',
             CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        apply_rules(db)

        row = db.execute("""
            SELECT subcategory FROM app.transaction_categories
            WHERE transaction_id = 'TXN003'
        """).fetchone()
        assert row is not None
        assert row[0] == "Electronics"  # priority 10 wins over 100

    @pytest.mark.unit
    def test_amount_filter(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        # Rule only matches expenses > $100 (amount < -100)
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type,
             min_amount, max_amount, category, priority, is_active,
             created_by, created_at, updated_at)
            VALUES ('R001', 'Large grocery', 'WHOLEFDS', 'contains',
                    NULL, -100.00, 'Food & Drink', 10, true,
                    'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        count = apply_rules(db)
        assert count == 1  # Only TXN004 (-150) matches

    @pytest.mark.unit
    def test_account_filter(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, account_id,
             category, priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Account-specific', 'STARBUCKS', 'contains',
                    'ACC002', 'Food & Drink', 10, true, 'user',
                    CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        count = apply_rules(db)
        # TXN001 has STARBUCKS but is in ACC001, not ACC002
        assert count == 0

    @pytest.mark.unit
    def test_idempotent(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, category,
             priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Amazon', 'AMZN', 'contains', 'Shopping',
                    10, true, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        first = apply_rules(db)
        second = apply_rules(db)
        assert first > 0
        assert second == 0  # Already categorized, no duplicates

    @pytest.mark.unit
    def test_inactive_rules_skipped(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, category,
             priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Amazon', 'AMZN', 'contains', 'Shopping',
                    10, false, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        count = apply_rules(db)
        assert count == 0


# ---------------------------------------------------------------------------
# Merchant categories
# ---------------------------------------------------------------------------


class TestApplyMerchantCategories:
    """Tests for merchant-based auto-categorization."""

    @pytest.mark.unit
    def test_applies_merchant_category(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        create_merchant(
            db,
            "STARBUCKS",
            "Starbucks",
            match_type="contains",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        count = apply_merchant_categories(db)
        assert count >= 1

    @pytest.mark.unit
    def test_skips_merchants_without_category(
        self, db_with_transactions: Database
    ) -> None:
        db = db_with_transactions
        create_merchant(db, "STARBUCKS", "Starbucks", match_type="contains")
        count = apply_merchant_categories(db)
        assert count == 0


# ---------------------------------------------------------------------------
# fetch_uncategorized_rows fallback ([2])
# ---------------------------------------------------------------------------


class TestFetchUncategorizedRowsFallback:
    """fetch_uncategorized_rows includes entity-bearing rows even with blank text.

    Also degrades gracefully when the bridge lacks entity columns.
    """

    @pytest.mark.unit
    def test_entity_bearing_row_with_blank_text_is_included(self, db: Database) -> None:
        """Entity-bearing transaction with empty description and memo must be returned.

        Blank-text entity rows were previously excluded by the text-only WHERE,
        so apply_merchant_categories never saw them and rung-0/rung-4 never ran.
        The fix adds ``OR m.merchant_entity_id IS NOT NULL`` to the with_entity
        WHERE so these rows are always scanned.
        """
        from moneybin.services.categorization.matcher import CategorizationMatcher

        # Core bridge WITH entity columns.
        db.execute("CREATE SCHEMA IF NOT EXISTS core")
        db.execute("DROP TABLE IF EXISTS core.bridge_merchant_entities")
        db.execute(
            "CREATE TABLE core.bridge_merchant_entities ("
            "  transaction_id VARCHAR PRIMARY KEY, "
            "  merchant_entity_id VARCHAR, "
            "  merchant_entity_source_type VARCHAR, "
            "  source_merchant_name VARCHAR"
            ")"
        )
        # Entity-bearing row: merchant_entity_id set, description and memo both empty.
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXNE1', 'plaid_ent_123', 'plaid', NULL)"
        )
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXNE1', 'ACC1', '2025-06-01', -5.00, '', 'plaid')"
        )

        rows = CategorizationMatcher(db).fetch_uncategorized_rows()

        assert rows is not None, "must return rows, not None"
        txn_ids = [r.transaction_id for r in rows]
        assert "TXNE1" in txn_ids, (
            "entity-bearing row with blank description must be included in "
            "fetch_uncategorized_rows (OR m.merchant_entity_id IS NOT NULL)"
        )
        row = next(r for r in rows if r.transaction_id == "TXNE1")
        assert row.merchant_entity_id == "plaid_ent_123", (
            "merchant_entity_id must be projected"
        )

    @pytest.mark.unit
    def test_missing_entity_columns_falls_back(self, db: Database) -> None:
        """Prep view present but without merchant_entity_* columns → BinderException → fallback.

        Simulates a post-code-upgrade, pre-re-transform DB: the bridge exists
        but predates the M1T entity columns. The ``with_entity`` query raises a
        ``duckdb.BinderException`` (missing column, NOT a catalog error). The
        fetch must catch it and fall back to ``without_entity`` so categorize-run
        still returns the uncategorized rows instead of crashing.
        """
        from moneybin.services.categorization.matcher import CategorizationMatcher

        # bridge EXISTS but WITHOUT the M1T entity columns.
        db.execute("CREATE SCHEMA IF NOT EXISTS core")
        db.execute("DROP TABLE IF EXISTS core.bridge_merchant_entities")
        db.execute(
            "CREATE TABLE core.bridge_merchant_entities (transaction_id VARCHAR)"
        )
        db.execute("INSERT INTO core.bridge_merchant_entities VALUES ('TXNB1')")
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXNB1', 'ACC1', '2025-06-01', -5.00, 'COFFEE SHOP', 'ofx')"
        )

        rows = CategorizationMatcher(db).fetch_uncategorized_rows()

        assert rows is not None, "must degrade to without_entity, not raise/return None"
        row = next((r for r in rows if r.transaction_id == "TXNB1"), None)
        assert row is not None, "uncategorized TXNB1 must be returned via fallback"
        # without_entity projects NULL for merchant_entity_id and merchant_entity_source_type.
        assert (
            row.merchant_entity_id is None and row.merchant_entity_source_type is None
        )


# ---------------------------------------------------------------------------
# _categorize_items_inner BinderException fallback ([4])
# ---------------------------------------------------------------------------


class TestCategorizationOrchestratorBinderFallback:
    """[4] _categorize_items_inner falls back when the bridge lacks entity columns."""

    @pytest.mark.unit
    def test_binder_exception_caught_inner_not_outer(
        self, db: Database, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Prep view exists but lacks M1T entity columns → BinderException → inner fallback.

        Mirrors TestFetchUncategorizedRowsFallback: simulates a post-code-upgrade,
        pre-re-transform DB where the bridge predates the M1T entity columns.
        The ``with_entity`` query raises ``duckdb.BinderException`` (missing
        column). The inner ``except`` must catch it so ``txn_rows`` is populated
        from the ``without_entity`` fallback — not left empty by the outer guard.

        Proof: the outer catch emits "Could not batch-fetch transaction rows";
        that warning must NOT appear when the inner fallback handles it.
        """
        import logging

        db.execute("CREATE SCHEMA IF NOT EXISTS core")
        db.execute("DROP TABLE IF EXISTS core.bridge_merchant_entities")
        db.execute(
            "CREATE TABLE core.bridge_merchant_entities (transaction_id VARCHAR)"
        )
        db.execute("INSERT INTO core.bridge_merchant_entities VALUES ('TXN_BINDER')")
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_BINDER', 'ACC1', '2025-06-01', -5.00, 'COFFEE SHOP', 'ofx')"
        )

        svc = CategorizationService(db)
        with caplog.at_level(logging.WARNING):
            # Category validation is skipped when the categories view is empty
            # (the stub returns 0 rows → valid_category_set is falsy → skip).
            svc.categorize_items([
                CategorizationItem(
                    transaction_id="TXN_BINDER",
                    category="Food & Drink",
                )
            ])

        assert "Could not batch-fetch transaction rows" not in caplog.text, (
            "outer except must NOT fire — BinderException must be caught by "
            "the inner fallback so txn_rows is populated from without_entity"
        )


# ---------------------------------------------------------------------------
# Deterministic categorization pipeline
# ---------------------------------------------------------------------------


class TestCategorizePending:
    """Tests for the combined merchant + rules pipeline (`categorize_pending`)."""

    @pytest.mark.unit
    def test_rules_then_merchants(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        # Merchant matches Starbucks
        create_merchant(
            db,
            "STARBUCKS",
            "Starbucks",
            match_type="contains",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        # Rule matches Amazon
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, category,
             priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Amazon', 'AMZN', 'contains', 'Shopping',
                    10, true, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        stats = categorize_pending(db)
        assert stats["merchant"] >= 1
        assert stats["rule"] >= 1
        assert stats["total"] >= 2

    @pytest.mark.unit
    def test_rule_takes_precedence_over_merchant(
        self, db_with_transactions: Database
    ) -> None:
        """A transaction matched by both a rule and a merchant mapping.

        Should receive the rule's category, not the merchant's.
        """
        db = db_with_transactions
        # Merchant mapping matches AMZN → Shopping
        create_merchant(
            db,
            "AMZN",
            "Amazon",
            match_type="contains",
            category="Shopping",
        )
        # Rule also matches AMZN → Business (higher precedence)
        db.execute("""
            INSERT INTO app.categorization_rules
            (rule_id, name, merchant_pattern, match_type, category,
             priority, is_active, created_by, created_at, updated_at)
            VALUES ('R001', 'Amazon Business', 'AMZN', 'contains', 'Business',
                    10, true, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
        categorize_pending(db)
        row = db.execute("""
            SELECT category FROM app.transaction_categories
            WHERE transaction_id = 'TXN003'
        """).fetchone()
        assert row is not None
        assert row[0] == "Business"  # rule wins over merchant mapping


# ---------------------------------------------------------------------------
# Categorization stats
# ---------------------------------------------------------------------------


class TestGetCategorizationStats:
    """Tests for categorization coverage stats."""

    @pytest.mark.unit
    def test_all_uncategorized(self, db_with_transactions: Database) -> None:
        stats = get_categorization_stats(db_with_transactions)
        assert stats["total"] == 4
        assert stats["categorized"] == 0
        assert stats["uncategorized"] == 4

    @pytest.mark.unit
    def test_with_categorized(self, db_with_transactions: Database) -> None:
        db = db_with_transactions
        db.execute("""
            INSERT INTO app.transaction_categories
            (transaction_id, category, categorized_by)
            VALUES ('TXN001', 'Food & Drink', 'user')
        """)
        _reflect_categorizations_into_fact(db)
        stats = get_categorization_stats(db)
        assert stats["total"] == 4
        assert stats["categorized"] == 1
        assert stats["by_user"] == 1

    @pytest.mark.unit
    def test_stats_splits_merchant_map_writes_from_rule_writes(
        self, db: Database
    ) -> None:
        """by_source distinguishes the two engines that both persist categorized_by='rule' (F20).

        apply_merchant_categories deliberately stamps merchant-map writes as
        'rule' (orchestrator.py) so they don't pollute override-detection.
        That's correct storage, but it made stats report "rule: 298" against
        an empty rules[] list, which reads to an agent as data loss.
        """
        # The transactions being categorized. The breakdown is scoped to the
        # population that needs categorizing, so a categorization with no
        # surviving transaction is not counted as coverage at all.
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
            "VALUES ('acct', 'Checking', false)"
        )
        _insert_coverage_txn(db, "t_1", account_id="acct")
        _insert_coverage_txn(db, "t_2", account_id="acct")
        # A real rule write: rule_id set.
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, categorized_by, rule_id, merchant_id) "
            "VALUES ('t_1', 'Shopping', 'rule', 'r_1', NULL)"
        )
        # A merchant-map write: merchant_id set, no rule_id.
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, categorized_by, rule_id, merchant_id) "
            "VALUES ('t_2', 'Groceries', 'rule', NULL, 'm_1')"
        )
        _reflect_categorizations_into_fact(db)

        stats = get_categorization_stats(db)

        assert stats["by_rule"] == 1
        assert stats["by_merchant_map"] == 1


# ---------------------------------------------------------------------------
# Coverage over the population that needs categorizing
# ---------------------------------------------------------------------------


def _insert_coverage_txn(
    db: Database,
    transaction_id: str,
    *,
    account_id: str = "ACC_OPEN",
    category: str | None = None,
    is_transfer: bool = False,
) -> None:
    """Insert one core.fct_transactions row for the coverage-population tests.

    ``is_transfer`` is written explicitly rather than left to default NULL.
    Production derives it from two LEFT JOINs onto core.bridge_transfers and
    the expression is never NULL there, but a NULL here meets the queue's
    ``NOT is_transfer`` as NULL and drops the row — the queue would read empty
    and every assertion below would pass without exercising anything.
    """
    db.execute(
        """
        INSERT INTO core.fct_transactions (
            transaction_id, account_id, transaction_date, amount,
            amount_absolute, transaction_direction, description,
            transaction_type, is_pending, currency_code, source_type,
            category, is_transfer, source_extracted_at, loaded_at,
            transaction_year, transaction_month, transaction_day,
            transaction_day_of_week, transaction_year_month,
            transaction_year_quarter
        ) VALUES (?, ?, '2026-02-01', -25.00, 25.00, 'expense', 'Test txn',
                  'DEBIT', false, 'USD', 'ofx', ?, ?,
                  CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                  2026, 2, 1, 0, '2026-02', '2026-Q1')
        """,  # test input, not user data
        [transaction_id, account_id, category, is_transfer],
    )


@pytest.fixture()
def db_with_coverage_population(db: Database) -> Database:
    """Every row shape the coverage figures have to classify, exactly once.

    Five rows are eligible for categorization — an open account, not a
    transfer leg. Two of those carry no category, two were categorized by a
    person or a rule, and one by a mapping of its source file's own category
    text. Three further rows exist only to be excluded: a transfer leg, a row
    on an archived account, and a row whose account never resolved. One
    orphaned categorization points at a transaction that no longer exists.
    """
    for account_id, archived in (("ACC_OPEN", False), ("ACC_ARCHIVED", True)):
        db.execute(
            "INSERT INTO core.dim_accounts "
            "(account_id, account_name, currency_code, archived) "
            "VALUES (?, ?, 'USD', ?)",
            [account_id, f"Account {account_id}", archived],
        )

    _insert_coverage_txn(db, "T_BARE_1")
    _insert_coverage_txn(db, "T_BARE_2")
    _insert_coverage_txn(db, "T_USER", category="Groceries")
    _insert_coverage_txn(db, "T_RULE", category="Shopping")
    _insert_coverage_txn(db, "T_MAPPED", category="Utilities")
    _insert_coverage_txn(db, "T_TRANSFER", is_transfer=True)
    _insert_coverage_txn(db, "T_ARCHIVED", account_id="ACC_ARCHIVED")
    _insert_coverage_txn(db, "T_NO_ACCOUNT", account_id="ACC_GONE")

    # T_VANISHED has no fact row, the orphan shape doctor keeps a separate
    # invariant for.
    db.execute(
        "INSERT INTO app.transaction_categories "
        "(transaction_id, category, categorized_by, rule_id) VALUES "
        "('T_USER', 'Groceries', 'user', NULL), "
        "('T_RULE', 'Shopping', 'rule', 'r_1'), "
        "('T_MAPPED', 'Utilities', 'provider_native', NULL), "
        "('T_VANISHED', 'Food', 'user', NULL)"
    )
    derive_is_categorizable(db)
    return db


class TestCoverageOverWhatNeedsCategorizing:
    """The coverage figures describe the categorizable population, not the whole ledger."""

    @pytest.mark.unit
    def test_the_population_excludes_rows_nobody_is_asked_to_categorize(
        self, db_with_coverage_population: Database
    ) -> None:
        stats = get_categorization_stats(db_with_coverage_population)

        # Eligible: T_BARE_1, T_BARE_2, T_USER, T_RULE, T_MAPPED. Excluded:
        # the transfer leg, the archived account's row, and the row whose
        # account_id resolves to no account.
        assert stats["total"] == 5
        assert stats["categorized"] == 3
        assert stats["uncategorized"] == 2
        assert stats["pct_categorized"] == 60.0

    @pytest.mark.unit
    def test_the_three_figures_sum(self, db_with_coverage_population: Database) -> None:
        """Total = Categorized + Uncategorized, which is how the CLI renders them."""
        stats = get_categorization_stats(db_with_coverage_population)

        assert stats["categorized"] + stats["uncategorized"] == stats["total"]

    @pytest.mark.unit
    def test_a_mapped_source_term_counts_under_provider_native(
        self, db_with_coverage_population: Database
    ) -> None:
        """A source's own category text counts once a mapping translates it."""
        stats = get_categorization_stats(db_with_coverage_population)

        assert stats["by_provider_native"] == 1
        assert "by_source_supplied" not in stats

    @pytest.mark.unit
    def test_the_breakdown_sums_to_categorized(
        self, db_with_coverage_population: Database
    ) -> None:
        """The CLI prints the by-method lines directly beneath Categorized."""
        stats = get_categorization_stats(db_with_coverage_population)

        by_method = sum(v for k, v in stats.items() if k.startswith("by_"))

        assert by_method == stats["categorized"]

    @pytest.mark.unit
    def test_a_categorization_of_a_vanished_transaction_is_not_coverage(
        self, db_with_coverage_population: Database
    ) -> None:
        """An orphaned app.transaction_categories row used to inflate `categorized`.

        Doctor keeps a whole invariant for these rows; counting them here
        claimed completed work against transactions that no longer exist.
        """
        stats = get_categorization_stats(db_with_coverage_population)

        assert stats["by_user"] == 1  # T_USER only — T_VANISHED has no fact row


# ---------------------------------------------------------------------------
# Categories view (seeds + user, with overrides)
# ---------------------------------------------------------------------------


class TestCategoriesView:
    """Tests for the core.dim_categories view that unions seeds + user_categories."""

    @staticmethod
    def _setup_seeds_and_view(db: Database) -> None:
        seed_categories_view(db)
        db.execute("""
            INSERT INTO seeds.categories VALUES
            ('FND-COF', 'Food & Drink', 'Coffee Shops', 'Coffee', 'expense')
        """)

    @pytest.mark.unit
    def test_view_exposes_seeds_as_defaults(self, db: Database) -> None:
        self._setup_seeds_and_view(db)
        categories = get_active_categories(db)
        assert len(categories) == 2
        assert all(c["is_default"] is True for c in categories)

    @pytest.mark.unit
    def test_view_unions_user_categories(self, db: Database) -> None:
        self._setup_seeds_and_view(db)
        db.execute("""
            INSERT INTO app.user_categories (category_id, category, subcategory)
            VALUES ('CUSTOM1', 'Childcare', 'Daycare')
        """)
        categories = get_active_categories(db)
        ids = {c["category_id"] for c in categories}
        assert ids == {"FND", "FND-COF", "CUSTOM1"}

    @pytest.mark.unit
    def test_view_applies_default_override_deactivation(self, db: Database) -> None:
        self._setup_seeds_and_view(db)
        db.execute("""
            INSERT INTO app.category_overrides (category_id, is_active)
            VALUES ('FND', false)
        """)
        categories = get_active_categories(db)
        ids = {c["category_id"] for c in categories}
        assert "FND" not in ids
        assert "FND-COF" in ids

    @pytest.mark.unit
    def test_view_exposes_accounting_class(self, db: Database) -> None:
        """get_active_categories() projects the `class` column end-to-end.

        The `class` accounting bucket is a shipped dict key on the payload;
        this asserts it survives the view → service → dict path with its seed
        value, not just that the column exists in the schema.
        """
        self._setup_seeds_and_view(db)
        by_id = {c["category_id"]: c for c in get_active_categories(db)}
        assert all("class" in c for c in by_id.values())
        assert by_id["FND-COF"]["class"] == "expense"


# ---------------------------------------------------------------------------
# CategorizationService facade
# ---------------------------------------------------------------------------


@pytest.fixture()
def real_db(db: Database) -> Database:
    """Real DB with core + app schema, used by service-facade tests."""
    return db


def _seed_live_transaction(
    db: Database, transaction_id: str, *, description: str = "STARBUCKS"
) -> None:
    """Seed one ``core.fct_transactions`` row and its liveness-oracle row.

    Curation-id resolution reads liveness off ``prep.int_transactions__matched``
    (production: the fact's own id set) and passes ids through unresolved when
    that relation is absent. The stub's columns are the union of this file's
    other matched stubs (``_insert_matched_txn``, ``_install_matched_stub``),
    so whichever creates it first, the others' inserts still fit.
    """
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES (?, 'a1', DATE '2026-03-01', -3.00, ?, 'csv')",
        [transaction_id, description],
    )
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.int_transactions__matched ("
        "  transaction_id VARCHAR, "
        "  source_transaction_id VARCHAR, "
        "  source_type VARCHAR, "
        "  source_origin VARCHAR, "
        "  account_id VARCHAR, "
        "  category VARCHAR, "
        "  subcategory VARCHAR"
        ")"
    )
    db.execute(
        "INSERT INTO prep.int_transactions__matched (transaction_id) VALUES (?)",
        [transaction_id],
    )


def test_service_categorize_items_applies_categorization(
    real_db: Database,
) -> None:
    """Service.categorize_items writes a category row for the given transaction."""
    real_db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('ts1', 'a1', DATE '2026-03-01', -3.00, 'STARBUCKS', 'csv')"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="ts1", category="Food & Drink")
    ])
    assert result.applied == 1


def test_categorize_items_failure_logs_omit_engine_error_text(
    real_db: Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Engine error text can quote row values, so only the type is logged."""

    def fail(_self: object) -> object:
        raise RuntimeError("Could not convert string 'SYNTHETIC CAFE ZQ7X' to INT32")

    monkeypatch.setattr(
        "moneybin.services.categorization.matcher.CategorizationMatcher.fetch_merchants",
        fail,
    )
    with caplog.at_level(logging.DEBUG):
        CategorizationService(real_db).categorize_items([
            CategorizationItem(transaction_id="ts1", category="Food & Drink")
        ])

    assert "Could not batch-fetch merchants: RuntimeError at " in caplog.text
    assert "SYNTHETIC CAFE" not in caplog.text
    assert "ZQ7X" not in caplog.text
    assert "Traceback" not in caplog.text


def test_categorize_items_returns_did_you_mean_on_invalid_category(
    real_db: Database,
) -> None:
    """categorize_items rejects an invalid category with a structured did_you_mean field."""
    real_db.execute(
        "INSERT INTO app.user_categories (category_id, category, subcategory) "
        "VALUES ('cat001', 'Food & Dining', NULL)"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="txn_dym", category="FOOD"),
    ])

    assert result.errors == 1
    assert result.applied == 0
    detail = result.error_details[0]
    assert detail["error"] == "invalid_category"
    assert detail["invalid_value"] == "FOOD"
    assert "valid_categories" in detail
    assert "did_you_mean" in detail
    assert "Food & Dining" in detail["did_you_mean"]
    # `reason` is the human-readable summary the CLI table renderer
    # (`commit` and `commit-from-file`) reads. Locking the contract.
    assert "reason" in detail
    assert "FOOD" in detail["reason"]


def test_categorize_items_against_superseded_id_resolves_to_live_transaction(
    real_db: Database,
) -> None:
    """A superseded id supplied by a caller from an earlier preview.

    The guarded write behind ``transactions_categorize_commit`` shares the
    curation resolution seam (issue #538) — the id must land the category on
    the live transaction, not the dead one ``upsert_guarded`` would otherwise
    insert under with no FK to catch it.
    """
    _seed_live_transaction(real_db, "txn-live")
    real_db.execute(
        "INSERT INTO app.transaction_id_aliases "
        "(old_transaction_id, new_transaction_id, created_at) "
        "VALUES ('txn-superseded', 'txn-live', CURRENT_TIMESTAMP)"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="txn-superseded", category="Food & Drink")
    ])
    assert result.applied == 1
    row = real_db.execute(
        "SELECT transaction_id FROM app.transaction_categories"
    ).fetchone()
    assert row == ("txn-live",)


def test_categorize_items_against_unresolvable_id_is_a_per_item_error(
    real_db: Database,
) -> None:
    """An unresolvable id fails just that item — the batch keeps going."""
    _seed_live_transaction(real_db, "ts1")
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="never-existed", category="Food & Drink"),
        CategorizationItem(transaction_id="ts1", category="Food & Drink"),
    ])
    assert result.applied == 1
    assert result.errors == 1
    assert real_db.execute(
        "SELECT COUNT(*) FROM app.transaction_categories "
        "WHERE transaction_id = 'never-existed'"
    ).fetchone() == (0,)


def test_categorize_items_rejects_two_ids_resolving_to_the_same_live_transaction(
    real_db: Database,
) -> None:
    """A batch built from a stale preview can carry both a superseded id and its canonical id.

    Applying both independently would let same-priority writes race (the
    second silently wins) while both count as applied and merchant/auto-rule
    side effects double-run — reject the collision instead of letting
    iteration order decide (issue #538).
    """
    _seed_live_transaction(real_db, "txn-live")
    real_db.execute(
        "INSERT INTO app.transaction_id_aliases "
        "(old_transaction_id, new_transaction_id, created_at) "
        "VALUES ('txn-superseded', 'txn-live', CURRENT_TIMESTAMP)"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="txn-superseded", category="Food & Drink"),
        CategorizationItem(transaction_id="txn-live", category="Shopping"),
    ])

    assert result.applied == 0
    assert result.errors == 2
    assert {detail["error"] for detail in result.error_details} == {
        "resolved_id_collision"
    }
    assert real_db.execute(
        "SELECT COUNT(*) FROM app.transaction_categories WHERE transaction_id = 'txn-live'"
    ).fetchone() == (0,)


def test_categorize_items_verbatim_duplicate_keeps_priority_guard_behavior(
    real_db: Database,
) -> None:
    """A literal duplicate transaction_id is NOT a resolved-id collision.

    Distinct from the aliased-duplicate case above: no alias is involved here,
    both items name the SAME live id verbatim (e.g. an LLM correcting itself
    within one batch). Both carry the same source priority (``categorized_by
    ="ai"``), and ``write_categorization``'s guard permits an equal-priority
    write to overwrite (its own docstring: "succeeds only if its source
    priority is <= the existing row's") — so both apply, the second silently
    winning, exactly as before the resolved-id-collision guard existed. That
    guard must not key on raw occurrence count, or this shape regresses into
    a hard rejection that drops both categorizations.
    """
    real_db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('txn-live', 'a1', DATE '2026-03-01', -3.00, 'STARBUCKS', 'csv')"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(transaction_id="txn-live", category="Food & Drink"),
        CategorizationItem(transaction_id="txn-live", category="Shopping"),
    ])

    assert result.applied == 2
    assert result.errors == 0
    assert result.error_details == []
    row = real_db.execute(
        "SELECT category FROM app.transaction_categories WHERE transaction_id = 'txn-live'"
    ).fetchone()
    assert row == ("Shopping",), "the second same-priority write overwrites the first"


def test_categorize_items_against_superseded_id_still_resolves_merchant_and_exemplar(
    real_db: Database,
) -> None:
    """Merchant resolution and exemplar accumulation must key on the resolved id.

    Not the caller's superseded one — otherwise Phase 2's txn_rows lookup
    misses the row entirely and both silently no-op for exactly the
    superseded-id case this module resolves ids to support.
    """
    _seed_live_transaction(real_db, "txn-live", description="STARBUCKS COFFEE")
    real_db.execute(
        "INSERT INTO app.transaction_id_aliases "
        "(old_transaction_id, new_transaction_id, created_at) "
        "VALUES ('txn-superseded', 'txn-live', CURRENT_TIMESTAMP)"
    )
    svc = CategorizationService(real_db)
    result = svc.categorize_items([
        CategorizationItem(
            transaction_id="txn-superseded",
            category="Food & Drink",
            canonical_merchant_name="Starbucks",
        )
    ])

    assert result.applied == 1
    assert result.merchants_created == 1
    merchant_row = real_db.execute(
        "SELECT canonical_name, exemplars FROM app.user_merchants "
        "WHERE canonical_name = 'Starbucks'"
    ).fetchone()
    assert merchant_row is not None
    assert merchant_row[1]  # non-empty exemplar list — proves match_text was found


def test_service_auto_review_returns_pending_proposals(real_db: Database) -> None:
    """list_pending_proposals returns proposals recorded via AutoRuleService."""
    from moneybin.services.auto_rule_service import AutoRuleService

    real_db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('ts2', 'a1', DATE '2026-03-02', -3.00, 'AMAZON', 'csv')"
    )
    real_db.execute(
        "INSERT INTO app.transaction_categories "
        "(transaction_id, category, categorized_at, categorized_by) "
        "VALUES ('ts2', 'Shopping', CURRENT_TIMESTAMP, 'user')"
    )
    auto = AutoRuleService(real_db)
    auto.record_categorization("ts2", "Shopping")
    proposals = auto.list_pending_proposals()
    patterns = {p["merchant_pattern"] for p in proposals}
    assert "AMAZON" in patterns


# ---------------------------------------------------------------------------
# T7c contract tests — class-first surface
# ---------------------------------------------------------------------------


def test_no_public_module_level_categorization_functions() -> None:
    """Surface contract: only CategorizationService is the public API."""
    import moneybin.services.categorization as mod

    forbidden = {
        "categorize_items",
        "apply_rules",
        "seed_categories",
        "get_stats",
        "get_categorization_stats",
        "match_merchant",
        "apply_merchant_categories",
        "ensure_seed_table",
        "get_active_categories",
        "create_merchant",
        "categorize_pending",
    }
    leaked = {name for name in forbidden if hasattr(mod, name)}
    assert not leaked, f"These should be class methods only: {leaked}"


def test_service_exposes_consolidated_methods(real_db: Database) -> None:
    """CategorizationService exposes its core categorization surface.

    Auto-rule lifecycle methods now live on ``AutoRuleService`` and are
    asserted in ``test_auto_rule_service.py``.
    """
    expected = {
        "categorize_items",
        "apply_rules",
        "categorize_pending",
        "stats",
        "match_merchant",
        "apply_merchant_categories",
        "get_active_categories",
        "categorization_stats",
        "find_matching_rule",
        "create_rules",
        "deactivate_rule",
        "create_category",
        "toggle_category",
    }
    missing = expected - set(dir(CategorizationService))
    assert not missing, f"Missing methods: {missing}"


def test_find_matching_rule_returns_first_match(real_db: Database) -> None:
    """find_matching_rule returns (rule_id, category, subcategory, created_by) for the highest-priority match."""
    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('fm1', 'a1', DATE '2026-03-01', -10.00, 'STARBUCKS DOWNTOWN', 'csv')"
    )
    real_db.execute(
        "INSERT INTO app.categorization_rules (rule_id, name, merchant_pattern, match_type, category, priority, is_active, created_by) "
        "VALUES ('r1', 'sb', 'STARBUCKS', 'contains', 'Food & Drink', 100, true, 'user')"
    )

    match = CategorizationService(real_db).find_matching_rule("fm1")
    assert match is not None
    rule_id, category, _sub, created_by = match
    assert (rule_id, category, created_by) == ("r1", "Food & Drink", "user")


def test_find_matching_rule_returns_none_when_no_rule_matches(
    real_db: Database,
) -> None:
    """find_matching_rule returns None when no active rule matches the transaction."""
    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('fm2', 'a1', DATE '2026-03-01', -10.00, 'NOTHING MATCHES', 'csv')"
    )
    assert CategorizationService(real_db).find_matching_rule("fm2") is None


def test_apply_rules_writes_auto_rule_provenance_for_auto_rules(
    real_db: Database,
) -> None:
    """apply_rules writes categorized_by='auto_rule' when the matching rule is auto-created."""
    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('ar1', 'a1', DATE '2026-03-01', -5.00, 'CHIPOTLE MEXICAN', 'csv')"
    )
    real_db.execute(
        "INSERT INTO app.categorization_rules (rule_id, name, merchant_pattern, match_type, category, priority, is_active, created_by) "
        "VALUES ('rauto', 'auto: chipotle', 'CHIPOTLE', 'contains', 'Food & Drink', 200, true, 'auto_rule')"
    )

    CategorizationService(real_db).apply_rules()

    row = real_db.execute(
        "SELECT categorized_by FROM app.transaction_categories WHERE transaction_id = 'ar1'"
    ).fetchone()
    assert row == ("auto_rule",)


def test_apply_rules_writes_rule_provenance_for_user_rules(
    real_db: Database,
) -> None:
    """apply_rules writes categorized_by='rule' for non-auto-rule matches."""
    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('ar2', 'a1', DATE '2026-03-01', -5.00, 'WHOLE FOODS', 'csv')"
    )
    real_db.execute(
        "INSERT INTO app.categorization_rules (rule_id, name, merchant_pattern, match_type, category, priority, is_active, created_by) "
        "VALUES ('ruser', 'wf', 'WHOLE FOODS', 'contains', 'Groceries', 100, true, 'user')"
    )

    CategorizationService(real_db).apply_rules()

    row = real_db.execute(
        "SELECT categorized_by FROM app.transaction_categories WHERE transaction_id = 'ar2'"
    ).fetchone()
    assert row == ("rule",)


def test_list_auto_rules_returns_active_auto_rules(real_db: Database) -> None:
    """AutoRuleService.list_active_rules returns active auto-rules after approval."""
    from moneybin.services.auto_rule_service import AutoRuleService

    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('lt1', 'a1', DATE '2026-03-01', -3.00, 'CHIPOTLE', 'csv')"
    )
    auto = AutoRuleService(real_db)
    pid = auto.record_categorization("lt1", "Food & Drink")
    assert pid is not None
    auto.accept(accept=[pid])

    rules = auto.list_active_rules()
    assert any(r["merchant_pattern"] == "CHIPOTLE" for r in rules)


def test_categorize_items_creates_auto_rule_proposal(real_db: Database) -> None:
    """categorize_items records a pending proposal for novel txn → category mappings."""
    from moneybin.services.categorization import CategorizationService

    real_db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('tb1', 'a1', DATE '2026-02-01', -4.50, 'STARBUCKS RESERVE', 'csv')"
    )
    svc = CategorizationService(real_db)
    svc.categorize_items(
        [
            CategorizationItem(
                transaction_id="tb1",
                category="Food & Drink",
                subcategory="Coffee",
            )
        ],
    )

    rows = real_db.execute(
        "SELECT merchant_pattern, category, status FROM app.proposed_rules"
    ).fetchall()
    assert ("STARBUCKS RESERVE", "Food & Drink", "pending") in rows


# ---------------------------------------------------------------------------
# categorize_items — perf shape and in-batch dedup
# ---------------------------------------------------------------------------


def test_categorize_items_uses_constant_number_of_db_calls(
    monkeypatch: pytest.MonkeyPatch,
    db: Database,
) -> None:
    """categorize_items should not scale DB round-trips with item count.

    With N items, the number of read queries (description fetch + merchant
    fetch) must be O(1), not O(N).
    """
    # In production core.fct_transactions is a view over
    # core.bridge_merchant_entities, so the batched description fetch joins the
    # bridge to read merchant_entity_id (M1T rung-0). Provide an (empty) bridge so
    # this perf test exercises the real single-query production path.
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute(
        "CREATE TABLE IF NOT EXISTS core.bridge_merchant_entities "
        "(transaction_id VARCHAR, merchant_entity_id VARCHAR, "
        "merchant_entity_source_type VARCHAR)"
    )

    # Seed 25 live transactions and 25 corresponding category items.
    for i in range(25):
        _seed_live_transaction(db, f"txn_{i}", description=f"Coffee shop {i}")
    items = [
        CategorizationItem(
            transaction_id=f"txn_{i}", category="Food", subcategory="Coffee"
        )
        for i in range(25)
    ]

    real_execute = db.execute
    select_calls: list[str] = []

    def counting_execute(query: str, params: list[Any] | None = None) -> object:
        if query.strip().upper().startswith("SELECT"):
            select_calls.append(query)
        return real_execute(query, params)

    monkeypatch.setattr(db, "execute", counting_execute)

    result = CategorizationService(db).categorize_items(items)

    assert result.applied == 25
    # The categorize_items merchant-resolution read path must be batched, and
    # so must the shared curation-id liveness resolver it now also runs
    # (issue #538) — both are O(1) queries against a "transaction_id IN (...)"
    # list, so distinguish them by their distinct table shapes rather than
    # asserting one combined count. The liveness query reads
    # prep.int_transactions__matched, not the fact, so it is matched on its
    # manual-transactions arm alone. Per-row fetches inside _auto_rule
    # recording are a separate concern and are out of scope here.
    batched = [q for q in select_calls if "transaction_id in (" in q.lower()]
    liveness_queries = [q for q in batched if "manual_transactions" in q.lower()]
    description_queries = [
        q
        for q in batched
        if "fct_transactions" in q.lower() and "bridge_merchant_entities" in q.lower()
    ]
    assert len(liveness_queries) == 1, (
        f"Expected exactly 1 batched liveness resolve, got {len(liveness_queries)}:\n"
        + "\n".join(liveness_queries)
    )
    assert len(description_queries) == 1, (
        "Expected exactly 1 batched description fetch, got "
        f"{len(description_queries)}:\n" + "\n".join(description_queries)
    )


def test_categorize_items_looks_up_each_category_once(
    monkeypatch: pytest.MonkeyPatch, real_db: Database
) -> None:
    """The write, the auto-rule proposal, and the new merchant share one lookup."""
    pairs = [("Food & Dining", "Coffee Shops"), ("Shopping", None)]
    service = CategorizationService(real_db)
    for category, subcategory in pairs:
        service.create_category(category, subcategory=subcategory)
    items: list[CategorizationItem] = []
    for index in range(6):
        real_db.execute(
            """
            INSERT INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, amount,
             description, source_type, is_transfer)
            VALUES (?, 'acct_test', '2026-05-10', -10.00, ?, 'ofx', false)
            """,  # test input, not executing SQL
            [f"t{index}", f"SYNTHETIC STORE {'ABCDEF'[index]}"],
        )
        category, subcategory = pairs[index % 2]
        items.append(
            CategorizationItem(
                transaction_id=f"t{index}", category=category, subcategory=subcategory
            )
        )
    lookups: list[list[Any]] = []
    real_execute = real_db.execute

    def counting_execute(query: str, params: list[Any] | None = None) -> object:
        if query.startswith("SELECT category_id FROM core.dim_categories"):
            lookups.append(list(params or []))
        return real_execute(query, params)

    monkeypatch.setattr(real_db, "execute", counting_execute)

    result = service.categorize_items(items)

    assert (result.applied, result.merchants_created) == (6, 6)
    assert sorted(lookups, key=str) == sorted((list(p) for p in pairs), key=str)
    stored = real_execute(
        "SELECT category, COUNT(*), COUNT(category_id), COUNT(DISTINCT category_id) "
        "FROM app.transaction_categories GROUP BY category ORDER BY category"
    ).fetchall()
    assert stored == [("Food & Dining", 3, 3, 1), ("Shopping", 3, 3, 1)]
    proposals = real_execute(
        "SELECT COUNT(*), COUNT(category_id) FROM app.proposed_rules"
    ).fetchone()
    assert proposals is not None
    assert proposals[0] == proposals[1] > 0


def test_categorize_items_dedupes_merchant_creation_within_batch(
    db: Database,
) -> None:
    """Two items with the same description create exactly one merchant."""
    from moneybin.tables import FCT_TRANSACTIONS, MERCHANTS

    for i in range(3):
        db.execute(
            f"""
            INSERT INTO {FCT_TRANSACTIONS.full_name}
            (transaction_id, account_id, transaction_date, amount, description, source_type)
            VALUES (?, 'acct1', DATE '2025-01-01', -10.00, 'IDENTICAL VENDOR', 'csv')
            """,  # noqa: S608  # building test input string, not executing SQL
            [f"txn_{i}"],
        )

    items = [
        CategorizationItem(
            transaction_id=f"txn_{i}", category="Food", subcategory="Coffee"
        )
        for i in range(3)
    ]

    result = CategorizationService(db).categorize_items(items)

    assert result.applied == 3
    assert result.merchants_created == 1, (
        f"Expected 1 merchant created across 3 identical-description items, "
        f"got {result.merchants_created}"
    )

    merchant_count = db.execute(
        f"SELECT COUNT(*) FROM {MERCHANTS.full_name}"  # noqa: S608  # building test input string, not executing SQL
    ).fetchone()
    assert merchant_count is not None
    assert merchant_count[0] == 1


def test_categorize_items_snowball_fans_out_to_siblings(real_db: Database) -> None:
    """Snowball fan-out after categorize_items commits.

    After categorize_items commits, categorize_pending runs automatically and
    fans the new merchant out to siblings sharing the same match_text.

    Fixes bug 4 from categorization-matching-mechanics.md.
    """
    # Seed 3 transactions with identical description+memo signatures so the
    # exemplar created from t1 matches t2 and t3 on the snowball pass.
    for txn_id in ["t1", "t2", "t3"]:
        real_db.execute(
            """
            INSERT INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, amount,
             description, memo, source_type, is_transfer)
            VALUES (?, 'acct_test', '2026-05-10', -10.00,
                    'STARBUCKS', 'STORE 1234', 'ofx', false)
            """,  # test input, not executing SQL
            [txn_id],
        )

    svc = CategorizationService(real_db)
    # Nothing categorized yet — the snowball's starting state. Read straight
    # from app.transaction_categories: core.fct_transactions is a SQLMesh
    # view in production, and this module's fixture table
    # is static, so the queue cannot observe writes made during the test.
    seeded = real_db.execute(
        "SELECT COUNT(*) FROM app.transaction_categories"
    ).fetchone()
    assert seeded is not None
    assert seeded[0] == 0

    # Categorize batch 1 (just t1) with a canonical name so an exemplar-merchant
    # is created.
    result = svc.categorize_items([
        CategorizationItem(
            transaction_id="t1",
            category="Food & Dining",
            subcategory="Coffee Shops",
            canonical_merchant_name="Starbucks",
        ),
    ])
    assert result.applied == 1

    # SNOWBALL: t2 and t3 should now be categorized too because categorize_items
    # invoked categorize_pending() after committing, which applied the new
    # exemplar to remaining uncategorized rows.
    rows = real_db.execute(
        "SELECT category, categorized_by FROM app.transaction_categories "
        "ORDER BY transaction_id"
    ).fetchall()
    assert len(rows) == 3
    assert all(r[0] == "Food & Dining" for r in rows)
    # t1 was categorized by the LLM-assist commit ('ai'). t2/t3 were
    # categorized by the snowball merchant fan-out, which stamps the 'rule'
    # method — the merchant's authoring provenance is NOT laundered onto the
    # categorization (categorization-source-model.md Decision 3, reverted). t1's
    # committed 'ai' row is not re-scanned by the snowball: only provider_native
    # rows are re-evaluated across runs, not committed 'ai' ones.
    assert rows[0][1] == "ai"
    assert rows[1][1] == "rule"
    assert rows[2][1] == "rule"


# ---------------------------------------------------------------------------
# find_matching_rule override tests (Task 3 — batch path preparation)
# ---------------------------------------------------------------------------


def test_find_matching_rule_uses_rules_override(real_db: Database) -> None:
    """When rules_override is provided, the rules table is not queried."""
    svc = CategorizationService(real_db)
    real_db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, source_type) "
        "VALUES ('csv_test', 'acct_1', DATE '2026-01-01', -5.0, 'STARBUCKS COFFEE', 'csv')"
    )
    # Override rules list — nothing is in app.categorization_rules, so if the
    # method queries the DB it would return no rules and the result would be None.
    override_rules: list[tuple[Any, ...]] = [
        ("rule_1", "STARBUCKS", "contains", None, None, None, "Food", "Coffee", "user")
    ]
    match = svc.find_matching_rule("csv_test", rules_override=override_rules)
    assert match is not None
    assert match[1] == "Food"
    assert match[2] == "Coffee"


def test_find_matching_rule_uses_txn_row_override(real_db: Database) -> None:
    """When txn_row_override is provided, fct_transactions is not queried."""
    svc = CategorizationService(real_db)
    # No INSERT — fct_transactions has no row for ghost_txn.
    override_rules: list[tuple[Any, ...]] = [
        ("rule_1", "AMZN", "contains", None, None, None, "Shopping", None, "user")
    ]
    match = svc.find_matching_rule(
        "ghost_txn",
        rules_override=override_rules,
        txn_row_override=("AMZN MARKETPLACE", -42.0, "acct_1", None),
    )
    assert match is not None


# ---------------------------------------------------------------------------
# categorize_assist tests (Task 14 — RED)
# ---------------------------------------------------------------------------


@pytest.fixture()
def db_with_uncategorized_txns(db: Database) -> Database:
    """Database seeded with 10 uncategorized transactions in core.fct_transactions."""
    descriptions = [
        "STARBUCKS #1234",
        "AMZN MKTP US*ABCD",
        "NETFLIX.COM",
        "VENMO PAYMENT TO J SMITH",
        "RANDOM LOCAL CAFE",
        "SHELL OIL #5678",
        "WHOLE FOODS MKT",
        "UBER EATS",
        "CHECK #2341",
        "COMCAST CABLE 800-555-1234",
    ]
    for i, desc in enumerate(descriptions):
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES (?, ?, DATE '2026-04-01', ?, ?, ?)",
            [f"txn_{i}", "acct_test", -10.00, desc, "csv"],
        )
    return db


def test_categorize_assist_returns_redacted_uncategorized(
    db_with_uncategorized_txns: Database,
) -> None:
    """categorize_assist should return uncategorized txns with scrubbed descriptions only."""
    from moneybin.services.categorization import (
        CategorizationService,
        RedactedTransaction,
    )

    svc = CategorizationService(db_with_uncategorized_txns)
    result = svc.categorize_assist(limit=10)

    assert all(isinstance(r, RedactedTransaction) for r in result)
    for r in result:
        assert hasattr(r, "transaction_id")
        assert hasattr(r, "description_scrubbed")
        assert hasattr(r, "source_type")
        # Confirm no amount/date/account fields
        assert not hasattr(r, "amount")
        assert not hasattr(r, "date")
        assert not hasattr(r, "account_id")


def test_categorize_assist_respects_limit(db_with_uncategorized_txns: Database) -> None:
    """categorize_assist returns no more rows than the requested limit."""
    from moneybin.services.categorization import CategorizationService

    svc = CategorizationService(db_with_uncategorized_txns)
    result = svc.categorize_assist(limit=5)
    assert len(result) <= 5


def test_categorize_assist_clamps_to_max_batch_size(
    db_with_uncategorized_txns: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Server enforces assist_max_batch_size hard ceiling."""
    from unittest.mock import MagicMock as _MagicMock

    from moneybin.services import categorization as _cs
    from moneybin.services.categorization import assist as _assist

    mock_settings = _MagicMock()
    mock_settings.categorization.assist_max_batch_size = 3
    monkeypatch.setattr(_assist, "get_settings", lambda: mock_settings)

    svc = _cs.CategorizationService(db_with_uncategorized_txns)
    result = svc.categorize_assist(limit=100)  # over the ceiling
    assert len(result) <= 3


class TestSetCategoryAudit:
    """Audit emission for set_category / clear_category (Req 25-31)."""

    @pytest.fixture(autouse=True)
    def _live_transaction(self, db: Database) -> None:
        """Seed the transaction these audit tests categorize.

        They assert on audit rows, not on id resolution, but a curation write
        now refuses an id that names no transaction (issue #538) — so the id
        has to exist for the audit assertions to be reachable at all.
        """
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, amount, transaction_date) "
            "VALUES ('T1', -5, '2026-05-01')"
        )

    @pytest.mark.unit
    def test_set_category_emits_audit_event(self, db: Database) -> None:
        svc = CategorizationService(db)
        svc.set_category("T1", category="Food", subcategory="Coffee", actor="cli")

        rows = db.conn.execute(
            "SELECT action, target_table, target_id, before_value, after_value "
            "FROM app.audit_log WHERE action = 'category.set'"
        ).fetchall()
        assert len(rows) == 1
        action, target_table, target_id, before, after = rows[0]
        assert action == "category.set"
        assert target_table == "transaction_categories"
        assert target_id == "T1"
        assert before is None
        import json as _json

        # Full-row capture (Req 4) — the audit records the complete resulting
        # row, not just the changed column subset.
        after_decoded = _json.loads(after)
        assert after_decoded["category"] == "Food"
        assert after_decoded["subcategory"] == "Coffee"
        assert after_decoded["categorized_by"] == "user"
        assert "transaction_id" in after_decoded  # full row, not a subset
        cat_rows = db.conn.execute(
            "SELECT category, subcategory, categorized_by "
            "FROM app.transaction_categories WHERE transaction_id = ?",
            ["T1"],
        ).fetchall()
        assert cat_rows == [("Food", "Coffee", "user")]

    @pytest.mark.unit
    def test_clear_category_emits_audit_with_after_null(self, db: Database) -> None:
        svc = CategorizationService(db)
        svc.set_category("T1", category="Food", actor="cli")
        svc.clear_category("T1", actor="cli")

        clear_rows = db.conn.execute(
            "SELECT before_value, after_value FROM app.audit_log "
            "WHERE action = 'category.clear'"
        ).fetchall()
        assert len(clear_rows) == 1
        before, after = clear_rows[0]
        assert after is None
        import json as _json

        b = _json.loads(before)
        assert b["category"] == "Food"
        # Row deleted.
        cnt = db.conn.execute(
            "SELECT COUNT(*) FROM app.transaction_categories WHERE transaction_id = ?",
            ["T1"],
        ).fetchone()
        assert cnt is not None and cnt[0] == 0

    @pytest.mark.unit
    def test_clear_category_noop_when_absent_emits_no_event(self, db: Database) -> None:
        """A live transaction with no category clears silently, emitting no event.

        Uses a transaction that exists: this pins the *absent category* no-op,
        distinct from an id naming no transaction at all — see
        ``test_clear_category_against_unknown_id_stays_a_noop``.
        """
        svc = CategorizationService(db)
        svc.clear_category("T1", actor="cli")
        cnt = db.conn.execute(
            "SELECT COUNT(*) FROM app.audit_log WHERE action = 'category.clear'"
        ).fetchone()
        assert cnt is not None and cnt[0] == 0

    @pytest.mark.unit
    def test_clear_category_against_unknown_id_stays_a_noop(self, db: Database) -> None:
        """Clearing never refuses for liveness (add-vs-remove asymmetry, issue #538).

        ``clear_category`` only deletes state, so an id naming no transaction
        stays the idempotent no-op it always was — refusing here would block
        orphan cleanup of curation stranded on a dead id (see
        ``resolve_curation_transaction_id``'s ``required=False`` docstring).
        """
        svc = CategorizationService(db)
        svc.clear_category("T-missing", actor="cli")  # must not raise
        cnt = db.conn.execute(
            "SELECT COUNT(*) FROM app.audit_log WHERE action = 'category.clear'"
        ).fetchone()
        assert cnt is not None and cnt[0] == 0

    @pytest.mark.unit
    def test_set_category_overwrite_captures_before_and_after(
        self, db: Database
    ) -> None:
        svc = CategorizationService(db)
        svc.set_category("T1", category="Food", actor="cli")
        svc.set_category("T1", category="Travel", subcategory="Flights", actor="cli")

        rows = db.conn.execute(
            "SELECT before_value, after_value FROM app.audit_log "
            "WHERE action = 'category.set' ORDER BY occurred_at"
        ).fetchall()
        assert len(rows) == 2
        import json as _json

        # First event: no prior.
        assert rows[0][0] is None
        # Second event: before captures the prior {Food}, after has {Travel/Flights}.
        before = _json.loads(rows[1][0])
        after = _json.loads(rows[1][1])
        assert before["category"] == "Food"
        assert after["category"] == "Travel"
        assert after["subcategory"] == "Flights"


# ---------------------------------------------------------------------------
# MERCHANT_RESOLUTION_OUTCOME_TOTAL counter (Finding #4)
# ---------------------------------------------------------------------------


class TestMerchantResolutionOutcomeMetric:
    """Spec-mandated MERCHANT_RESOLUTION_OUTCOME_TOTAL counter increments correctly.

    The spec requires one increment per resolved transaction, keyed by the
    resolution outcome (adopted | auto_bound | proposed | minted). The counter
    is incremented in _resolve_entity_merchant after the merchant_id is
    confirmed non-None (covers all four real outcomes).
    """

    @pytest.mark.unit
    def test_minted_outcome_increments_counter(self) -> None:
        """_resolve_entity_merchant increments the metric for the 'minted' outcome."""
        from unittest.mock import MagicMock

        from moneybin.metrics.registry import MERCHANT_RESOLUTION_OUTCOME_TOTAL
        from moneybin.services.categorization.orchestrator import (
            CategorizationOrchestrator,
        )
        from moneybin.services.merchant_resolver import MerchantResolution

        resolver = MagicMock()
        resolver.resolve.return_value = MerchantResolution(
            merchant_id="m_new", outcome="minted", created=True
        )
        before = MERCHANT_RESOLUTION_OUTCOME_TOTAL.labels(outcome="minted")._value.get()  # type: ignore[reportPrivateUsage] — prometheus internals

        result = CategorizationOrchestrator._resolve_entity_merchant(  # pyright: ignore[reportPrivateUsage]
            resolver,
            {},
            MagicMock(),
            rejected=set(),
            pending=set(),
            merchant_entity_id="ent_m1",
            source_type="plaid",
            provider_merchant_name="Cafe",
            name_match=None,
            current_merchant_id=None,
        )

        after = MERCHANT_RESOLUTION_OUTCOME_TOTAL.labels(outcome="minted")._value.get()  # type: ignore[reportPrivateUsage]
        result_id, result_created = result
        assert result_id == "m_new"
        assert result_created is True, "minted outcome must set created=True"
        assert after == before + 1, "minted outcome must increment the counter"

    @pytest.mark.unit
    def test_proposed_outcome_increments_counter(self) -> None:
        """_resolve_entity_merchant increments the metric for the 'proposed' outcome."""
        from unittest.mock import MagicMock

        from moneybin.metrics.registry import MERCHANT_RESOLUTION_OUTCOME_TOTAL
        from moneybin.services.categorization.orchestrator import (
            CategorizationOrchestrator,
        )
        from moneybin.services.merchant_resolver import MerchantResolution

        resolver = MagicMock()
        resolver.resolve.return_value = MerchantResolution(
            merchant_id="m_prop", outcome="proposed"
        )
        before = MERCHANT_RESOLUTION_OUTCOME_TOTAL.labels(
            outcome="proposed"
        )._value.get()  # type: ignore[reportPrivateUsage]

        result = CategorizationOrchestrator._resolve_entity_merchant(  # pyright: ignore[reportPrivateUsage]
            resolver,
            {},
            MagicMock(),
            rejected=set(),
            pending=set(),
            merchant_entity_id="ent_p1",
            source_type="plaid",
            provider_merchant_name="Cafe",
            name_match=None,
            current_merchant_id=None,
        )

        after = MERCHANT_RESOLUTION_OUTCOME_TOTAL.labels(
            outcome="proposed"
        )._value.get()  # type: ignore[reportPrivateUsage]
        result_id, result_created = result
        assert result_id == "m_prop"
        assert result_created is False, "proposed outcome must not set created=True"
        assert after == before + 1, "proposed outcome must increment the counter"


class TestResolveEntityMerchantSourceTypeGuard:
    """_resolve_entity_merchant must not create a binding when source_type is absent.

    If the SQL-layer invariant breaks and merchant_entity_source_type arrives
    as None or "" the guard must short-circuit before resolver.resolve() is
    called — otherwise a binding is created under source_type="" which is
    silently invalid.
    """

    @pytest.mark.unit
    @pytest.mark.parametrize("bad_source_type", [None, ""])
    def test_empty_source_type_returns_current_merchant_id_without_resolving(
        self, bad_source_type: str | None
    ) -> None:
        """Returns current_merchant_id unchanged; resolver.resolve() never called."""
        from unittest.mock import MagicMock

        from moneybin.services.categorization.orchestrator import (
            CategorizationOrchestrator,
        )

        resolver = MagicMock()
        current = "existing_merchant_id"

        result = CategorizationOrchestrator._resolve_entity_merchant(  # pyright: ignore[reportPrivateUsage]
            resolver,
            {},
            MagicMock(),
            rejected=set(),
            pending=set(),
            merchant_entity_id="ent_xyz",
            source_type=bad_source_type,
            provider_merchant_name="Some Merchant",
            name_match=None,
            current_merchant_id=current,
        )

        result_id, result_created = result
        assert result_id == current, (
            f"source_type={bad_source_type!r}: expected current_merchant_id unchanged"
        )
        assert result_created is False, (
            f"source_type={bad_source_type!r}: guard path must return created=False"
        )
        resolver.resolve.assert_not_called()


# ---------------------------------------------------------------------------
# apply_merchant_categories — entity resolution (Finding #6 + #7 regression)
# ---------------------------------------------------------------------------


def _setup_bridge_table(db: Database) -> None:
    """Create ``core.bridge_merchant_entities`` for entity-resolution tests.

    ``fetch_uncategorized_rows`` LEFT-JOINs this table for entity columns.
    Without it the query falls back to the ``without_entity`` path which
    projects NULL — making entity-resolution unreachable via
    ``apply_merchant_categories``.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS core")
    db.execute("DROP TABLE IF EXISTS core.bridge_merchant_entities")
    db.execute(
        "CREATE TABLE core.bridge_merchant_entities ("
        "  transaction_id VARCHAR PRIMARY KEY, "
        "  merchant_entity_id VARCHAR, "
        "  merchant_entity_source_type VARCHAR, "
        "  source_merchant_name VARCHAR"
        ")"
    )


class TestApplyMerchantCategoriesEntityResolution:
    """Tests for the #6 fix: resolver runs unconditionally in the deterministic pass.

    After the fix, a transaction bearing a ``merchant_entity_id`` that is
    already bound (rung-1 adopt) adopts its merchant's default category even
    when the transaction's description text matches no merchant pattern.
    """

    @pytest.mark.unit
    def test_entity_binding_adopts_category_without_text_match(
        self, db: Database
    ) -> None:
        """Entity-bound txn adopts the bound merchant's category with no text match.

        Spec Decision 3 rung-1: the *first* transaction resolves/mints a
        merchant and binds ``E``; every later transaction with ``E`` — even
        with different description text — hits rung 1 and lands on the same
        merchant. This test verifies the deterministic merchant pass honours
        that guarantee (previously the resolver was only called when a
        name-match was present and had a category).
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Create a merchant with a category.
        mid = create_merchant(
            db,
            "FANCY_CORP",
            "Fancy Corp",
            match_type="exact",
            category="Business",
            subcategory="Services",
        )

        # Bind entity id "ent_r6a" → that merchant (rung-1 seed).
        MerchantLinksRepo(db).insert(
            link_id="lnk_r6a",
            merchant_id=mid,
            ref_kind="merchant_entity_id",
            ref_value="ent_r6a",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        # Transaction description does NOT match "FANCY_CORP" pattern.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R6A', 'ACC1', DATE '2026-01-01', -10.00, 'XYZUNKNOWN STORE', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R6A', 'ent_r6a', 'plaid', 'Fancy Corp')"
        )

        count = apply_merchant_categories(db)

        assert count == 1, "entity-adopted transaction must count as categorized"
        row = db.execute(
            "SELECT category, subcategory, merchant_id "
            "FROM app.transaction_categories WHERE transaction_id = 'TXN_R6A'"
        ).fetchone()
        assert row is not None, "a categorization row must be written"
        assert row[0] == "Business"
        assert row[1] == "Services"
        assert row[2] == mid

    @pytest.mark.unit
    def test_entity_bound_to_categoryless_merchant_skips_write(
        self, db: Database
    ) -> None:
        """Entity bound to a merchant with no default category → no write.

        A Plaid-minted merchant starts with ``category = NULL`` (spec
        Decision 8). Adopting such a merchant records identity but defers
        category to LLM/rules/Tier-2b. This test pins that no NULL-category
        row is inserted into ``app.transaction_categories``.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Merchant with no category (category=None default).
        mid = create_merchant(
            db,
            "NOCATCORP",
            "NoCat Corp",
            match_type="exact",
        )

        MerchantLinksRepo(db).insert(
            link_id="lnk_r6b",
            merchant_id=mid,
            ref_kind="merchant_entity_id",
            ref_value="ent_r6b",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R6B', 'ACC1', DATE '2026-01-01', -20.00, 'XYZUNKNOWN2 STORE', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R6B', 'ent_r6b', 'plaid', 'NoCat Corp')"
        )

        count = apply_merchant_categories(db)

        assert count == 0, "category-less entity adoption must NOT write a row"
        row = db.execute(
            "SELECT COUNT(*) FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_R6B'"
        ).fetchone()
        assert row is not None and row[0] == 0

    @pytest.mark.unit
    def test_name_match_categorizes_identically_to_before(self, db: Database) -> None:
        """Regression: a name-match-present row still categorizes as before.

        Ensures the restructure does not break the common path where a
        transaction's description matches a merchant pattern that has a
        category. The ``merchant_id`` written must equal the resolver's
        result (rung-1 adopt when a binding exists, or the name-matched
        merchant when no binding exists).
        """
        _setup_bridge_table(db)

        mid = create_merchant(
            db,
            "AMZN",
            "Amazon",
            match_type="contains",
            category="Shopping",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R6C', 'ACC1', DATE '2026-01-01', -25.00, 'AMZN MKTP ORDER #789', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R6C', NULL, NULL, NULL)"
        )

        count = apply_merchant_categories(db)

        assert count == 1
        row = db.execute(
            "SELECT category, merchant_id FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_R6C'"
        ).fetchone()
        assert row is not None
        assert row[0] == "Shopping"
        assert row[1] == mid

    @pytest.mark.unit
    def test_skip_txn_ids_still_wins(self, db: Database) -> None:
        """Regression: skip_txn_ids guard prevents categorization for matching ids.

        The rule-precedence guard (via ``skip_txn_ids``) must still suppress
        the merchant write for a transaction already handled by the rule pass,
        regardless of whether the transaction has an entity id.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        mid = create_merchant(
            db,
            "STARBUCKS",
            "Starbucks",
            match_type="contains",
            category="Food & Drink",
        )

        MerchantLinksRepo(db).insert(
            link_id="lnk_r6d",
            merchant_id=mid,
            ref_kind="merchant_entity_id",
            ref_value="ent_r6d",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R6D', 'ACC1', DATE '2026-01-01', -5.00, 'SQ *STARBUCKS', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R6D', 'ent_r6d', 'plaid', 'Starbucks')"
        )

        # Pass TXN_R6D in skip set — simulates the rule pass having handled it.
        svc = CategorizationService(db)
        count = svc.apply_merchant_categories(skip_txn_ids={"TXN_R6D"})

        assert count == 0, "skip_txn_ids guard must suppress the write"
        row = db.execute(
            "SELECT COUNT(*) FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_R6D'"
        ).fetchone()
        assert row is not None and row[0] == 0

    @pytest.mark.unit
    def test_skip_txn_ids_entity_still_bound(self, db: Database) -> None:
        """skip_txn_ids suppresses the categorization write but NOT entity binding.

        Decision 7: a precedence skip (rule-pass already handled the row)
        must suppress only the categorization write, never the entity binding.
        After the fix, _resolve_entity_merchant runs ABOVE the skip guard so the
        entity id is bound in app.merchant_links even for rows in skip_txn_ids.

        Regression for the restructure in apply_merchant_categories: previously
        the entire loop body was skipped (including the resolver call), so a
        Plaid transaction categorized by a rule in the same categorize_pending
        call never got its merchant_entity_id bound.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Transaction with a merchant_entity_id that has NO pre-existing binding.
        # Resolver will hit rung-4 (no name match, no binding) → mint + auto-bind.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_D7B', 'ACC1', DATE '2026-01-01', -9.99, 'XYZNOPATTERN99', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_D7B', 'ent_d7b', 'plaid', 'Some Provider Merchant')"
        )

        svc = CategorizationService(db)
        count = svc.apply_merchant_categories(skip_txn_ids={"TXN_D7B"})

        # Categorization write must be suppressed.
        assert count == 0, "skip_txn_ids must suppress the categorization write"
        cat_row = db.execute(
            "SELECT COUNT(*) FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_D7B'"
        ).fetchone()
        assert cat_row is not None and cat_row[0] == 0, (
            "no categorization row must be written for a skip_txn_ids row"
        )

        # Entity binding must have been written (resolver ran above the skip guard).
        bound_mid = MerchantLinksRepo(db).lookup("plaid", "ent_d7b")
        assert bound_mid is not None, (
            "entity id must be bound in app.merchant_links even when txn is in skip_txn_ids"
        )

    @pytest.mark.unit
    def test_adopted_entity_merchant_category_wins_over_name_match(
        self, db: Database
    ) -> None:
        """Rung-1 adopted merchant's category wins over a disagreeing name match.

        When an entity id is bound to merchant A (category C_A) but the
        transaction text matches a DIFFERENT merchant B (category C_B), the
        spec says rung-1 "skip name matching" — the binding is the identity
        source of truth and A's category must win. Bug #9: previously the
        block wrote B's category with A's merchant_id (inconsistent row).
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Merchant A — the entity is bound to this one (category C_A = "Business").
        mid_a = create_merchant(
            db,
            "CORP_A_UNIQUE_PATTERN",
            "Corp A",
            match_type="exact",
            category="Business",
            subcategory="Services",
        )

        # Merchant B — the transaction text matches this one (category C_B = "Shopping").
        _mid_b = create_merchant(
            db,
            "SHOPSTORE",
            "Shop Store",
            match_type="contains",
            category="Shopping",
            subcategory="General",
        )

        # Bind entity "ent_r9" → merchant A.
        MerchantLinksRepo(db).insert(
            link_id="lnk_r9a",
            merchant_id=mid_a,
            ref_kind="merchant_entity_id",
            ref_value="ent_r9",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        # Transaction description matches "SHOPSTORE" (merchant B), not merchant A.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R9A', 'ACC1', DATE '2026-01-01', -30.00, 'SHOPSTORE PURCHASE', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R9A', 'ent_r9', 'plaid', 'Corp A')"
        )

        count = apply_merchant_categories(db)

        assert count == 1, "entity-adopted transaction must be categorized"
        row = db.execute(
            "SELECT category, subcategory, merchant_id "
            "FROM app.transaction_categories WHERE transaction_id = 'TXN_R9A'"
        ).fetchone()
        assert row is not None, "categorization row must be written"
        assert row[0] == "Business", (
            f"adopted merchant A's category must win, got {row[0]!r}"
        )
        assert row[1] == "Services", (
            f"adopted merchant A's subcategory must win, got {row[1]!r}"
        )
        assert row[2] == mid_a, (
            f"merchant_id must be A ({mid_a!r}), not name-match B; got {row[2]!r}"
        )

    @pytest.mark.unit
    def test_name_match_category_wins_when_entity_merchant_has_no_category(
        self, db: Database
    ) -> None:
        """Name-match category is used when the adopted merchant has no default category.

        When an entity id is bound to merchant A (no category, e.g. Plaid-
        minted) but the transaction text matches merchant B (category C_B),
        the name match's category must fill in as the fallback. This pins
        the fallback path in the #9 fix.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Merchant A — entity bound here, NO category.
        mid_a_nocat = create_merchant(
            db,
            "NOCAT_ENTITY_CORP",
            "NoCat Entity Corp",
            match_type="exact",
        )

        # Merchant B — name match has a category.
        _mid_b2 = create_merchant(
            db,
            "FALLBACKSTORE",
            "Fallback Store",
            match_type="contains",
            category="Food & Drink",
            subcategory="Restaurants",
        )

        MerchantLinksRepo(db).insert(
            link_id="lnk_r9b",
            merchant_id=mid_a_nocat,
            ref_kind="merchant_entity_id",
            ref_value="ent_r9b",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        # Description matches "FALLBACKSTORE" (merchant B with category).
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R9B', 'ACC1', DATE '2026-01-01', -12.00, 'FALLBACKSTORE MEAL', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R9B', 'ent_r9b', 'plaid', 'NoCat Entity Corp')"
        )

        count = apply_merchant_categories(db)

        assert count == 1, "fallback-to-name-match path must categorize the transaction"
        row = db.execute(
            "SELECT category, subcategory, merchant_id "
            "FROM app.transaction_categories WHERE transaction_id = 'TXN_R9B'"
        ).fetchone()
        assert row is not None
        assert row[0] == "Food & Drink", (
            f"name-match fallback category must be used; got {row[0]!r}"
        )
        assert row[2] == mid_a_nocat, (
            "merchant_id must still be the adopted entity merchant A"
        )

    @pytest.mark.unit
    def test_empty_merchant_catalog_still_runs_entity_resolution(
        self, db: Database
    ) -> None:
        """Empty merchant catalog ([] not None) still runs entity resolution (rung-4).

        Bug #11: `if not merchants` exited on both [] (empty list) and None
        (catalog table absent). An empty list means the table exists but no
        merchants have been authored yet. A transaction carrying a
        merchant_entity_id with no name match must reach rung-4 and create a
        binding in app.merchant_links even before any merchant is authored.
        Assert the BINDING, not a category row — the minted merchant starts
        with category=None so no categorization is written.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # No merchant created — fetch_merchants() returns [] from the empty table.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_11A', 'ACC1', DATE '2026-01-01', -10.00, 'XYZUNKNOWN11', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_11A', 'ent_11a', 'plaid', 'Some New Merchant')"
        )

        apply_merchant_categories(db)

        bound_mid = MerchantLinksRepo(db).lookup("plaid", "ent_11a")
        assert bound_mid is not None, (
            "entity id must be bound after rung-4 mint even when merchant catalog is empty"
        )

    @pytest.mark.unit
    def test_absent_merchant_catalog_returns_zero(self, db: Database) -> None:
        """Catalog table absent (fetch_merchants → None) → returns 0 immediately.

        Preserved behavior: when the merchant table does not exist at all,
        apply_merchant_categories bails early and returns 0. The None guard
        replaces the old `if not merchants` check so this path is still covered.
        """
        from unittest.mock import patch

        from moneybin.services.categorization.matcher import CategorizationMatcher

        _setup_bridge_table(db)

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_11B', 'ACC1', DATE '2026-01-01', -10.00, 'XYZUNKNOWN11B', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_11B', 'ent_11b', 'plaid', 'Some Merchant 11B')"
        )

        with patch.object(CategorizationMatcher, "fetch_merchants", return_value=None):
            result = apply_merchant_categories(db)

        assert result == 0, (
            "absent catalog table (fetch_merchants → None) must return 0"
        )


# ---------------------------------------------------------------------------
# Merchant matches stamp the 'rule' method regardless of the merchant's
# authoring provenance. (Task 3's provenance-aware stamping was reverted — see
# categorization-source-model.md Decision 3: stamping provenance leaked
# machine-applied merchant matches into the auto-rule override-detection query,
# which counts 'user'/'ai' as human corrections, and its stated benefit could
# never fire because provider_native never overrides an existing row.)
# ---------------------------------------------------------------------------


class TestApplyMerchantCategoriesStampsRule:
    """A merchant default stamps the 'rule' method, never the merchant's provenance.

    So a machine-applied merchant match is never miscounted as a human
    correction by auto-rule override detection.
    """

    @pytest.mark.unit
    @pytest.mark.parametrize("merchant_created_by", ["ai", "user"])
    def test_merchant_default_stamps_rule(
        self, db: Database, merchant_created_by: str
    ) -> None:
        """Whatever created the merchant, its default stamps categorized_by='rule'."""
        _setup_bridge_table(db)

        mid = create_merchant(
            db,
            "AMAZON",
            "Amazon",
            match_type="contains",
            category="Shopping",
            created_by=merchant_created_by,
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_PROV', 'ACC1', DATE '2026-01-01', -30.00, 'AMAZON MKTP ORDER', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_PROV', NULL, NULL, NULL)"
        )

        count = apply_merchant_categories(db)

        assert count == 1
        row = db.execute(
            "SELECT categorized_by, merchant_id FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_PROV'"
        ).fetchone()
        assert row is not None
        assert row[0] == "rule"
        assert row[1] == mid


# ---------------------------------------------------------------------------
# #7 regression: resolver binding written even when categorization is
# precedence-skipped
# ---------------------------------------------------------------------------


class TestResolverBindingPrecedesCategorization:
    """Pins the by-design ordering: resolver write precedes write_categorization.

    The binding to ``app.merchant_links`` (or a proposal to
    ``app.merchant_link_decisions``) is an entity-keyed fact committed
    BEFORE the precedence-guarded ``write_categorization`` call.  A
    precedence skip suppresses only the categorization — never the binding.

    Test driver: ``categorize_items`` (LLM-assist path), where the ordering
    is present in ``_categorize_items_inner``.  That path accepts an explicit
    item list and writes with ``categorized_by='ai'``, which a pre-existing
    ``user`` categorization outranks — producing a controlled
    ``written=False`` outcome. ``categorize_pending``/``apply_merchant_categories``
    cannot drive this scenario instead: ``fetch_uncategorized_rows``'s "pending"
    filter (``c.transaction_id IS NULL OR c.categorized_by = 'provider_native'``)
    excludes an already-``user``-categorized row from the scan entirely, so the
    resolver never runs for it via that path — ``categorize_items`` is the only
    entry point that attempts (and gets precedence-blocked on) a write for a row
    that already carries a higher-priority categorization.

    Covers two rungs of the same invariant: rung 3 (fuzzy name match — pending
    proposal) below, and rung 4 (no name match — mint + bind a new merchant) in
    ``test_novel_entity_mints_merchant_even_when_write_precedence_skipped``.
    """

    @pytest.mark.unit
    def test_binding_written_when_categorization_precedence_skipped(
        self, db: Database
    ) -> None:
        """Resolver writes the proposal before write_categorization is called.

        Even when a ``user`` category already exists (so the ``ai`` write is
        blocked by the precedence guard), the resolver must have proposed the
        entity-id → merchant candidate in ``app.merchant_link_decisions``.
        """
        _setup_bridge_table(db)

        create_merchant(
            db,
            "STARBUCKS",
            "Starbucks",
            match_type="contains",
            category="Food & Drink",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_R7', 'ACC1', DATE '2026-01-01', -4.50, 'STARBUCKS RESERVE', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R7', 'ent_r7', 'plaid', 'Starbucks')"
        )

        # Pre-seed a user categorization so write_categorization returns
        # written=False (user > ai in the precedence ladder).
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, categorized_at, categorized_by) "
            "VALUES ('TXN_R7', 'Entertainment', CURRENT_TIMESTAMP, 'user')"
        )

        svc = CategorizationService(db)
        result = svc.categorize_items([
            CategorizationItem(transaction_id="TXN_R7", category="Food & Drink")
        ])

        # The ai write must have been blocked (applied=0).
        assert result.applied == 0, "user category must block the ai write"
        # The user category must be intact (not overwritten).
        cat_row = db.execute(
            "SELECT categorized_by FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_R7'"
        ).fetchone()
        assert cat_row is not None and cat_row[0] == "user"

        # The resolver must have proposed a merchant-link decision for ent_r7
        # (rung-3: fuzzy "STARBUCKS contains" match → pending proposal).
        # This is the binding write that must have happened BEFORE write_categorization.
        pending = db.execute(
            "SELECT COUNT(*) FROM app.merchant_link_decisions "
            "WHERE ref_value = 'ent_r7' AND status = 'pending'"
        ).fetchone()
        assert pending is not None and pending[0] >= 1, (
            "resolver must have written a pending proposal for ent_r7 "
            "even though categorization was precedence-skipped"
        )

    @pytest.mark.unit
    def test_novel_entity_mints_merchant_even_when_write_precedence_skipped(
        self, db: Database
    ) -> None:
        """Rung-4 mint fires even when the categorization write is precedence-skipped.

        Characterization test: a stronger case than
        ``test_binding_written_when_categorization_precedence_skipped`` above.
        Here the entity id has no name match at all (empty merchant catalog),
        so the resolver mints a brand-new ``created_by='plaid'`` merchant
        (rung 4) rather than proposing against an existing candidate (rung 3).
        The mint is a Plaid-asserted identity fact, committed regardless of
        whether this row's categorization write lands (spec Decision 7) — this
        test locks that correct-by-design behavior so a future "fix" can't
        silently gate the mint behind ``outcome.written``.
        """
        _setup_bridge_table(db)

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_MINT_SKIP', 'ACC1', DATE '2026-01-01', -12.00, "
            "'XYZNOPATTERNMINTSKIP', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_MINT_SKIP', 'ent_mint_skip', 'plaid', 'Brand New Merchant')"
        )

        # Pre-seed a user categorization (priority 1) so the ai write below
        # (priority 7) is blocked by the precedence guard.
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, categorized_at, categorized_by) "
            "VALUES ('TXN_MINT_SKIP', 'Travel', CURRENT_TIMESTAMP, 'user')"
        )

        svc = CategorizationService(db)
        result = svc.categorize_items([
            CategorizationItem(transaction_id="TXN_MINT_SKIP", category="Food & Drink")
        ])

        # The ai write must have been blocked; the user category stays intact.
        assert result.applied == 0, "user category must block the ai write"
        cat_row = db.execute(
            "SELECT category, categorized_by FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_MINT_SKIP'"
        ).fetchone()
        assert cat_row is not None
        assert cat_row[0] == "Travel"
        assert cat_row[1] == "user"

        # The novel entity id must still have been minted + bound (rung 4),
        # even though the categorization write above was rejected.
        link_row = db.execute(
            "SELECT merchant_id FROM app.merchant_links "
            "WHERE ref_value = 'ent_mint_skip' AND source_type = 'plaid' "
            "AND status = 'accepted'"
        ).fetchone()
        assert link_row is not None, (
            "resolver must mint+bind a merchant for a novel entity id even "
            "though categorization was precedence-skipped"
        )
        merchant_row = db.execute(
            "SELECT created_by, category_id FROM app.user_merchants WHERE merchant_id = ?",
            [link_row[0]],
        ).fetchone()
        assert merchant_row is not None
        assert merchant_row[0] == "plaid"
        assert merchant_row[1] is None, (
            "plaid-minted merchant is inert/category-free by design (M1T)"
        )


# ---------------------------------------------------------------------------
# categorize_items — rung-4 entity mint counted in merchants_created (M1T)
# ---------------------------------------------------------------------------


class TestCategorizeItemsMerchantCreated:
    """categorize_items must count rung-4 entity mints in CategorizationResult.merchants_created.

    When a transaction carries a merchant_entity_id with no pre-existing
    binding, the resolver mints a new merchant (rung-4) and the returned
    CategorizationResult must reflect that mint in merchants_created.

    Regression: _resolve_entity_merchant previously discarded
    MerchantResolution.created, so merchants_created stayed 0 even when a new
    Plaid merchant was minted during the AI categorization path.
    """

    @pytest.mark.unit
    def test_rung4_mint_increments_merchants_created(self, db: Database) -> None:
        """categorize_items counts a rung-4 entity mint in merchants_created.

        A transaction with a merchant_entity_id that has no pre-existing
        binding and no name match triggers rung-4 (mint). The returned
        CategorizationResult.merchants_created must be >= 1.
        """
        _setup_bridge_table(db)

        # Transaction with no name-matchable description — forces rung-4 mint.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_MINT_1', 'ACC1', DATE '2026-01-01', -12.50, 'XYZNOPATTERNMINT1', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_MINT_1', 'ent_mint_1', 'plaid', 'Chipotle')"
        )

        svc = CategorizationService(db)
        result = svc.categorize_items([
            CategorizationItem(transaction_id="TXN_MINT_1", category="Food & Drink")
        ])

        assert result.merchants_created >= 1, (
            "rung-4 entity mint must increment merchants_created; "
            f"got {result.merchants_created}"
        )

    @pytest.mark.unit
    def test_rung1_adopt_does_not_increment_merchants_created(
        self, db: Database
    ) -> None:
        """categorize_items does NOT count a rung-1 adopt in merchants_created.

        Control: when the entity id is already bound (rung-1 adopt),
        MerchantResolution.created is False and merchants_created must stay 0.
        """
        from moneybin.repositories.merchant_links_repo import MerchantLinksRepo

        _setup_bridge_table(db)

        # Create a merchant and pre-bind an entity id to it (rung-1 seed).
        mid = create_merchant(
            db,
            "BOUND_CORP",
            "Bound Corp",
            match_type="exact",
            category="Business",
        )
        MerchantLinksRepo(db).insert(
            link_id="lnk_ctrl1",
            merchant_id=mid,
            ref_kind="merchant_entity_id",
            ref_value="ent_ctrl_1",
            source_type="plaid",
            decided_by="auto",
            actor="system",
            status="accepted",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, source_type) "
            "VALUES ('TXN_CTRL_1', 'ACC1', DATE '2026-01-01', -5.00, 'XYZNOPATTERNCTRL', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_CTRL_1', 'ent_ctrl_1', 'plaid', 'Bound Corp')"
        )

        svc = CategorizationService(db)
        result = svc.categorize_items([
            CategorizationItem(transaction_id="TXN_CTRL_1", category="Business")
        ])

        assert result.merchants_created == 0, (
            "rung-1 adopt must NOT increment merchants_created; "
            f"got {result.merchants_created}"
        )


class TestMerchantNameMatchRung2:
    """Spec Decision 3 rung 2: provider merchant_name exact match → auto-bind.

    Both categorization paths (apply_merchant_categories and categorize_items)
    must pass ``merchant_name`` to ``match_merchant_with_name`` so a Plaid row
    with a blank/noisy description but a clean ``merchant_name`` that exactly
    matches an existing merchant is auto-bound (rung 2) instead of minting a
    duplicate (rung 4).
    """

    @pytest.mark.unit
    def test_rung2_auto_bind_via_exact_merchant_name(self, db: Database) -> None:
        """Blank description + exact merchant_name → auto-bind to existing merchant.

        Before the fix: ``match_merchant_with_name`` didn't exist; both call
        sites used ``build_match_inputs + match_merchants`` on description/memo
        only, so a blank description produced no name match and rung-4 minted a
        duplicate. This test must FAIL on old code and PASS after the fix.
        """
        _setup_bridge_table(db)

        # Existing "Starbucks" merchant with an exact pattern.
        mid = create_merchant(
            db,
            "Starbucks",
            "Starbucks",
            match_type="exact",
            category="Food & Drink",
        )

        # Transaction: blank description, merchant_name="Starbucks", entity id present.
        # merchant_name must be in core.fct_transactions because fetch_uncategorized_rows
        # selects t.merchant_name (not m.merchant_name from the prep table).
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, "
            "merchant_name, source_type) "
            "VALUES ('TXN_R2_EXACT', 'ACC1', DATE '2026-01-01', -5.75, '', 'Starbucks', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R2_EXACT', 'ent_r2_exact', 'plaid', 'Starbucks')"
        )

        apply_merchant_categories(db)

        # The entity must be bound to the EXISTING Starbucks merchant (rung-2 auto-bind).
        row = db.execute(
            "SELECT merchant_id FROM app.merchant_links "
            "WHERE ref_value = ? AND status = 'accepted'",
            ["ent_r2_exact"],
        ).fetchone()
        assert row is not None, "entity must be bound after rung-2 auto-bind"
        assert row[0] == mid, (
            f"entity must bind to EXISTING merchant {mid!r}, not a duplicate; "
            f"got {row[0]!r}"
        )

        # No duplicate merchant should be minted.
        count_row = db.execute("SELECT COUNT(*) FROM app.user_merchants").fetchone()
        assert count_row is not None
        count = count_row[0]
        assert count == 1, f"expected 1 merchant (no duplicate), got {count}"

    @pytest.mark.unit
    def test_rung3_fuzzy_merchant_name_not_auto_bound(self, db: Database) -> None:
        """Fuzzy merchant_name match → rung-3 propose, NOT auto-bound.

        Guards against over-eager binding: a ``contains`` merchant whose
        pattern matches the provider ``merchant_name`` must route to rung-3
        (pending proposal), never rung-2 (auto-bind). Only EXACT name hits
        earn auto-bind.
        """
        _setup_bridge_table(db)

        # Merchant matched via "contains" — a fuzzy shape.
        mid_fuzzy = create_merchant(
            db,
            "starbucks",
            "Starbucks Inc",
            match_type="contains",
            category="Food & Drink",
        )

        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, "
            "merchant_name, source_type) "
            "VALUES ('TXN_R3_FUZZY', 'ACC1', DATE '2026-01-01', -4.50, '', 'Starbucks', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_R3_FUZZY', 'ent_r3_fuzzy', 'plaid', 'Starbucks')"
        )

        apply_merchant_categories(db)

        # The entity must NOT be auto-bound to mid_fuzzy (fuzzy → rung 3 propose).
        row = db.execute(
            "SELECT merchant_id FROM app.merchant_links "
            "WHERE ref_value = ? AND status = 'accepted'",
            ["ent_r3_fuzzy"],
        ).fetchone()
        assert row is None or row[0] != mid_fuzzy, (
            "fuzzy merchant_name match must NOT auto-bind to the existing merchant; "
            "rung 3 should only propose"
        )

    @pytest.mark.unit
    def test_exact_description_match_wins_over_merchant_name(
        self, db: Database
    ) -> None:
        """Exact description match is used even when merchant_name would match a different merchant.

        Control: the normal description-match path must not regress. When a
        transaction's description exactly matches merchant A, the resolver
        must NOT bind to merchant B even if ``merchant_name`` would match B.
        """
        _setup_bridge_table(db)

        mid_a = create_merchant(
            db,
            "FANCY_CORP",
            "Fancy Corp",
            match_type="exact",
            category="Business",
        )
        _mid_b = create_merchant(
            db,
            "OTHERCORP",
            "Other Corp",
            match_type="exact",
            category="Shopping",
        )

        # Description exactly matches merchant A; merchant_name matches merchant B.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, "
            "merchant_name, source_type) "
            "VALUES ('TXN_DESC_CTRL', 'ACC1', DATE '2026-01-01', -20.00, 'FANCY_CORP', "
            "'OTHERCORP', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_DESC_CTRL', 'ent_desc_ctrl', 'plaid', 'OTHERCORP')"
        )

        apply_merchant_categories(db)

        cat_row = db.execute(
            "SELECT merchant_id FROM app.transaction_categories "
            "WHERE transaction_id = 'TXN_DESC_CTRL'"
        ).fetchone()
        assert cat_row is not None, "transaction must be categorized"
        assert cat_row[0] == mid_a, (
            f"exact description match must win; expected merchant {mid_a!r}, "
            f"got {cat_row[0]!r}"
        )

    @pytest.mark.unit
    def test_unknown_merchant_name_still_mints(self, db: Database) -> None:
        """Blank description + merchant_name matching nothing → rung-4 mint.

        Control: when no merchant catalog entry matches the provider
        ``merchant_name``, rung-4 minting must still fire and produce a new
        merchant (preserving current behaviour).
        """
        _setup_bridge_table(db)

        # No merchants in catalog.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, description, "
            "merchant_name, source_type) "
            "VALUES ('TXN_MINT_CTRL', 'ACC1', DATE '2026-01-01', -9.99, '', "
            "'SomeUnknownBrand', 'plaid')"
        )
        db.execute(
            "INSERT INTO core.bridge_merchant_entities VALUES "
            "('TXN_MINT_CTRL', 'ent_mint_ctrl', 'plaid', 'SomeUnknownBrand')"
        )

        apply_merchant_categories(db)

        count_row = db.execute("SELECT COUNT(*) FROM app.user_merchants").fetchone()
        assert count_row is not None
        count = count_row[0]
        assert count == 1, (
            f"unknown merchant_name must mint a new merchant (rung 4); got {count}"
        )


# ---------------------------------------------------------------------------
# apply_plaid_categories — Plaid PFC-detailed categorizer (Task 5)
# ---------------------------------------------------------------------------


def _insert_plaid_txn(
    db: Database,
    transaction_id: str,
    *,
    category_detailed: str | None,
    plaid_category: str | None,
    category_confidence: str,
) -> None:
    """Insert one Plaid transaction into the two prep layers categorizer tests read.

    ``apply_plaid_categories`` reads the gold-keyed merged layer, not
    ``prep.stg_plaid__transactions`` (the pre-merge, native-Plaid-id
    layer) — ``app.transaction_categories`` and every join onto it
    (including ``core.fct_transactions``'s own categorization join) are
    keyed by the gold ``transaction_id`` that ``int_transactions__matched``
    mints, so a native-id write would silently orphan itself (the ship
    bug this fixture change closes; see
    ``tests/moneybin/test_categorize_plaid_e2e.py`` for the full-pipeline
    proof). ``transaction_id`` here IS that gold id — callers pass the
    same value used for the matching ``core.fct_transactions`` row.

    ``prep.int_transactions__merged`` is a SQLMesh VIEW in production —
    building it in a unit-test DB would require a full SQLMesh plan (see
    the e2e test above, which does exactly that). ``apply_plaid_categories``
    reads four columns (the detailed AND primary PFC codes, for the
    two-tier bridge lookup, plus confidence), so this creates just those
    columns as a physical table — mirroring the
    ``core.bridge_merchant_entities`` stub used for entity-resolution tests
    (see ``_setup_bridge_table``).

    The same transaction also exists in the per-source staging layer,
    ``prep.stg_plaid__transactions``, which the ``plaid_unmapped`` coverage
    stat scans (lighter than the merged pipeline, and the natural
    per-Plaid-transaction grain). A matching stub with just the two PFC-code
    columns is seeded so that stat sees the transaction too.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.int_transactions__merged ("
        "  transaction_id VARCHAR PRIMARY KEY, "
        "  category_detailed VARCHAR, "
        "  plaid_category VARCHAR, "
        "  category_confidence VARCHAR"
        ")"
    )
    db.execute(
        "INSERT INTO prep.int_transactions__merged "
        "(transaction_id, category_detailed, plaid_category, category_confidence) "
        "VALUES (?, ?, ?, ?)",
        [transaction_id, category_detailed, plaid_category, category_confidence],
    )
    # Per-source staging stub for the plaid_unmapped coverage stat.
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.stg_plaid__transactions ("
        "  transaction_id VARCHAR, "
        "  category_detailed VARCHAR, "
        "  plaid_category VARCHAR"
        ")"
    )
    db.execute(
        "INSERT INTO prep.stg_plaid__transactions "
        "(transaction_id, category_detailed, plaid_category) "
        "VALUES (?, ?, ?)",
        [transaction_id, category_detailed, plaid_category],
    )


def _seed_gold_transaction(db: Database, transaction_id: str) -> None:
    """Seed the minimal core.fct_transactions row a categorization write needs.

    The write-time curation seam (issue #538) requires ``transaction_id`` to
    name a live transaction before ``write_categorizations`` will accept it.
    ``_insert_plaid_txn`` only seeds the prep-layer PFC-code fixtures the
    categorizer reads to decide *what* to write — a test whose categorizer
    call is expected to actually write (``n == 1``, not filtered out by
    confidence or precedence) also needs this row, mirroring the
    ``core.fct_transactions`` row that same gold id always has in production.
    """
    db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
        "VALUES (?, -10.00, '2026-01-01')",
        [transaction_id],
    )


def _seed_bridge_mapping(
    db: Database,
    *,
    source_category_code: str,
    code_level: str,
    category_id: str,
    category: str,
    subcategory: str | None,
    source_type: str = "plaid",
    source_origin: str = "",
    source_subcategory_code: str = "",
) -> None:
    """Seed one core.bridge_category_source_map row, real mechanism.

    A provider row (blank ``source_origin``, the default) goes into
    ``seeds.category_source_map`` — the bridge's seed tier, mirroring
    ``test_bridge_category_source_map.py``'s ``_insert_seed_row``. An imported
    mapping (``source_type='csv'``, ``source_origin='chase_credit'``) goes into
    ``app.category_source_map``, where curation writes it. Either way a matching
    ``seeds.categories`` row lets ``core.dim_categories`` resolve ``category_id``
    as production does. Callers must call ``refresh_views(db)`` first so the
    seed tables exist.

    ``source_subcategory_code`` defaults to ``''`` (the "no subcategory"
    sentinel) — Plaid's own predicate never reads this column, so the
    Plaid-bridge tests are indifferent to it; the imported-category-text
    tests pass the source row's own subcategory text.

    Named-column insert (not positional) on purpose: the bootstrap
    ``seeds.categories`` table (``moneybin.seeds._ensure_seed_tables_exist``)
    still carries its historical 5th column (kept for V014 migration replay,
    unrelated to this bridge), so this leaves it at its column default
    (``NULL``) rather than assuming a name or position for a column this
    test doesn't exercise.
    """
    if source_origin:
        db.execute(
            "INSERT INTO app.category_source_map "
            "(source_type, source_origin, source_category_code, "
            "source_subcategory_code, code_level, category_id) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [
                source_type,
                source_origin,
                source_category_code,
                source_subcategory_code,
                code_level,
                category_id,
            ],
        )
    else:
        db.execute(
            "INSERT INTO seeds.category_source_map "
            "(source_type, source_category_code, source_subcategory_code, "
            "code_level, category_id, source_taxonomy_version) "
            "VALUES (?, ?, ?, ?, ?, 'plaid_pfc_v2')",
            [
                source_type,
                source_category_code,
                source_subcategory_code,
                code_level,
                category_id,
            ],
        )
    db.execute(
        "INSERT INTO seeds.categories (category_id, category, subcategory, description) "
        "VALUES (?, ?, ?, 'test category')",
        [category_id, category, subcategory],
    )


class TestApplyPlaidCategories:
    """Tests for the two-tier Plaid PFC bridge categorizer.

    Exercises the real ``core.bridge_category_source_map`` reverse lookup
    (detailed-preferred, primary-fallback) rather than the retired
    ``dim_categories.plaid_detailed`` column.
    """

    @pytest.mark.unit
    def test_detailed_match_assigns_category(self, db: Database) -> None:
        """A HIGH-confidence txn whose detailed code is bridge-mapped adopts it."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t1")

        n = apply_plaid_categories(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id, categorized_by, source_type, confidence "
            "FROM app.transaction_categories WHERE transaction_id='t1'"
        ).fetchone()
        assert row == ("FND-COF", "provider_native", "plaid", Decimal("0.90"))

    @pytest.mark.unit
    def test_detailed_wins_over_primary_no_fanout(self, db: Database) -> None:
        """Two-tier: when both codes are bridge-mapped, detailed wins, exactly once.

        Regression test for the bug this rebuild fixes: without the QUALIFY
        dedup, a transaction whose detailed AND primary codes both resolve in
        the bridge would fan out into two writes for the same transaction
        (non-deterministic final category, inflated count).
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_FAST_FOOD",
            code_level="detailed",
            category_id="FND-FST",
            category="Food & Drink",
            subcategory="Fast Food",
        )
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK",
            code_level="primary",
            category_id="FND",
            category="Food & Drink",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t2",
            category_detailed="FOOD_AND_DRINK_FAST_FOOD",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t2")

        n = apply_plaid_categories(db)

        assert n == 1, "detailed+primary both matching must write once, not fan out"
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories WHERE transaction_id='t2'"
        ).fetchone()
        assert row == ("FND-FST",)

    @pytest.mark.unit
    def test_primary_fallback_when_detailed_unmapped(self, db: Database) -> None:
        """When the detailed code has no bridge row, the primary code's mapping wins."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="TRANSPORTATION",
            code_level="primary",
            category_id="TRP",
            category="Transportation",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t3",
            # Intentionally NOT mapped in the bridge — only the primary
            # TRANSPORTATION code is seeded above.
            category_detailed="TRANSPORTATION_BIKES_AND_SCOOTERS",
            plaid_category="TRANSPORTATION",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t3")

        n = apply_plaid_categories(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories WHERE transaction_id='t3'"
        ).fetchone()
        assert row == ("TRP",)

    @pytest.mark.unit
    def test_skips_low_confidence(self, db: Database) -> None:
        """A LOW confidence Plaid txn is not categorized, even with a bridge match."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t4",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="LOW",
        )

        n = apply_plaid_categories(db)

        assert n == 0
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories WHERE transaction_id='t4'"
            ).fetchone()
            is None
        )

    @pytest.mark.unit
    def test_ignored_detailed_code_does_not_fall_back_to_primary(
        self, db: Database
    ) -> None:
        """An ignored detailed code ends the lookup; the primary is not consulted."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK",
            code_level="primary",
            category_id="FND",
            category="Food & Drink",
            subcategory=None,
        )
        _ignore_plaid_code(db, "FOOD_AND_DRINK_COFFEE", code_level="detailed")
        for transaction_id, detailed in (
            ("t_ignored", "FOOD_AND_DRINK_COFFEE"),
            # Control: an unmapped detailed code still falls back.
            ("t_unmapped", "FOOD_AND_DRINK_FAST_FOOD"),
        ):
            _insert_plaid_txn(
                db,
                transaction_id,
                category_detailed=detailed,
                plaid_category="FOOD_AND_DRINK",
                category_confidence="HIGH",
            )
            _seed_gold_transaction(db, transaction_id)

        n = apply_plaid_categories(db)

        assert n == 1
        assert db.execute(
            "SELECT transaction_id, category_id FROM app.transaction_categories"
        ).fetchall() == [("t_unmapped", "FND")]

    @pytest.mark.unit
    def test_user_ignore_switches_off_a_seeded_translation(self, db: Database) -> None:
        """A user row overrides the seed row for its key, even with no category."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _ignore_plaid_code(db, "FOOD_AND_DRINK_COFFEE", code_level="detailed")
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t1")

        assert db.execute(
            "SELECT category_id, is_default FROM core.bridge_category_source_map "
            "WHERE source_category_code = 'FOOD_AND_DRINK_COFFEE'"
        ).fetchall() == [(None, False)]
        assert apply_plaid_categories(db) == 0
        # An ignored code is known, not a coverage gap.
        stats = CategorizationService(db).categorization_stats()
        assert stats["plaid_unmapped"] == 0

    @pytest.mark.unit
    def test_ignored_primary_code_leaves_a_mapped_detailed_code_working(
        self, db: Database
    ) -> None:
        """Detailed still outranks primary when it is the primary that is ignored."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _ignore_plaid_code(db, "FOOD_AND_DRINK", code_level="primary")
        for transaction_id, detailed in (
            ("t_detailed", "FOOD_AND_DRINK_COFFEE"),
            ("t_primary_only", "FOOD_AND_DRINK_FAST_FOOD"),
        ):
            _insert_plaid_txn(
                db,
                transaction_id,
                category_detailed=detailed,
                plaid_category="FOOD_AND_DRINK",
                category_confidence="HIGH",
            )
            _seed_gold_transaction(db, transaction_id)

        assert apply_plaid_categories(db) == 1
        assert db.execute(
            "SELECT transaction_id, category_id FROM app.transaction_categories"
        ).fetchall() == [("t_detailed", "FND-COF")]

    @pytest.mark.unit
    @pytest.mark.parametrize("mapped_first", [True, False])
    def test_mislabelled_primary_ignore_does_not_suppress_a_detailed_code(
        self, db: Database, mapped_first: bool
    ) -> None:
        """The ranking reads the transaction's codes, not the row's ``code_level``.

        The ignore is written without ``code_level``, so it carries the
        ``'detailed'`` default and ties with the real detailed row on label.
        """
        refresh_views(db)
        db.execute(
            "INSERT INTO seeds.categories "
            "(category_id, category, subcategory, description) "
            "VALUES ('FND-COF', 'Food & Drink', 'Coffee Shops', 'test category')"
        )
        # Both written as user rows, in each order, so neither scan order hides a tie.
        writes: list[tuple[str, str | None]] = [
            ("FOOD_AND_DRINK_COFFEE", "FND-COF"),
            ("FOOD_AND_DRINK", None),
        ]
        for code, category_id in writes if mapped_first else reversed(writes):
            CategorySourceMapRepo(db).upsert(
                source_type="plaid",
                source_origin="",
                category=code,
                subcategory=None,
                category_id=category_id,
                actor="test",
            )
        _insert_plaid_txn(
            db,
            "t0",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        # A tie resolves by scan order, which only varies once the join output
        # spans DuckDB vectors (2,048 rows); a handful of rows cannot expose it.
        transaction_count = 5000
        db.execute(
            "INSERT INTO prep.int_transactions__merged "
            "SELECT 't' || n, 'FOOD_AND_DRINK_COFFEE', 'FOOD_AND_DRINK', 'HIGH' "
            "FROM range(1, ?) AS r(n)",
            [transaction_count],
        )

        candidates = CategorizationService(db)._orchestrator._plaid_bridge_candidates(  # pyright: ignore[reportPrivateUsage]  # the ranking, without 5,000 writes
            "uncategorized"
        )

        assert len(candidates) == transaction_count
        assert {(row[1], row[2]) for row in candidates} == {
            ("Food & Drink", "Coffee Shops")
        }


def _ignore_plaid_code(db: Database, code: str, *, code_level: str) -> None:
    """Store a user row that ignores one provider-wide Plaid code."""
    CategorySourceMapRepo(db).upsert(
        source_type="plaid",
        source_origin="",
        category=code,
        subcategory=None,
        category_id=None,
        code_level=code_level,
        actor="test",
    )


# ---------------------------------------------------------------------------
# apply_source_category_map — imported (tabular/manual) category text ->
# provider_native, keyed by source_origin
# ---------------------------------------------------------------------------


def apply_source_category_map(db: Database) -> int:
    """Test shim — delegates to CategorizationService.apply_source_category_map."""
    return CategorizationService(db).apply_source_category_map()


def _insert_matched_txn(
    db: Database,
    transaction_id: str,
    *,
    source_type: str,
    source_origin: str,
    category: str | None,
    subcategory: str | None,
    source_transaction_id: str | None = None,
) -> None:
    """Insert one imported row into a stub ``prep.int_transactions__matched``.

    ``apply_source_category_map`` reads the row-grain matched layer (gold
    ``transaction_id`` alongside each source row's own ``source_origin`` +
    ``category``/``subcategory``), not the merged layer — see
    ``_source_category_bridge_candidates``'s docstring for why. Mirrors
    ``_insert_plaid_txn``'s stub-table approach: building the real SQLMesh
    VIEW here would require a full SQLMesh plan, so this creates just the
    columns the query reads as a physical table.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.int_transactions__matched ("
        "  transaction_id VARCHAR, "
        "  source_transaction_id VARCHAR, "
        "  source_type VARCHAR, "
        "  source_origin VARCHAR, "
        "  category VARCHAR, "
        "  subcategory VARCHAR"
        ")"
    )
    db.execute(
        "INSERT INTO prep.int_transactions__matched "
        "(transaction_id, source_transaction_id, source_type, source_origin, "
        " category, subcategory) VALUES (?, ?, ?, ?, ?, ?)",
        [
            transaction_id,
            source_transaction_id or transaction_id,
            source_type,
            source_origin,
            category,
            subcategory,
        ],
    )


class TestApplySourceCategoryMap:
    """Tests for the imported-category-text categorizer.

    Mirrors ``TestApplyPlaidCategories`` but keys the bridge on
    ``source_origin`` (an exporter, e.g. ``chase_credit``) rather than a
    provider code, matches on the row's own free-text ``category``/
    ``subcategory`` instead of a controlled vocabulary code, and applies no
    confidence gate — a curated mapping row is a deterministic assertion.
    """

    @pytest.mark.unit
    def test_matches_on_category_and_subcategory(self, db: Database) -> None:
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Groceries",
            source_subcategory_code="Produce",
            code_level="detailed",
            category_id="cat-groceries",
            category="Food & Dining",
            subcategory="Groceries",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t1",
            source_type="csv",
            source_origin="chase_credit",
            category="Groceries",
            subcategory="Produce",
        )
        _seed_gold_transaction(db, "t1")

        n = apply_source_category_map(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id, categorized_by, source_type, confidence "
            "FROM app.transaction_categories WHERE transaction_id='t1'"
        ).fetchone()
        assert row == ("cat-groceries", "provider_native", "csv", Decimal("1.00"))

    @pytest.mark.unit
    def test_matches_with_no_subcategory(self, db: Database) -> None:
        """A category with no subcategory still resolves via the '' sentinel."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Rent",
            code_level="detailed",
            category_id="cat-rent",
            category="Housing",
            subcategory="Rent",
            source_type="manual",
            source_origin="user",
        )
        _insert_matched_txn(
            db,
            "t2",
            source_type="manual",
            source_origin="user",
            category="Rent",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t2")

        n = apply_source_category_map(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t2'"
        ).fetchone()
        assert row == ("cat-rent",)

    @pytest.mark.unit
    def test_two_exporters_map_the_same_text_to_different_categories(
        self, db: Database
    ) -> None:
        """Keying on source_origin within a source_type lets exporters disagree.

        Both rows carry the SAME category string ("Auto") from the SAME
        ``source_type`` ('csv'), but two different exporters
        (``chase_credit`` vs ``amex_gold``) map it to two different
        MoneyBin categories.
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Auto",
            code_level="detailed",
            category_id="cat-transportation",
            category="Transportation",
            subcategory=None,
            source_type="csv",
            source_origin="chase_credit",
        )
        _seed_bridge_mapping(
            db,
            source_category_code="Auto",
            code_level="detailed",
            category_id="cat-insurance",
            category="Insurance",
            subcategory="Auto",
            source_type="csv",
            source_origin="amex_gold",
        )
        _insert_matched_txn(
            db,
            "t3",
            source_type="csv",
            source_origin="chase_credit",
            category="Auto",
            subcategory=None,
        )
        _insert_matched_txn(
            db,
            "t4",
            source_type="csv",
            source_origin="amex_gold",
            category="Auto",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t3")
        _seed_gold_transaction(db, "t4")

        n = apply_source_category_map(db)

        assert n == 2
        t3_category = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t3'"
        ).fetchone()
        t4_category = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t4'"
        ).fetchone()
        assert t3_category == ("cat-transportation",)
        assert t4_category == ("cat-insurance",)

    @pytest.mark.unit
    def test_does_not_overwrite_higher_priority_row(self, db: Database) -> None:
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Coffee",
            code_level="detailed",
            category_id="cat-coffee",
            category="Food & Dining",
            subcategory="Coffee Shops",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t5",
            source_type="csv",
            source_origin="chase_credit",
            category="Coffee",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t5")
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, categorized_by) VALUES ('t5', 'Coffee', 'user')"
        )

        n = apply_source_category_map(db)

        assert n == 0
        row = db.execute(
            "SELECT categorized_by FROM app.transaction_categories "
            "WHERE transaction_id='t5'"
        ).fetchone()
        assert row == ("user",)

    @pytest.mark.unit
    def test_no_bridge_row_is_a_no_op(self, db: Database) -> None:
        """An imported category string with no curated mapping falls through."""
        refresh_views(db)
        _insert_matched_txn(
            db,
            "t6",
            source_type="csv",
            source_origin="chase_credit",
            category="Some Unmapped Category",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t6")

        n = apply_source_category_map(db)

        assert n == 0
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories WHERE transaction_id='t6'"
            ).fetchone()
            is None
        )

    @pytest.mark.unit
    def test_lookup_succeeds_alongside_seeded_plaid_rows(self, db: Database) -> None:
        """The reverse lookup runs against mixed-shape rows without raising.

        Regression test for the bug this bridge redesign fixes: the prior
        JSON-encoded composite code made the read-side predicate emit
        ``b.source_category_code = to_json({...})``, and DuckDB resolved
        that VARCHAR-vs-JSON comparison by casting the whole column to JSON —
        which raised ``ConversionException`` the moment a bare (non-JSON)
        seeded Plaid code, such as ``INCOME``, coexisted in the same table.
        This seeds a bare Plaid row and an imported mapping together and
        proves the imported lookup still matches its own row cleanly.
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="INCOME",
            code_level="primary",
            category_id="INC",
            category="Income",
            subcategory=None,
        )
        _seed_bridge_mapping(
            db,
            source_category_code="Groceries",
            source_subcategory_code="Produce",
            code_level="detailed",
            category_id="cat-groceries",
            category="Food & Dining",
            subcategory="Groceries",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t_mixed",
            source_type="csv",
            source_origin="chase_credit",
            category="Groceries",
            subcategory="Produce",
        )
        _seed_gold_transaction(db, "t_mixed")

        n = apply_source_category_map(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t_mixed'"
        ).fetchone()
        assert row == ("cat-groceries",)

    @pytest.mark.unit
    def test_no_subcategory_round_trips_through_write_bridge_read(
        self, db: Database
    ) -> None:
        """The '' sentinel survives write -> bridge -> read for a bare category.

        Writes through the real repository (not a direct seed-table insert)
        so the write-side normalization (``subcategory or ""``) and the
        read-side predicate (``COALESCE(subcategory_expr, '')``) are proven
        to agree, not merely assumed to.
        """
        refresh_views(db)
        db.execute(
            "INSERT INTO seeds.categories (category_id, category, subcategory, "
            "description) VALUES ('cat-utilities', 'Utilities', NULL, 'test category')"
        )
        CategorySourceMapRepo(db).upsert(
            source_type="csv",
            source_origin="amex_gold",
            category="Electric",
            subcategory=None,
            category_id="cat-utilities",
            actor="test",
        )
        _insert_matched_txn(
            db,
            "t_no_subcat",
            source_type="csv",
            source_origin="amex_gold",
            category="Electric",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t_no_subcat")

        n = apply_source_category_map(db)

        assert n == 1
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t_no_subcat'"
        ).fetchone()
        assert row == ("cat-utilities",)

    @pytest.mark.unit
    def test_a_written_candidate_counts_toward_the_provider_native_metric(
        self, db: Database
    ) -> None:
        """The per-source_type counter keys on the ids the write returned.

        Candidates come from ``prep.int_transactions__matched``, the liveness
        oracle, so a candidate is always the live id and the write returns it
        unchanged; the counter must still see the row it landed on.
        """
        from moneybin.metrics.registry import CATEGORIZE_PROVIDER_NATIVE_TOTAL

        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Gas",
            code_level="detailed",
            category_id="cat-gas",
            category="Auto",
            subcategory="Gas",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t_live",
            source_type="csv",
            source_origin="chase_credit",
            category="Gas",
            subcategory=None,
        )
        _seed_gold_transaction(db, "t_live")
        before = CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
            source_type="csv", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage] — prometheus internals

        n = apply_source_category_map(db)

        after = CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
            source_type="csv", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage]
        assert n == 1
        assert after == before + 1, "the written row dropped its metric increment"
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id='t_live'"
        ).fetchone()
        assert row == ("cat-gas",)


class TestCategorizePendingSourceCategoryMapPass:
    """Proves the source-category-map pass is wired into categorize_pending."""

    @pytest.mark.unit
    def test_source_category_map_fills_bare_row(self, db: Database) -> None:
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Groceries",
            code_level="detailed",
            category_id="cat-groceries",
            category="Food & Dining",
            subcategory="Groceries",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t7",
            source_type="csv",
            source_origin="chase_credit",
            category="Groceries",
            subcategory=None,
        )
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, "
            "description, source_type) VALUES "
            "('t7', 'ACC1', '2025-06-01', -40.00, 'SUPERMARKET', 'csv')"
        )

        result = categorize_pending(db)

        assert result["source_category_map"] == 1
        assert result["total"] == 1
        row = db.execute(
            "SELECT category_id, categorized_by FROM app.transaction_categories "
            "WHERE transaction_id='t7'"
        ).fetchone()
        assert row == ("cat-groceries", "provider_native")

    @pytest.mark.unit
    def test_categorize_run_rules_and_merchants_excludes_source_category_map(
        self, db: Database
    ) -> None:
        """categorize_run's explicit methods=[...] selection must not silently add this pass."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="Groceries",
            code_level="detailed",
            category_id="cat-groceries",
            category="Food & Dining",
            subcategory="Groceries",
            source_type="csv",
            source_origin="chase_credit",
        )
        _insert_matched_txn(
            db,
            "t8",
            source_type="csv",
            source_origin="chase_credit",
            category="Groceries",
            subcategory=None,
        )
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, "
            "description, source_type) VALUES "
            "('t8', 'ACC1', '2025-06-01', -40.00, 'SUPERMARKET', 'csv')"
        )

        result = CategorizationService(db).categorize_run()

        assert result["applied_by_method"] == {"rules": 0, "merchants": 0}
        assert result["total_applied"] == 0
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories WHERE transaction_id='t8'"
            ).fetchone()
            is None
        ), (
            "categorize_run(methods=['rules','merchants']) must not trigger source_category_map"
        )


# ---------------------------------------------------------------------------
# improve_ai_categories — AI-guessed -> confident provider_native upgrade
# ---------------------------------------------------------------------------


def _seed_ai_category(
    db: Database,
    transaction_id: str,
    *,
    category: str,
    merchant_id: str | None = None,
) -> None:
    """Seed a pre-existing ai-categorized row (priority 7), real mechanism.

    Direct INSERT mirrors the pre-seeding pattern already used in this module
    (e.g. ``TestCategorizePendingPlaidPass``) to arrange a prior categorization
    ahead of the pass under test, rather than driving it through
    ``categorize_items`` — the ai row here is a fixture input, not the
    derived state under test. ``merchant_id`` optionally seeds a merchant
    resolved during the row's original AI categorization, so upgrade-pass
    tests can assert it survives (or is lost by) the rewrite.
    """
    db.execute(
        "INSERT INTO app.transaction_categories "
        "(transaction_id, category, categorized_by, merchant_id) VALUES (?, ?, 'ai', ?)",
        [transaction_id, category, merchant_id],
    )


def _seed_user_category(db: Database, transaction_id: str, *, category: str) -> None:
    """Seed a pre-existing user-categorized row (priority 1), real mechanism."""
    db.execute(
        "INSERT INTO app.transaction_categories "
        "(transaction_id, category, categorized_by) VALUES (?, ?, 'user')",
        [transaction_id, category],
    )


def _category_of(db: Database, transaction_id: str) -> tuple[str, str] | None:
    """Return ``(category, categorized_by)`` for one transaction, or ``None``."""
    row = db.execute(
        "SELECT category, categorized_by FROM app.transaction_categories "
        "WHERE transaction_id = ?",
        [transaction_id],
    ).fetchone()
    return (row[0], row[1]) if row is not None else None


class TestImproveAiCategories:
    """Tests for the AI -> confident provider_native upgrade pass.

    Reuses ``apply_plaid_categories``'s bridge fixtures — the only
    difference is the pre-existing row's ``categorized_by`` and the
    predicate (``tc.categorized_by = 'ai'`` instead of ``tc.transaction_id
    IS NULL``).
    """

    @pytest.mark.unit
    def test_improve_ai_upgrades_ai_row_to_confident_plaid(self, db: Database) -> None:
        """An ai-guessed row upgrades to the bridge-mapped provider_native category."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_GROCERIES",
            code_level="detailed",
            category_id="FND-GRO",
            category="Groceries",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_GROCERIES",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t1")
        _seed_ai_category(db, "t1", category="Shopping")  # priority 7

        n = CategorizationService(db).improve_ai_categories()

        assert n == 1
        assert _category_of(db, "t1") == ("Groceries", "provider_native")

    @pytest.mark.unit
    def test_improve_ai_does_not_touch_rule_or_user_rows(self, db: Database) -> None:
        """A higher-priority user row is left untouched by the upgrade pass."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_GROCERIES",
            code_level="detailed",
            category_id="FND-GRO",
            category="Groceries",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_GROCERIES",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_user_category(db, "t1", category="Travel")  # priority 1

        n = CategorizationService(db).improve_ai_categories()

        assert n == 0
        assert _category_of(db, "t1") == ("Travel", "user")

    @pytest.mark.unit
    def test_improve_ai_respects_confidence_gate(self, db: Database) -> None:
        """A LOW-confidence bridge match does not upgrade an ai row."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_GROCERIES",
            code_level="detailed",
            category_id="FND-GRO",
            category="Groceries",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_GROCERIES",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="LOW",  # below MEDIUM gate
        )
        _seed_ai_category(db, "t1", category="Shopping")

        n = CategorizationService(db).improve_ai_categories()

        assert n == 0
        assert _category_of(db, "t1") == ("Shopping", "ai")

    @pytest.mark.unit
    def test_improve_ai_preserves_existing_merchant_id(self, db: Database) -> None:
        """Upgrading an ai row to provider_native must not null out its merchant_id.

        Regression test: ``_write_plaid_rows`` previously called
        ``write_categorization(...)`` without ``merchant_id=``, defaulting it to
        ``None``. ``upsert_guarded`` sets ``merchant_id = EXCLUDED.merchant_id``
        on every permitted UPDATE, so the missing kwarg silently nulled out a
        merchant_id resolved during the row's original AI categorization. The
        fill path (``apply_plaid_categories``) is unaffected — new rows have no
        prior merchant_id to lose.
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_GROCERIES",
            code_level="detailed",
            category_id="FND-GRO",
            category="Groceries",
            subcategory=None,
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_GROCERIES",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t1")
        _seed_ai_category(
            db, "t1", category="Shopping", merchant_id="mrc_existing01"
        )  # priority 7, carries a resolved merchant_id

        n = CategorizationService(db).improve_ai_categories()

        assert n == 1
        row = db.execute(
            "SELECT category, categorized_by, merchant_id "
            "FROM app.transaction_categories WHERE transaction_id = ?",
            ["t1"],
        ).fetchone()
        assert row == ("Groceries", "provider_native", "mrc_existing01")


# ---------------------------------------------------------------------------
# Plaid categorizer observability — counters, by_provider_native, coverage
# gap (Task 9, Tier-2b — deferred from the category-source-map bridge PR)
# ---------------------------------------------------------------------------


class TestPlaidCategorizerObservability:
    """Prometheus counters + stats surfaces for the Plaid PFC categorizer."""

    @pytest.mark.unit
    def test_by_provider_native_appears_after_plaid_write(self, db: Database) -> None:
        """A provider_native write surfaces via stats()['by_provider_native']."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        # The breakdown counts transactions, not categorization rows, so the
        # gold-keyed fact row this write lands on has to exist — it is what
        # `_insert_plaid_txn` means by "callers pass the same value used for
        # the matching core.fct_transactions row".
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
            "VALUES ('acct', 'Checking', false)"
        )
        _insert_coverage_txn(db, "t1", account_id="acct")

        n = apply_plaid_categories(db)

        assert n == 1
        _reflect_categorizations_into_fact(db)
        stats = get_categorization_stats(db)
        assert stats["by_provider_native"] == 1

    @pytest.mark.unit
    def test_write_increments_provider_native_counter(self, db: Database) -> None:
        """A successful plaid write increments CATEGORIZE_PROVIDER_NATIVE_TOTAL."""
        from moneybin.metrics.registry import CATEGORIZE_PROVIDER_NATIVE_TOTAL

        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _seed_gold_transaction(db, "t1")
        before = CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
            source_type="plaid", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage] — prometheus internals

        n = apply_plaid_categories(db)

        after = CATEGORIZE_PROVIDER_NATIVE_TOTAL.labels(
            source_type="plaid", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage]
        assert n == 1
        assert after == before + 1

    @pytest.mark.unit
    def test_confidence_skip_increments_below_gate_counter(self, db: Database) -> None:
        """A LOW-confidence match increments the skipped counter with reason='below_gate'."""
        from moneybin.metrics.registry import CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL

        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t4",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="LOW",
        )
        before = CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
            source_type="plaid", reason="below_gate", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage] — prometheus internals

        n = apply_plaid_categories(db)

        after = CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
            source_type="plaid", reason="below_gate", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage]
        assert n == 0
        assert after == before + 1

    @pytest.mark.unit
    def test_unknown_confidence_increments_unknown_counter(self, db: Database) -> None:
        """An UNKNOWN confidence level increments the skipped counter reason='unknown'.

        A distinct reason from a below-gate rejection: UNKNOWN maps to a NULL
        numeric confidence (a data-quality signal), so it must not be conflated
        with a genuine low-confidence skip.
        """
        from moneybin.metrics.registry import CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL

        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t5",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="UNKNOWN",
        )
        before = CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
            source_type="plaid", reason="unknown", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage] — prometheus internals

        n = apply_plaid_categories(db)

        after = CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL.labels(
            source_type="plaid", reason="unknown", trigger="sweep"
        )._value.get()  # type: ignore[reportPrivateUsage]
        assert n == 0
        assert after == before + 1

    @pytest.mark.unit
    def test_plaid_unmapped_counts_uncovered_pfc_codes(self, db: Database) -> None:
        """A Plaid txn whose PFC codes have no bridge row counts as unmapped."""
        refresh_views(db)
        _insert_plaid_txn(
            db,
            "t_unmapped",
            category_detailed="SOME_UNMAPPED_DETAILED_CODE",
            plaid_category="SOME_UNMAPPED_PRIMARY_CODE",
            category_confidence="HIGH",
        )

        stats = get_categorization_stats(db)

        assert stats["plaid_unmapped"] == 1

    @pytest.mark.unit
    def test_plaid_unmapped_excludes_covered_transactions(self, db: Database) -> None:
        """A bridge-mapped Plaid txn must not inflate the unmapped count."""
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t_covered",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _insert_plaid_txn(
            db,
            "t_unmapped",
            category_detailed="SOME_UNMAPPED_DETAILED_CODE",
            plaid_category="SOME_UNMAPPED_PRIMARY_CODE",
            category_confidence="HIGH",
        )

        stats = get_categorization_stats(db)

        assert stats["plaid_unmapped"] == 1

    @pytest.mark.unit
    def test_plaid_unmapped_omitted_when_staging_view_absent(
        self, db: Database
    ) -> None:
        """No Plaid staging view materialized — the key is omitted, not zeroed.

        Mirrors the ``by_source`` block's CatalogException degradation so a
        non-Plaid database (no data ever loaded from Plaid) doesn't break
        ``categorization_stats()``.
        """
        stats = get_categorization_stats(db)

        assert "plaid_unmapped" not in stats

    @pytest.mark.unit
    def test_typed_stats_exposes_plaid_unmapped(self, db: Database) -> None:
        """CategorizationService.stats() carries plaid_unmapped through to the typed result."""
        refresh_views(db)
        _insert_plaid_txn(
            db,
            "t_unmapped",
            category_detailed="SOME_UNMAPPED_DETAILED_CODE",
            plaid_category="SOME_UNMAPPED_PRIMARY_CODE",
            category_confidence="HIGH",
        )

        stats = CategorizationService(db).stats()

        assert stats.plaid_unmapped == 1


# ---------------------------------------------------------------------------
# categorize_pending — plaid pass wired in last (Task 6)
# ---------------------------------------------------------------------------


class TestCategorizePendingPlaidPass:
    """Proves the plaid pass is wired into the categorize_pending cascade.

    Uses the bridge fixtures from ``TestApplyPlaidCategories`` (real
    ``core.bridge_category_source_map`` reverse lookup) plus real
    ``core.fct_transactions`` rows so ``fetch_uncategorized_rows`` — the
    scan shared by the rules and merchant passes — sees the transactions
    before the plaid pass runs last.
    """

    @pytest.mark.unit
    def test_plaid_fills_bare_row_but_not_higher_priority_row(
        self, db: Database
    ) -> None:
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t1",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        _insert_plaid_txn(
            db,
            "t2",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        # fetch_uncategorized_rows (shared by apply_rules/apply_merchant_categories)
        # reads core.fct_transactions — both txns must exist there with
        # non-empty description or the early-return in categorize_pending
        # fires before the plaid pass ever runs.
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, "
            "description, source_type) VALUES "
            "('t1', 'ACC1', '2025-06-01', -4.50, 'COFFEE SHOP', 'plaid'), "
            "('t2', 'ACC1', '2025-06-02', -4.75, 'COFFEE SHOP TWO', 'plaid')"
        )
        # t1 is already categorized by a higher-priority source (user, prio
        # 1) than plaid (provider_native, prio 6) — mirrors
        # TestGetCategorizationStats.test_with_categorized's seeding pattern.
        db.execute("""
            INSERT INTO app.transaction_categories
            (transaction_id, category, categorized_by)
            VALUES ('t1', 'Coffee', 'user')
        """)

        result = categorize_pending(db)

        # No rules or merchants are configured, so rule/merchant passes are
        # no-ops — only the plaid pass contributes, and only for t2 (t1 is
        # already categorized so the plaid query's uncategorized filter
        # excludes it).
        assert result["plaid"] == 1
        assert result["total"] == 1

        t1_row = db.execute(
            "SELECT categorized_by FROM app.transaction_categories "
            "WHERE transaction_id = 't1'"
        ).fetchone()
        assert t1_row == ("user",), "higher-priority row must not be overwritten"

        t2_row = db.execute(
            "SELECT categorized_by FROM app.transaction_categories "
            "WHERE transaction_id = 't2'"
        ).fetchone()
        assert t2_row == ("provider_native",), "bare row must be filled by plaid"

    @pytest.mark.unit
    def test_categorize_run_rules_and_merchants_excludes_plaid(
        self, db: Database
    ) -> None:
        """categorize_run's explicit methods=[...] selection must not silently add plaid.

        Regression test for the shared-scan fast path in
        ``CategorizationService.categorize_run`` (``effective == ["rules",
        "merchants"]``): before the plaid pass existed, that fast path
        delegated straight to ``categorize_pending()`` because the two were
        equivalent. Now that ``categorize_pending()`` also runs plaid (and
        the source-category-map pass) by default, the fast path must opt
        out (``include_provider_native=False``) or it would apply
        unrequested engines whose writes go unreported in
        ``applied_by_method`` — and, depending on the requested method
        order, only sometimes (the per-method loop for other orders never
        touches either pass at all).
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t3",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, "
            "description, source_type) VALUES "
            "('t3', 'ACC1', '2025-06-03', -5.25, 'COFFEE SHOP THREE', 'plaid')"
        )

        result = CategorizationService(db).categorize_run()

        assert result["applied_by_method"] == {"rules": 0, "merchants": 0}
        assert result["total_applied"] == 0
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories WHERE transaction_id='t3'"
            ).fetchone()
            is None
        ), "categorize_run(methods=['rules','merchants']) must not trigger plaid"

    @pytest.mark.unit
    def test_plaid_pass_runs_when_fetch_uncategorized_rows_is_empty(
        self, db: Database
    ) -> None:
        """A blank-description Plaid row must not starve the plaid pass.

        ``fetch_uncategorized_rows`` (shared by the rules/merchant passes)
        excludes rows with a blank description AND blank memo (and, absent
        the core.bridge_merchant_entities table in this unit DB, has no
        entity-id fallback either) — so it returns ``[]`` for a txn like
        this. ``apply_plaid_categories`` matches on the PFC category code,
        not the description, so it can still categorize the row via its own
        independent query. Before the fix, the ``if not rows: return`` guard
        in ``categorize_pending`` short-circuited before the plaid pass ever
        ran, silently starving any all-blank-description tail.
        """
        refresh_views(db)
        _seed_bridge_mapping(
            db,
            source_category_code="FOOD_AND_DRINK_COFFEE",
            code_level="detailed",
            category_id="FND-COF",
            category="Food & Drink",
            subcategory="Coffee Shops",
        )
        _insert_plaid_txn(
            db,
            "t5",
            category_detailed="FOOD_AND_DRINK_COFFEE",
            plaid_category="FOOD_AND_DRINK",
            category_confidence="HIGH",
        )
        # Blank description, no memo — fetch_uncategorized_rows excludes this
        # row entirely, so it must be the ONLY uncategorized row in the DB
        # for the starvation bug to reproduce (a non-blank sibling row would
        # make apply_rules/apply_merchant_categories return non-empty rows,
        # masking the bug this test targets).
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, account_id, transaction_date, amount, "
            "description, source_type) VALUES "
            "('t5', 'ACC1', '2025-06-05', -6.00, '', 'plaid')"
        )

        # Confirm the premise: the shared scan really does exclude this row.
        from moneybin.services.categorization.matcher import (
            CategorizationMatcher,
        )

        assert CategorizationMatcher(db).fetch_uncategorized_rows() == []

        result = categorize_pending(db)

        assert result["plaid"] == 1, (
            "plaid pass must run and categorize the row even though "
            "fetch_uncategorized_rows returned no rows to share with "
            "the rules/merchant passes"
        )
        assert result["total"] == 1
        row = db.execute(
            "SELECT category, categorized_by FROM app.transaction_categories "
            "WHERE transaction_id = 't5'"
        ).fetchone()
        assert row == ("Food & Drink", "provider_native")


# ---------------------------------------------------------------------------
# list_uncategorized_transactions — pending transfer match flag (F19)
# ---------------------------------------------------------------------------


def _install_matched_stub(db: Database) -> None:
    """Minimal prep.int_transactions__matched stub for the pending-match join.

    Only the columns _transactions_with_pending_matches() reads (mirrors the
    lightweight stub pattern in test_validation/test_evaluations.py) — the
    real recursive matched-view logic is covered separately in
    matching/test_int_matched_model.py.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute("""
        CREATE TABLE IF NOT EXISTS prep.int_transactions__matched (
            transaction_id VARCHAR,
            source_transaction_id VARCHAR,
            source_type VARCHAR,
            account_id VARCHAR
        )
    """)


def test_count_uncategorized_counts_exactly_the_pending_queue(db: Database) -> None:
    """One definition of "uncategorized": is_categorizable AND category IS NULL.

    The count and the listing sit side by side on the review surface — the
    count in `moneybin review` / system_status, the listing in the pending
    queue — so a count computed from a different predicate shows the user two
    different Ns for the same question. Each excluded row here is a row the
    is_categorizable excludes and a hand-rolled LEFT JOIN against
    app.transaction_categories would have counted.
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_open', 'Checking', false), "
        "('acct_archived', 'Closed Card', true)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "category, is_transfer) VALUES "
        # The only genuine curator item.
        "('t_pending', 'acct_open', DATE '2026-04-01', -12.00, 'Cafe', "
        "NULL, false), "
        # A confirmed transfer leg: not spending, so not curator work.
        "('t_transfer', 'acct_open', DATE '2026-04-02', -500.00, 'Transfer', "
        "NULL, true), "
        # An archived account is off the review surface entirely.
        "('t_archived', 'acct_archived', DATE '2026-04-03', -30.00, 'Old', "
        "NULL, false), "
        # Already carries a category from the source system.
        "('t_source_category', 'acct_open', DATE '2026-04-04', -8.00, 'Bus', "
        "'Travel', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)

    queries = CategorizationQueries(db)
    rows = queries.list_uncategorized_transactions(limit=None)

    assert rows is not None
    assert [r["transaction_id"] for r in rows] == ["t_pending"]
    assert queries.count_uncategorized() == len(rows)


def test_pending_queue_names_each_row_currency(db: Database) -> None:
    """A curator deciding on an amount can see what unit it is in.

    The review queue is a decision surface: it shows money and asks the user to
    act on it. Without this column a EUR charge and a USD charge are two bare
    numbers, and `--min-amount` silently means "100 of whatever each row
    happens to be" (`multi-currency.md` Requirement 5).
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_eu', 'Euro Card', false), ('acct_us', 'Checking', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "currency_code, is_transfer) VALUES "
        "('t_eur', 'acct_eu', DATE '2026-04-01', -50.00, 'Paris cafe', "
        "'EUR', false), "
        "('t_usd', 'acct_us', DATE '2026-04-01', -50.00, 'Local cafe', "
        "'USD', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)

    rows = CategorizationQueries(db).list_uncategorized_transactions(limit=10)

    assert rows is not None
    by_id = {r["transaction_id"]: r["currency_code"] for r in rows}
    # Same nominal amount, different denominations — the whole point.
    assert by_id == {"t_eur": "EUR", "t_usd": "USD"}


def test_pending_queue_flags_rows_with_an_unresolved_transfer_match(
    db: Database,
) -> None:
    """An unmatched transfer leg is flagged, not silently categorizable (F19).

    is_categorizable requires `NOT is_transfer`, but is_transfer only
    becomes true AFTER matching links the pair. Pre-matching, a "BILL PAY" leg is
    the top-impact "uncategorized" row — and categorizing it double-counts
    against the eventual transfer pair.

    The flag is driven by real app.match_decisions state, not a description
    heuristic: a BILL PAY to an EXTERNAL biller is a genuine expense, and a
    heuristic would hide it.

    Uses a genuinely cross-account transfer (t_transfer's leg is "b", in a
    *different* account than the match decision's primary account_id) — the
    realistic shape of a transfer between two of the user's own accounts, and
    the branch that requires scoping the "b" leg on
    ``COALESCE(account_id_b, account_id)`` rather than a bare ``account_id``.
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_checking', 'Checking', false), "
        "('acct_savings', 'Savings', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "source_type, is_transfer) VALUES "
        "('t_transfer', 'acct_checking', '2026-06-01', -500.00, "
        "'BILL PAY Chase - Freedom', 'ofx', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "source_type, is_transfer) VALUES "
        "('t_expense', 'acct_checking', '2026-06-02', -42.00, "
        "'GROCERY STORE', 'ofx', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)
    db.execute(
        "INSERT INTO prep.int_transactions__matched "
        "(transaction_id, source_transaction_id, source_type, account_id) "
        "VALUES ('t_transfer', 'src_transfer_leg', 'ofx', 'acct_checking')"
    )
    # Register a PENDING, unreversed match referencing t_transfer's source id
    # via the real audited writer — binds the test to the true column contract
    # (source_transaction_id_a/source_type_a, not the gold transaction_id).
    # t_transfer is the "b" leg, in a different account (account_id_b) than
    # the match's primary account_id (the "a" leg's savings-account deposit).
    MatchDecisionsRepo(db).insert(
        match_id="m_pending1",
        source_transaction_id_a="src_deposit_leg",
        source_type_a="ofx",
        source_origin_a="bank",
        source_transaction_id_b="src_transfer_leg",
        source_type_b="ofx",
        source_origin_b="bank",
        account_id="acct_savings",
        account_id_b="acct_checking",
        confidence_score=0.9,
        match_signals={},
        match_type="transfer",
        match_status="pending",
        decided_by="auto",
        actor="system",
    )

    rows = CategorizationQueries(db).list_uncategorized_transactions(limit=10)

    assert rows is not None
    flagged = {r["transaction_id"]: r["pending_transfer_match"] for r in rows}
    assert flagged["t_transfer"] is True
    assert flagged["t_expense"] is False


def test_pending_queue_ignores_dedup_decisions_for_transfer_flag(
    db: Database,
) -> None:
    """A pending DEDUP decision must NOT set pending_transfer_match.

    ``app.match_decisions`` stores both dedup and transfer proposals in one
    table, discriminated by ``match_type``. The transfer-match query
    previously filtered only on ``match_status = 'pending' AND reversed_at
    IS NULL`` — with no ``match_type`` filter — so a pending
    duplicate-review proposal falsely set ``pending_transfer_match`` on its
    transactions, routing the agent into transfer-resolution guidance
    (transactions_matches_run / transactions_matches_set) that doesn't
    apply to an ordinary dedup pair. Only ``match_type = 'transfer'`` rows
    should set the flag.

    Covers a dedup decision on BOTH union legs — leg "a" (t_dedup_a) and leg
    "b" (t_dedup_b) — since the fix must add the ``match_type`` filter to
    both halves of the UNION independently.
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_checking', 'Checking', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "source_type, is_transfer) VALUES "
        "('t_dedup_a', 'acct_checking', '2026-06-01', -12.00, "
        "'COFFEE SHOP', 'ofx', false), "
        "('t_dedup_b', 'acct_checking', '2026-06-02', -8.00, "
        "'COFFEE SHOP', 'ofx', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)
    db.execute(
        "INSERT INTO prep.int_transactions__matched "
        "(transaction_id, source_transaction_id, source_type, account_id) "
        "VALUES "
        "('t_dedup_a', 'src_dedup_a1', 'ofx', 'acct_checking'), "
        "('t_dedup_b', 'src_dedup_b2', 'ofx', 'acct_checking')"
    )
    repo = MatchDecisionsRepo(db)
    # Leg "a": t_dedup_a is the decision's source_transaction_id_a.
    repo.insert(
        match_id="m_pending_dedup_a",
        source_transaction_id_a="src_dedup_a1",
        source_type_a="ofx",
        source_origin_a="bank",
        source_transaction_id_b="src_dedup_a2",
        source_type_b="ofx",
        source_origin_b="bank",
        account_id="acct_checking",
        confidence_score=0.95,
        match_signals={},
        match_type="dedup",
        match_status="pending",
        decided_by="auto",
        actor="system",
    )
    # Leg "b": t_dedup_b is the decision's source_transaction_id_b.
    repo.insert(
        match_id="m_pending_dedup_b",
        source_transaction_id_a="src_dedup_b1",
        source_type_a="ofx",
        source_origin_a="bank",
        source_transaction_id_b="src_dedup_b2",
        source_type_b="ofx",
        source_origin_b="bank",
        account_id="acct_checking",
        confidence_score=0.95,
        match_signals={},
        match_type="dedup",
        match_status="pending",
        decided_by="auto",
        actor="system",
    )

    rows = CategorizationQueries(db).list_uncategorized_transactions(limit=10)

    assert rows is not None
    flagged = {r["transaction_id"]: r["pending_transfer_match"] for r in rows}
    assert flagged["t_dedup_a"] is False
    assert flagged["t_dedup_b"] is False


def _install_matched_stub_missing_account_id(db: Database) -> None:
    """prep.int_transactions__matched present but missing account_id (schema drift).

    Simulates the post-upgrade, pre-re-transform window: the table exists
    from before a migration added ``account_id``, so
    ``_transactions_with_pending_matches()``'s reference to ``m.account_id``
    raises ``duckdb.BinderException`` (missing column) rather than
    ``duckdb.CatalogException`` (missing table).
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute("""
        CREATE TABLE IF NOT EXISTS prep.int_transactions__matched (
            transaction_id VARCHAR,
            source_transaction_id VARCHAR,
            source_type VARCHAR
        )
    """)


def test_pending_queue_degrades_when_matched_view_predates_a_column(
    db: Database,
) -> None:
    """A BinderException from schema drift degrades to unflagged, not a crash.

    ``_transactions_with_pending_matches()`` previously caught only
    ``duckdb.CatalogException``. When ``prep.int_transactions__matched``
    exists but predates a column the query selects (the post-upgrade,
    pre-re-transform window — same schema-drift scenario documented on
    ``fetch_uncategorized_rows()`` and the ``plaid_unmapped`` stats block),
    the unhandled ``duckdb.BinderException`` would escape and crash the
    entire pending queue for both CLI and MCP callers instead of degrading
    to "nothing flagged."
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_checking', 'Checking', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "source_type, is_transfer) VALUES "
        "('t_expense', 'acct_checking', '2026-06-02', -42.00, "
        "'GROCERY STORE', 'ofx', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub_missing_account_id(db)

    rows = CategorizationQueries(db).list_uncategorized_transactions(limit=10)

    assert rows is not None
    flagged = {r["transaction_id"]: r["pending_transfer_match"] for r in rows}
    assert flagged["t_expense"] is False


def test_impact_queue_spans_currencies_under_cap(db: Database) -> None:
    """A capped impact queue must not be filled by the high-denomination unit.

    `priority_score` is `ABS(amount) * age_days` — a nominal magnitude, so
    ¥9,000 outranks $50 on scale alone, not on how much either matters. Ranked
    across currencies before `LIMIT`, the yen rows take every slot and the
    dollar row is absent from the queue rather than further down it, so a
    curator working `sort="impact"` never sees it (`multi-currency.md`
    Requirement 5).

    Three JPY rows against one USD row with a cap of two is what makes the two
    orderings disagree: cross-currency ranking gives JPY, JPY; ranking within
    each currency gives JPY, USD. Equal counts per currency would pass against
    the bug.
    """
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_jp', 'Tokyo Card', false), ('acct_us', 'Checking', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "currency_code, is_transfer) VALUES "
        "('t_jpy1', 'acct_jp', DATE '2026-04-01', -9000.00, 'Depato', "
        "'JPY', false), "
        "('t_jpy2', 'acct_jp', DATE '2026-04-01', -8000.00, 'Konbini', "
        "'JPY', false), "
        "('t_jpy3', 'acct_jp', DATE '2026-04-01', -7000.00, 'Ramen', "
        "'JPY', false), "
        "('t_usd', 'acct_us', DATE '2026-04-01', -50.00, 'Local cafe', "
        "'USD', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)

    rows = CategorizationQueries(db).list_uncategorized_transactions(
        limit=2, sort="impact"
    )

    assert rows is not None
    leading = [r["currency_code"] for r in rows]
    assert set(leading) == {"JPY", "USD"}, (
        f"capped impact queue is {leading}; the dollar row is hidden entirely"
    )


_PENDING_KEYS = [
    "transaction_id",
    "account_id",
    "account_name",
    "txn_date",
    "amount",
    "currency_code",
    "description",
    "merchant_id",
    "merchant_normalized",
    "age_days",
    "priority_score",
    "source_type",
    "source_id",
    "pending_transfer_match",
]


def test_pending_list_keeps_the_queue_columns_in_order(db: Database) -> None:
    """The MCP and CLI payloads read these keys; the view's removal changes none."""
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, archived) "
        "VALUES ('acct_open', 'Checking', false)"
    )
    db.execute(
        "INSERT INTO core.fct_transactions "
        "(transaction_id, account_id, transaction_date, amount, description, "
        "currency_code, merchant_name, source_type, is_transfer) VALUES "
        "('t_one', 'acct_open', CURRENT_DATE - 10, -20.00, 'Cafe', 'USD', "
        "'Cafe Co', 'ofx', false)"
    )
    derive_is_categorizable(db)
    _install_matched_stub(db)

    rows = CategorizationQueries(db).list_uncategorized_transactions(limit=None)

    assert rows is not None
    assert list(rows[0].keys()) == _PENDING_KEYS
    assert rows[0]["account_name"] == "Checking"
    assert rows[0]["merchant_normalized"] == "Cafe Co"
    assert rows[0]["age_days"] == 10
    assert rows[0]["priority_score"] == Decimal("200.00")
    assert rows[0]["source_id"] is None


def test_pending_list_reports_a_pre_refresh_fact_as_schema_drift(
    db: Database,
) -> None:
    """Upgraded code over a not-yet-refreshed fact is drift, not "no data" (R7)."""
    simulate_pre_refresh_fct_transactions(db)

    with pytest.raises(UserError) as exc_info:
        CategorizationQueries(db).list_uncategorized_transactions(limit=None)

    assert exc_info.value.code == error_codes.INFRA_SCHEMA_DRIFT
    assert exc_info.value.hint == "refresh_run"
    assert exc_info.value.details == {
        "missing_object": "core.fct_transactions.is_categorizable"
    }


def test_pending_list_reports_an_unbindable_fact_view_as_schema_drift(
    db: Database,
) -> None:
    """A stale fact view whose own inputs no longer bind is drift, not a raw error."""
    db.execute("DROP TABLE core.fct_transactions")
    db.execute("CREATE TABLE core.fct_input (gone INTEGER, kept INTEGER)")
    db.execute("CREATE VIEW core.fct_transactions AS SELECT gone FROM core.fct_input")
    db.execute("ALTER TABLE core.fct_input DROP COLUMN gone")

    with pytest.raises(UserError) as exc_info:
        CategorizationQueries(db).list_uncategorized_transactions(limit=None)

    assert exc_info.value.code == error_codes.INFRA_SCHEMA_DRIFT
    assert exc_info.value.hint == "refresh_run"


def test_stats_report_zeros_on_a_pre_refresh_fact(db: Database) -> None:
    simulate_pre_refresh_fct_transactions(db)

    assert get_categorization_stats(db) == {
        "total": 0,
        "categorized": 0,
        "uncategorized": 0,
        "pct_categorized": 0,
    }


def test_pending_count_is_zero_on_a_pre_refresh_fact(db: Database) -> None:
    simulate_pre_refresh_fct_transactions(db)

    assert CategorizationQueries(db).count_uncategorized() == 0
