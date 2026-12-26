"""End-to-end: raw Plaid PFC data -> staging -> categorize_pending -> core.fct_transactions.

Complements the unit-level ``apply_plaid_categories`` / ``categorize_pending``
coverage in ``test_categorization_service.py`` (which stubs the gold-keyed
``prep.int_transactions__merged`` with the carried PFC columns and seeds one
synthetic ``seeds.category_source_map`` row per case) by proving the WHOLE
chain works against a REAL SQLMesh transform and the REAL curated bridge data
(``src/moneybin/sqlmesh/models/seeds/category_source_map.csv`` + ``categories.csv``):

    raw.plaid_transactions -> prep.stg_plaid__transactions (sign-flip view)
    -> prep.int_transactions__{unioned,matched,merged} (gold id + carried PFC codes)
    -> categorize_pending()'s apply_plaid_categories pass
    -> app.transaction_categories -> core.fct_transactions

No pre-inserted ``app.transaction_categories`` rows, no synthetic bridge
seeding, no mocked categorizer — every step is the real mechanism.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from moneybin.connectors.sync_models import (
    InstitutionResult,
    PlaidSyncAccount,
    PlaidSyncDataResponse,
    PlaidSyncTransaction,
    SyncMetadata,
)
from moneybin.database import Database, sqlmesh_context
from moneybin.extractors.plaid import PlaidExtractor
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization.queries import CategorizationQueries
from tests.moneybin.db_helpers import link_raw_accounts

pytestmark = pytest.mark.integration

_JOB_ID = "job-plaid-pfc-e2e"
_ACCOUNT_ID = "acc_pfc_e2e_checking"
_ITEM_ID = "item_pfc_e2e"


def _build_sync_data() -> PlaidSyncDataResponse:
    """Four PFC-coded transactions, hand-picked against the real seed CSV.

    Expectations below are derived by reading
    ``src/moneybin/sqlmesh/models/seeds/category_source_map.csv`` and
    ``src/moneybin/sqlmesh/models/seeds/categories.csv`` directly, not by observing what
    the categorizer produces:

    - ``txn_pfc_detailed``: ``category_detailed='FOOD_AND_DRINK_GROCERIES'``
      is bridge-mapped at the detailed tier (-> category_id ``FND-GRC`` =
      "Food & Drink"/"Groceries"). The co-present primary code
      ``FOOD_AND_DRINK`` is ALSO bridge-mapped (-> ``FND``), so this
      transaction proves the QUALIFY dedup picks detailed over primary
      rather than just "the only mapped code wins". confidence=HIGH (0.90).
    - ``txn_pfc_primary_fallback``: detailed code
      ``TRANSPORTATION_BIKES_AND_SCOOTERS`` does NOT appear anywhere in the
      seed CSV; primary ``TRANSPORTATION`` DOES (-> ``TRP`` =
      "Transportation"/None) -> primary-fallback path.
      confidence=MEDIUM (0.70) exercises the `>= gate` boundary exactly
      (``PLAID_MIN_CONFIDENCE = 0.70``; gate rejects only `< 0.70`).
    - ``txn_pfc_low_confidence`` (NEGATIVE): detailed code
      ``FOOD_AND_DRINK_COFFEE`` IS bridge-mapped (-> ``FND-COF``), but
      confidence=LOW (0.40 < 0.70) -> must stay uncategorized despite a
      valid mapping existing.
    - ``txn_pfc_unmapped`` (NEGATIVE): neither the detailed nor the primary
      code appears anywhere in the seed CSV, confidence=VERY_HIGH -> proves
      a missing bridge row (not confidence) is what blocks categorization.
    """
    return PlaidSyncDataResponse(
        accounts=[
            PlaidSyncAccount(
                account_id=_ACCOUNT_ID,
                account_type="depository",
                account_subtype="checking",
                institution_name="PFC Test Bank",
                official_name="PFC E2E Checking",
                mask="9911",
            )
        ],
        transactions=[
            PlaidSyncTransaction(
                transaction_id="txn_pfc_detailed",
                account_id=_ACCOUNT_ID,
                transaction_date=date(2026, 6, 1),
                amount=Decimal("54.32"),
                description="ACME GROCERY TEST DETAILED",
                category="FOOD_AND_DRINK",
                category_detailed="FOOD_AND_DRINK_GROCERIES",
                category_confidence="HIGH",
                pending=False,
            ),
            PlaidSyncTransaction(
                transaction_id="txn_pfc_primary_fallback",
                account_id=_ACCOUNT_ID,
                transaction_date=date(2026, 6, 2),
                amount=Decimal("2.75"),
                description="ACME TRANSIT TEST FALLBACK",
                category="TRANSPORTATION",
                category_detailed="TRANSPORTATION_BIKES_AND_SCOOTERS",
                category_confidence="MEDIUM",
                pending=False,
            ),
            PlaidSyncTransaction(
                transaction_id="txn_pfc_low_confidence",
                account_id=_ACCOUNT_ID,
                transaction_date=date(2026, 6, 3),
                amount=Decimal("6.10"),
                description="ACME COFFEE TEST LOW CONFIDENCE",
                category="FOOD_AND_DRINK",
                category_detailed="FOOD_AND_DRINK_COFFEE",
                category_confidence="LOW",
                pending=False,
            ),
            PlaidSyncTransaction(
                transaction_id="txn_pfc_unmapped",
                account_id=_ACCOUNT_ID,
                transaction_date=date(2026, 6, 4),
                amount=Decimal("19.99"),
                description="ACME MYSTERY VENDOR TEST UNMAPPED",
                category="SOME_FUTURE_PRIMARY_CODE",
                category_detailed="SOME_FUTURE_DETAILED_CODE",
                category_confidence="VERY_HIGH",
                pending=False,
            ),
        ],
        balances=[],
        removed_transactions=[],
        metadata=SyncMetadata(
            job_id=_JOB_ID,
            synced_at=datetime(2026, 6, 4, 12, 0, tzinfo=UTC),
            institutions=[
                InstitutionResult(
                    provider_item_id=_ITEM_ID,
                    institution_name="PFC Test Bank",
                    status="completed",
                    transaction_count=4,
                )
            ],
        ),
    )


def _gold_id(db: Database, description: str) -> str:
    """Resolve a transaction's gold (merged) transaction_id via its description.

    core.fct_transactions.transaction_id is ALWAYS a SHA-256 content hash
    computed by prep.int_transactions__matched — never the source-native id
    a provider assigns — even for a transaction with zero dedup matches (see
    that model's ``group_gold_keys`` fallback). Every existing Plaid
    integration test in this suite (test_sync_e2e.py, test_stg_plaid.py)
    filters core.fct_transactions by description for exactly this reason;
    filtering by the native Plaid transaction_id against core.fct_transactions
    would never match anything, by design, for ANY source.
    """
    row = db.execute(
        "SELECT transaction_id FROM core.fct_transactions WHERE description = ?",
        [description],
    ).fetchone()
    assert row is not None, (
        f"transaction {description!r} did not reach core.fct_transactions"
    )
    return str(row[0])


@pytest.mark.slow
def test_plaid_pfc_categorization_end_to_end(db: Database) -> None:
    """Drives the real categorize_pending() entry point end-to-end.

    Loads raw Plaid data, runs the real SQLMesh transform (materializes
    prep.stg_plaid__transactions + the seeds.category_source_map /
    seeds.categories bridge), then calls categorize_pending() exactly as
    refresh_run/the post-import snowball would. Asserts on
    app.transaction_categories (the categorizer's own write) AND
    core.fct_transactions (the read surface CLI/MCP consumers use) so the
    whole chain is proven, not just the write.

    Regression proof for the id-space fix (commit 17620165). This test was
    authored RED: apply_plaid_categories() (in
    src/moneybin/services/categorization/orchestrator.py) originally read
    transaction_id from prep.stg_plaid__transactions — the PRE-MERGE staging
    view, keyed by the source-native Plaid transaction_id — and wrote that
    native id into app.transaction_categories.transaction_id. But every other
    categorizer path (apply_rules/apply_merchant_categories via
    CategorizationMatcher.fetch_uncategorized_rows) and core.fct_transactions
    itself key off the GOLD merged transaction_id (a SHA-256 hash minted by
    prep.int_transactions__matched, ALWAYS different from the native id — see
    _gold_id() above), so the write was real (categorize_pending()['plaid']
    nonzero) but orphaned: core.fct_transactions's
    ``LEFT JOIN app.transaction_categories ON t.transaction_id = c.transaction_id``
    never matched it, and the category never surfaced — a silent no-op.
    The fix carries the PFC codes through unioned→matched→merged and reads the
    gold-keyed prep.int_transactions__merged, so the positive-case assertions
    below now pass end-to-end. The negative cases (LOW confidence, unmapped
    code) stay uncategorized regardless. This test guards against a regression
    back into the native id space.
    """
    sync_data = _build_sync_data()
    PlaidExtractor(db).load(sync_data, job_id=_JOB_ID)

    link_raw_accounts(db)
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)

    detailed_id = _gold_id(db, "ACME GROCERY TEST DETAILED")
    fallback_id = _gold_id(db, "ACME TRANSIT TEST FALLBACK")
    low_confidence_id = _gold_id(db, "ACME COFFEE TEST LOW CONFIDENCE")
    unmapped_id = _gold_id(db, "ACME MYSTERY VENDOR TEST UNMAPPED")

    stats = CategorizationService(db).orchestrator.categorize_pending()
    assert stats["plaid"] == 2, (
        f"expected exactly the 2 confidently-mapped PFC rows to categorize, got {stats}"
    )

    # --- Positive: detailed code wins over a co-present mapped primary code ---
    row = db.execute(
        """
        SELECT category, subcategory, categorized_by
        FROM core.fct_transactions
        WHERE transaction_id = ?
        """,
        [detailed_id],
    ).fetchone()
    assert row == ("Food & Drink", "Groceries", "provider_native")

    row = db.execute(
        """
        SELECT categorized_by, source_type, confidence
        FROM app.transaction_categories
        WHERE transaction_id = ?
        """,
        [detailed_id],
    ).fetchone()
    assert row == ("provider_native", "plaid", Decimal("0.90"))

    # --- Positive: detailed code unmapped, primary code falls back ---
    row = db.execute(
        """
        SELECT category, subcategory, categorized_by
        FROM core.fct_transactions
        WHERE transaction_id = ?
        """,
        [fallback_id],
    ).fetchone()
    assert row == ("Transportation", None, "provider_native")

    row = db.execute(
        "SELECT confidence FROM app.transaction_categories WHERE transaction_id = ?",
        [fallback_id],
    ).fetchone()
    assert row == (Decimal("0.70"),), "MEDIUM (0.70) sits exactly at the >= gate"

    # --- Negative: bridge-mapped but below the confidence gate ---
    # An uncategorized Plaid row carries NO category. The raw PFC code is a
    # provider vocabulary, not a MoneyBin one: letting it stand in for a
    # category put `FOOD_AND_DRINK` in the same rendered column as
    # `Food & Drink` (cli-output-coherence F8) and, because
    # the categorization queue selects `category IS NULL`, hid this row
    # from the curation queue that exists to surface it.
    row = db.execute(
        """
        SELECT category, subcategory, categorized_by
        FROM core.fct_transactions
        WHERE transaction_id = ?
        """,
        [low_confidence_id],
    ).fetchone()
    assert row == (None, None, None), (
        "LOW confidence must not categorize despite a valid bridge row, and "
        "must not leave the raw PFC code standing in as the category"
    )
    assert (
        db.execute(
            "SELECT 1 FROM app.transaction_categories WHERE transaction_id = ?",
            [low_confidence_id],
        ).fetchone()
        is None
    )

    # --- Negative: no bridge row on either code, regardless of confidence ---
    row = db.execute(
        """
        SELECT category, subcategory, categorized_by
        FROM core.fct_transactions
        WHERE transaction_id = ?
        """,
        [unmapped_id],
    ).fetchone()
    assert row == (None, None, None), (
        "an unmapped PFC code must not categorize even at VERY_HIGH confidence, "
        "and must not leave the raw PFC code standing in as the category"
    )

    # Both uncategorized rows must reach the categorization queue. This is the
    # behavioural half of the assertions above: `category IS NULL` is only
    # worth asserting because the categorization queue keys off it, and a raw PFC code
    # standing in as the category silently emptied it of exactly the rows a
    # curator most needs to see.
    listed = CategorizationQueries(db).list_uncategorized_transactions(limit=None)
    assert listed is not None
    queued = {str(r["transaction_id"]) for r in listed}
    assert {low_confidence_id, unmapped_id} <= queued, (
        "uncategorized Plaid rows are missing from the categorization queue"
    )
    assert detailed_id not in queued, "a categorized row must not be queued"
    assert (
        db.execute(
            "SELECT 1 FROM app.transaction_categories WHERE transaction_id = ?",
            [unmapped_id],
        ).fetchone()
        is None
    )
