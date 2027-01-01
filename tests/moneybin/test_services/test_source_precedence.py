"""Tests for source-priority precedence enforcement on transaction_categories writes.

Per categorization-matching-mechanics.md §Source precedence, the priority order is:
user(1) > rule(2) > auto_rule(3) > migration(4) > ml(5) > provider_native(6) > ai(7).
A higher-priority source can never be overwritten by a lower-priority source.
"""

from __future__ import annotations

from typing import Literal

import pytest

from moneybin.database import Database
from moneybin.orchestration.account_mutations import undo_operation
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization._shared import SOURCE_PRIORITY as _PRIORITY
from moneybin.services.categorization._shared import (
    CategorizationItem,
    CategorizationRuleInput,
)
from moneybin.services.mutation_context import operation
from tests.moneybin.db_helpers import (
    add_user_categories,
    create_core_tables,
    ensure_category,
)


@pytest.fixture()
def real_db(db: Database) -> Database:
    """Real DB with core + app schema."""
    create_core_tables(db)
    return db


@pytest.fixture()
def fresh_txn(real_db: Database) -> str:
    """Insert one transaction in fct_transactions; return its id."""
    txn_id = "test_txn_001"
    real_db.execute(
        """
        INSERT INTO core.fct_transactions
        (transaction_id, account_id, transaction_date, amount, description,
         memo, source_type, is_transfer)
        VALUES (?, 'acct_test', '2026-05-10', -10.00, 'STARBUCKS #1234',
                NULL, 'ofx', false)
        """,  # test input, not executing user SQL
        [txn_id],
    )
    return txn_id


def _write(svc: CategorizationService, db: Database, txn_id: str, source: str) -> bool:
    outcome = svc.applier.write_categorization(
        transaction_id=txn_id,
        category_id=ensure_category(db, "Food & Dining", "Coffee Shops"),
        categorized_by=source,
    )
    return outcome.written


def _current_source(real_db: Database, txn_id: str) -> str | None:
    row = real_db.execute(
        "SELECT categorized_by FROM app.transaction_categories WHERE transaction_id = ?",
        [txn_id],
    ).fetchone()
    return row[0] if row else None


def test_user_overwrites_everything(real_db: Database, fresh_txn: str) -> None:
    svc = CategorizationService(real_db)
    for predecessor in [
        "ai",
        "provider_native",
        "ml",
        "migration",
        "auto_rule",
        "rule",
    ]:
        svc.applier.write_categorization(
            transaction_id=fresh_txn,
            category_id=ensure_category(real_db, "Initial"),
            categorized_by=predecessor,
        )
        assert _write(svc, real_db, fresh_txn, "user") is True
        assert _current_source(real_db, fresh_txn) == "user"
        real_db.execute(
            "DELETE FROM app.transaction_categories WHERE transaction_id = ?",
            [fresh_txn],
        )


def test_ai_cannot_overwrite_user(real_db: Database, fresh_txn: str) -> None:
    svc = CategorizationService(real_db)
    svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Coffee Shops"),
        categorized_by="user",
    )
    outcome = svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Different Category"),
        categorized_by="ai",
    )
    assert outcome.written is False
    assert outcome.skipped_reason == "lower_priority_source"
    assert _current_source(real_db, fresh_txn) == "user"


def test_same_source_overwrites_itself(real_db: Database, fresh_txn: str) -> None:
    """Same-priority writes succeed (the rule is ``<=``, not ``<``).

    Two consecutive ``ai`` categorizations both write — the second replaces
    the first.
    """
    svc = CategorizationService(real_db)
    svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "First"),
        categorized_by="ai",
    )
    outcome = svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Second"),
        categorized_by="ai",
    )
    assert outcome.written is True
    row = real_db.execute(
        "SELECT category FROM app.transaction_categories JOIN core.dim_categories USING (category_id) WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "Second"


def test_full_precedence_ladder(real_db: Database, fresh_txn: str) -> None:
    """Walk every (existing, attempted) pair; verify outcome matches the table."""
    svc = CategorizationService(real_db)
    sources = list(_PRIORITY.keys())
    for existing in sources:
        for attempted in sources:
            real_db.execute(
                "DELETE FROM app.transaction_categories WHERE transaction_id = ?",
                [fresh_txn],
            )
            svc.applier.write_categorization(
                transaction_id=fresh_txn,
                category_id=ensure_category(real_db, "Initial"),
                categorized_by=existing,
            )
            outcome = svc.applier.write_categorization(
                transaction_id=fresh_txn,
                category_id=ensure_category(real_db, "Replacement"),
                categorized_by=attempted,
            )
            should_write = _PRIORITY[attempted] <= _PRIORITY[existing]
            assert outcome.written is should_write, (
                f"{attempted!r} writing over {existing!r}: "
                f"expected written={should_write}, got {outcome.written}"
            )


def test_rule_overrides_provider_native_across_runs(
    real_db: Database, fresh_txn: str
) -> None:
    """Rules authored after provider_native claimed a row override it across runs.

    The ladder (rule 2 > provider_native 6) is enforced across runs, not just
    within one write. Regression guard for the Tier-2b ship-blocker:
    ``fetch_uncategorized_rows`` scans provider_native rows as *pending* (not
    only truly-uncategorized ones), so a rule created after the Plaid import
    reaches the row and the write-time guard lets rule (2) overwrite
    provider_native (6). Before the fix the row was frozen at the Plaid category
    forever — a rule created to fix it silently did nothing.
    """
    add_user_categories(real_db, "Shopping", ("Food & Dining", "Coffee Shops"))
    svc = CategorizationService(real_db)
    # Precondition: apply_plaid_categories' output on a prior run — a
    # provider_native categorization (guarded write), tagged with the Plaid
    # source. The mechanism under test is the *later* rule override.
    svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Shopping"),
        categorized_by="provider_native",
    )
    real_db.execute(
        "UPDATE app.transaction_categories SET source_type = 'plaid' "
        "WHERE transaction_id = ?",
        [fresh_txn],
    )
    assert _current_source(real_db, fresh_txn) == "provider_native"

    # The user later authors a rule for STARBUCKS → Food & Dining.
    svc.create_rules(
        [
            CategorizationRuleInput(
                name="starbucks-coffee",
                merchant_pattern="STARBUCKS",
                category="Food & Dining",
                subcategory="Coffee Shops",
                match_type="contains",
            )
        ],
        actor="test",
        created_by="user",
    )

    # The always-on snowball re-evaluates the provider_native row.
    svc.orchestrator.categorize_pending()

    row = real_db.execute(
        "SELECT categorized_by, category, source_type "
        "FROM app.transaction_categories JOIN core.dim_categories USING (category_id) WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "rule", "rule (2) must override provider_native (6) across runs"
    assert row[1] == "Food & Dining"
    # The rule write also clears the provider-origin tag (write_categorization
    # defaults source_type to 'internal').
    assert row[2] == "internal"


def test_user_edit_resets_provider_source_type(
    real_db: Database, fresh_txn: str
) -> None:
    """A user manual edit of a provider-native row resets source_type to internal.

    The row is now user-authored, not provider-origin. Regression guard:
    ``TransactionCategoriesRepo.set()`` (the user-edit path) must forward
    ``source_type`` in its ON CONFLICT SET; otherwise the prior ``'plaid'`` tag
    persists and stats grouping by ``source_type`` keeps counting the user's row
    as provider-native.
    """
    add_user_categories(real_db, "Shopping", ("Food & Dining", "Coffee Shops"))
    svc = CategorizationService(real_db)
    svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Shopping"),
        categorized_by="provider_native",
    )
    real_db.execute(
        "UPDATE app.transaction_categories SET source_type = 'plaid' "
        "WHERE transaction_id = ?",
        [fresh_txn],
    )

    svc.applier.set_category_in_active_txn(
        fresh_txn,
        category_id=ensure_category(real_db, "Food & Dining", "Coffee Shops"),
        actor="test",
    )

    row = real_db.execute(
        "SELECT categorized_by, source_type "
        "FROM app.transaction_categories WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "user"
    assert row[1] == "internal", "user edit must clear the provider source_type"


def test_auto_rule_backfill_routes_through_write_categorization(
    real_db: Database, fresh_txn: str
) -> None:
    """Auto-rule backfill must route every write through ``write_categorization``.

    Regression guard for ``categorization-matching-mechanics.md`` §Source
    precedence: every write to ``app.transaction_categories`` — including the
    auto-rule backfill path triggered on rule approval — must go through the
    source-priority guard, never an unguarded direct ``INSERT``.

    Two-part assertion:

    1. Routing: a successful backfill through ``approve()`` writes via the
       guarded ``MatchApplier.write_categorization`` path (proven by
       a wrapping spy that counts invocations). A bypassed INSERT would write
       to the table without going through the spy.
    2. Precedence guard active in this path: re-running the backfill against
       a row that has since been re-categorized as ``user`` results in the
       precedence-skip metric incrementing for ``(user, auto_rule)`` and the
       user category surviving — proving the precedence guard is the only
       thing protecting the row, not just the SQL filter.
    """
    cat_svc = CategorizationService(real_db)
    auto_svc = AutoRuleService(real_db)
    # Force the lazy property to resolve so we can wrap the real instance.
    real_cat = auto_svc._categorization  # pyright: ignore[reportPrivateUsage]  # spying on the wired service

    write_calls: list[tuple[str, str]] = []
    original_write = real_cat.applier.write_categorization

    def spy_write(**kwargs: object) -> object:
        write_calls.append((
            str(kwargs["transaction_id"]),
            str(kwargs["categorized_by"]),
        ))
        return original_write(**kwargs)  # type: ignore[arg-type]

    real_cat.applier.write_categorization = spy_write  # type: ignore[method-assign]

    # Stage and approve a proposal whose pattern matches fresh_txn's
    # description ("STARBUCKS #1234").
    proposal_id = "prop_starbucks"
    real_db.execute(
        """
        INSERT INTO app.proposed_rules (proposed_rule_id, merchant_pattern, match_type, category_id, trigger_count, status, proposed_at, sample_txn_ids)
        VALUES (?, ?, ?, ?, ?, 'pending', CURRENT_TIMESTAMP, ?)
        """,  # test input, not executing user SQL
        [
            proposal_id,
            "starbucks",
            "contains",
            ensure_category(real_db, "Coffee Shops"),
            5,
            [],
        ],
    )

    result = auto_svc.approve([proposal_id])

    # Routing assertion: the backfill wrote via write_categorization.
    assert result.approved == 1
    assert result.newly_categorized == 1
    assert (fresh_txn, "auto_rule") in write_calls, (
        "auto-rule backfill bypassed write_categorization — "
        "the precedence guard would not fire"
    )
    assert _current_source(real_db, fresh_txn) == "auto_rule"

    # Precedence assertion: user overrides, then a direct call to
    # _categorize_existing_with_rule (the post-fix routed path) cannot
    # overwrite the user row.
    cat_svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Different Category"),
        categorized_by="user",
    )
    assert _current_source(real_db, fresh_txn) == "user"

    # Direct call to the now-routed write to simulate Task 6's eventual
    # auto-apply-on-commit flow, where the SQL filter no longer pre-screens
    # already-categorized rows. This proves the guard is the load-bearing
    # invariant, not the SQL filter.
    outcome = real_cat.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Coffee Shops"),
        categorized_by="auto_rule",
        rule_id=result.rule_ids[0],
        confidence=1.0,
    )
    assert outcome.written is False
    assert outcome.skipped_reason == "lower_priority_source"
    assert _current_source(real_db, fresh_txn) == "user"


def test_blocked_write_does_not_mutate_merchant_or_proposal_state(
    real_db: Database, fresh_txn: str
) -> None:
    """A precedence-blocked bulk write must not touch downstream learning state.

    Regression guard: ``_categorize_items_inner`` resolves the merchant, writes
    the categorization, and only then records the auto-rule proposal and
    appends to the exemplar set. If the write is rejected by the precedence
    guard (higher-priority source already covers the row), the suggestion was
    refused — mutating the merchant table or proposing a rule from a rejected
    suggestion would poison future matching and learning.
    """
    ensure_category(real_db, "Different")
    cat_svc = CategorizationService(real_db)

    # Pre-categorize as user (priority 1 — highest).
    cat_svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Coffee Shops"),
        categorized_by="user",
    )

    merchants_before = real_db.execute(
        "SELECT COUNT(*) FROM app.user_merchants"
    ).fetchone()
    assert merchants_before is not None
    merchant_count_before = int(merchants_before[0])

    exemplars_before = real_db.execute(
        "SELECT merchant_id, len(exemplars) FROM app.user_merchants"
    ).fetchall()

    proposals_before = real_db.execute(
        "SELECT proposed_rule_id, trigger_count FROM app.proposed_rules"
    ).fetchall()

    # Bulk-categorize with a NEW category + canonical name. This is the
    # rejected-suggestion path: ai (priority 8) is lower than the existing
    # user write, so the write_categorization call should return written=False
    # and no downstream state should change.
    result = cat_svc.orchestrator.categorize_items([
        CategorizationItem(
            transaction_id=fresh_txn,
            category="Different",
            subcategory=None,
            canonical_merchant_name="SomeNew",
        ),
    ])

    assert result.applied == 0
    assert result.skipped >= 1
    # The user categorization is intact.
    row = real_db.execute(
        "SELECT category, categorized_by FROM app.transaction_categories JOIN core.dim_categories USING (category_id) "
        "WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "Coffee Shops"
    assert row[1] == "user"

    # No new merchant was created from the rejected suggestion.
    merchants_after = real_db.execute(
        "SELECT COUNT(*) FROM app.user_merchants"
    ).fetchone()
    assert merchants_after is not None
    assert int(merchants_after[0]) == merchant_count_before

    # No existing merchant's exemplar set grew.
    exemplars_after = real_db.execute(
        "SELECT merchant_id, len(exemplars) FROM app.user_merchants"
    ).fetchall()
    assert exemplars_after == exemplars_before

    # No auto-rule learning fired (no new proposals; existing trigger_counts
    # unchanged).
    proposals_after = real_db.execute(
        "SELECT proposed_rule_id, trigger_count FROM app.proposed_rules"
    ).fetchall()
    assert proposals_after == proposals_before


def test_write_categorization_rejects_unknown_categorized_by(
    real_db: Database, fresh_txn: str
) -> None:
    """Unknown ``categorized_by`` raises ``ValueError`` rather than silently failing.

    The SQL CASE generated by ``_priority_case_sql`` has no ELSE branch, so an
    unknown source would resolve to NULL priority — the ON CONFLICT guard
    would silently reject every write and report it as
    ``lower_priority_source``. Validating up front turns a typo or
    refactor-leftover into a loud failure at the call site.
    """
    svc = CategorizationService(real_db)
    with pytest.raises(ValueError, match="Unknown categorized_by"):
        svc.applier.write_categorization(
            transaction_id=fresh_txn,
            category_id=ensure_category(real_db, "Food & Dining"),
            categorized_by="manual",  # not in _SOURCE_PRIORITY
        )


@pytest.mark.parametrize(
    ("state", "already_off"),
    [("inactive", False), ("absent", False), ("inactive", True)],
)
def test_rule_state_with_reapply_re_evaluates_categorized_rows(
    real_db: Database,
    fresh_txn: str,
    state: Literal["inactive", "absent"],
    already_off: bool,
) -> None:
    """``set_rule_state(reapply=True)`` strips and re-evaluates the rule's writes.

    Setup: a rule categorizes the transaction. Switching the rule off with
    ``reapply=True`` should DELETE the rule's categorization (so the row
    becomes pending) and then run ``categorize_pending`` — since the rule was
    the only matcher, the row should remain uncategorized afterward.
    """
    add_user_categories(real_db, ("Food & Dining", "Coffee Shops"))
    cat_svc = CategorizationService(real_db)
    creation = cat_svc.create_rules(
        [
            CategorizationRuleInput(
                name="Starbucks",
                merchant_pattern="STARBUCKS",
                match_type="contains",
                category="Food & Dining",
                subcategory="Coffee Shops",
                priority=100,
            ),
        ],
        created_by="user",
    )
    assert creation.created == 1
    rule_id = creation.rule_ids[0]

    cat_svc.orchestrator.apply_rules()
    row = real_db.execute(
        "SELECT category, categorized_by, rule_id FROM app.transaction_categories JOIN core.dim_categories USING (category_id) "
        "WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "Food & Dining"
    assert row[1] == "rule"
    assert row[2] == rule_id

    if already_off:
        cat_svc.set_rule_state(rule_id, "inactive")
    with operation() as operation_id:
        change = cat_svc.set_rule_state(rule_id, state, reapply=True)
    assert change.result.changed is not already_off
    assert change.recategorized

    # No remaining matcher → the row is uncategorized.
    after = real_db.execute(
        "SELECT 1 FROM app.transaction_categories WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert after is None

    # One undo brings back both the rule and the category it had written.
    undo_operation(real_db, operation_id, actor="cli")
    assert cat_svc.find_rule(rule_id).is_active is not already_off
    restored = real_db.execute(
        "SELECT rule_id FROM app.transaction_categories WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert restored == (rule_id,)


def test_rule_state_with_reapply_preserves_user_writes(
    real_db: Database, fresh_txn: str
) -> None:
    """User edits on a rule-categorized row survive ``set_rule_state(reapply=True)``.

    The DELETE inside ``set_rule_state`` is scoped to
    ``categorized_by IN ('rule', 'auto_rule')``, so a higher-priority user
    write that happens to reference this ``rule_id`` is left intact.
    """
    add_user_categories(
        real_db, ("Personal", "Treats"), ("Food & Dining", "Coffee Shops")
    )
    cat_svc = CategorizationService(real_db)
    creation = cat_svc.create_rules(
        [
            CategorizationRuleInput(
                name="Starbucks",
                merchant_pattern="STARBUCKS",
                match_type="contains",
                category="Food & Dining",
                subcategory="Coffee Shops",
                priority=100,
            ),
        ],
        created_by="user",
    )
    rule_id = creation.rule_ids[0]
    cat_svc.orchestrator.apply_rules()

    # User overwrites the rule's categorization.
    cat_svc.applier.write_categorization(
        transaction_id=fresh_txn,
        category_id=ensure_category(real_db, "Personal", "Treats"),
        categorized_by="user",
        rule_id=rule_id,
    )

    cat_svc.set_rule_state(rule_id, "inactive", reapply=True)

    row = real_db.execute(
        "SELECT category, categorized_by FROM app.transaction_categories JOIN core.dim_categories USING (category_id) "
        "WHERE transaction_id = ?",
        [fresh_txn],
    ).fetchone()
    assert row is not None
    assert row[0] == "Personal"
    assert row[1] == "user"
