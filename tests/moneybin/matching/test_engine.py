"""Tests for TransactionMatcher orchestrator."""

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from moneybin.config import MatchingSettings
from moneybin.database import Database
from moneybin.matching.engine import MatchResult, TransactionMatcher
from moneybin.matching.persistence import (
    get_pending_matches,
)
from moneybin.matching.scoring import CandidatePair
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from tests.moneybin.db_helpers import active_match_decisions
from tests.moneybin.matching.conftest import create_matcher_tables as _create_test_table
from tests.moneybin.matching.conftest import insert_matcher_row as _insert


def _make_pair(confidence: float, *, agree: bool = False) -> CandidatePair:
    """Build a scored pair. ``agree`` is the description-agreement signal.

    Defaults to False because that is the case a silent merge must never
    survive; every test asserting an auto-merge has to opt in explicitly.
    """
    return CandidatePair(
        source_transaction_id_a="a",
        source_type_a="csv",
        source_origin_a="chase",
        source_transaction_id_b="b",
        source_type_b="ofx",
        source_origin_b="chase",
        account_id="acct1",
        date_distance_days=0,
        description_similarity=confidence,
        confidence_score=confidence,
        description_a="",
        description_b="",
        descriptions_agree=agree,
    )


def _matcher_with_settings(**kwargs: object) -> TransactionMatcher:
    settings = MatchingSettings(**kwargs)  # type: ignore[arg-type]
    return TransactionMatcher(MagicMock(), settings)


class TestClassifyPair:
    """Unit tests for _classify_pair — no DB required."""

    def test_high_confidence_returns_accepted_for_2b(self) -> None:
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        pair = _make_pair(0.95, agree=True)
        assert matcher._classify_pair(pair, "2b") == ("accepted", "auto")  # pyright: ignore[reportPrivateUsage]

    def test_high_confidence_returns_accepted_for_3(self) -> None:
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        pair = _make_pair(0.95, agree=True)
        assert matcher._classify_pair(pair, "3") == ("accepted", "auto")  # pyright: ignore[reportPrivateUsage]

    def test_a_high_score_without_agreement_is_reviewed_not_merged(self) -> None:
        """Score alone never earns a silent merge — only agreement does.

        The weighted formula peaks at ``date_distance_days=0``, where its date
        term is 1.0, so a *disagreeing* pair landing on the same day clears the
        auto-merge threshold on closeness alone: two distinct transactions at
        one merchant differing only in a trailing reference number score ~0.97.
        Merging those deletes a real transaction with no review entry, which is
        the hardest failure to notice and undo (design-principles.md), so
        agreement is checked here rather than left to the formula.
        """
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        pair = _make_pair(0.97, agree=False)
        assert matcher._classify_pair(pair, "3") == ("pending", "auto")  # pyright: ignore[reportPrivateUsage]

    def test_a_high_score_without_agreement_is_dropped_within_source(self) -> None:
        """Tier 2b has no review queue, so a disagreeing pair is simply not merged.

        Both rows stay in the ledger. That is a double-count — visible in any
        total, and correctable — where the alternative is deleting one of two
        genuinely distinct transactions with nothing recorded anywhere. Within
        one source the rendering is consistent, so two rows written differently
        are two transactions; this is the same premise the agreement floor is
        withheld from Tier 2b for (``scoring.py``), enforced at the decision.
        """
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        pair = _make_pair(0.97, agree=False)
        assert matcher._classify_pair(pair, "2b") is None  # pyright: ignore[reportPrivateUsage]

    def test_tier3_above_review_threshold_returns_pending(self) -> None:
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        assert matcher._classify_pair(_make_pair(0.80), "3") == ("pending", "auto")  # pyright: ignore[reportPrivateUsage]

    def test_tier2b_above_review_threshold_returns_none(self) -> None:
        # Same confidence range as pending case, but tier 2b has no review bucket.
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        assert matcher._classify_pair(_make_pair(0.80), "2b") is None  # pyright: ignore[reportPrivateUsage]

    def test_low_confidence_within_source_pair_is_dropped(self) -> None:
        """Within-source has no review band, so a weak pair is simply not a match."""
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        result = matcher._classify_pair(_make_pair(0.50), "2b")  # type: ignore[arg-type]  # pyright: ignore[reportPrivateUsage]
        assert result is None

    def test_low_confidence_cross_source_pair_is_still_reviewed(self) -> None:
        """No cross-source pair is ever dropped for being weak — only for losing assignment.

        Scored well below both thresholds, this pair still cleared same-account,
        exact-amount, in-window blocking and won its 1:1 assignment. Dropping it
        would silently leave a duplicate in the ledger, so it goes to review.
        """
        matcher = _matcher_with_settings(
            high_confidence_threshold=0.90, review_threshold=0.70
        )
        result = matcher._classify_pair(_make_pair(0.50), "3")  # type: ignore[arg-type]  # pyright: ignore[reportPrivateUsage]
        assert result == ("pending", "auto")


class TestRunTierAssignment:
    """An edge that cannot be persisted must not consume assignment."""

    @staticmethod
    def _within_source_pair(
        other_id: str, confidence: float, *, agree: bool
    ) -> CandidatePair:
        """One row of `file1.csv` against one row of `file2.csv`, same source."""
        return CandidatePair(
            source_transaction_id_a="x",
            source_type_a="csv",
            source_origin_a="chase",
            source_transaction_id_b=other_id,
            source_type_b="csv",
            source_origin_b="chase",
            account_id="acct1",
            date_distance_days=0,
            description_similarity=confidence,
            confidence_score=confidence,
            description_a="",
            description_b="",
            descriptions_agree=agree,
            source_file_a="file1.csv",
            source_file_b="file2.csv",
        )

    def test_a_disagreeing_edge_does_not_suppress_an_agreeing_one(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The mergeable pair wins assignment even when a doomed pair scores higher.

        `assign_components` orders by score alone, and the cardinality guard lets
        one row claim only one partner per physical source. So a higher-scoring
        pair whose descriptions disagree would union the component first, push the
        lower-scoring *agreeing* pair out on the guard, and then be dropped itself
        by the agreement gate — leaving the real duplicate unmatched and counted
        twice. Both rows survive in the ledger, which is silent: nothing is written
        and Tier 2b has no review queue to notice the gap.

        x/z is the true duplicate here. x/y outscores it by 0.01 and cannot merge.
        """
        matcher = TransactionMatcher(
            db, MatchingSettings(high_confidence_threshold=0.95, review_threshold=0.70)
        )
        doomed = self._within_source_pair("y", 0.97, agree=False)
        mergeable = self._within_source_pair("z", 0.96, agree=True)
        monkeypatch.setattr(
            "moneybin.matching.engine.get_candidates_within_source",
            MagicMock(return_value=[doomed, mergeable]),
        )
        result = MatchResult()

        matcher._run_tier(  # pyright: ignore[reportPrivateUsage]
            tier="2b",
            rejected_pairs=[],
            seed_edges=[],
            result=result,
        )

        assert result.auto_merged == 1
        matches = active_match_decisions(db, match_type="dedup")
        assert [m["source_transaction_id_b"] for m in matches] == ["z"]


class TestFetchActiveDedupDecisions:
    """Equivalence check: _fetch_active_dedup_decisions covers pre-seeded and newly-created matches."""

    def test_returns_pre_seeded_and_new_matches(self, db: Database) -> None:
        """Verify _fetch_active_dedup_decisions covers pre-seeded and newly-created matches.

        Pre-seeds two dedup decisions, runs the matcher on a fresh pair, then
        asserts both active_edges and secondary_ids include all three pairs.
        """
        _create_test_table(db)

        # Pre-seed two accepted dedup decisions before any run.
        now = datetime.now(tz=UTC).isoformat()
        db.execute(
            """
            INSERT INTO app.match_decisions
            (match_id, source_transaction_id_a, source_type_a, source_origin_a,
             source_transaction_id_b, source_type_b, source_origin_b,
             account_id, confidence_score, match_signals, match_type, match_tier,
             match_status, decided_by, decided_at)
            VALUES
            ('seed000001', 'csv_pre1', 'csv', 'bank',
             'ofx_pre1', 'ofx', 'bank',
             'acct1', 0.99, '{}', 'dedup', '3', 'accepted', 'auto', ?),
            ('seed000002', 'csv_pre2', 'csv', 'bank',
             'ofx_pre2', 'ofx', 'bank',
             'acct1', 0.99, '{}', 'dedup', '3', 'accepted', 'auto', ?)
            """,
            [now, now],
        )  # test fixture data, not user input

        # Insert a fresh pair that the matcher will create a new decision for.
        _insert(
            db, "csv_new", "acct1", "2026-03-15", "-42.50", "STARBUCKS", "csv", "chase"
        )
        _insert(
            db,
            "ofx_new",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "ofx",
            "chase_ofx",
        )

        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged >= 1  # the fresh pair was matched

        # Now call _fetch_active_dedup_decisions directly and verify both sets.
        decisions = matcher._fetch_active_dedup_decisions()  # pyright: ignore[reportPrivateUsage]

        # active_edges must include one full-triple edge per pair (pre-seeded + new).
        # Each side is (source_type, source_transaction_id, account_id).
        assert (
            ("csv", "csv_pre1", "acct1"),
            ("ofx", "ofx_pre1", "acct1"),
        ) in decisions.active_edges
        assert (
            ("csv", "csv_pre2", "acct1"),
            ("ofx", "ofx_pre2", "acct1"),
        ) in decisions.active_edges
        # The new pair is persisted (source_type,source_transaction_id) ordered by
        # the candidate query's (source_type, source_origin, source_transaction_id)
        # tuple comparison: 'csv' < 'ofx', so csv is side a.
        assert (
            ("csv", "csv_new", "acct1"),
            ("ofx", "ofx_new", "acct1"),
        ) in decisions.active_edges

        # secondary_ids: ofx is higher-priority than csv per default source_priority (RD-1),
        # so the csv side of each pair is the secondary (excluded from transfers).
        assert ("csv_pre1", "csv", "acct1") in decisions.secondary_ids
        assert ("csv_pre2", "csv", "acct1") in decisions.secondary_ids
        assert ("csv_new", "csv", "acct1") in decisions.secondary_ids

    def test_secondary_ids_excludes_all_non_primary_members(self, db: Database) -> None:
        """Component-based exclusion must exclude ALL non-primary members.

        Topology that exposes the pairwise bug
        ----------------------------------------
        Three copies of one transaction in acct1:
          manual (priority index 0 — highest)
          parquet (priority index 6)
          ofx     (priority index 8 — lowest)

        Stored edges: manual–ofx and parquet–ofx  (a "V" shape, both pointing to ofx)

        Pairwise analysis (old logic):
          edge manual(0)–ofx(8):   pri_a(0) <= pri_b(8) → exclude ofx      ✓
          edge parquet(6)–ofx(8):  pri_a(6) <= pri_b(8) → exclude ofx      (already in secondary)
          Result: secondary = {ofx}.  parquet NOT excluded — BUG.
          parquet is non-primary (manual is primary) but pairwise misses it
          because parquet is the HIGHER-priority side of its own edge.

        Component-based analysis (correct):
          components = {{manual, parquet, ofx}}
          primary = min priority_index member = manual
          secondary = {parquet, ofx}  ← all non-primary members excluded
        """
        _create_test_table(db)

        now = datetime.now(tz=UTC).isoformat()
        db.execute(
            """
            INSERT INTO app.match_decisions
            (match_id, source_transaction_id_a, source_type_a, source_origin_a,
             source_transaction_id_b, source_type_b, source_origin_b,
             account_id, confidence_score, match_signals, match_type, match_tier,
             match_status, decided_by, decided_at)
            VALUES
            ('nway000001', 'man_x', 'manual', 'bank',
             'ofx_x', 'ofx', 'bank',
             'acct1', 0.99, '{}', 'dedup', '3', 'accepted', 'auto', ?),
            ('nway000002', 'parq_x', 'parquet', 'bank',
             'ofx_x', 'ofx', 'bank',
             'acct1', 0.99, '{}', 'dedup', '3', 'accepted', 'auto', ?)
            """,
            [now, now],
        )  # test fixture data, not user input

        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        decisions = matcher._fetch_active_dedup_decisions()  # pyright: ignore[reportPrivateUsage]
        secondary = decisions.secondary_ids

        # manual is primary (priority index 0 = highest): must NOT be excluded
        assert ("man_x", "manual", "acct1") not in secondary, (
            "manual is primary (highest priority) and must remain eligible for transfers"
        )
        # parquet (priority index 6) is non-primary: must be excluded
        assert ("parq_x", "parquet", "acct1") in secondary, (
            "parquet is non-primary — pairwise missed it because parquet is the "
            "higher-priority side of the parquet–ofx edge, but component-based "
            "exclusion must still exclude it"
        )
        # ofx (priority index 8) is non-primary: must be excluded
        assert ("ofx_x", "ofx", "acct1") in secondary, (
            "ofx is non-primary and must be excluded"
        )


class TestTransactionMatcher:
    """Tests for the TransactionMatcher orchestrator."""

    def test_no_data_no_matches(self, db: Database) -> None:
        _create_test_table(db)
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert isinstance(result, MatchResult)
        assert result.auto_merged == 0
        assert result.pending_review == 0

    def test_cross_source_auto_merge(self, db: Database) -> None:
        _create_test_table(db)
        _insert(
            db,
            "csv_a",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS #1234",
            "csv",
            "chase",
        )
        _insert(
            db,
            "ofx_b",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS 1234",
            "ofx",
            "chase_ofx",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged == 1
        assert result.pending_review == 0

    def test_low_confidence_goes_to_review(self, db: Database) -> None:
        _create_test_table(db)
        _insert(
            db,
            "csv_a",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS COFFEE",
            "csv",
            "chase",
        )
        _insert(
            db,
            "ofx_b",
            "acct1",
            "2026-03-17",
            "-42.50",
            "SB CAFE NYC",
            "ofx",
            "chase_ofx",
        )
        settings = MatchingSettings(
            high_confidence_threshold=0.95, review_threshold=0.10
        )
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        # Same amount, date within window, low description similarity + date offset
        # → confidence below auto-merge (0.95) but above review threshold (0.10)
        assert result.pending_review >= 1
        assert result.auto_merged == 0

    def test_rejected_pairs_not_reproposed(self, db: Database) -> None:
        _create_test_table(db)
        _insert(
            db, "csv_a", "acct1", "2026-03-15", "-42.50", "STARBUCKS", "csv", "chase"
        )
        _insert(
            db,
            "ofx_b",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "ofx",
            "chase_ofx",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")

        # First run: auto-merge
        result1 = matcher.run()
        assert result1.auto_merged == 1

        # Undo and reject
        matches = active_match_decisions(db, match_type="dedup")
        repo = MatchDecisionsRepo(db)
        repo.reverse(matches[0]["match_id"], reversed_by="user", actor="cli")
        repo.update_status(
            matches[0]["match_id"], status="rejected", decided_by="user", actor="cli"
        )

        # Second run: should not re-propose
        result2 = matcher.run()
        assert result2.auto_merged == 0
        assert result2.pending_review == 0

    def test_match_result_summary(self) -> None:
        result = MatchResult(auto_merged=5, pending_review=2)
        assert "5 auto-merged" in result.summary()
        assert "2 pending review" in result.summary()


def _active_dedup_edges(
    db: Database,
) -> list[tuple[tuple[str, str, str], tuple[str, str, str]]]:
    """Read active/pending dedup edges from app.match_decisions as node-key pairs.

    Each node is the full (source_type, source_transaction_id, account_id) triple
    — the same identity assign_components and the prep fold key on.
    """
    rows = db.execute(
        """
        SELECT source_type_a, source_transaction_id_a,
               source_type_b, source_transaction_id_b,
               account_id
        FROM app.match_decisions
        WHERE match_status IN ('accepted', 'pending')
          AND reversed_at IS NULL
          AND match_type = 'dedup'
        """
    ).fetchall()
    edges: list[tuple[tuple[str, str, str], tuple[str, str, str]]] = []
    for st_a, stid_a, st_b, stid_b, acct in rows:
        edges.append(((st_a, stid_a, acct), (st_b, stid_b, acct)))
    return edges


def _component_count(
    edges: list[tuple[tuple[str, str, str], tuple[str, str, str]]],
) -> int:
    """Count connected components formed by the given edges (union-find)."""
    parent: dict[tuple[str, str, str], tuple[str, str, str]] = {}

    def find(x: tuple[str, str, str]) -> tuple[str, str, str]:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    for a, b in edges:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb
    roots = {find(n) for edge in edges for n in edge}
    return len(roots)


def _node_count(
    edges: list[tuple[tuple[str, str, str], tuple[str, str, str]]],
) -> int:
    """Count distinct nodes touched by the given edges."""
    nodes: set[tuple[str, str, str]] = set()
    for a, b in edges:
        nodes.add(a)
        nodes.add(b)
    return len(nodes)


class TestNWayDedup:
    """Tests for N-way (3+ copy) dedup forming a single component."""

    def test_three_copies_form_one_component(self, db: Database) -> None:
        """Three identical copies of one transaction must form ONE component.

        Fixture: same account, amount, date, and description across three rows —
        two csv (same source_type/source_origin, different source_file → a Tier-2b
        within-source pair) and one ofx (→ Tier-3 cross-source).

        Confidence math (date_window_days=3): identical dates → date_distance=0 →
        date_score=1.0; identical descriptions → jaro_winkler=1.0 → desc_sim=1.0;
        confidence = 0.40*1.0 + 0.60*1.0 = 1.0 for every pair. 1.0 >= 0.95
        (high_confidence_threshold) so every kept edge auto-merges as 'accepted'.

        Candidate pairs: Tier 2b → (csv_1, csv_2); Tier 3 → (csv_1, ofx_1),
        (csv_2, ofx_1). Union-find over 3 nodes keeps N-1 = 2 edges:
        Tier 2b adds (csv_1, csv_2); Tier 3 adds exactly one csv↔ofx edge (the
        second is already within the merged component). Expected: 2 edges,
        1 component, 3 nodes — before this stage only 1 edge was written and the
        ofx row was excluded entirely (1 component, 2 nodes).
        """
        _create_test_table(db)
        _insert(
            db,
            "csv_1",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "csv",
            "bank",
            sfile="a.csv",
        )
        _insert(
            db,
            "csv_2",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "csv",
            "bank",
            sfile="b.csv",
        )
        _insert(
            db,
            "ofx_1",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "ofx",
            "bank",
            sfile="x.ofx",
        )

        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        matcher.run()

        edges = _active_dedup_edges(db)
        assert _node_count(edges) == 3, (
            f"Expected all three copies covered by edges, got nodes from {edges}"
        )
        assert _component_count(edges) == 1, (
            f"Expected one connected component, got {edges}"
        )

    def test_cross_run_attachment(self, db: Database) -> None:
        """A copy imported in a later run attaches to the existing component.

        First run sees only the two csv copies → one accepted Tier-2b edge
        (csv_1, csv_2). The ofx copy is then inserted and the matcher re-runs;
        the seed_edges carry the prior edge, so Tier 3 attaches ofx_1 to the
        existing {csv_1, csv_2} component with a single new edge rather than
        forming a separate edge-less row. Expected after second run: 2 edges,
        1 component, 3 nodes.
        """
        _create_test_table(db)
        _insert(
            db,
            "csv_1",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "csv",
            "bank",
            sfile="a.csv",
        )
        _insert(
            db,
            "csv_2",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "csv",
            "bank",
            sfile="b.csv",
        )

        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        matcher.run()

        first_edges = _active_dedup_edges(db)
        assert _node_count(first_edges) == 2
        assert _component_count(first_edges) == 1

        # Now import the third copy and re-run.
        _insert(
            db,
            "ofx_1",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS",
            "ofx",
            "bank",
            sfile="x.ofx",
        )
        matcher.run()

        edges = _active_dedup_edges(db)
        assert _node_count(edges) == 3, (
            f"Expected ofx copy to attach to the existing component, got {edges}"
        )
        assert _component_count(edges) == 1, (
            f"Expected one connected component after attachment, got {edges}"
        )


class TestCrossSourceAgreementGate:
    """Cross-source dedup gates on description agreement, not on the date gap.

    Blocking has already required the same account, an exact amount, and a date
    inside the window, and the pair has won its 1:1 assignment. That is enough
    evidence to *ask* about every surviving pair, and enough to *act* silently
    only on the ones whose descriptions agree.

    Supersedes the exact-key rule (Brandon, 2026-06-13), which auto-merged any
    same-day pair regardless of description. Measured on live data, the same-day
    band held the weakest-evidence pairs in the set — including amount collisions
    between genuinely different merchants — so the date turned out to be the wrong
    thing to trust.
    """

    def test_divergent_descriptions_are_reviewed_not_merged_or_dropped(
        self, db: Database
    ) -> None:
        """A generic OFX string against a full CSV one is a question, not an answer.

        Same account, amount, and day, but the descriptions share nothing, so this
        could be one transaction rendered two ways or two different transactions
        that collided on amount. Both silent outcomes are wrong here: merging can
        destroy a real transaction, and dropping leaves a duplicate in the ledger
        that nobody is ever told about. It has to surface.
        """
        _create_test_table(db)
        _insert(
            db,
            "csv_a",
            "acct1",
            "2026-03-15",
            "-42.50",
            "AMAZON MARKETPLACE PURCHASE SEATTLE WA",
            "csv",
            "chase",
            sfile="march.csv",
        )
        _insert(
            db,
            "ofx_b",
            "acct1",
            "2026-03-15",
            "-42.50",
            "ACH DEBIT",
            "ofx",
            "chase_ofx",
            sfile="march.ofx",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged == 0, "divergent descriptions must not merge silently"
        assert result.pending_review == 1, "nor may the pair vanish without a question"

        matches = get_pending_matches(db, match_type="dedup")
        assert len(matches) == 1
        assert (
            float(matches[0]["confidence_score"]) < settings.high_confidence_threshold
        )

    def test_auto_merge_records_the_agreement_that_justified_it(
        self, db: Database
    ) -> None:
        """A silent merge has to leave behind the evidence it acted on.

        Auto-merge is the one path with no human in it, so the decision record is
        the only place its reasoning survives. Storing the agreement signal means
        a later reviewer can tell an agreement-driven merge from a coincidence
        without re-deriving it from two strings that may since have changed.
        """
        _create_test_table(db)
        _insert(
            db,
            "csv_a",
            "acct1",
            "2026-03-15",
            "-42.50",
            "STARBUCKS STORE 1234 NEW YORK NY",
            "csv",
            "chase",
            sfile="march.csv",
        )
        _insert(
            db,
            "ofx_b",
            "acct1",
            "2026-03-17",
            "-42.50",
            "STARBUCKS STORE",
            "ofx",
            "chase_ofx",
            sfile="march.ofx",
        )
        matcher = TransactionMatcher(db, MatchingSettings(), table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged == 1

        matches = active_match_decisions(db, match_type="dedup")
        assert len(matches) == 1
        signals = matches[0]["match_signals"]
        if isinstance(signals, str):
            signals = json.loads(signals)
        assert signals["descriptions_agree"] is True

    def test_two_distinct_same_key_txns_stay_separate(self, db: Database) -> None:
        """Negative/precision: two genuinely-distinct $5 charges, same account/day.

        Each is exported by both formats (4 rows). The exact-key path must pair
        1:1 — T1↔T1 and T2↔T2 — yielding TWO components (source_count=2 each),
        never collapsing all four into one (which would silently delete a real $5
        charge). The two ofx rows share one file and the two csv rows share one
        file, so the cardinality guard blocks the cross "bridge" edges.
        """
        _create_test_table(db)
        for stid, desc, stype, sfile in [
            ("ofx_T1", "MERCHANT ALPHA", "ofx", "stmt.ofx"),
            ("ofx_T2", "MERCHANT BETA", "ofx", "stmt.ofx"),
            ("csv_T1", "MERCHANT ALPHA", "csv", "stmt.csv"),
            ("csv_T2", "MERCHANT BETA", "csv", "stmt.csv"),
        ]:
            _insert(
                db, stid, "acct1", "2026-03-15", "-5.00", desc, stype, "chase", sfile
            )

        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        matcher.run()

        edges = _active_dedup_edges(db)
        assert _node_count(edges) == 4, f"all four rows should be matched, got {edges}"
        assert _component_count(edges) == 2, (
            f"two distinct txns must stay two components, not collapse, got {edges}"
        )


class TestTransferDetection:
    """Tests for Tier 4 transfer detection."""

    def test_transfer_pair_goes_to_review(self, db: Database) -> None:
        _create_test_table(db)
        _insert(
            db,
            "csv_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "ONLINE TRANSFER TO SAV",
            "csv",
            "chase",
        )
        _insert(
            db,
            "csv_sav1",
            "savings",
            "2026-03-15",
            "500.00",
            "TRANSFER FROM CHK",
            "csv",
            "chase",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.pending_transfers >= 1
        assert result.auto_merged == 0

    def test_no_auto_merge_for_transfers(self, db: Database) -> None:
        """Transfers are always-review in v1, even with perfect scores."""
        _create_test_table(db)
        _insert(
            db,
            "csv_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "TRANSFER TO SAV",
            "csv",
            "chase",
        )
        _insert(
            db,
            "csv_sav1",
            "savings",
            "2026-03-15",
            "500.00",
            "TRANSFER FROM CHK",
            "csv",
            "chase",
        )
        settings = MatchingSettings(transfer_review_threshold=0.0)
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged == 0
        assert result.pending_transfers >= 1

    def test_dedup_then_transfer_sequencing(self, db: Database) -> None:
        """Dedup runs first; deduped transactions then match as transfers."""
        _create_test_table(db)
        _insert(
            db,
            "csv_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "ONLINE TRANSFER TO SAV",
            "csv",
            "chase",
        )
        _insert(
            db,
            "ofx_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "ONLINE TRANSFER TO SAV",
            "ofx",
            "chase_ofx",
        )
        _insert(
            db,
            "csv_sav1",
            "savings",
            "2026-03-15",
            "500.00",
            "TRANSFER FROM CHK",
            "csv",
            "chase",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.auto_merged == 1
        assert result.pending_transfers >= 1

    def test_rejected_transfer_not_reproposed(self, db: Database) -> None:
        _create_test_table(db)
        _insert(
            db,
            "csv_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "TRANSFER",
            "csv",
            "chase",
        )
        _insert(
            db,
            "csv_sav1",
            "savings",
            "2026-03-15",
            "500.00",
            "TRANSFER",
            "csv",
            "chase",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")

        result1 = matcher.run()
        assert result1.pending_transfers >= 1

        pending = get_pending_matches(db, match_type="transfer")
        repo = MatchDecisionsRepo(db)
        for m in pending:
            repo.update_status(
                m["match_id"], status="rejected", decided_by="user", actor="cli"
            )

        result2 = matcher.run()
        assert result2.pending_transfers == 0

    def test_match_result_includes_transfers(self) -> None:
        result = MatchResult(auto_merged=3, pending_review=1, pending_transfers=2)
        summary = result.summary()
        assert "3 auto-merged" in summary
        assert "1 pending review" in summary
        assert "2 potential transfers" in summary

    def test_one_sided_transfer_no_match(self, db: Database) -> None:
        """Only one side imported — no transfer pair proposed."""
        _create_test_table(db)
        _insert(
            db,
            "csv_chk1",
            "checking",
            "2026-03-15",
            "-500.00",
            "TRANSFER",
            "csv",
            "chase",
        )
        settings = MatchingSettings()
        matcher = TransactionMatcher(db, settings, table="main._test_unioned")
        result = matcher.run()
        assert result.pending_transfers == 0


class TestRepeatedSourceRows:
    """Copies of one source row, told apart only by their source account key."""

    @staticmethod
    def _import_copy(db: Database, copy: int, *stids: str) -> None:
        for stid in stids:
            _insert(
                db,
                stid,
                "acct1",
                "2026-03-15",
                "-5.00",
                "COFFEE SHOP",
                "pdf",
                "document",
                f"copy{copy}.pdf",
                f"pdf_doc_{copy}",
            )

    @staticmethod
    def _edges(db: Database) -> list[tuple[str, str]]:
        return [
            (m["source_transaction_id_a"], m["source_transaction_id_b"])
            for m in active_match_decisions(db)
        ]

    def test_every_further_copy_shares_one_decision(self, db: Database) -> None:
        _create_test_table(db)
        matcher = TransactionMatcher(db, MatchingSettings(), table="main._test_unioned")
        for copy in (1, 2, 3):
            self._import_copy(db, copy, "pdf_a")
        assert matcher.run().auto_merged == 1

        self._import_copy(db, 4, "pdf_a")

        assert matcher.run().auto_merged == 0
        assert self._edges(db) == [("pdf_a", "pdf_a")]

    def test_identical_purchases_in_one_statement_stay_separate(
        self, db: Database
    ) -> None:
        """Two coffees, imported twice: two decisions, neither joining the coffees."""
        _create_test_table(db)
        for copy in (1, 2):
            self._import_copy(db, copy, "pdf_a", "pdf_b")

        TransactionMatcher(db, MatchingSettings(), table="main._test_unioned").run()

        assert sorted(self._edges(db)) == [("pdf_a", "pdf_a"), ("pdf_b", "pdf_b")]

    def test_a_repeat_still_matches_another_source(self, db: Database) -> None:
        _create_test_table(db)
        for copy in (1, 2):
            self._import_copy(db, copy, "pdf_a")
        _insert(
            db,
            "fitid_1",
            "acct1",
            "2026-03-15",
            "-5.00",
            "COFFEE SHOP",
            "ofx",
            "bank",
            "jan.ofx",
        )

        TransactionMatcher(db, MatchingSettings(), table="main._test_unioned").run()

        assert sorted(self._edges(db)) == [("fitid_1", "pdf_a"), ("pdf_a", "pdf_a")]

    def test_one_id_under_two_origins_is_not_a_repeat(self, db: Database) -> None:
        """Review looks sides up by id, so it could not tell these two apart."""
        _create_test_table(db)
        for origin in ("bank_a", "bank_b"):
            _insert(
                db,
                "FITID1",
                "acct1",
                "2026-03-15",
                "-5.00",
                "COFFEE SHOP",
                "ofx",
                origin,
                f"{origin}.ofx",
            )

        result = TransactionMatcher(
            db, MatchingSettings(), table="main._test_unioned"
        ).run()

        assert not result.has_matches
        assert not result.has_pending
