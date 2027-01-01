"""Tests for 1:1 greedy assignment."""

from dataclasses import replace
from decimal import Decimal

from moneybin.matching.assignment import (
    _claim_key,  # pyright: ignore[reportPrivateUsage]
    assign_components,
    assign_greedy,
    remerged_pairs,
)
from moneybin.matching.scoring import CandidatePair
from moneybin.matching.transfer import TransferCandidatePair


def _pair(stid_a: str, stid_b: str, score: float, acct: str = "acct1") -> CandidatePair:
    return CandidatePair(
        source_transaction_id_a=stid_a,
        source_type_a="csv",
        source_origin_a="c",
        source_transaction_id_b=stid_b,
        source_type_b="ofx",
        source_origin_b="c",
        account_id=acct,
        date_distance_days=0,
        description_similarity=score,
        confidence_score=score,
        description_a="",
        description_b="",
    )


def _transfer_pair(
    stid_a: str,
    acct_a: str,
    stid_b: str,
    acct_b: str,
    score: float,
) -> TransferCandidatePair:
    return TransferCandidatePair(
        source_transaction_id_a=stid_a,
        source_type_a="csv",
        source_origin_a="chase",
        account_id_a=acct_a,
        source_transaction_id_b=stid_b,
        source_type_b="csv",
        source_origin_b="chase",
        account_id_b=acct_b,
        amount=Decimal("100.00"),
        date_distance_days=0,
        description_a="TRANSFER",
        description_b="TRANSFER",
        date_distance_score=1.0,
        keyword_score=0.5,
        confidence_score=score,
    )


class TestClaimKey:
    """Tests for _claim_key Protocol discriminator."""

    def test_claim_key_dedup_pair_excludes_account(self) -> None:
        pair = _pair("csv_a", "ofx_b", 0.9)
        assert _claim_key(pair, "a") == "csv|csv_a"
        assert _claim_key(pair, "b") == "ofx|ofx_b"

    def test_claim_key_transfer_pair_includes_account(self) -> None:
        pair = _transfer_pair("chk_1", "acct_123", "sav_1", "acct_456", 0.9)
        assert _claim_key(pair, "a") == "csv|acct_123|chk_1"
        assert _claim_key(pair, "b") == "csv|acct_456|sav_1"

    def test_assign_greedy_transfer_prevents_double_claim(self) -> None:
        """Two transfer candidates share the same side-A slot; only the higher-scoring wins."""
        candidates = [
            _transfer_pair("chk_1", "checking", "sav_1", "savings", 0.90),
            _transfer_pair("chk_1", "checking", "sav_2", "savings", 0.70),
        ]
        assigned = assign_greedy(candidates)
        assert len(assigned) == 1
        assert assigned[0].source_transaction_id_b == "sav_1"


class TestAssignGreedy:
    """Tests for the assign_greedy function."""

    def test_no_candidates(self) -> None:
        assert assign_greedy([]) == []

    def test_single_pair(self) -> None:
        pairs = [_pair("a", "b", 0.95)]
        result = assign_greedy(pairs)
        assert len(result) == 1
        assert result[0].source_transaction_id_a == "a"

    def test_picks_highest_score_first(self) -> None:
        pairs = [
            _pair("a", "b", 0.90),
            _pair("a", "c", 0.95),  # Higher score
        ]
        result = assign_greedy(pairs)
        # a-c wins because higher score; a-b dropped because a is claimed
        assert len(result) == 1
        assert result[0].source_transaction_id_b == "c"

    def test_non_overlapping_pairs_both_selected(self) -> None:
        pairs = [
            _pair("a", "b", 0.95),
            _pair("c", "d", 0.90),
        ]
        result = assign_greedy(pairs)
        assert len(result) == 2

    def test_conflict_resolution(self) -> None:
        """When b could match both a and c, highest-scoring pair wins."""
        pairs = [
            _pair("a", "b", 0.98),  # a-b highest
            _pair("c", "b", 0.85),  # c-b lower, b already claimed
        ]
        result = assign_greedy(pairs)
        assert len(result) == 1
        assert result[0].source_transaction_id_a == "a"

    def test_three_way_conflict(self) -> None:
        """A, B, C all match X. Only best survives."""
        pairs = [
            _pair("a", "x", 0.90),
            _pair("b", "x", 0.95),
            _pair("c", "x", 0.80),
        ]
        result = assign_greedy(pairs)
        assert len(result) == 1
        assert result[0].source_transaction_id_a == "b"


class TestAssignGreedyTransfers:
    """Tests for assign_greedy with transfer candidate pairs."""

    def test_assigns_best_transfer_pair(self) -> None:
        candidates = [
            TransferCandidatePair(
                source_transaction_id_a="chk_1",
                source_type_a="csv",
                source_origin_a="chase",
                account_id_a="checking",
                source_transaction_id_b="sav_1",
                source_type_b="csv",
                source_origin_b="chase",
                account_id_b="savings",
                amount=Decimal("500.00"),
                date_distance_days=0,
                description_a="TRANSFER",
                description_b="TRANSFER",
                date_distance_score=1.0,
                keyword_score=0.5,
                confidence_score=0.90,
            ),
            TransferCandidatePair(
                source_transaction_id_a="chk_1",
                source_type_a="csv",
                source_origin_a="chase",
                account_id_a="checking",
                source_transaction_id_b="brk_1",
                source_type_b="csv",
                source_origin_b="chase",
                account_id_b="brokerage",
                amount=Decimal("500.00"),
                date_distance_days=1,
                description_a="TRANSFER",
                description_b="DEPOSIT",
                date_distance_score=0.67,
                keyword_score=0.5,
                confidence_score=0.70,
            ),
        ]
        assigned = assign_greedy(candidates)
        assert len(assigned) == 1
        assert assigned[0].confidence_score == 0.90
        assert assigned[0].account_id_b == "savings"

    def test_same_source_id_different_accounts(self) -> None:
        """Same source_transaction_id in different accounts are distinct slots."""
        candidates = [
            TransferCandidatePair(
                source_transaction_id_a="txn_1",
                source_type_a="ofx",
                source_origin_a="bank_a",
                account_id_a="checking_a",
                source_transaction_id_b="txn_1",
                source_type_b="ofx",
                source_origin_b="bank_b",
                account_id_b="savings_a",
                amount=Decimal("200.00"),
                date_distance_days=0,
                description_a="TRANSFER",
                description_b="TRANSFER",
                date_distance_score=1.0,
                keyword_score=1.0,
                confidence_score=0.95,
            ),
            TransferCandidatePair(
                source_transaction_id_a="txn_1",
                source_type_a="ofx",
                source_origin_a="bank_c",
                account_id_a="checking_b",
                source_transaction_id_b="txn_1",
                source_type_b="ofx",
                source_origin_b="bank_d",
                account_id_b="savings_b",
                amount=Decimal("200.00"),
                date_distance_days=0,
                description_a="TRANSFER",
                description_b="TRANSFER",
                date_distance_score=1.0,
                keyword_score=1.0,
                confidence_score=0.90,
            ),
        ]
        assigned = assign_greedy(candidates)
        # Both pairs should be assigned since account_id distinguishes the slots
        assert len(assigned) == 2

    def test_one_to_one_enforcement(self) -> None:
        """Each transaction participates in at most one transfer pair."""
        candidates = [
            TransferCandidatePair(
                source_transaction_id_a="chk_1",
                source_type_a="csv",
                source_origin_a="chase",
                account_id_a="checking",
                source_transaction_id_b="sav_1",
                source_type_b="csv",
                source_origin_b="chase",
                account_id_b="savings",
                amount=Decimal("500.00"),
                date_distance_days=0,
                description_a="TRANSFER",
                description_b="TRANSFER",
                date_distance_score=1.0,
                keyword_score=1.0,
                confidence_score=0.95,
            ),
            TransferCandidatePair(
                source_transaction_id_a="chk_2",
                source_type_a="csv",
                source_origin_a="chase",
                account_id_a="checking",
                source_transaction_id_b="sav_1",
                source_type_b="csv",
                source_origin_b="chase",
                account_id_b="savings",
                amount=Decimal("500.00"),
                date_distance_days=1,
                description_a="TRANSFER",
                description_b="TRANSFER",
                date_distance_score=0.67,
                keyword_score=1.0,
                confidence_score=0.85,
            ),
        ]
        assigned = assign_greedy(candidates)
        assert len(assigned) == 1
        assert assigned[0].source_transaction_id_a == "chk_1"


def _edge(
    st_a: str, stid_a: str, st_b: str, stid_b: str, score: float, acct: str = "acct1"
) -> CandidatePair:
    return CandidatePair(
        source_transaction_id_a=stid_a,
        source_type_a=st_a,
        source_origin_a="o",
        source_transaction_id_b=stid_b,
        source_type_b=st_b,
        source_origin_b="o",
        account_id=acct,
        date_distance_days=0,
        description_similarity=score,
        confidence_score=score,
        description_a="",
        description_b="",
    )


def _edge_f(  # explicit per-side fields keep the fixture readable
    st_a: str,
    stid_a: str,
    sf_a: str,
    st_b: str,
    stid_b: str,
    sf_b: str,
    score: float,
    acct: str = "acct1",
) -> CandidatePair:
    """Like _edge but carries source_file per side (for the cardinality guard)."""
    return CandidatePair(
        source_transaction_id_a=stid_a,
        source_type_a=st_a,
        source_origin_a="o",
        source_transaction_id_b=stid_b,
        source_type_b=st_b,
        source_origin_b="o",
        account_id=acct,
        date_distance_days=0,
        description_similarity=score,
        confidence_score=score,
        description_a="",
        description_b="",
        source_file_a=sf_a,
        source_file_b=sf_b,
    )


def _component_count(added: list[CandidatePair]) -> int:
    """Count connected components formed by the returned edges."""
    parent: dict[tuple[str, str], tuple[str, str]] = {}

    def find(x: tuple[str, str]) -> tuple[str, str]:
        parent.setdefault(x, x)
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    nodes: set[tuple[str, str]] = set()
    for p in added:
        a = (p.source_type_a, p.source_transaction_id_a)
        b = (p.source_type_b, p.source_transaction_id_b)
        nodes |= {a, b}
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[ra] = rb
    return len({find(n) for n in nodes})


class TestCardinalityGuard:
    """The source_file guard prevents over-collapsing N true duplicates.

    Two distinct transactions sharing (account, amount, date) — each exported by
    both formats — must stay TWO components, not collapse into one. Within a file
    every row is a distinct transaction, so two rows from the same source_file
    must never land in the same dedup component.
    """

    def test_n_duplicates_pair_one_to_one_by_description(self) -> None:
        # T1 and T2 are distinct $5 charges, same day; each in stmt.ofx + stmt.csv.
        # True twins score higher; cross (bridge) pairs score lower but are still
        # above the exact-key floor. Correct result: 2 components, NOT 1.
        pairs = [
            _edge_f("csv", "csv_T1", "stmt.csv", "ofx", "ofx_T1", "stmt.ofx", 0.99),
            _edge_f("csv", "csv_T2", "stmt.csv", "ofx", "ofx_T2", "stmt.ofx", 0.99),
            _edge_f("csv", "csv_T1", "stmt.csv", "ofx", "ofx_T2", "stmt.ofx", 0.96),
            _edge_f("csv", "csv_T2", "stmt.csv", "ofx", "ofx_T1", "stmt.ofx", 0.96),
        ]
        added = assign_components(pairs, seed_edges=[])
        assert _component_count(added) == 2
        kept = {(p.source_transaction_id_a, p.source_transaction_id_b) for p in added}
        assert kept == {("csv_T1", "ofx_T1"), ("csv_T2", "ofx_T2")}

    def test_n_duplicates_pair_one_to_one_with_equal_scores(self) -> None:
        # Identical descriptions → all bridge pairs score equally. The file guard
        # alone (no description signal) must still yield 2 components, never 1 —
        # the money-loss case must not depend on description.
        pairs = [
            _edge_f("csv", "csv_T1", "stmt.csv", "ofx", "ofx_T1", "stmt.ofx", 0.97),
            _edge_f("csv", "csv_T1", "stmt.csv", "ofx", "ofx_T2", "stmt.ofx", 0.97),
            _edge_f("csv", "csv_T2", "stmt.csv", "ofx", "ofx_T1", "stmt.ofx", 0.97),
            _edge_f("csv", "csv_T2", "stmt.csv", "ofx", "ofx_T2", "stmt.ofx", 0.97),
        ]
        added = assign_components(pairs, seed_edges=[])
        assert _component_count(added) == 2

    def test_distinct_files_still_collapse_n_way(self) -> None:
        # One real txn in three sources, three different files → still ONE
        # component. The guard only blocks SAME-file co-membership.
        pairs = [
            _edge_f("csv", "X", "a.csv", "ofx", "X", "x.ofx", 0.99),
            _edge_f("csv", "X", "a.csv", "manual", "X", "m.json", 0.95),
            _edge_f("ofx", "X", "x.ofx", "manual", "X", "m.json", 0.95),
        ]
        added = assign_components(pairs, seed_edges=[])
        assert _component_count(added) == 1
        assert len(added) == 2  # spanning tree of 3 nodes

    def test_missing_source_file_does_not_trigger_guard(self) -> None:
        # Unit fixtures with no source_file (None) keep the legacy spanning-forest
        # behavior — the guard only fires on a known shared file.
        pairs = [
            _edge("csv", "X", "ofx", "X", 0.96),
            _edge("csv", "X", "manual", "X", 0.90),
        ]
        added = assign_components(pairs, seed_edges=[])
        assert _component_count(added) == 1


class TestAssignComponents:
    """Tests for the assign_components union-find spanning-forest assignment."""

    def test_triangle_yields_spanning_tree(self) -> None:
        # 3 copies of txn X from csv/ofx/manual -> 2 edges (N-1), no cycle.
        pairs = [
            _edge("csv", "X", "ofx", "X", 0.96),
            _edge("csv", "X", "manual", "X", 0.90),
            _edge("ofx", "X", "manual", "X", 0.88),
        ]
        added = assign_components(pairs, seed_edges=[])
        assert len(added) == 2
        # highest-two by score; the third (ofx-manual) is within-component -> skipped
        assert {(p.source_type_a, p.source_type_b) for p in added} == {
            ("csv", "ofx"),
            ("csv", "manual"),
        }

    def test_seed_edge_blocks_redundant_proposal(self) -> None:
        # csv:X -- ofx:X already active; manual:X joins via the higher-score edge.
        added = assign_components(
            [
                _edge("ofx", "X", "manual", "X", 0.90),
                _edge("csv", "X", "manual", "X", 0.88),
            ],
            seed_edges=[(("csv", "X", "acct1"), ("ofx", "X", "acct1"))],
        )
        assert len(added) == 1
        assert added[0].source_type_b == "manual"

    def test_deterministic_tiebreak_on_equal_scores(self) -> None:
        # Two independent edges, equal score -> order by (st_a, stid_a, st_b, stid_b).
        pairs = [_edge("csv", "Q", "ofx", "Q", 0.9), _edge("csv", "P", "ofx", "P", 0.9)]
        result = assign_components(pairs, seed_edges=[])
        assert [p.source_transaction_id_a for p in result] == ["P", "Q"]

    def test_empty(self) -> None:
        assert assign_components([], seed_edges=[]) == []


class TestRemergedPairs:
    """An undone pair is held for review however the matcher would rejoin it."""

    _X = ("csv", "x", "acct1")
    _Y = ("ofx", "y", "acct1")

    def test_only_the_edge_that_completes_the_path_is_held(self) -> None:
        """x-z merges freely; z2-y, joined to z by a seed, would reach y."""
        joins_x = _pair("x", "z", 0.99)
        joins_y = _pair("z2", "y", 0.98)
        unrelated = _pair("p", "q", 0.97)
        held = remerged_pairs(
            [joins_x, joins_y, unrelated],
            seed_edges=[(("ofx", "z", "acct1"), ("csv", "z2", "acct1"))],
            undone=[(self._X, self._Y)],
        )
        assert held == [joins_y]

    def test_a_row_stored_twice_is_held_too(self) -> None:
        """Both ends are one node, which a component test alone never catches."""
        repeat = replace(_pair("x", "x", 1.0), source_type_b="csv")
        assert remerged_pairs([repeat], seed_edges=[], undone=[(self._X, self._X)]) == [
            repeat
        ]

    def test_another_account_is_untouched(self) -> None:
        pair = _pair("x", "y", 0.99, acct="acct2")
        assert remerged_pairs([pair], seed_edges=[], undone=[(self._X, self._Y)]) == []
