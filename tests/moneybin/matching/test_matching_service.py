"""Unit tests for MatchingService accept/reject transition logic."""

from __future__ import annotations

import logging
from collections.abc import Collection
from typing import Literal

import pytest
from pytest_mock import MockerFixture

import moneybin.services.matching_service as matching_service
from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.matching.aliasing import AliasForwardResult
from moneybin.matching.engine import MatchResult, MatchRunError
from moneybin.matching.persistence import (
    MatchStatus,
    get_match_decision,
)
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.services.audit_service import AuditService
from moneybin.services.matching_service import MatchingService
from moneybin.tables import MATCH_DECISIONS, TableRef
from tests.moneybin.db_helpers import decide_match


def _seed(
    db: Database,
    match_id: str,
    status: MatchStatus,
    *,
    match_type: str = "dedup",
    confidence_score: float = 0.9,
    match_signals: dict[str, object] | None = None,
) -> None:
    MatchDecisionsRepo(db).insert(
        match_id=match_id,
        source_transaction_id_a="a1",
        source_type_a="csv",
        source_origin_a="o1",
        source_transaction_id_b="b1",
        source_type_b="ofx",
        source_origin_b="o2",
        account_id="acct1",
        confidence_score=confidence_score,
        match_signals=match_signals or {},
        match_tier="3",
        match_type=match_type,
        account_id_b="acct2" if match_type == "transfer" else None,
        match_status=status,
        decided_by="matcher",
        actor="system",
    )


def _status_of(db: Database, match_id: str) -> str:
    row = get_match_decision(db, match_id)
    assert row is not None
    return row["match_status"]


def _retirement_count() -> float:
    """Read the committed retirement counter for the matching reconciliation."""
    from moneybin.metrics.registry import TRANSFER_RETIREMENTS_TOTAL

    counter = TRANSFER_RETIREMENTS_TOTAL.labels(cause="dedup_component")
    return counter._value.get()  # pyright: ignore[reportPrivateUsage]  # no public counter getter


def _seed_transfer_collision_fixture(db: Database) -> tuple[str, str, str]:
    """Seed two standing transfers and the pending dedup edge that collides them."""
    keep_id = "tx-keep"
    drop_id = "tx-drop"
    dedup_id = "dedup-edge"
    repo = MatchDecisionsRepo(db)
    for match_id, source_a, source_b, source_type_a, account_id_b, status in (
        (keep_id, "ofx-p", "ofx-x", "ofx", "brokerage", "accepted"),
        (drop_id, "csv-c", "ofx-y", "csv", "savings", "accepted"),
    ):
        repo.insert(
            match_id=match_id,
            source_transaction_id_a=source_a,
            source_type_a=source_type_a,
            source_origin_a="origin-a",
            source_transaction_id_b=source_b,
            source_type_b="ofx",
            source_origin_b="origin-b",
            account_id="checking",
            account_id_b=account_id_b,
            confidence_score=0.9,
            match_signals={},
            match_tier=None,
            match_type="transfer",
            match_status=status,
            decided_by="matcher",
            actor="test",
        )
    repo.insert(
        match_id=dedup_id,
        source_transaction_id_a="ofx-p",
        source_type_a="ofx",
        source_origin_a="origin-a",
        source_transaction_id_b="csv-c",
        source_type_b="csv",
        source_origin_b="origin-b",
        account_id="checking",
        confidence_score=0.9,
        match_signals={},
        match_tier="3",
        match_status="pending",
        decided_by="matcher",
        actor="test",
    )
    return keep_id, drop_id, dedup_id


def _audit_actions(db: Database, match_id: str) -> list[str]:
    """Return the audited mutations for one decision, newest first."""
    return [
        event.action
        for event in AuditService(db).list_events(
            target_table="match_decisions", target_id=match_id, limit=None
        )
    ]


def test_deciding_accepts_pending(db: Database) -> None:
    _seed(db, "m1", "pending")
    decide_match(db, "m1", "accepted")
    assert _status_of(db, "m1") == "accepted"


_Restatement = tuple[Database, list[TableRef], str]


def _record_restatements(monkeypatch: pytest.MonkeyPatch) -> list[_Restatement]:
    """Replace ``restate_after_write`` with a recorder of what each write restated."""
    restated: list[_Restatement] = []

    def record(
        target_db: Database, inputs: Collection[TableRef], *, committed_change: str
    ) -> None:
        restated.append((target_db, list(inputs), committed_change))

    monkeypatch.setattr("moneybin.services.restate.restate_after_write", record)
    return restated


@pytest.mark.parametrize("match_type", ["transfer", "dedup"])
def test_accepting_a_match_restates_match_decisions(
    db: Database, monkeypatch: pytest.MonkeyPatch, match_type: str
) -> None:
    """Any accept restates, dedup included: a merge re-keys the ledger."""
    _seed(db, "accepted-match", "pending", match_type=match_type)
    restated = _record_restatements(monkeypatch)

    decide_match(db, "accepted-match", "accepted")

    assert restated == [(db, [MATCH_DECISIONS], "match decision")]


@pytest.mark.parametrize("match_type", ["transfer", "dedup"])
def test_rejecting_a_pending_match_restates_nothing(
    db: Database, monkeypatch: pytest.MonkeyPatch, match_type: str
) -> None:
    """Models read only accepted decisions, so pending → rejected changes none."""
    _seed(db, "rejected-match", "pending", match_type=match_type)
    restated = _record_restatements(monkeypatch)

    decide_match(db, "rejected-match", "rejected")

    assert restated == []


@pytest.mark.parametrize("match_type", ["transfer", "dedup"])
def test_reversing_a_match_restates_match_decisions_as_committed_undo(
    db: Database, monkeypatch: pytest.MonkeyPatch, match_type: str
) -> None:
    _seed(db, "reversed-match", "accepted", match_type=match_type)
    restated = _record_restatements(monkeypatch)

    MatchingService(db).undo("reversed-match")

    assert restated == [(db, [MATCH_DECISIONS], "undo")]


def test_deciding_rejects_pending(db: Database) -> None:
    _seed(db, "m2", "pending")
    decide_match(db, "m2", "rejected")
    assert _status_of(db, "m2") == "rejected"


@pytest.mark.parametrize("status", ["accepted", "rejected"])
def test_a_decided_match_cannot_be_decided_again(
    db: Database, status: Literal["accepted", "rejected"]
) -> None:
    _seed(db, "m3", status)
    with pytest.raises(UserError):
        decide_match(db, "m3", status)
    assert _status_of(db, "m3") == status


def test_get_pending_returns_only_pending(db: Database) -> None:
    _seed(db, "p1", "pending")
    _seed(db, "p2", "accepted")
    pending = MatchingService(db).get_pending()
    ids = {row["match_id"] for row in pending}
    assert ids == {"p1"}


def test_get_pending_reports_unloaded_sides_before_the_first_transform(
    db: Database,
) -> None:
    """With no source view yet, a pending match still lists, without evidence."""
    _seed(db, "p1", "pending")
    row = MatchingService(db).get_pending()[0]
    assert row["transaction_a"] is None
    assert row["transaction_b"] is None


def test_deciding_application_effects_match_persisted_outcome(db: Database) -> None:
    """A decision, its audited reversals, and the metric agree after commit."""
    keep_id, drop_id, dedup_id = _seed_transfer_collision_fixture(db)
    before = _retirement_count()

    outcome = decide_match(db, dedup_id, "accepted", actor="cli")

    assert outcome == ("accepted", 1)
    assert {
        keep_id: _status_of(db, keep_id),
        drop_id: _status_of(db, drop_id),
        dedup_id: _status_of(db, dedup_id),
    } == {
        keep_id: "accepted",
        drop_id: "reversed",
        dedup_id: "accepted",
    }
    assert _audit_actions(db, dedup_id) == [
        "match_decision.update_status",
        "match_decision.insert",
    ]
    assert _audit_actions(db, drop_id) == [
        "match_decision.reverse",
        "match_decision.insert",
    ]
    assert _retirement_count() - before == 1


def test_deciding_does_not_record_metrics_when_commit_fails(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed decision commit rolls back rows and emits no durable metric."""
    keep_id, drop_id, dedup_id = _seed_transfer_collision_fixture(db)
    before = _retirement_count()

    def _fail_commit() -> None:
        raise RuntimeError("commit failed")

    monkeypatch.setattr(db, "commit", _fail_commit)

    with pytest.raises(RuntimeError, match="commit failed"):
        decide_match(db, dedup_id, "accepted", actor="cli")

    assert {
        keep_id: _status_of(db, keep_id),
        drop_id: _status_of(db, drop_id),
        dedup_id: _status_of(db, dedup_id),
    } == {
        keep_id: "accepted",
        drop_id: "accepted",
        dedup_id: "pending",
    }
    assert _audit_actions(db, dedup_id) == ["match_decision.insert"]
    assert _audit_actions(db, drop_id) == ["match_decision.insert"]
    assert _retirement_count() == before


def test_count_pending_filters_by_match_type(db: Database) -> None:
    _seed(db, "c1", "pending")  # _seed defaults match_type="dedup"
    _seed(db, "c2", "pending")
    _seed(db, "c3", "accepted")
    svc = MatchingService(db)
    assert svc.count_pending() == 2
    assert svc.count_pending(match_type="dedup") == 2
    assert svc.count_pending(match_type="transfer") == 0


def test_get_pending_limit_caps_rows_while_count_sees_all(db: Database) -> None:
    # Backs transactions_matches_pending's has_more: limit caps returned rows,
    # count_pending reports the true total so the envelope can flag has_more.
    for i in range(3):
        _seed(db, f"lim{i}", "pending")
    svc = MatchingService(db)
    assert len(svc.get_pending(limit=2)) == 2
    assert svc.count_pending() == 3


def _seed_dedup(
    db: Database,
    match_id: str,
    status: MatchStatus,
    *,
    stid_a: str,
    stype_a: str,
    stid_b: str,
    stype_b: str,
    account_id: str = "acct1",
) -> None:
    """Seed a dedup decision with explicit node IDs for component-key tests."""
    MatchDecisionsRepo(db).insert(
        match_id=match_id,
        source_transaction_id_a=stid_a,
        source_type_a=stype_a,
        source_origin_a="origin_a",
        source_transaction_id_b=stid_b,
        source_type_b=stype_b,
        source_origin_b="origin_b",
        account_id=account_id,
        confidence_score=0.9,
        match_signals={},
        match_tier="3",
        match_status=status,
        decided_by="matcher",
        match_type="dedup",
        actor="system",
    )


def test_get_pending_warns_when_component_node_absent(
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The defensive comp_keys fallback must surface a log warning, not split silently.

    If a pending dedup row's side-A node is missing from the component map, the
    row falls back to its own match_id (its own cluster). That "should not
    happen" — emit a warning so it's observable if it ever does.
    """
    import logging

    _seed_dedup(
        db, "w_ab", "pending", stid_a="t1", stype_a="csv", stid_b="t2", stype_b="ofx"
    )
    svc = MatchingService(db)
    # Force the fallback: pretend the component map is empty.
    empty_map: dict[tuple[str, str, str], str] = {}
    monkeypatch.setattr(svc, "_compute_component_keys", lambda: empty_map)
    with caplog.at_level(logging.WARNING):
        pending = svc.get_pending(match_type="dedup")
    # Falls back to match_id and logs a warning naming the row.
    assert pending[0]["component_key"] == "w_ab"
    assert any(
        "w_ab" in r.message and r.levelno == logging.WARNING for r in caplog.records
    )


def test_get_pending_assigns_component_key(db: Database) -> None:
    """Pending dedup rows that share a component get the same component_key.

    Component: T1(csv,t1) — T2(ofx,t2) — T3(tiller,t3) on acct1.
    Edge m_ab: T1↔T2 (pending)
    Edge m_bc: T2↔T3 (pending)
    Both pending edges share a component; their component_key must match.
    Unrelated edge m_zz (different account) is its own component.

    component_key is the MIN match_id over the component's edges. A key built
    from member ids would carry the account number a tabular id can hold.
    """
    # 3-copy dedup cluster on acct1: T1-T2-T3
    _seed_dedup(
        db,
        "m_ab",
        "pending",
        stid_a="t1",
        stype_a="csv",
        stid_b="t2",
        stype_b="ofx",
    )
    _seed_dedup(
        db,
        "m_bc",
        "pending",
        stid_a="t2",
        stype_a="ofx",
        stid_b="t3",
        stype_b="tiller",
    )
    # Unrelated pending edge on a different account
    _seed_dedup(
        db,
        "m_zz",
        "pending",
        stid_a="x1",
        stype_a="csv",
        stid_b="x2",
        stype_b="ofx",
        account_id="acct2",
    )

    pending = MatchingService(db).get_pending(match_type="dedup")
    keys = {p["match_id"]: p["component_key"] for p in pending}

    # m_ab and m_bc share a 3-copy component; their keys must be identical
    assert keys["m_ab"] == keys["m_bc"], (
        f"Expected m_ab and m_bc to share component_key, got {keys}"
    )
    # m_zz is on a different account — its own component
    assert keys["m_zz"] != keys["m_ab"], (
        f"Expected m_zz to have a different component_key from m_ab, got {keys}"
    )
    assert keys["m_ab"] == "m_ab"


class TestForwardingNeverMasksTheMatchersError:
    """``run`` forwards in a ``finally``; a failure there must not eat the matcher's.

    ``TransactionMatcher.run`` raises ``MatchRunError`` carrying the tiers it had
    already committed, and the refresh, CLI and MCP callers catch precisely that
    type to report those durable partial counts. An exception raised out of the
    ``finally`` replaces the in-flight one, so a damaged app relation or a failed
    audit write during forwarding would turn a reportable partial run into a
    generic failure with the counts lost.
    """

    @pytest.mark.unit
    def test_a_forwarding_failure_leaves_the_partial_match_error_in_flight(
        self, db: Database, mocker: MockerFixture, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The caller still sees ``MatchRunError`` and its committed counts."""
        partial = MatchResult(auto_merged=3, pending_review=2)
        mocker.patch.object(
            matching_service.TransactionMatcher,
            "run",
            side_effect=MatchRunError(RuntimeError("tier 4 blew up"), partial=partial),
        )
        mocker.patch.object(
            matching_service,
            "forward_rekeyed_transaction_ids",
            side_effect=RuntimeError("app.transaction_categories is damaged"),
        )

        with caplog.at_level(logging.WARNING), pytest.raises(MatchRunError) as excinfo:
            MatchingService(db).run(actor="system")

        assert excinfo.value.partial == partial
        assert "forwarding" in caplog.text.lower(), (
            "the secondary failure must still be reported somewhere"
        )

    @pytest.mark.unit
    def test_the_forwarding_still_runs_when_the_matcher_raises(
        self, db: Database, mocker: MockerFixture
    ) -> None:
        """Preserving the matcher's error must not stop the forwarding running.

        The pass exists in a ``finally`` precisely because a raising run leaves
        durable, already-re-keyed writes behind.
        """
        mocker.patch.object(
            matching_service.TransactionMatcher,
            "run",
            side_effect=MatchRunError(RuntimeError("boom"), partial=MatchResult()),
        )
        forward = mocker.patch.object(
            matching_service,
            "forward_rekeyed_transaction_ids",
            return_value=AliasForwardResult(),
        )

        with pytest.raises(MatchRunError):
            MatchingService(db).run(actor="system")

        forward.assert_called_once()

    @pytest.mark.unit
    def test_a_forwarding_failure_on_a_clean_run_still_reaches_the_caller(
        self, db: Database, mocker: MockerFixture
    ) -> None:
        """With no matcher error to protect, the forwarding failure is the error."""
        mocker.patch.object(
            matching_service.TransactionMatcher, "run", return_value=MatchResult()
        )
        mocker.patch.object(
            matching_service,
            "forward_rekeyed_transaction_ids",
            side_effect=RuntimeError("app.transaction_categories is damaged"),
        )

        with pytest.raises(RuntimeError, match="damaged"):
            MatchingService(db).run(actor="system")

    @pytest.mark.unit
    def test_a_clean_transfer_run_restates_before_forwarding_failure_propagates(
        self, db: Database, mocker: MockerFixture
    ) -> None:
        """Committed transfer effects are restated despite forwarding failure."""
        result = MatchResult(accepted_transfers=1)
        forwarding_failure = RuntimeError("app.transaction_categories is damaged")
        mocker.patch.object(
            matching_service.TransactionMatcher, "run", return_value=result
        )
        mocker.patch.object(
            matching_service,
            "forward_rekeyed_transaction_ids",
            side_effect=forwarding_failure,
        )
        restate = mocker.patch("moneybin.services.restate.restate_after_match_run")

        with pytest.raises(RuntimeError) as excinfo:
            MatchingService(db).run(actor="system")

        assert excinfo.value is forwarding_failure
        restate.assert_called_once_with(db, result)

    @pytest.mark.unit
    def test_forwarding_failure_remains_primary_when_restatement_also_fails(
        self, db: Database, mocker: MockerFixture
    ) -> None:
        """A dual maintenance failure preserves both errors without changing the API."""
        result = MatchResult(transfers_retired=1)
        forwarding_failure = RuntimeError("app.transaction_categories is damaged")
        restatement_failure = UserError(
            "restatement failed", code=error_codes.REFRESH_MODEL_FAILED
        )
        mocker.patch.object(
            matching_service.TransactionMatcher, "run", return_value=result
        )
        mocker.patch.object(
            matching_service,
            "forward_rekeyed_transaction_ids",
            side_effect=forwarding_failure,
        )
        mocker.patch(
            "moneybin.services.restate.restate_after_match_run",
            side_effect=restatement_failure,
        )

        with pytest.raises(RuntimeError) as excinfo:
            MatchingService(db).run(actor="system")

        assert excinfo.value is forwarding_failure
        assert excinfo.value.__cause__ is restatement_failure
