"""Behaviour the account, merchant and security link repositories share."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import pytest
from prometheus_client import Gauge

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.metrics.registry import (
    ACCOUNT_LINK_REVIEW_PENDING,
    MERCHANT_LINK_REVIEW_PENDING,
    SECURITY_LINK_REVIEW_PENDING,
)
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.merchant_link_decisions_repo import (
    MerchantLinkDecisionsRepo,
)
from moneybin.repositories.merchant_links_repo import MerchantLinksRepo
from moneybin.repositories.security_link_decisions_repo import (
    SecurityLinkDecisionsRepo,
)
from moneybin.repositories.security_links_repo import SecurityLinksRepo
from moneybin.services.mutation_context import operation
from moneybin.services.undo_service import UndoService


@dataclass(frozen=True)
class LinkKind:
    """How one kind of link names its table, target and provider reference."""

    repo: Callable[[Database], Any]
    table: str
    target: str
    ref: dict[str, str]

    def bind(self, db: Database, link_id: str, target: str) -> None:
        self.repo(db).insert(
            link_id=link_id,
            decided_by="auto",
            actor="system",
            **{self.target: target},
            **self.ref,
        )

    def move(self, db: Database, link_id: str, target: str) -> None:
        self.repo(db).repoint(
            link_id=link_id,
            decided_by="user",
            actor="cli",
            **{f"new_{self.target}": target},
        )

    def reverse(self, db: Database, link_id: str) -> None:
        self.repo(db).reverse(link_id=link_id, reversed_by="user", actor="cli")

    def accepted(self, db: Database) -> list[str]:
        rows = db.execute(
            f"SELECT {self.target} FROM {self.table} "  # noqa: S608  # test constants
            "WHERE status = 'accepted' ORDER BY 1"
        ).fetchall()
        return [str(row[0]) for row in rows]


_LINK_KINDS = [
    pytest.param(
        LinkKind(
            repo=AccountLinksRepo,
            table="app.account_links",
            target="account_id",
            ref={
                "ref_kind": "source_native",
                "ref_value": "checking",
                "source_type": "ofx",
                "source_origin": "example_bank",
            },
        ),
        id="account",
    ),
    pytest.param(
        LinkKind(
            repo=AccountLinksRepo,
            table="app.account_links",
            target="account_id",
            ref={
                "ref_kind": "persistent_token",
                "ref_value": "token_1",
                "source_type": "plaid",
                "source_origin": "example_bank",
            },
        ),
        id="account-strong-ref",
    ),
    pytest.param(
        LinkKind(
            repo=MerchantLinksRepo,
            table="app.merchant_links",
            target="merchant_id",
            ref={
                "ref_kind": "merchant_entity_id",
                "ref_value": "entity_1",
                "source_type": "plaid",
            },
        ),
        id="merchant",
    ),
    pytest.param(
        LinkKind(
            repo=SecurityLinksRepo,
            table="app.security_links",
            target="security_id",
            ref={
                "ref_kind": "plaid_security_id",
                "ref_value": "security_1",
                "source_type": "plaid",
            },
        ),
        id="security",
    ),
]


@pytest.mark.parametrize("kind", _LINK_KINDS)
def test_a_moved_link_keeps_who_first_decided_it(db: Database, kind: LinkKind) -> None:
    """The move is recorded on the old row, not as a new decision about the ref."""
    kind.bind(db, "link_1", "target_a")

    kind.move(db, "link_1", "target_b")

    rows = db.execute(
        f"SELECT {kind.target}, status, decided_by, reversed_by "  # noqa: S608  # test constants
        f"FROM {kind.table} ORDER BY 1"
    ).fetchall()
    assert rows == [
        ("target_a", "reversed", "auto", "user"),
        ("target_b", "accepted", "auto", None),
    ]


@pytest.mark.parametrize("kind", _LINK_KINDS)
def test_undoing_a_reversal_cannot_link_one_ref_to_two_targets(
    db: Database, kind: LinkKind
) -> None:
    """The ref was free when it was linked again, so the old link must stay reversed."""
    kind.bind(db, "link_1", "target_a")
    with operation() as reversal:
        kind.reverse(db, "link_1")
    kind.bind(db, "link_2", "target_b")

    with pytest.raises(UserError, match="accepted binding already exists") as exc:
        UndoService(db).undo(reversal, actor="cli")

    assert exc.value.code == error_codes.MUTATION_CONSTRAINT_VIOLATION
    assert kind.ref["ref_value"] not in str(exc.value)
    assert kind.accepted(db) == ["target_b"]


@pytest.mark.parametrize("kind", _LINK_KINDS)
def test_undoing_a_reversal_restores_the_link_while_its_ref_is_free(
    db: Database, kind: LinkKind
) -> None:
    kind.bind(db, "link_1", "target_a")
    with operation() as reversal:
        kind.reverse(db, "link_1")

    UndoService(db).undo(reversal, actor="cli")

    assert kind.accepted(db) == ["target_a"]


@pytest.mark.parametrize("kind", _LINK_KINDS)
def test_a_move_audited_insert_first_can_still_be_undone(
    db: Database, kind: LinkKind
) -> None:
    """Moves saved before 2026-07-12 audited the new link before the old one's reversal."""
    kind.bind(db, "link_1", "target_a")
    with operation() as move:
        kind.move(db, "link_1", "target_b")
    db.execute(
        "UPDATE app.audit_log SET occurred_at = occurred_at - INTERVAL 1 SECOND "
        "WHERE operation_id = ? AND before_value IS NULL",
        [move],
    )

    UndoService(db).undo(move, actor="cli")

    assert kind.accepted(db) == ["target_a"]


@dataclass(frozen=True)
class QueueKind:
    """How one review queue takes a proposal, and the gauge it reports through."""

    repo: Callable[[Database], Any]
    gauge: Gauge
    candidate: str
    subject: dict[str, str]

    def propose(self, db: Database, decision_id: str, candidate: str) -> None:
        self.repo(db).insert(
            decision_id=decision_id,
            confidence_score=0.5,
            match_signals={"signal": "name"},
            decided_by="auto",
            actor="system",
            **{self.candidate: candidate},
            **self.subject,
        )

    def reading(self) -> float:
        return self.gauge._value.get()  # type: ignore[reportPrivateUsage]  # testing prometheus internals


_QUEUE_KINDS = [
    pytest.param(
        QueueKind(
            repo=AccountLinkDecisionsRepo,
            gauge=ACCOUNT_LINK_REVIEW_PENDING,
            candidate="candidate_account_id",
            subject={"provisional_account_id": "provisional_1"},
        ),
        id="account",
    ),
    pytest.param(
        QueueKind(
            repo=MerchantLinkDecisionsRepo,
            gauge=MERCHANT_LINK_REVIEW_PENDING,
            candidate="candidate_merchant_id",
            subject={
                "ref_kind": "merchant_entity_id",
                "ref_value": "entity_1",
                "source_type": "plaid",
            },
        ),
        id="merchant",
    ),
    pytest.param(
        QueueKind(
            repo=SecurityLinkDecisionsRepo,
            gauge=SECURITY_LINK_REVIEW_PENDING,
            candidate="candidate_security_id",
            subject={
                "ref_kind": "plaid_security_id",
                "ref_value": "security_1",
                "source_type": "plaid",
            },
        ),
        id="security",
    ),
]


@pytest.mark.parametrize("queue", _QUEUE_KINDS)
def test_tied_candidates_count_as_one_waiting_item(
    db: Database, queue: QueueKind
) -> None:
    """The gauge and the review list count the same thing."""
    queue.propose(db, "decision_1", "candidate_a")
    queue.propose(db, "decision_2", "candidate_b")
    queue.gauge.set(0)

    queue.repo(db).refresh_pending_gauge()

    assert queue.repo(db).count_pending() == 1
    assert queue.reading() == 1


@pytest.mark.parametrize("queue", _QUEUE_KINDS)
def test_a_failing_gauge_is_logged_not_raised(
    db: Database,
    queue: QueueKind,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The decision is already saved, so its caller must not see an error."""

    def _fail(_value: float) -> None:
        raise RuntimeError("/var/lib/some-profile/moneybin.duckdb unavailable")

    monkeypatch.setattr(queue.gauge, "set", _fail)

    with caplog.at_level("WARNING"):
        queue.repo(db).refresh_pending_gauge()

    assert "RuntimeError" in caplog.text
    # The message can carry a database path, so only its type is logged.
    assert "moneybin.duckdb" not in caplog.text
