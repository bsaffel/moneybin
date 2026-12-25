"""Tests for the declared review queues and their unified counts."""

from collections.abc import Callable
from dataclasses import replace
from typing import get_args
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.privacy.payloads.reviews import ReviewQueueKind
from moneybin.services import review_service
from moneybin.services.review_queues import REVIEW_QUEUES, ReviewQueue
from moneybin.services.review_service import ReviewService, ReviewStatus


def _queues(
    monkeypatch: pytest.MonkeyPatch, counts: dict[str, int]
) -> tuple[ReviewQueue, ...]:
    """Declare the real queues with fixed counts; unnamed ones are empty."""

    def fixed(count: int) -> Callable[[Database], int]:
        return lambda _db: count

    queues = tuple(
        replace(queue, count_pending=fixed(counts.get(queue.kind, 0)))
        for queue in REVIEW_QUEUES
    )
    monkeypatch.setattr(review_service, "REVIEW_QUEUES", queues)
    return queues


def test_every_review_kind_is_declared_once() -> None:
    kinds = [queue.kind for queue in REVIEW_QUEUES]

    assert sorted(kinds) == sorted(get_args(ReviewQueueKind))


def test_queue_names_are_unique() -> None:
    for name in ("cli_type", "count_field", "label"):
        values = [getattr(queue, name) for queue in REVIEW_QUEUES]
        assert len(set(values)) == len(values)


def test_total_leaves_suggestions_out(monkeypatch: pytest.MonkeyPatch) -> None:
    _queues(monkeypatch, {"matches": 3, "categorization": 12, "auto_rules": 5})

    status = ReviewService(MagicMock()).status()

    assert status.total == 15
    assert status.suggestions == 5


@pytest.mark.parametrize(
    "kind", [queue.kind for queue in REVIEW_QUEUES if not queue.is_suggestion]
)
def test_every_needed_queue_counts_in_the_total(
    monkeypatch: pytest.MonkeyPatch, kind: ReviewQueueKind
) -> None:
    _queues(monkeypatch, {kind: 4})

    status = ReviewService(MagicMock()).status()

    assert status.counts[kind] == 4
    assert (status.total, status.suggestions) == (4, 0)


def test_only_automatic_rules_are_suggestions() -> None:
    """Moving a queue out of the total hides work, so it takes a deliberate edit."""
    assert [queue.kind for queue in REVIEW_QUEUES if queue.is_suggestion] == [
        "auto_rules"
    ]


def test_counts_keep_their_published_json_names() -> None:
    status = ReviewStatus({queue.kind: 0 for queue in REVIEW_QUEUES})

    assert set(status.by_field()) == {
        "matches_pending",
        "investment_matches_pending",
        "categorize_pending",
        "account_links_pending",
        "merchant_links_pending",
        "security_links_pending",
        "account_names_pending",
        "rule_conflicts_pending",
        "source_categories_pending",
        "auto_rules_pending",
    }


@pytest.mark.parametrize("queue", REVIEW_QUEUES, ids=lambda queue: queue.kind)
def test_every_queue_counts_an_empty_database(db: Database, queue: ReviewQueue) -> None:
    assert queue.count_pending(db) == 0
    assert queue.count_history(db) == 0
