"""Count what is waiting in every declared review queue."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from moneybin.services.review_queues import REVIEW_QUEUES

if TYPE_CHECKING:
    from moneybin.database import Database
    from moneybin.privacy.payloads.reviews import ReviewQueueKind


@dataclass(frozen=True)
class ReviewStatus:
    """Pending counts for every review queue at a point in time."""

    counts: Mapping[ReviewQueueKind, int]

    @property
    def total(self) -> int:
        """How many items need the person; suggestions are counted apart."""
        return self._sum(suggestions=False)

    @property
    def suggestions(self) -> int:
        """How many optional suggestions are waiting."""
        return self._sum(suggestions=True)

    def _sum(self, *, suggestions: bool) -> int:
        return sum(
            self.counts[queue.kind]
            for queue in REVIEW_QUEUES
            if queue.is_suggestion is suggestions
        )

    def by_field(self) -> dict[str, int]:
        """Counts under their ``moneybin review --output json`` keys."""
        return {queue.count_field: self.counts[queue.kind] for queue in REVIEW_QUEUES}


class ReviewService:
    """Unified review counts over one connection."""

    def __init__(self, db: Database) -> None:
        """Bind to an open connection."""
        self._db = db

    def status(self) -> ReviewStatus:
        """Return current pending counts for all review queues."""
        return ReviewStatus({
            queue.kind: queue.count_pending(self._db) for queue in REVIEW_QUEUES
        })
