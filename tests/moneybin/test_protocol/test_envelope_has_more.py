"""``has_more`` follows the counts unless a paginated caller states it."""

from __future__ import annotations

from moneybin.protocol.envelope import build_envelope


def test_counts_decide_when_the_caller_is_silent() -> None:
    envelope = build_envelope(data=[{"a": 1}], total_count=50)

    assert envelope.summary.has_more is True


def test_a_last_page_can_hold_fewer_rows_than_the_total() -> None:
    envelope = build_envelope(data=[{"a": 1}], total_count=50, has_more=False)

    assert envelope.summary.has_more is False
