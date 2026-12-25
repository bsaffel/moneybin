"""Strict UTC instants and explicit legacy local-time interpretation."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo

import pytest

from moneybin.temporal import (
    as_utc,
    format_utc,
    interpret_legacy_time,
    parse_utc,
)


def test_utc_conversion_preserves_instant() -> None:
    value = datetime(2026, 10, 15, 10, tzinfo=timezone(timedelta(hours=-4)))

    result = as_utc(value)

    assert result == datetime(2026, 10, 15, 14, tzinfo=UTC)
    assert result.tzinfo is UTC
    assert format_utc(value) == "2026-10-15T14:00:00.000000Z"


@pytest.mark.parametrize("convert", [as_utc, format_utc])
def test_naive_instants_are_rejected(
    convert: Callable[[datetime], datetime | str],
) -> None:
    with pytest.raises(ValueError):
        convert(datetime(2026, 10, 15, 10))


def test_timezone_without_an_offset_is_rejected() -> None:
    class UnknownOffset(tzinfo):
        def utcoffset(self, dt: datetime | None) -> None:
            return None

    with pytest.raises(ValueError):
        as_utc(datetime(2026, 10, 15, 10, tzinfo=UnknownOffset()))


def test_format_utc_preserves_microseconds() -> None:
    assert format_utc(datetime(2026, 10, 15, 14, 1, 2, 123456, tzinfo=UTC)) == (
        "2026-10-15T14:01:02.123456Z"
    )


@pytest.mark.parametrize(
    "value",
    [
        "2026-10-15T14:00:00.123456Z",
        "2026-10-15T10:00:00.123456-04:00",
        "2026-10-15T19:30:00.123456+05:30",
    ],
)
def test_parse_utc_normalizes_explicit_offsets(value: str) -> None:
    result = parse_utc(value)

    assert result == datetime(2026, 10, 15, 14, 0, 0, 123456, tzinfo=UTC)
    assert result.tzinfo is UTC


@pytest.mark.parametrize(
    "value", ["2026-10-15", "2026-10-15T10:00:00", "not-an-instant"]
)
def test_parse_utc_rejects_missing_or_invalid_offset(value: str) -> None:
    with pytest.raises(ValueError):
        parse_utc(value)


def test_legacy_fold_requires_evidence() -> None:
    zone = ZoneInfo("America/New_York")
    value = datetime(2026, 11, 1, 1, 30)

    with pytest.raises(ValueError):
        interpret_legacy_time(value, zone)
    with pytest.raises(ValueError):
        interpret_legacy_time(value.replace(fold=1), zone)

    first = interpret_legacy_time(value, zone, fold=0)
    second = interpret_legacy_time(value, zone, fold=1)

    assert first == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert second == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    assert first.tzinfo is UTC
    assert second.tzinfo is UTC
    assert second - first == timedelta(hours=1)


@pytest.mark.parametrize("fold", [None, 0, 1])
def test_legacy_gap_is_rejected(fold: int | None) -> None:
    with pytest.raises(ValueError):
        interpret_legacy_time(
            datetime(2026, 3, 8, 2, 30), ZoneInfo("America/New_York"), fold=fold
        )


@pytest.mark.parametrize("fold", [None, 0, 1])
def test_unambiguous_legacy_time_has_one_instant(fold: int | None) -> None:
    result = interpret_legacy_time(
        datetime(2026, 10, 15, 10), ZoneInfo("America/New_York"), fold=fold
    )

    assert result == datetime(2026, 10, 15, 14, tzinfo=UTC)
    assert result.tzinfo is UTC


def test_legacy_interpretation_rejects_aware_input() -> None:
    with pytest.raises(ValueError):
        interpret_legacy_time(
            datetime(2026, 10, 15, 10, tzinfo=UTC), ZoneInfo("America/New_York")
        )


@pytest.mark.parametrize("fold", [-1, 2])
def test_legacy_interpretation_rejects_invalid_fold(fold: int) -> None:
    with pytest.raises(ValueError):
        interpret_legacy_time(datetime(2026, 10, 15, 10), ZoneInfo("UTC"), fold=fold)
