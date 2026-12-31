"""Shared compact cursor contract for stateless keyset pagination.

Lives beside :mod:`moneybin.protocol.envelope` because both surfaces page:
an agent driving ``moneybin transactions list --output json`` needs the same
skip-and-duplicate-free continuation an agent driving the ``transactions``
tool gets. Nothing here is MCP-specific — the namespace and scope a cursor
binds to are supplied by the caller, so each surface binds its own public
filter names.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from functools import cmp_to_key
from typing import Literal, cast

from moneybin.errors import UserError
from moneybin.temporal import format_utc, parse_utc

type KeysetScalar = str | int | float | bool | None
type SortDirection = Literal["asc", "desc"]

# 2: ``scope`` became a fingerprint of the filters instead of their text.
_CURSOR_VERSION = 2
_CURSOR_FIELDS = {
    "after",
    "namespace",
    "scope",
    "snapshot",
    "total",
    "version",
}


# The one next-page hint every paged AI tool sends; the tool decorator adds it.
NEXT_PAGE_ACTION = (
    "For the next page, repeat this request with the same filters and pass "
    "next_cursor as cursor"
)


@dataclass(frozen=True)
class KeysetPosition:
    """Immutable high-water and continuation keys decoded from one cursor."""

    snapshot: tuple[KeysetScalar, ...]
    after: tuple[KeysetScalar, ...]
    total: int


def encode_keyset_cursor(
    *,
    namespace: str,
    scope: Mapping[str, object],
    snapshot: tuple[KeysetScalar, ...],
    after: tuple[KeysetScalar, ...],
    total: int,
) -> str:
    """Encode one versioned cursor bound to its namespace and canonical scope.

    The cursor holds a fingerprint of ``scope``, never the filters themselves.
    """
    if (
        not snapshot
        or len(snapshot) != len(after)
        or not all(_is_scalar(item) for item in (*snapshot, *after))
        or isinstance(total, bool)
        or total < 1
    ):
        raise ValueError("invalid keyset cursor position")
    raw = json.dumps(
        {
            "after": list(after),
            "namespace": namespace,
            "scope": _scope_fingerprint(scope),
            "snapshot": list(snapshot),
            "total": total,
            "version": _CURSOR_VERSION,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    return base64.urlsafe_b64encode(raw).decode()


def _scope_fingerprint(scope: Mapping[str, object]) -> str:
    """Digest the filters, to detect a change rather than to hide them."""
    canonical = json.dumps(dict(scope), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


class CursorRequestMismatchError(ValueError):
    """A well-formed cursor minted for another tool, view or set of filters."""


def decode_keyset_cursor(
    cursor: str,
    *,
    namespace: str,
    scope: Mapping[str, object],
) -> KeysetPosition:
    """Decode an exact namespace/scope-bound cursor or raise ``ValueError``."""
    payload, position = _parse_cursor(cursor)
    if payload["namespace"] != namespace or payload["scope"] != _scope_fingerprint(
        scope
    ):
        raise CursorRequestMismatchError("keyset cursor belongs to another request")
    return position


def peek_keyset_position(cursor: str) -> KeysetPosition:
    """Return a cursor's keys without the request it is bound to.

    For checking a cursor on its way out; paging goes through :func:`read_cursor`.
    """
    return _parse_cursor(cursor)[1]


def _parse_cursor(cursor: str) -> tuple[dict[str, object], KeysetPosition]:
    try:
        decoded = base64.b64decode(cursor.encode(), altchars=b"-_", validate=True)
        value = json.loads(decoded)
    except (binascii.Error, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid keyset cursor") from exc
    if not isinstance(value, dict):
        raise ValueError("invalid keyset cursor")
    payload = cast(dict[str, object], value)
    snapshot = payload.get("snapshot")
    after = payload.get("after")
    total = payload.get("total")
    if (
        set(payload) != _CURSOR_FIELDS
        or payload.get("version") != _CURSOR_VERSION
        or isinstance(total, bool)
        or not isinstance(total, int)
        or total < 1
        or not isinstance(snapshot, list)
        or not isinstance(after, list)
    ):
        raise ValueError("invalid keyset cursor")
    snapshot_values = cast(list[object], snapshot)
    after_values = cast(list[object], after)
    if (
        not snapshot_values
        or len(snapshot_values) != len(after_values)
        or not all(_is_scalar(item) for item in (*snapshot_values, *after_values))
    ):
        raise ValueError("invalid keyset cursor")
    return payload, KeysetPosition(
        snapshot=tuple(cast(list[KeysetScalar], snapshot_values)),
        after=tuple(cast(list[KeysetScalar], after_values)),
        total=total,
    )


def read_cursor(
    cursor: str | None,
    *,
    namespace: str,
    scope: Mapping[str, object],
    invalid: UserError,
    check: Callable[[KeysetPosition], KeysetPosition] | None = None,
) -> KeysetPosition | None:
    """Decode a caller's cursor, or raise ``invalid``, the tool's own refusal.

    A cursor from a request with other filters is refused under the same code
    with a message that says so.

    ``check`` validates the decoded keys and returns the position to page from,
    raising ``ValueError`` for a key no page of that tool could have minted.
    """
    if cursor is None:
        return None
    try:
        position = decode_keyset_cursor(cursor, namespace=namespace, scope=scope)
        return check(position) if check is not None else position
    except CursorRequestMismatchError as exc:
        raise UserError(
            "This cursor belongs to a different request. Repeat the request that "
            "returned it with the same filters, or restart pagination without a cursor.",
            code=invalid.code,
        ) from exc
    except ValueError as exc:
        raise invalid from exc


def build_keyset_page[T](
    rows: Sequence[T],
    *,
    limit: int,
    key_of: Callable[[T], tuple[KeysetScalar, ...]],
    namespace: str,
    scope: Mapping[str, object],
    snapshot: tuple[KeysetScalar, ...] | None,
    total: int,
) -> tuple[list[T], str | None]:
    """Trim a ``limit + 1`` fetch to one page and mint its continuation.

    ``rows`` must be the over-fetch: one extra row is how a caller learns there
    is a next page without a second count. ``snapshot`` is the high-water key
    carried by the incoming cursor, or ``None`` on the first page — in which
    case the first row of this page becomes it, freezing the top of the walk.
    """
    page = list(rows[:limit])
    if len(rows) <= limit or not page:
        return page, None
    return page, encode_keyset_cursor(
        namespace=namespace,
        scope=scope,
        snapshot=snapshot if snapshot is not None else key_of(page[0]),
        after=key_of(page[-1]),
        total=total,
    )


class InvalidKeysetCursorError(ValueError):
    """A decoded cursor no page could have minted.

    Distinct from a bare ``ValueError`` so a surface can map a rejected cursor
    to its caller-facing error without also swallowing a programming error —
    an unorderable row key or a broken encode — raised from the same block.
    """


def validate_keyset_position(
    position: KeysetPosition,
    *,
    key_types: tuple[type, ...],
    directions: tuple[SortDirection, ...],
) -> None:
    """Reject a decoded position with a misshapen key or an inverted continuation.

    Cursors are unsigned base64 JSON, so a caller can forge one no page ever
    minted. An ``after`` that sorts *ahead* of its snapshot makes the
    continuation predicate weaker than the snapshot predicate instead of
    narrower, and the page re-serves rows page one already returned.

    Every surface paging from a *head* snapshot calls this, so that rejection
    is uniform across them. It does not fit the tail-snapshot surfaces; see
    :func:`paginate_keyset` for that distinction.
    """
    if len(key_types) != len(directions):
        raise ValueError("key_types and directions describe different keys")
    validate_keyset_shape(position, key_types=key_types)
    reject_inverted_keyset(position, directions)


def canonical_iso_date(value: str) -> str:
    """Return the one extended-ISO spelling of a day that sorts as the day does."""
    return date.fromisoformat(value).isoformat()


def canonical_iso_timestamp(value: str) -> str:
    """Return the fixed UTC spelling of a strictly aware instant."""
    return format_utc(parse_utc(value))


def canonicalize_keyset_element(
    position: KeysetPosition,
    *,
    index: int,
    canonicalize: Callable[[str], str],
) -> KeysetPosition:
    """Return the position with one key element replaced by its canonical form.

    Ordering is only sound when a key compares the way the value it denotes
    compares. A temporal element breaks that on its own: ISO 8601 admits
    several spellings of one day or instant whose text order contradicts their
    chronological order, so a forged cursor pairing two spellings can look
    like a valid continuation while being inverted. Every walk with a temporal
    element routes through here before its keys are ordered or handed to SQL.
    """

    def rewrite(key: tuple[KeysetScalar, ...]) -> tuple[KeysetScalar, ...]:
        # Fails closed on a short key rather than trusting the caller to have
        # checked arity first: a forged cursor reaches this before any shape
        # check a caller happens to run, and an IndexError escaping as a crash
        # is exactly the outcome a cursor guard exists to prevent.
        if index >= len(key) or not isinstance(key[index], str):
            raise InvalidKeysetCursorError("invalid keyset cursor shape")
        value = cast(str, key[index])
        return (*key[:index], canonicalize(value), *key[index + 1 :])

    return KeysetPosition(
        snapshot=rewrite(position.snapshot),
        after=rewrite(position.after),
        total=position.total,
    )


def validate_keyset_shape(
    position: KeysetPosition,
    *,
    key_types: tuple[type, ...],
) -> None:
    """Reject a decoded position whose keys are not the declared shape."""
    for key in (position.snapshot, position.after):
        if len(key) != len(key_types) or any(
            type(value) is not expected
            for value, expected in zip(key, key_types, strict=True)
        ):
            raise InvalidKeysetCursorError("invalid keyset cursor shape")


def reject_inverted_keyset(
    position: KeysetPosition,
    directions: tuple[SortDirection, ...],
) -> None:
    """Raise when the continuation key sorts ahead of the snapshot it continues.

    Compares the key values exactly as given, so a surface whose key is a
    *temporal string* must canonicalize it before calling this. ``date`` and
    ``datetime.fromisoformat`` each accept several spellings of one instant —
    ``T`` or space separator, basic ``20250101`` or extended ``2025-01-02``,
    with or without fractional seconds — and those spellings do not sort
    against each other the way the database sorts the values they denote. A
    forged cursor pairing two spellings would otherwise slip past this check
    while still being inverted, which is the very bug the check exists to stop.
    Surfaces with a temporal key therefore normalize first and pass the
    canonical form to both this guard and the SQL predicate.
    """
    if compare_keyset(position.after, position.snapshot, directions) < 0:
        raise InvalidKeysetCursorError("keyset continuation precedes its snapshot")


def paginate_keyset[T](
    rows: Sequence[T],
    *,
    limit: int,
    key_of: Callable[[T], tuple[KeysetScalar, ...]],
    directions: tuple[SortDirection, ...],
    namespace: str,
    scope: Mapping[str, object],
    position: KeysetPosition | None,
) -> tuple[list[T], str | None, int]:
    """Sort a whole result set into display order and serve one keyset page.

    The counterpart to :func:`build_keyset_page` for surfaces whose rows arrive
    as a complete in-memory list rather than a SQL over-fetch: the snapshot
    frozen on page one bounds the walk, so rows prepended mid-walk are excluded
    and the total stays stable. Returns the page, its continuation, and the
    total the walk is pinned to.

    This is the *head*-snapshot convention: the snapshot is the first row in
    display order and the walk runs away from it. ``investments`` and ``taxonomy``
    page the mirror convention through :func:`paginate_keyset_from_tail`, and
    ``privacy`` does in its own log reader: the snapshot is the *last* row and
    the walk runs toward it. That is self-consistent rather than unguarded, and
    is deliberately not folded in here: doing so would change which rows their
    cursors select.

    Raises :class:`InvalidKeysetCursorError` only for a cursor this page rejects.
    A row key that cannot be ordered, or a failed encode, raises a plain
    ``ValueError``: those are defects in the caller's rows, not in the cursor.
    """

    def compare_rows(left: T, right: T) -> int:
        return compare_keyset(key_of(left), key_of(right), directions)

    ordered = sorted(rows, key=cmp_to_key(compare_rows))
    if position is None:
        if not ordered:
            return [], None, 0
        snapshot = key_of(ordered[0])
        eligible = ordered
        total_count = len(ordered)
    else:
        try:
            reject_inverted_keyset(position, directions)
            eligible = [
                row
                for row in ordered
                if compare_keyset(key_of(row), position.snapshot, directions) >= 0
                and compare_keyset(key_of(row), position.after, directions) > 0
            ]
        except ValueError as exc:
            raise InvalidKeysetCursorError(str(exc)) from exc
        snapshot = position.snapshot
        total_count = position.total

    page = eligible[:limit]
    if len(eligible) <= limit or not page:
        return page, None, total_count
    return (
        page,
        encode_keyset_cursor(
            namespace=namespace,
            scope=scope,
            snapshot=snapshot,
            after=key_of(page[-1]),
            total=total_count,
        ),
        total_count,
    )


def validate_tail_position(
    position: KeysetPosition, *, key_length: int
) -> KeysetPosition:
    """Reject a tail-snapshot position with a misshapen key or one past its end."""
    validate_keyset_shape(position, key_types=(str,) * key_length)
    ascending: tuple[SortDirection, ...] = ("asc",) * key_length
    if compare_keyset(position.after, position.snapshot, ascending) > 0:
        raise InvalidKeysetCursorError("keyset continuation passes its snapshot")
    return position


def paginate_keyset_from_tail[T](
    rows: Sequence[T],
    *,
    limit: int,
    key_of: Callable[[T], tuple[str, ...]],
    namespace: str,
    scope: Mapping[str, object],
    position: KeysetPosition | None,
) -> tuple[list[T], str | None, int]:
    """Serve one page of rows walked by ascending id toward a tail snapshot.

    The mirror of :func:`paginate_keyset`: page one freezes the *last* id, so a
    row whose id sorts after it stays out of the walk, while one that sorts
    into the unserved range appears. ``position`` must already have passed
    :func:`validate_tail_position`.
    """
    ordered = sorted(rows, key=key_of)
    if position is None:
        if not ordered:
            return [], None, 0
        snapshot = key_of(ordered[-1])
        eligible = ordered
        total_count = len(ordered)
    else:
        snapshot = cast(tuple[str, ...], position.snapshot)
        after = cast(tuple[str, ...], position.after)
        eligible = [row for row in ordered if after < key_of(row) <= snapshot]
        total_count = position.total
    page = eligible[:limit]
    if len(eligible) <= limit or not page:
        return page, None, total_count
    return (
        page,
        encode_keyset_cursor(
            namespace=namespace,
            scope=scope,
            snapshot=snapshot,
            after=key_of(page[-1]),
            total=total_count,
        ),
        total_count,
    )


def compare_keyset(
    left: tuple[KeysetScalar, ...],
    right: tuple[KeysetScalar, ...],
    directions: tuple[SortDirection, ...],
) -> int:
    """Compare keys in display order: negative means ``left`` comes first."""
    if len(left) != len(right) or len(left) != len(directions):
        raise ValueError("keyset shape does not match sort directions")
    for left_value, right_value, direction in zip(left, right, directions, strict=True):
        if left_value == right_value:
            continue
        if (
            left_value is None
            or right_value is None
            or type(left_value) is not type(right_value)
        ):
            raise ValueError("keyset values are not comparable")
        before = left_value < right_value  # type: ignore[operator]  # same scalar type checked above
        result = -1 if before else 1
        return result if direction == "asc" else -result
    return 0


def _is_scalar(value: object) -> bool:
    """Return whether a decoded cursor key value is a supported JSON scalar."""
    return (
        value is None
        or isinstance(value, (str, int, bool))
        or (isinstance(value, float) and math.isfinite(value))
    )
