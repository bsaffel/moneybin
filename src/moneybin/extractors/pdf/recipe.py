"""Recipe schema + bounded executor for deterministic PDF extraction (Req 9b).

A Recipe is a JSON-serializable descriptor that tells the executor how to carve
a region from raw PDF text and parse its rows into typed fields.

Security model
--------------
Phase 2b will accept bridge-authored recipes against untrusted document text.
Two bounds are enforced here so Phase 2b can plug in without a posture change:

  a) Static bound — max pattern length (``_MAX_PATTERN_LEN``). Prevents patterns
     long enough to encode meaningful computation or payload.
  b) Dynamic bound — per-match wall-clock timeout (``_PATTERN_TIMEOUT_MS``) via
     the `regex` package. stdlib `re` has no timeout= parameter; `regex` does.
     Without this, a ReDoS-friendly pattern + adversarial document text hangs
     the process indefinitely.

Both are module constants (per security.md "constants" rule) — defined once
here and never duplicated at call sites.
"""

from __future__ import annotations

import logging
import re as _stdlib_re
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Literal

import regex as _re
from pydantic import BaseModel, Field, model_validator

from moneybin.extractors.pdf.metadata import capture_metadata

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Security constants (Req 9b)
# ---------------------------------------------------------------------------

_MAX_PATTERN_LEN = 200  # static bound, Req 9b part a
_PATTERN_TIMEOUT_MS = 100  # wall-clock bound per match (ms), Req 9b part b
_PATTERN_TIMEOUT_SEC = _PATTERN_TIMEOUT_MS / 1000.0  # regex.timeout= takes seconds

# Heuristic to detect nested unbounded quantifiers — (X+)+ family, plus
# non-capturing (?:X+)+ shapes which are equally catastrophic in Python re.
# Not a full ReDoS oracle; the dynamic timeout is the primary defence and
# this is defence-in-depth at save time. (Req 9b)
_NESTED_UNBOUNDED_RE = _stdlib_re.compile(r"\([^)]*[+*]\)[+*]")


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------


class FieldExtraction(BaseModel):
    """One named capture field within a recipe."""

    name: str
    pattern: str  # bounded by Recipe._bound_patterns validator
    cast: Literal["str", "decimal", "date", "int"]
    date_format: str | None = None


class RegionAnchors(BaseModel):
    """Text anchors that carve the table region from document text."""

    start_anchor: str
    end_anchor: str


class Recipe(BaseModel):
    """Serializable descriptor for deterministic PDF row extraction."""

    # ``None`` means "no explicit anchors authored — fall back to
    # capture_metadata's DEFAULT_ANCHORS". An empty list means "this recipe
    # deliberately declines metadata capture" (Phase 2b bridge-authored
    # recipes for statement formats with no balance lines). The distinction
    # matters so a deliberately-empty list isn't silently overridden by
    # DEFAULT_ANCHORS during replay — see routing.route_pdf_import.
    metadata_anchors: list[FieldExtraction] | None = Field(default=None)
    row_region: RegionAnchors
    row_split: str
    fields: list[FieldExtraction]
    sign_convention: Literal[
        "negative_is_expense", "negative_is_income", "split_debit_credit"
    ]
    # True only when a human overrode the detector with an explicit `sign=` on
    # this format's import (ImportService._gate_pdf_sign_convention). It tells
    # the replay guard that the convention above is an assertion, not an
    # inference, so auto_derive.recipe_polarity_fits must not second-guess it —
    # without that, a sign= override correcting a false-positive card detection
    # can never replay (the guard refuses the corrected recipe on the very
    # markers that caused the false positive) and the user re-overrides forever.
    # NOT set by confirm=True: agreeing with the detector needs no bypass, and
    # granting one there would strip the guard in the dangerous direction. NOT
    # settable by an agent either — bridge.parse_bridge_response rejects a
    # response naming this key, because the bridge apply path skips the confirm
    # gate and persists what it is handed.
    # Additive with a default — old recipes in the app.pdf_formats JSON blob
    # deserialize as False, so no migration is required.
    sign_ratified: bool = False
    number_format: Literal["us", "european", "swiss_french", "zero_decimal"] = "us"
    routing: Literal["transactions", "seed"]

    @model_validator(mode="after")
    def _bound_patterns(self) -> Recipe:
        """Enforce static security bounds on every regex the executor will run."""
        for f in [*(self.metadata_anchors or []), *self.fields]:
            self._check_pattern(f.pattern, f"field '{f.name}'")
        # row_split is also executed against document text in execute_recipe;
        # bound it on the same terms or a pathological splitter bypasses both
        # the length cap and the nested-quantifier heuristic.
        self._check_pattern(self.row_split, "row_split")
        return self

    @staticmethod
    def _check_pattern(pattern: str, label: str) -> None:
        if len(pattern) > _MAX_PATTERN_LEN:
            raise ValueError(
                f"max_pattern_len ({_MAX_PATTERN_LEN}) exceeded for {label}"
            )
        if _has_nested_unbounded_quantifier(pattern):
            raise ValueError(
                f"nested unbounded quantifier in {label} — "
                "pattern rejected to prevent catastrophic backtracking"
            )
        # Reject patterns that won't compile, using the same `regex` engine the
        # executor runs. An agent-authored recipe with a malformed regex then
        # fails validation here — wrapped to BridgeResponseError →
        # bridge_response_invalid — instead of raising a cryptic regex.error
        # deep in execute_recipe. Only row_split + field patterns reach this
        # (the row_region anchors are matched literally via str.find, never
        # compiled, so a special-char anchor like "Balance ($)" is valid).
        try:
            _re.compile(pattern)
        except _re.error as exc:
            raise ValueError(f"invalid regex in {label}: {exc}") from exc


# ---------------------------------------------------------------------------
# Output types
# ---------------------------------------------------------------------------


@dataclass
class ExtractedRows:
    """Result of executing a recipe against document text."""

    rows: list[dict[str, Any]]
    # metadata is populated by Task 5 (metadata.py); empty dict until then.
    metadata: dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _has_nested_unbounded_quantifier(pattern: str) -> bool:
    """Return True if pattern contains (X+)+ family — see Req 9b."""
    return bool(_NESTED_UNBOUNDED_RE.search(pattern))


def _carve_region(text: str, anchors: RegionAnchors) -> str:
    """Return the text between start_anchor and end_anchor (exclusive).

    If either anchor is missing the full text is returned so the executor can
    still attempt extraction (some statements omit explicit section headers).
    The fallback is logged so a misconfigured recipe is observable.
    """
    start_idx = text.find(anchors.start_anchor)
    if start_idx == -1:
        # Can't locate the region at all — fall back to the full text so the
        # executor can still attempt extraction (usually reconciliation then fails
        # and the statement routes to seed). Surface the cause for operators.
        logger.warning(
            f"row_region start_anchor {anchors.start_anchor!r} not found — "
            f"falling back to full text; reconciliation may fail downstream"
        )
        return text
    # Search for end_anchor only AFTER start_anchor — a transaction description
    # containing the end-anchor text (e.g. "Year-to-Date Total: $5,000" or a
    # merchant named "Total Kitchen") would otherwise truncate the carve region and
    # silently drop every subsequent row.
    after_start = start_idx + len(anchors.start_anchor)
    end_idx = text.find(anchors.end_anchor, after_start)
    if end_idx == -1:
        # Start found but no end anchor: carve to end of document rather than
        # returning the WHOLE text. Summary/preamble rows ABOVE the start anchor
        # (which the deriver deliberately excluded) must not be executed as
        # transactions — most real bank PDFs use "Totals"/"TOTAL"/"Total
        # Transactions" rather than the auto-derive default of "Total:", so this
        # fallback fires routinely. Mid-table lines below the start are still
        # included but aren't transaction-shaped, so the executor skips them.
        # DEBUG, not WARNING: this is the expected path, not an anomaly. It fires
        # on virtually every successful import, and a warning that's almost always
        # benign trains operators to ignore the ones that aren't. The genuinely
        # misconfigured case — a missing START anchor — still warns above.
        logger.debug(
            f"row_region end_anchor {anchors.end_anchor!r} not found after start — "
            f"carving to end of document"
        )
        return text[after_start:]
    return text[after_start:end_idx]


def _cast(field: FieldExtraction, raw: str) -> Any:
    """Cast a raw string to the declared type; raises ValueError on failure.

    For numeric casts, an empty string returns Decimal("0") / 0 so that
    split_debit_credit recipes (which use an optional amount pattern for
    Debit and Credit) yield a clean zero on the blank side of each row.
    """
    if field.cast == "str":
        return raw
    if field.cast == "decimal":
        if not raw:
            return Decimal("0")
        return Decimal(raw.replace(",", "").replace("$", ""))
    if field.cast == "int":
        if not raw:
            return 0
        return int(raw.replace(",", "").replace("$", ""))
    if field.cast == "date":
        fmt = field.date_format or "%Y-%m-%d"
        return datetime.strptime(raw, fmt).date()
    raise ValueError(f"Unknown cast type: {field.cast!r}")


def is_yearless_date_format(date_format: str | None) -> bool:
    """True when a strptime format carries no year token (e.g. ``"%m/%d"``).

    Credit-card statements print transaction dates as MM/DD; the year lives only
    on a separate billing-period line. A year-less date can't be cast on its own —
    it needs the statement period to bracket the year (``_resolve_yearless_date``).
    """
    # .lower() collapses %Y onto %y, so one substring check catches both the
    # 4-digit (%Y) and 2-digit (%y) year directives. A case-sensitive check would
    # silently stop recognising %Y and misclassify a year-bearing format as
    # year-less.
    return date_format is not None and "%y" not in date_format.lower()


def group_anchors(
    anchors: list[FieldExtraction] | None,
) -> dict[str, list[str]] | None:
    """Regroup a recipe's flat metadata_anchors into capture_metadata's dict shape.

    Recipes store one FieldExtraction per (field, pattern) alternative; capture
    wants ``{field: [pattern, ...]}``. Tri-state, preserved by both callers:
    ``None`` → capture_metadata falls back to DEFAULT_ANCHORS; an empty list →
    ``{}`` → the caller deliberately declines metadata capture; a populated list →
    the grouped dict. Shared by the executor (``_statement_period``) and the replay
    pipeline (``routing._run_recipe_pipeline``) so the transformation lives once.
    """
    if anchors is None:
        return None
    grouped: dict[str, list[str]] = {}
    for a in anchors:
        grouped.setdefault(a.name, []).append(a.pattern)
    return grouped


def _statement_period(recipe: Recipe, document_text: str) -> tuple[date, date] | None:
    """The (opening, closing) billing dates, captured only when a field needs them.

    None when no field is a date or the document doesn't print both period dates.
    A year-less row then fails the extraction, and derive_recipe refuses to author
    such a recipe in the first place; a year-bearing row is accepted unchecked.
    """
    if not any(f.cast == "date" for f in recipe.fields):
        return None
    md = capture_metadata(document_text, group_anchors(recipe.metadata_anchors))
    if md.period_start is None or md.period_end is None:
        return None
    return (md.period_start, md.period_end)


# Merchants can post a charge weeks late, so a row may predate the printed cycle by
# up to about a quarter; nothing dates a row long after it, so that side allows only
# about one cycle. A year-less MM/DD landing further out has no correct year (an OCR
# garble, a misparsed line) — the resolver refuses rather than guess one, since
# reconciliation sums amounts and can't catch a wrong date.
_MAX_DAYS_BEFORE_PERIOD = 90
_MAX_DAYS_AFTER_PERIOD = 45


def _within_drift(day: date, period: tuple[date, date]) -> bool:
    """True when *day* is close enough to *period* to be one of its postings."""
    start, end = period
    return (start - day).days <= _MAX_DAYS_BEFORE_PERIOD and (
        day - end
    ).days <= _MAX_DAYS_AFTER_PERIOD


class YearlessDateError(ValueError):
    """A year-less date row could not be resolved to a real year.

    Distinct from an ordinary cast failure so ``execute_recipe`` can tell "this
    row is junk, skip it" (bad amount, a non-row line that happened to match)
    apart from "a real transaction row can't be placed in time." The latter must
    fail the whole extraction rather than silently drop the row: a dropped row
    whose amount nets ~zero against another would still reconcile, losing
    transactions with nothing surfaced (the same silent-partial-drop class the
    shape-width refusal closes). Routing catches this and routes to the bridge.
    """


def _resolve_yearless_date(
    raw: str, date_format: str, period: tuple[date, date] | None
) -> date:
    """Resolve a year-less ``MM/DD`` date to a full date via the billing period.

    The cycle can cross a year boundary (``12/23/24 - 01/22/25``), so the year is
    per-row: pick whichever of the period's two years lands the date inside the
    cycle. A date outside the printed window (merchants can post weeks late)
    falls back to the closest year, ties going to the closing year — but only
    within ``_MAX_DAYS_BEFORE_PERIOD`` / ``_MAX_DAYS_AFTER_PERIOD`` of the cycle; a
    date further out is an anomaly with no correct year and is rejected rather than
    silently guessed.

    Raises ``YearlessDateError`` on any failure to place the date.
    """
    if period is None:
        raise YearlessDateError("year-less date requires a statement period")
    start, end = period
    # Parse against an explicit leap year so a 02/29 date extracts its month/day
    # instead of tripping strptime's implicit non-leap 1900 default (which raises
    # before the candidate-year bracketing below could try a real leap year); the
    # actual year is bracketed from the period.
    try:
        parsed = datetime.strptime(f"{raw} 2000", f"{date_format} %Y")
    except ValueError as exc:
        raise YearlessDateError(f"cannot parse year-less date {raw!r}") from exc
    # Bracket the year with the period's own two years AND the years immediately
    # adjacent to them. The period years place a row inside the cycle; the
    # adjacent years cover a posted date that drifts just past a year boundary —
    # e.g. 12/31 on a 01/01-01/31 cycle belongs to the PRIOR year. Without them a
    # within-one-calendar-year period offers a single candidate year, so such a
    # row can only resolve inside the period's year and is stored ~a year late.
    candidate_years = sorted({start.year - 1, start.year, end.year, end.year + 1})
    candidates: list[date] = []
    for year in candidate_years:
        try:
            candidates.append(date(year, parsed.month, parsed.day))
        except ValueError:
            continue  # e.g. 02/29 in a non-leap candidate year
    if not candidates:
        raise YearlessDateError(f"cannot place year-less date {raw!r} in period")
    within = [c for c in candidates if start <= c <= end]
    if within:
        return within[0]
    # Outside the printed window: closest to the cycle, ties → later year.
    closest = min(
        candidates,
        key=lambda c: (min(abs((c - start).days), abs((c - end).days)), -c.year),
    )
    if not _within_drift(closest, period):
        drift = max((start - closest).days, (closest - end).days)
        raise YearlessDateError(
            f"year-less date {raw!r} resolves {drift} days outside the billing "
            f"period — beyond posting drift; refusing to guess a year"
        )
    return closest


def _cast_field(
    field: FieldExtraction, raw: str, period: tuple[date, date] | None
) -> Any:
    """Cast one field, resolving a year-less date against the statement period."""
    # The explicit `is not None` is redundant with is_yearless_date_format (which
    # is False for None) but narrows date_format to str for _resolve_yearless_date.
    if (
        field.cast == "date"
        and field.date_format is not None
        and is_yearless_date_format(field.date_format)
    ):
        return _resolve_yearless_date(raw, field.date_format, period)
    return _cast(field, raw)


# ---------------------------------------------------------------------------
# Split-description rejoin (shared by derivation and replay)
# ---------------------------------------------------------------------------

# A two-decimal tail or a currency symbol anywhere in a cell marks it as money. The
# letter guard spares an abbreviation such as "NO.12".
_MONEY_TOKEN_RE = _re.compile(r"(?<![A-Za-z])[.,]\d{2}(?!\d)|\p{Sc}")
# A cell that is only a number, signed or coded; a letter or inner hyphen ("7-11")
# makes it text. Possessive quantifiers (*+) rule out backtracking.
_AMOUNT_CODE = r"(?:CR|DR|DB|USD|EUR|GBP|CAD|AUD|JPY|CHF|MXN)"
_BARE_NUMBER_RE = _re.compile(
    rf"[\s(+\p{{Pd}}\u2212]*+{_AMOUNT_CODE}?+[\s(+\p{{Pd}}\u2212.,]*+"
    rf"\d[\d\s.,'\u2019]*+[\s)+\p{{Pd}}\u2212*]*+{_AMOUNT_CODE}?+[\s)+\p{{Pd}}\u2212*.]*+",
    _re.IGNORECASE,
)
# A sign or credit/debit mark the gap cut off from the amount that follows it.
_DETACHED_SIGN_RE = _re.compile(r"[\W_]*+(?:CR|DR|DB)?+[\W_]*+", _re.IGNORECASE)
_DATE_SHAPED_RE = _re.compile(r"\d{1,2}/\d{1,2}(?:/\d{2,4})?|\d{4}-\d{1,2}-\d{1,2}")


def description_index(fields: list[FieldExtraction]) -> int | None:
    """Index of the one free-text field between a leading date and trailing amount.

    None when the layout doesn't name a single field a surplus cell could belong to.
    """
    if len(fields) < 3 or fields[0].cast != "date" or fields[-1].cast != "decimal":
        return None
    text_fields = [i for i, f in enumerate(fields[1:-1], start=1) if f.cast == "str"]
    return text_fields[0] if len(text_fields) == 1 else None


def rejoin_split_description(
    cells: list[str], width: int, desc_idx: int
) -> list[str] | None:
    """Fold the surplus cells a gap inside a description created back into it.

    None when the row is too narrow, or a folded cell could be money or a date.
    """
    surplus = len(cells) - width
    if surplus == 0:
        return cells
    if surplus < 0:
        return None
    end = desc_idx + surplus + 1
    parts = cells[desc_idx:end]
    if (
        _DATE_SHAPED_RE.fullmatch(parts[0].strip())
        or _DETACHED_SIGN_RE.fullmatch(parts[-1])
        or any(
            _MONEY_TOKEN_RE.search(part) or _BARE_NUMBER_RE.fullmatch(part)
            for part in parts
        )
    ):
        return None
    return [*cells[:desc_idx], " ".join(parts), *cells[end:]]


# ---------------------------------------------------------------------------
# Executor
# ---------------------------------------------------------------------------


def extract_row(
    fields: list[FieldExtraction], cells: list[str], period: tuple[date, date] | None
) -> dict[str, Any] | None:
    """Match and cast one row's *cells*, or None when the row must be skipped.

    Raises ``YearlessDateError`` when a year-less date can't be placed in *period*.
    """
    row: dict[str, Any] = {}
    for fld, raw in zip(fields, cells, strict=True):
        try:
            m = _re.fullmatch(fld.pattern, raw.strip(), timeout=_PATTERN_TIMEOUT_SEC)
        except TimeoutError:
            return None
        if m is None:
            return None
        try:
            # group(0) == validated raw.strip(); fullmatch is the gate.
            row[fld.name] = _cast_field(fld, m.group(0), period)
        except YearlessDateError:
            raise  # a ValueError, but not junk to skip — see YearlessDateError
        except (ValueError, OverflowError, ArithmeticError):
            return None
    return row


def extract_rejoined_row(
    fields: list[FieldExtraction], cells: list[str], period: tuple[date, date] | None
) -> dict[str, Any] | None:
    """``extract_row`` for a rejoined row, or None when its date is far from *period*.

    A wide line may be a dated note rather than a transaction, so it is skipped
    where a normal-width row would fail the extraction or be kept.
    """
    try:
        row = extract_row(fields, cells, period)
    except YearlessDateError:
        return None
    if row is None or period is None:
        return row
    # description_index guarantees the leading field is a date.
    return row if _within_drift(row[fields[0].name], period) else None


def execute_recipe(recipe: Recipe, document_text: str) -> ExtractedRows:
    """Run recipe against document_text and return typed rows.

    Uses `regex` (not stdlib `re`) because stdlib has no `timeout=` parameter.
    Each match operation is bounded to _PATTERN_TIMEOUT_SEC to prevent ReDoS
    when a pattern + document text combination triggers catastrophic
    backtracking. (Req 9b dynamic bound)
    """
    # Only the "us" number format is honoured by _cast today; the schema
    # accepts the others as a forward declaration. Fail loud rather than
    # silently produce wrong values when a recipe declares a different locale.
    if recipe.number_format != "us":
        raise NotImplementedError(
            f"number_format={recipe.number_format!r} not yet supported by executor"
        )
    rows: list[dict[str, Any]] = []
    region = _carve_region(document_text, recipe.row_region)
    # Year-less dates take their year from the billing period, and rejoined rows must
    # sit near it; extracted from the document once here.
    period = _statement_period(recipe, document_text)
    desc_idx = description_index(recipe.fields)

    for line in region.splitlines():
        if not line.strip():
            continue
        try:
            cells = _re.split(
                recipe.row_split, line.strip(), timeout=_PATTERN_TIMEOUT_SEC
            )
        except TimeoutError:
            continue

        if len(cells) == len(recipe.fields):
            row = extract_row(recipe.fields, cells, period)
        else:
            if desc_idx is None:
                continue
            rejoined = rejoin_split_description(cells, len(recipe.fields), desc_idx)
            if rejoined is None:
                continue
            row = extract_rejoined_row(recipe.fields, rejoined, period)
        if row is not None:
            rows.append(row)

    # metadata populated by Task 5 (metadata.py) — placeholder until then
    return ExtractedRows(rows=rows, metadata={})
