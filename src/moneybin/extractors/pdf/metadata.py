"""Statement-level metadata capture for PDF import (Req 7a).

Pure function: ``capture_metadata(document_text, anchors) -> StatementMetadata``.
No logging — silent None on no-match is the contract.  Regex errors and parse
failures both produce None for the affected field; they never propagate.

Anchor shape
------------
``dict[str, list[str]]`` — field name → ordered list of single-capture-group
patterns.  The first pattern whose first capture group matches wins; None if no
pattern matches. All fields are single-group anchors.

Balance anchors only locate the amount. Its sign is read from the text around the
capture, so neither the default nor a saved anchor has to spell out sign markers.

period_start / period_end use independent patterns rather than a shared
"Statement Period: <start> - <end>" two-group anchor.  This keeps the anchor
dict shape uniform (each value is list[str] of single-capture patterns) at the
cost of the two passes needing to find their own independent anchors.  The
Task 7 auto-derive pass freezes whatever matches into the saved recipe's
metadata_anchors, so replay is deterministic regardless of the split.

Security
--------
Uses ``regex`` (not stdlib ``re``) for the ``timeout=`` parameter — same
posture as recipe.py (Req 9b).  Timeout constant defined once here;
modules are independent.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Literal

import regex as _re

#: How a statement encodes amounts; the same values as ``Recipe.sign_convention``.
SignConvention = Literal[
    "negative_is_expense", "negative_is_income", "split_debit_credit"
]

# Same timeout shape as recipe._PATTERN_TIMEOUT_SEC; defined independently
# so this module has no import-time dependency on recipe.py.
_TIMEOUT_SEC = 0.1

# Default anchors handle common US bank statement formats.
# period_start / period_end are independent single-capture patterns rather than
# a two-group "Statement Period: start - end" anchor.  Rationale: uniform
# dict[str, list[str]] shape throughout; two-group anchors would require a
# special-case code path for one field.
#: Public alias used by auto_derive to freeze metadata anchors into a Recipe.
_COMPLETE_ACCOUNT_ID_PATTERN = (
    r"^Account\s+Number[:\s]+([\dXx*]{3,}(?:[ -][\dXx*]{3,})*)[ \t]*$"
)
ACCOUNT_ID_MASK_CHARACTERS = frozenset("*Xx•●")

DEFAULT_ANCHORS: dict[str, list[str]] = {
    "account_id": [
        # Card numbers print as space- or hyphen-separated groups
        # ("XXXX XXXX XXXX 1234"). Capture every group so the TRAILING one
        # survives: on a masked layout those are the only account-discriminating
        # digits the statement discloses. Stopping at the first whitespace token
        # returns the bare mask ("XXXX" → a digit-free account key) for a masked
        # layout, and the *leading* four — an authoritative-looking wrong last4
        # that then feeds the institution+last4 merge signal — for an unmasked
        # one. Each group needs 3+ chars so a trailing date ("XXXX1234 01/31/24")
        # can't extend the match. Requiring only whitespace through line-end
        # makes this anchor all-or-nothing: without it an unsupported token like
        # "123456/7890" matches only its leading "123456", and because
        # _first_match is first-match-wins that partial hit permanently retires
        # the (\S+) anchor below.
        _COMPLETE_ACCOUNT_ID_PATTERN,
        r"Account\s+ending\s+in\s+(\d+)",
        # Institution-specific tokens that aren't digit/mask runs (e.g. "ACCT-9Z").
        r"Account\s+Number[:\s]+(\S+)",
    ],
    "account_label": [
        r"^Account\s+(?:Name|Nickname):[ \t]*([^\r\n]+?)[ \t]*$",
    ],
    "account_type": [
        r"^Account\s+Type:[ \t]*([^\r\n]+?)[ \t]*$",
    ],
    "product_name": [
        r"^Product(?:\s+Name)?:[ \t]*([^\r\n]+?)[ \t]*$",
    ],
    "routing_number": [
        r"^Routing\s+Number:[ \t]*(\d{9})[ \t]*$",
    ],
    "currency_code": [
        r"^Currency:[ \t]*([A-Za-z]{3})[ \t]*$",
    ],
    "period_start": [
        r"Statement\s+Period:\s+(\d{2}/\d{2}/\d{4})",
        r"From:\s+(\d{2}/\d{2}/\d{4})",
        # Credit-card "Opening/Closing Date  MM/DD/YY - MM/DD/YY" (2-digit year).
        # This line is also the year source for MM/DD transaction rows that
        # print no year of their own — see auto_derive / execute_recipe.
        r"Opening/Closing\s+Date\s+(\d{2}/\d{2}/\d{2})\b",
    ],
    "period_end": [
        r"Statement\s+Period:\s+\d{2}/\d{2}/\d{4}\s*(?:through|to|–|-)\s*"
        r"(\d{2}/\d{2}/\d{4})",
        r"Opening/Closing\s+Date\s+\d{2}/\d{2}/\d{2}\s*-\s*(\d{2}/\d{2}/\d{2})\b",
        # A date must precede the separator, so a line that only ends in a date
        # ("Payment - 12/15/2024") cannot date the closing balance.
        r"\d{2}/\d{2}/\d{4}\s*(?:through|to|–|-)\s+(\d{2}/\d{2}/\d{4})\s*$",
        r"To:\s+(\d{2}/\d{2}/\d{4})",
    ],
    "opening_balance": [
        r"Beginning\s+Balance[:\s]+\$?([\d,]+\.\d{2})",
        # Chase credit-card summary label.
        r"Previous\s+Balance[:\s]+\$?([\d,]+\.\d{2})",
    ],
    "closing_balance": [
        r"Ending\s+Balance[:\s]+\$?([\d,]+\.\d{2})",
        r"New\s+Balance[:\s]+\$?([\d,]+\.\d{2})",
    ],
}

# Signs printed around a balance. These patterns are bounded, so they need no
# timeout; only anchors, which a recipe can supply, do.
_GAP = r"[^\S\n]"
_DASH = r"[-\u2010-\u2015\u2212]"
_SIGN_WORD = r"(?i:CR|DR|OD|DB|Credit|Debit|Overdrawn)"
_NUMBER = _re.compile(r"\d[\d,]*(?:\.\d+)?|\.\d+")
_LEADING_SIGN = (
    rf"\({_SIGN_WORD}\)|{_DASH}|[(+<±]|\*(?!{_GAP})"
    rf"|(?<!\w){_SIGN_WORD}(?![A-Za-z])"
)
_SIGN = _re.compile(_LEADING_SIGN)
# "CR Limit" names a credit limit column; it does not mark the balance.
_NOT_LIMIT = rf"(?!\.?{_GAP}*+(?i:limit|line|lmt)(?!\w))"
# "$", "US$" or "USD"; a hyphenated label such as "PREV-BAL" is not a currency.
_CURRENCY = rf"(?:(?<![A-Za-z])[A-Z]{{1,3}})?\p{{Sc}}|(?<!\w{_DASH}?)[A-Z]{{3}}(?!\w)"
_LEADING_SIGNS = _re.compile(
    rf"(?<!\d)(?:(?:{_LEADING_SIGN}|\p{{Sc}}){_GAP}*+){{1,8}}"
    rf"(?=(?:[A-Z]{{1,3}}\p{{Sc}}?{_GAP}*+)?\.?\d)"
)
_SIGNS_BEFORE = _re.compile(
    rf"(?:(?:{_LEADING_SIGN}){_GAP}*+){{0,8}}"
    rf"(?:(?:{_CURRENCY}){_GAP}*+)?"
    rf"(?:(?:{_LEADING_SIGN}){_GAP}*+){{0,8}}\Z"
)
# A sign, or a currency that isn't the start of the next column's amount.
_SIGN_AFTER = _re.compile(
    rf"(?P<sign>{_DASH})(?=[\s)]|\Z)"
    rf"|{_GAP}*+(?:(?P<sign>\)|(?i:CR|DR)(?!\w){_NOT_LIMIT})"
    rf"|\p{{Sc}}(?!{_GAP}*+(?:{_DASH}|\()?{_GAP}*+\.?\d)"
    rf"|[A-Z]{{3}}(?=[\s)]|{_DASH}(?:\s|\Z)|\Z))"
)
# Anything else joined to the amount, or a marker after it that may be a sign. A
# footnote mark, or a word or dash that leads into other text ("Credit Limit",
# "-$10.00"), is ordinary.
_FOOTNOTE = r"\[\d{1,2}\]|\((?:\d{1,2}|[a-z]|as of [^)\n]{0,20})\)"
_UNRECOGNISED_AFTER = _re.compile(
    rf"(?!{_FOOTNOTE})[^\s.,;:|'\"*^#+®™†‡§¹²³]"
    rf"|{_GAP}*+(?:[(\[*]++{_GAP}*+{_SIGN_WORD}(?![A-Za-z]){_NOT_LIMIT}"
    rf"|(?i:OD|DB)(?!\w)"
    rf"|(?i:Credit|Debit|Overdrawn)"
    rf"(?={_GAP}{{2}}|{_GAP}*+(?:\Z|[.,;)]|\p{{Sc}}?\.?\d))"
    rf"|(?:{_DASH}|[<>±])+(?={_GAP}{{2}}|{_GAP}*+\Z))"
    rf"|{_GAP}(?i:Credit|Debit){_GAP}(?i:bal)"
)
# A dash set apart from the amount, or joined to the label before it.
_SEPARATOR_DASH = _re.compile(rf"{_DASH}{_GAP}|(?<=[A-Za-z]){_DASH}(?=\p{{Sc}}?\d)")
_PARENTHESIS_BEFORE = _re.compile(rf"\({_GAP}*+(?:\p{{Sc}}{_GAP}*+)?\Z")


@dataclass(frozen=True)
class StatementMetadata:
    """Statement-level fields captured from raw PDF text."""

    account_id: str | None
    period_start: date | None
    period_end: date | None
    opening_balance: Decimal | None
    closing_balance: Decimal | None
    account_label: str | None = None
    account_type: str | None = None
    product_name: str | None = None
    routing_number: str | None = None
    currency_code: str | None = None
    account_id_complete: bool = False

    def is_complete_for_reconciliation(self) -> bool:
        """Return True when both balances are present (Req 7a reconciliation gate)."""
        return self.opening_balance is not None and self.closing_balance is not None


def capture_metadata(
    document_text: str,
    anchors: dict[str, list[str]] | None = None,
    sign_convention: SignConvention | None = None,
) -> StatementMetadata:
    """Scan *document_text* for statement-level fields using labelled-anchor regexes.

    Args:
        document_text: Full extracted PDF text.
        anchors: Override the default anchor dict.  Each key is a field name;
            each value is an ordered list of single-capture-group patterns.
            The first match wins; None when no pattern matches.
        sign_convention: How the statement encodes amounts, which decides what
            CR and DR mean on a balance. Without it, a balance so marked is None.

    Returns:
        ``StatementMetadata`` with None for any field that could not be captured.
    """
    resolved = anchors if anchors is not None else DEFAULT_ANCHORS
    raw: dict[str, str | None] = {}
    balances: dict[str, Decimal | None] = {}
    account_id_pattern: str | None = None
    for field_name, patterns in resolved.items():
        if field_name in ("opening_balance", "closing_balance"):
            balances[field_name] = _capture_balance(
                document_text, patterns, sign_convention
            )
            continue
        raw[field_name], matched_pattern = _first_match_with_pattern(
            document_text, patterns
        )
        if field_name == "account_id":
            account_id_pattern = matched_pattern

    account_id = raw.get("account_id")

    return StatementMetadata(
        account_id=account_id,
        period_start=_parse_date(raw.get("period_start")),
        period_end=_parse_date(raw.get("period_end")),
        opening_balance=balances.get("opening_balance"),
        closing_balance=balances.get("closing_balance"),
        account_label=raw.get("account_label"),
        account_type=raw.get("account_type"),
        product_name=raw.get("product_name"),
        routing_number=raw.get("routing_number"),
        currency_code=_normalize_currency_code(raw.get("currency_code")),
        account_id_complete=(
            account_id_pattern == _COMPLETE_ACCOUNT_ID_PATTERN
            and account_id is not None
            and not any(char in ACCOUNT_ID_MASK_CHARACTERS for char in account_id)
        ),
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _first_match_with_pattern(
    text: str, patterns: list[str]
) -> tuple[str | None, str | None]:
    """Return the first capture and the pattern that produced it."""
    for pattern in patterns:
        try:
            m = _re.search(pattern, text, _re.MULTILINE, timeout=_TIMEOUT_SEC)
        except (TimeoutError, _re.error):
            continue
        if m is not None:
            try:
                return m.group(1), pattern
            except IndexError:
                continue
    return None, None


def _parse_date(raw: str | None) -> date | None:
    """Parse a MM/DD/YYYY, MM/DD/YY, or ISO YYYY-MM-DD statement date.

    None on failure or None input. The 2-digit-year form is what credit-card
    "Opening/Closing Date" lines print (``12/23/24``); strptime's ``%y`` maps it to
    2000-2068 per POSIX, which is correct for every statement this parser will ever
    see. ISO is accepted so a bridge-authored period anchor that captures an
    ISO-shaped date still resolves the year for a year-less statement (the year-less
    executor brackets each MM/DD row against this period).
    """
    if raw is None:
        return None
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw, fmt).date()
        except ValueError:
            continue
    return None


def _capture_balance(
    text: str, patterns: list[str], sign_convention: SignConvention | None
) -> Decimal | None:
    """Return the balance, with its printed sign, from the first matching pattern.

    A match whose sign can't be read returns None instead of trying the next
    pattern, which could find a different amount.
    """
    # Anchors expect the amount right after the label, so one like "-$25.00" is
    # findable only in the copy; the original is searched for anchors that spell
    # out the sign themselves. The earliest of the two matches wins.
    unsigned, origins = _drop_leading_signs(text)
    for pattern in patterns:
        try:
            written = _re.search(pattern, text, _re.MULTILINE, timeout=_TIMEOUT_SEC)
            copied = _re.search(pattern, unsigned, _re.MULTILINE, timeout=_TIMEOUT_SEC)
            spans: list[tuple[int, int, int]] = []
            if written is not None:
                spans.append((written.start(), *written.span(1)))
            if copied is not None:
                start, end = copied.span(1)
                # An empty or unmatched group holds no amount to map back.
                last = origins[end - 1] + 1 if end > start else origins[start]
                label = origins[copied.start()]
                # "New Balance - $5 is due" only mentions a balance written elsewhere.
                separated = _SEPARATOR_DASH.search(text[label : origins[start] + 1])
                if not (spans and separated):
                    spans.append((label, origins[start], last))
        except (TimeoutError, _re.error, IndexError):
            continue
        if not spans:
            continue
        _, start, end = min(spans)
        value = _read_balance(text, start, end, sign_convention)
        # "(30.00)" may be an aside; a plain mention of the same label that
        # reads differently leaves no telling which one is the balance.
        if len(spans) > 1 and _PARENTHESIS_BEFORE.search(text[:start][-8:]):
            plain = _read_balance(text, *spans[0][1:], sign_convention)
            return value if value == plain else None
        return value
    return None


def _drop_leading_signs(text: str) -> tuple[str, list[int]]:
    """Copy *text* without the signs and spacing printed before amounts.

    A currency symbol stays, directly before its amount ("$ (25.00" → "$25.00").
    Also returns the original index of each character in the copy, plus one for
    the end of the text.
    """
    kept: list[str] = []
    origins: list[int] = []
    position = 0
    for run in _LEADING_SIGNS.finditer(text):
        start, end = run.span()
        kept.append(text[position:start])
        origins.extend(range(position, start))
        if text[start - 1 : start].isalpha():
            # Keep a label and its amount apart ("Balance-$25.00").
            kept.append(" ")
            origins.append(start)
        for index in range(end - 1, start - 1, -1):
            if _re.match(r"\p{Sc}", text[index]):
                kept.append(text[index])
                origins.append(index)
                break
        position = end
    kept.append(text[position:])
    origins.extend(range(position, len(text) + 1))
    return "".join(kept), origins


def read_amount_cell(
    cell: str, sign_convention: SignConvention | None
) -> Decimal | None:
    """Read a table cell holding one signed amount, or None if it holds anything else."""
    cell = _re.sub(r"(?i)(?<=CR|DR)\.\Z", "", cell)  # "10.00 Cr."
    if not _re.fullmatch(r"(?i:CR|DR)?[^A-Za-z]*+(?i:CR|DR)?", cell):
        return None  # "see note 12" is not twelve.
    return _read_balance(cell, 0, len(cell), sign_convention)


def _read_balance(
    text: str, start: int, end: int, sign_convention: SignConvention | None
) -> Decimal | None:
    """Read the one amount in ``text[start:end]`` with the signs printed around it."""
    numbers = list(_NUMBER.finditer(text, start, end))
    if len(numbers) != 1:
        return None
    number = numbers[0]
    line_start = text.rfind("\n", 0, number.start()) + 1
    line_end = text.find("\n", number.end())
    before = text[line_start : number.start()]
    after = text[number.end() : line_end if line_end != -1 else len(text)]
    if _re.search(r"\d[.,]?\Z", before) or _re.match(r"[.,]?\d", after):
        return None  # The capture cut the printed amount short.

    leading, trailing = _leading_signs(before), _trailing_signs(after)
    if leading is None or trailing is None:
        return None
    value = Decimal(number.group().replace(",", ""))
    match [*leading, *trailing]:
        case []:
            return value
        case ["(", ")"]:
            return -value
        case [sign] if _re.fullmatch(_DASH, sign):
            return -value
        case ["CR" | "DR" as sign] if sign_convention is not None:
            credit_is_negative = sign_convention == "negative_is_income"
            return -value if (sign == "CR") == credit_is_negative else value
        case _:
            return None


def _leading_signs(before: str) -> list[str] | None:
    """Return the signs that end *before*, or None if one may not be the amount's."""
    run = _SIGNS_BEFORE.search(before)
    if run is None:
        return []
    signs = [sign.group().upper() for sign in _SIGN.finditer(before, run.start())]
    label = before[: run.start()]
    if _re.search(rf"{_DASH}{_GAP}", run.group()):
        return None  # "- $25.00": as easily a separator.
    if _re.match(_DASH, run.group()) and _re.search(r"\w\Z", label):
        return None  # "Balance-$25.00"
    if any(sign.isalpha() for sign in signs) and label.rstrip()[-1:].isdigit():
        return None  # "10.00 CR 25.00": may belong to the earlier amount.
    return signs


def _trailing_signs(after: str) -> list[str] | None:
    """Return the signs that start *after*, or None if one is not recognised."""
    signs: list[str] = []
    position = 0
    while (token := _SIGN_AFTER.match(after, position)) is not None:
        if token["sign"]:
            signs.append(token["sign"].upper())
        position = token.end()
    if _UNRECOGNISED_AFTER.match(after, position):
        return None
    return signs


def _normalize_currency_code(raw: str | None) -> str | None:
    """Normalize a captured three-letter currency code."""
    return raw.upper() if raw is not None else None


def to_account_number_mask(raw: str | None) -> str | None:
    """Reduce a captured PDF account identifier to a last-4 display mask.

    Statement layouts emit account identifiers in several forms:

      ``Account Number: 123456789``  → raw = "123456789"  → ``"****6789"``
      ``Account ending in 1234``     → raw = "1234"       → ``"****1234"``
      ``Account Number: ****1234``   → raw = "****1234"   → ``"****1234"``

    The ``raw.tabular_accounts.account_number_masked`` column is contract-
    defined as a last-4 display mask. Storing the full captured token there
    would leak a real institution account number into a column that downstream
    consumers treat as already masked. Apply the reduction at the import
    boundary so the raw schema's privacy contract is preserved.

    Normalisation is load-bearing for privacy and partial-evidence consistency,
    not PDF source-native identity. The output populates the masked raw-account
    field and candidate display; PDF identity is derived separately from the
    document digest and usable statement evidence.

    Returns the original string when fewer than 4 digits are present (e.g. an
    institution-specific token, or a fully-masked "xxxx") so we never silently
    drop a captured value — and never fabricate a short "last 4" that would
    look authoritative to the institution+last4 merge signal.
    """
    if raw is None:
        return None
    stripped = raw.strip()
    if not stripped:
        return None
    digits = "".join(c for c in stripped if c.isdigit())
    if len(digits) < 4:
        return stripped
    return f"****{digits[-4:]}"
