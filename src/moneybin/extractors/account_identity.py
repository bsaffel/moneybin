"""Account-identity value types shared by extractors and services.

Consolidates two things that travel together: the raw identity a source
presents for one account (``SourceAccount``) and the rules for its name and
handle (``account_handle``, ``written_label``, ``first_account_name``).
Both are pure value types and pure functions — no DB, no config — so they
live in ``extractors/``, a layer both the extractor channels (OFX, tabular,
PDF) and ``services/`` (``AccountResolver`` et al.) can import.

Relocated by MB-246 from ``services/account_display_name.py`` and a slice of
``services/account_resolution_types.py``, closing the upward layering
inversion those two modules left in ``extractors/ofx/extractor.py`` (MB-52
slice 1, PR #585): an extractor may not import from ``services/``, so the
value objects both layers need had to move to one either can reach. The
resolver-verdict types that also lived in ``account_resolution_types.py``
(``AccountCandidate``, ``AccountProposal``, ``ResolvedAccount``, the
pending-link types, plus ``is_a_name`` / ``matchable_account_name``) stay there — they depend on
``services.ledger_overlap`` (a DB-touching module) or exist only to serve
``AccountResolver``'s own service-layer contract, and no extractor needs them.
"""

from __future__ import annotations

import csv
import io
import re
import string
import unicodedata
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from functools import lru_cache
from importlib import resources
from itertools import groupby
from typing import Literal

from moneybin.extractors.institution_resolution import institution_display_name

_ACCOUNT_IDENTIFIER_CHARACTERS = frozenset(string.ascii_letters + string.digits)


def normalize_account_identifier(value: str) -> str:
    """Canonical cross-source form for a complete account identifier."""
    return "".join(
        character.upper()
        for character in value
        if character in _ACCOUNT_IDENTIFIER_CHARACTERS
    )


UNNAMED_ACCOUNT_LABEL = "Unnamed account"
"""What every surface shows for an account that has no stored name.

Duplicated as a literal in ``core.dim_accounts.display_name``, because SQL
cannot import it; ``test_dim_accounts_merge.py`` pins the two together. Its
handle is reserved, so no account can be given this name.
"""

#: The shared account-type registry, relative to the installed ``moneybin``
#: package. Same CSV that backs ``seeds.account_type_map``, which
#: ``prep.stg_ofx__accounts`` and ``prep.stg_tabular__accounts`` join.
_TYPE_MAP_RESOURCE = "sqlmesh/models/seeds/account_type_map.csv"

_NON_DIGITS = re.compile(r"[^0-9]")


@lru_cache(maxsize=1)
def _alias_to_category() -> dict[str, str]:
    """Source account-type spelling → the word the model names an account by.

    ``dim_accounts`` reads ``COALESCE(s.account_subtype, w.account_subtype,
    w.account_type)``, and staging fills the subtype from the registry when the
    registry has a finer distinction than the canonical type. Collapsing both
    into one lookup keeps that precedence in one place; a row whose subtype is
    blank (``DEPOSITORY``) resolves to its canonical type, exactly as the
    model's COALESCE does.
    """
    raw = resources.files("moneybin").joinpath(_TYPE_MAP_RESOURCE).read_text()
    return {
        alias: category
        for row in csv.DictReader(io.StringIO(raw))
        if (alias := (row["alias"] or "").strip())
        and (category := (row["account_subtype"] or "").strip() or row["account_type"])
    }


def _stated(value: str | None) -> str | None:
    """``NULLIF(TRIM(value), '')`` — whitespace is silence, not a value."""
    return (value or "").strip() or None


def account_category(source_account_type: str | None) -> str | None:
    """The subtype-or-type ``core.dim_accounts`` names an account by.

    A registered spelling resolves through the shared type map. An unregistered
    one keeps its own word, lowercased — the staging models' ``ELSE
    LOWER(NULLIF(TRIM(...), ''))`` branch. Guessing a canonical type for it
    would invent a classification the sources never stated.
    """
    stated = _stated(source_account_type)
    if stated is None:
        return None
    return _alias_to_category().get(stated.upper(), stated.lower())


def derived_last_four(value: str | None) -> str | None:
    """Last four *digits* of an account number or mask, or None if fewer survive.

    Mirrors the ``REGEXP_REPLACE(..., '[^0-9]', '', 'g')`` guard every source arm
    of ``dim_accounts`` applies. The four-digit floor is what keeps an
    alphanumeric PDF identifier ("ACCT-9Z") from being reported as a last four
    that reads like a bank's.
    """
    digits = _NON_DIGITS.sub("", value or "")
    return digits[-4:] if len(digits) >= 4 else None


MAX_ACCOUNT_NAME_LENGTH = 80

RESERVED_ACCOUNT_HANDLES = frozenset({"unnamed-account", "new"})
"""Handles no account may have.

The first is what MoneyBin shows for an account with no name; ``new`` is the
answer that creates an account in ``--account-binding``.
"""

_APOSTROPHES = dict.fromkeys(map(ord, "'\u2018\u2019\u02bc"))
_ACCOUNT_ID_SHAPE = re.compile(r"[0-9a-f]{12}")
#: ``****12``, ``...77``, ``xx1234``, ``x7777``. One ``x`` needs three digits,
#: so ``X1 Card`` keeps its name.
_MASKED_FRAGMENT = re.compile(
    r"(?:[*\u2022\u00b7\u2026]+|\.{2,}|\b[xX]{2,}|\b[xX](?=\d{3}))[\s-]*\d+"
)
_WORD = re.compile(r"[^\W_]+")
_DIGIT_WORD = r"[^\W\d_]*\d[^\W_]*"
_TIGHT = r"(?:[^\w\s]|_)+"
#: Words holding digits that read as one number: neighbors (``AB123 CD456``), or
#: joined through words without a digit and without a space (``AB12-CD-34``).
_DIGIT_WORD_RUN = re.compile(
    rf"{_DIGIT_WORD}(?:(?:[\W_]+|{_TIGHT}(?:[^\W\d_]+{_TIGHT})+){_DIGIT_WORD})+"
)
_REMOVED = "\0"
_KIND_ACRONYMS = frozenset({"cd", "gic", "hsa", "ira", "isa", "tfsa", "rrsp"})
#: Says only that the account holds money, which is no help in a name.
_UNHELPFUL_KINDS = frozenset({"depository", "other"})


def account_handle(name: str) -> str:
    """The typeable form of an account name: ``Joint Checking`` → ``joint-checking``.

    A pure function of the name, and the same for a name and its own handle.
    Combining marks are kept with their letters, so names in scripts that use
    them stay whole.
    """
    folded = unicodedata.normalize("NFKC", name).translate(_APOSTROPHES).casefold()
    folded = unicodedata.normalize("NFKC", folded).translate(_APOSTROPHES)
    words = "".join(
        character if unicodedata.category(character)[0] in "LMN" else " "
        for character in folded
    )
    return "-".join(words.split())


def handle_refusal(handle: str) -> str | None:
    """Why this handle can never belong to an account, or None when it can."""
    if not any(character.isalpha() for character in handle):
        return "it needs at least one letter"
    if handle in RESERVED_ACCOUNT_HANDLES:
        return "it is reserved"
    if _ACCOUNT_ID_SHAPE.fullmatch(handle):
        return "it looks like an account id"
    return None


def _decimal_digits(text: str) -> int:
    return sum(
        unicodedata.category(character) == "Nd"
        for character in unicodedata.normalize("NFKC", text)
    )


def written_label(label: str | None) -> str | None:
    """A source's text as MoneyBin may write it into a name, else None.

    Drops masked fragments, then every word, run of digit-holding words, and
    stretch without a letter that holds four or more digits, so neither a
    separator nor a letter in the middle hides an account number. None when no
    letter is left or the result could never be an account's handle.
    """
    text = _MASKED_FRAGMENT.sub(" ", label or "")
    for pattern in (_WORD, _DIGIT_WORD_RUN):
        text = pattern.sub(
            lambda match: _REMOVED if _decimal_digits(match[0]) >= 4 else match[0],
            text,
        )
    # As plain digits, so the pass below takes the separators around it too.
    text = text.replace(_REMOVED, "0000")
    kept: list[str] = []
    for has_letters, group in groupby(
        text, key=lambda character: unicodedata.category(character)[0] in "LM"
    ):
        run = "".join(group)
        kept.append(run if has_letters or _decimal_digits(run) < 4 else " ")
    # Brackets and joiners left hanging by a removed fragment.
    name = re.sub(r"\(\s*\)|\[\s*\]", " ", "".join(kept))
    name = " ".join(name.split())
    if name != " ".join((label or "").split()):
        name = name.strip(" -\u2013\u2014:,;/|#([")
    name = name[:MAX_ACCOUNT_NAME_LENGTH].strip()
    if handle_refusal(account_handle(name)) is not None:
        return None
    return name


def numbered_name(base: str, number: int) -> str:
    """``base`` with a number that sets it apart, within the length limit."""
    suffix = f" {number}"
    name = f"{base[: MAX_ACCOUNT_NAME_LENGTH - len(suffix)].rstrip()}{suffix}"
    if number < 1000 and written_label(name) != name:
        # The number would join trailing digits into a run of four.
        base = re.sub(r"[\W\d_]+$", "", base) or "Account"
        name = f"{base[: MAX_ACCOUNT_NAME_LENGTH - len(suffix)].rstrip()}{suffix}"
    return name


@dataclass(frozen=True, slots=True)
class FirstName:
    """The first name MoneyBin proposes for an account, before it is made unique."""

    name: str
    origin: Literal["confirmed", "source_label", "suggested"]
    ask: bool
    """Whether the user should be asked about it later."""


def first_account_name(
    *,
    given_name: str | None = None,
    source_label: str | None = None,
    institution_name: str | None = None,
    category: str | None = None,
) -> FirstName:
    """The name given at import, else the source's own label, else a suggestion."""
    if given_name:
        return FirstName(given_name, "confirmed", ask=False)
    if (label := written_label(source_label)) is not None:
        changed = label != " ".join((source_label or "").split())
        return FirstName(label, "source_label", ask=changed)
    kind = (category or "").strip()
    if kind.lower() in _UNHELPFUL_KINDS:
        kind = ""
    kind = " ".join(
        word.upper() if word.lower() in _KIND_ACRONYMS else word[:1].upper() + word[1:]
        for word in kind.split()
    )
    institution = institution_display_name(institution_name)
    parts = [part for text in (institution, kind) if (part := written_label(text))]
    suggestion = written_label(" ".join(parts)) or "Account"
    return FirstName(suggestion, "suggested", ask=True)


@dataclass(frozen=True, slots=True)
class AccountNameFacts:
    """What a source says about an account that can suggest a name for it.

    Carried on a :class:`SourceAccount` so each channel states them where it
    knows which spelling of the institution is the display one.
    """

    institution_name: str | None = None
    category: str | None = None


@dataclass(frozen=True)
class SourceAccount:
    """One source account presented to the resolver.

    ``source_account_key`` is the source's native key (OFX number, CSV slug,
    Plaid token, or PDF document digest) — the ``source_native`` ref_value
    staging joins on.
    PII fields (``account_number``) are used as scoped confirmers and never logged.
    """

    source_type: str
    source_origin: str
    source_account_key: str
    source_label: str | None = None
    """The account's name as the source wrote it; None when the source has none.

    Never a placeholder built from the filename, institution or type. Free text
    that can hold an account number: pass it through ``written_label`` before
    storing or showing it."""
    given_name: str | None = None
    """The name a person gave this account while confirming the import."""
    account_number: str | None = None
    last_four: str | None = None
    institution: str | None = None
    persistent_token: str | None = None
    legacy_source_account_key: str | None = None
    """A superseded source key that may nominate a review candidate, never adopt."""
    legacy_source_origin: str | None = None
    """The origin that scoped ``legacy_source_account_key`` before replacement."""
    legacy_source_account_key_is_filename_alias: bool = False
    """Whether the legacy key came from an anchorless PDF filename alias."""
    source_file: str | None = None
    """Canonical source path used only to recover a proven historical PDF tuple."""
    unpinned_account_key: str | None = None
    """The key this source derives on its own, when a pin made it use another.

    A pinned import borrows the key its account already answers to so the rows
    dedup, which leaves nothing on record identifying THIS file. Carried here so
    the resolver can also link the derived key, and an unpinned re-import of the
    same file still recognises the account instead of asking or minting."""

    name_facts: AccountNameFacts | None = None
    """What to suggest a name from when the source has no usable label.

    Never a resolution signal. Distinct from ``institution`` above, which is the
    spelling matching compares and can be a slug or routing code."""

    explicit_account_id: str | None = None
    force_standalone: bool = False
    """User declared this a NEW standalone account: mint fresh, skip the
    weak-candidate merge pass. Set by an import-time ``account_bindings`` entry
    of ``"new"``. Still idempotent on re-import (adopts an existing
    source_native above)."""

    def __post_init__(self) -> None:
        """Canonicalize a blank last four to None — they mean the same thing.

        ``PlaidSyncAccount.mask`` declares only a maximum length, so the sync server
        can send ``""`` or ``"  "``; a source that writes an empty column
        produces the same. All answer the last4 rung with silence, but the
        resolver asks whether that answer is missing in two conventions — ``is
        None`` at the quarantine gates, falsy at the lookup and reissue passes —
        and neither ``"" is None`` nor ``bool("  ")`` agrees. Canonicalizing here
        is what keeps the two from disagreeing, rather than requiring every
        present and future consumer to pick the right one.

        Stripping, not just an empty-string test: a whitespace-only mask is
        truthy and non-None, so it would clear the quarantine gate that ``""``
        cannot. Padding around real digits is the same defect one step along —
        the last4 lookup matches exactly, so ``" 1234 "`` would mint a second
        account for a ledger that already has one.
        """
        if self.last_four is not None:
            stripped = self.last_four.strip()
            object.__setattr__(self, "last_four", stripped or None)


@dataclass(frozen=True)
class IncomingTransaction:
    """One normalized incoming row available before an account is resolved.

    Relocated by MB-52 slice 3 from ``services/ledger_overlap.py``, alongside
    ``SourceAccount`` above: every extractor channel builds these before an
    account exists to compare them against, so the type has to live where an
    extractor can reach it. ``probe_incoming_ledger_overlap`` (still in
    ``ledger_overlap.py`` — it queries the DB) is the only consumer.
    """

    transaction_date: date
    amount: Decimal
    currency_code: str | None


# Five digits, counted across any single NON-ALPHANUMERIC separator. Four is
# the masked last-four banks print (and the shape of a year), so it stays;
# anything longer in an account label is a number, not a label.
#
# **A whole word ends an account number. Nothing else does.**
#
# That sentence is the rule, and it is the fourth attempt at it. The first three
# each described the *gap* between two digits and each shipped a leak: "-", then
# any single non-alphanumeric ("." "/" "_"), then any run of three ("12AB34CD56"
# masked but "12ABCD34EFGH56" did not). Every one was a guess about how account
# numbers are punctuated, and an issuer who punctuated them differently walked
# straight through. Stop guessing at the gap's *shape* and name what actually
# separates two labels: a word.
#
# So a run of digits continues across a gap that is either
#
#   - whitespace-free  — "12ABCD34", "1234-5678", "12X3456789": letters and
#     punctuation inside one token are part of the identifier, however long; or
#   - letter-free      — "4111 1111 1111", "1234 - 5678": spacing and
#     punctuation between digit groups, however long.
#
# and stops at a gap that is neither, which is exactly a whitespace-delimited
# alphabetic word: "Checking 1234 Savings 5678" stays two safe four-digit
# tokens, and "Retirement Plan 2024 Rewards" keeps its name instead of collapsing to
# "****2024".
#
# Every quantifier here must have exactly one way to match a given gap, because
# this runs on file-supplied labels and a failed match backtracks through every
# alternative. An earlier version wrote the second branch as
# `[^0-9A-Za-z]*\s[^0-9A-Za-z]*`, whose leading run can itself match whitespace
# — so a run of N spaces had N places to put the `\s`, and a label that ended up
# not matching cost 2^N. 165 characters took half a second; every further pair
# of spaces doubled it. Excluding whitespace from the leading run pins `\s` to
# the *first* one, which leaves a single parse. The two branches are disjoint on
# whitespace count (zero vs. at least one), so no gap can take both.
#
# The leading and trailing [A-Za-z]* take the rest of the token, so "X12345678"
# masks whole rather than leaving an "X" stub that publishes the prefix.
#
# The cost is over-masking a decimal in a label ("Balance 1234.56"). That is the
# right side to err on: an over-masked label is legible, an under-masked one is
# an account number.
_ACCOUNT_NUMBER_GAP = r"(?:[^\s\d]*|[^\s0-9A-Za-z]*\s[^0-9A-Za-z]*)"
# The lookbehind is the other half of keeping this linear. Without it the
# leading [A-Za-z]* is retried from every character of a long letter run,
# rescanning the whole run each time — quadratic, 1.2s on a 20k-character label,
# and labels come from the file. A match can only begin where the identifier
# does, so requiring a non-alphanumeric (or string start) before it makes every
# interior retry fail in O(1) instead of O(n). It changes no result: a match
# that could start mid-token is already found from that token's start, where the
# greedy prefix covers the same span.
_EMBEDDED_ACCOUNT_NUMBER = re.compile(
    rf"(?<![0-9A-Za-z])[A-Za-z]*\d(?:{_ACCOUNT_NUMBER_GAP}\d){{4,}}[A-Za-z]*"
)


def mask_embedded_account_number(label: str) -> str:
    """Mask an account number embedded in a derived account label.

    ``parse_account_label`` lifts out a *recognized masked* last-four —
    ``(...7777)``, ``x7777``, a bare trailing group — so the shapes it leaves
    behind are the ones that matter, and grouping is what makes them dangerous:
    ``Checking 4111 1111 1111 1111`` loses only its final token and arrives as
    ``Checking 4111 1111 1111``, twelve digits of a card number in a field
    declared ``USER_NOTE`` and shown unmasked wherever a mint is reported.

    Masks the run rather than the whole string, because naming what was created
    is the entire purpose of the field: "Checking 987654321098" has to become
    "Checking ****1098", not "****1098". The kept four are the run's last four
    *digits*, so a grouped number, a contiguous one, and an alphanumeric one
    mask alike — and the suffix stays four digits, the form every other masked
    surface in the codebase shows.
    """

    def _mask(match: re.Match[str]) -> str:
        digits = re.sub(r"\D", "", match.group())
        return f"****{digits[-4:]}"

    return _EMBEDDED_ACCOUNT_NUMBER.sub(_mask, label)
