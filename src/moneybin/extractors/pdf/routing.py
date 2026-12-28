"""Routing state machine for PDF import (Task 9).

Orchestrates the Phase 2a decision: can this PDF route to
``raw.tabular_transactions`` (deterministic-extraction path)?

``outcome="seed"`` means only "no transactions route". The import service
decides what follows: it stores a document that is not a statement in
``raw.pdf_seeds`` and fails every unreadable statement (smart-import-recovery.md
Requirement 2).

State machine:

  PdfDocument
    → fingerprint
    → match in app.pdf_formats?
        yes: replay saved recipe → rows
        no:  auto-derive recipe → rows
    → confidence score ≥ threshold?
        no:  RouteDecision(seed, reason="low_confidence")
        yes: capture metadata
             reconcile?
                 pass: RouteDecision(transactions, recipe, rows, metadata)
                 fail (matched recipe): RouteDecision(seed, reason="replay_reconciliation_failed",
                                                      replay_guard_failed=True)
                 fail (auto-derived):   RouteDecision(seed, reason="reconciliation_failed")
    → self-heal (saved recipes only, see _self_heal_trigger):
        reconciliation failed, or the replay reconciled but read an account
        id carrying no digits → re-derive from the document and accept the
        fresh recipe only if it clears the same gate; else keep the replayed
        decision.

Confidence model is intentionally permissive in Phase 2a — reconciliation is
the primary gate.  Phase 2b will introduce per-row partial-fill signals when
LLM extraction enters the loop.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, replace
from datetime import date
from decimal import Decimal
from typing import Any, Literal

from pydantic import ValidationError

from moneybin.database import Database
from moneybin.extractors.account_identity import IncomingTransaction
from moneybin.extractors.pdf.auto_derive import (
    _ROW_SPLIT,  # pyright: ignore[reportPrivateUsage]  # same cell split as derivation
    _is_transactional_header,  # pyright: ignore[reportPrivateUsage]  # one header rule
    credit_card_markers,
    derivation_failure_reason,
    derive_recipe,
    locate_underivable_rows,
    recipe_polarity_fits,
)
from moneybin.extractors.pdf.column_names import (
    AMOUNT_NAME_RE as _AMOUNT_NAME_RE,
)
from moneybin.extractors.pdf.column_names import (
    CREDIT_NAME_RE as _CREDIT_NAME_RE,
)
from moneybin.extractors.pdf.column_names import (
    DEBIT_NAME_RE as _DEBIT_NAME_RE,
)
from moneybin.extractors.pdf.column_names import (
    DESC_NAME_RE as _DESC_NAME_RE,
)
from moneybin.extractors.pdf.column_names import (
    POST_DATE_NAME_RE as _POST_DATE_NAME_RE,
)
from moneybin.extractors.pdf.column_names import (
    RUNNING_BALANCE_NAME_RE as _RUNNING_BALANCE_NAME_RE,
)
from moneybin.extractors.pdf.confidence import is_high_confidence, score
from moneybin.extractors.pdf.fingerprint import compute_fingerprint, match_format
from moneybin.extractors.pdf.ir import PdfDocument
from moneybin.extractors.pdf.metadata import (
    DEFAULT_ANCHORS,
    SignConvention,
    StatementMetadata,
    capture_metadata,
    read_amount_cell,
)
from moneybin.extractors.pdf.recipe import (
    FieldExtraction,
    Recipe,
    UnplacedRow,
    describe_unplaced,
    execute_recipe,
    group_anchors,
)
from moneybin.extractors.pdf.reconciliation import reconcile
from moneybin.metrics.registry import (
    PDF_EXTRACTION_CONFIDENCE,
    PDF_RECIPE_HIT_TOTAL,
    PDF_REPLAY_GUARD_FAILURE_TOTAL,
    PDF_SELF_HEAL_TOTAL,
)
from moneybin.repositories.pdf_formats_repo import PdfFormat, PdfFormatsRepo

logger = logging.getLogger(__name__)

#: Metadata placeholder for derive_recipe, which documents its StatementMetadata
#: parameter as forward-compatible and unused. Safe to share: the dataclass is
#: frozen.
_EMPTY_METADATA = StatementMetadata(
    account_id=None,
    period_start=None,
    period_end=None,
    opening_balance=None,
    closing_balance=None,
)

_LEGACY_DEFAULT_METADATA_FIELDS = (
    "account_id",
    "period_start",
    "period_end",
    "opening_balance",
    "closing_balance",
)
_ADDED_DEFAULT_METADATA_FIELDS = (
    "account_label",
    "account_type",
    "product_name",
    "routing_number",
    "currency_code",
)
_HISTORICAL_DEFAULT_ACCOUNT_ID_ANCHORS = [
    r"Account\s+Number[:\s]+([\dXx*]{3,}(?:[ -][\dXx*]{3,})*)(?![-\w*])",
    *DEFAULT_ANCHORS["account_id"][1:],
]
# Its first pattern took any line ending in a date as the period end.
_HISTORICAL_DEFAULT_PERIOD_END_ANCHORS = [
    r"(?:through|to|–|-)\s+(\d{2}/\d{2}/\d{4})\s*$",
    DEFAULT_ANCHORS["period_end"][3],  # "To:"
    DEFAULT_ANCHORS["period_end"][1],  # "Opening/Closing Date"
]


def _replay_metadata_anchors(
    recipe: Recipe, recipe_origin: str | None
) -> dict[str, list[str]] | None:
    """Upgrade anchors only on recipes frozen from a prior default set."""
    grouped = group_anchors(recipe.metadata_anchors)
    if (
        recipe_origin == "detected"
        and grouped
        and grouped.get("period_end") == _HISTORICAL_DEFAULT_PERIOD_END_ANCHORS
    ):
        grouped["period_end"] = list(DEFAULT_ANCHORS["period_end"])
    if (
        recipe_origin != "detected"
        or not grouped
        or any(
            grouped.get(field) != DEFAULT_ANCHORS[field]
            for field in _LEGACY_DEFAULT_METADATA_FIELDS
            if field != "account_id"
        )
        or grouped.get("account_id")
        not in (
            DEFAULT_ANCHORS["account_id"],
            _HISTORICAL_DEFAULT_ACCOUNT_ID_ANCHORS,
        )
    ):
        return grouped
    augmented = {name: list(patterns) for name, patterns in grouped.items()}
    augmented["account_id"] = list(DEFAULT_ANCHORS["account_id"])
    for field in _ADDED_DEFAULT_METADATA_FIELDS:
        augmented.setdefault(field, list(DEFAULT_ANCHORS[field]))
    return augmented


# ---------------------------------------------------------------------------
# Types
# ---------------------------------------------------------------------------

_Reason = Literal[
    "passed",
    "low_confidence",
    "no_transaction_table",  # not a transaction document at all (e.g. positions statement)
    "transaction_table_underivable",  # IS transaction-shaped; derivation failed — Phase 2b bridge
    "reconciliation_failed",  # auto-derived recipe failed reconciliation
    "replay_reconciliation_failed",  # saved recipe stopped reconciling — Phase 2b bridge
    "metadata_incomplete",  # opening or closing balance not captured
    "no_rows",  # recipe matched zero rows
    "unsupported_number_format",  # executor doesn't yet handle this locale
]
# Note: a saved recipe failing Recipe.model_validate is NOT a terminal reason —
# the router logs a warning and falls through to auto-derive, then reports the
# auto-derive outcome via the appropriate reason above.

# Where the recipe the pipeline executes came from. Drives metadata-anchor use
# and replay-metric/reason semantics in _run_recipe_pipeline (see its docstring).
RecipeSource = Literal["replay", "auto_derive", "bridge"]


@dataclass(frozen=True)
class RouteDecision:
    """Outcome of the Phase 2a routing state machine."""

    outcome: Literal["transactions", "seed"]
    recipe: Recipe | None
    rows: list[dict[str, Any]]
    metadata: StatementMetadata
    confidence: float
    reason: _Reason
    replay_guard_failed: bool = False
    # saved_format.name when a saved format matched (Replay path); None on auto-derive.
    # The service uses this to decide whether to persist a new recipe (first contact).
    matched_format_name: str | None = None
    # Layout fingerprint computed once at the head of route_pdf_import. Threading
    # it through here avoids the importing service having to recompute it (one
    # O(tables × rows) pass) and removes the risk of divergent results if the
    # doc were somehow mutated between calls. None on early seed returns that
    # short-circuit before the fingerprint is computed.
    fp: dict[str, Any] | None = None
    # Card-statement disclosures matched on this document (empty when not a card).
    # The service surfaces these as the evidence behind a negative_is_income
    # proposal — an inversion the user cannot see the basis for is not reviewable.
    card_markers: tuple[str, ...] = ()
    # True when a saved recipe was found stale and repaired by re-deriving from
    # this document — either because it stopped reconciling or because it
    # captured a digit-free account id (see _self_heal_trigger). The recipe on
    # this decision is then the FRESH one, not what app.pdf_formats holds, so
    # the service must persist it via bump_version rather than record_use alone.
    rederived: bool = False
    # The sign convention the repaired recipe REPLACED, when re-derivation
    # changed it; None when the repair kept the convention (the common case).
    # Non-None is the signal that this decision must not load until a human
    # ratifies the flip — see _gate_pdf_sign_convention, which cannot infer it:
    # decision.recipe already carries the NEW convention by the time it looks.
    rederived_from_sign: str | None = None
    # Why the repair happened, in the words the service writes to app.audit_log.
    # Set only when rederived is True. The service cannot infer it: by the time
    # it persists, both triggers look identical on the decision.
    rederived_reason: str | None = None
    # Transaction rows the recipe could not place, and how many it read in all.
    # A decision with any never loads.
    unplaced: tuple[UnplacedRow, ...] = ()
    rows_read: int = 0
    # The (page, line) of each row on a decision that loads.
    placed_at: tuple[tuple[int, int], ...] = ()
    # The anchors ``metadata`` was captured with, to re-read it under another
    # sign convention. None means the default anchors.
    metadata_anchors: dict[str, list[str]] | None = None

    @property
    def unplaced_summary(self) -> str | None:
        """Which rows were not placed and why, with no text from the file."""
        if not self.unplaced:
            return None
        return describe_unplaced(self.unplaced, self.rows_read)

    @property
    def reason_detail(self) -> str:
        """The reason code, then ``: `` and the unplaced rows when there are any."""
        summary = self.unplaced_summary
        return self.reason if summary is None else f"{self.reason}: {summary}"


def pdf_account_type(decision: RouteDecision) -> str | None:
    """The account_type a PDF import stamps on ``raw.tabular_accounts``.

    A ``negative_is_income`` recipe carries a "this is a credit card" verdict:
    either human-confirmed on the deterministic rung (the ``--confirm`` sign
    gate) or agent-authored via the bridge recipe, which reaches
    ``ImportService._import_pdf_transactions`` through
    ``ImportService.apply_pdf_bridge_response`` → ``route_forced_recipe`` and
    does NOT run the sign gate. Either way ``credit`` follows from the
    recipe's own convention — a fact about the account, not a guess. prep
    normalizes it through ``seeds.account_type_map`` like every other
    source's spelling.

    Tolerates a missing recipe rather than asserting one:
    ``derive_pdf_source_account`` also calls this, and it runs on a decision
    whose recipe the caller may not have narrowed yet. A recipe-less decision
    has stated no convention, so the document's own captured type is the
    answer.

    It does NOT drive liability signing, despite the shared word: PDF balances
    reach ``core.fct_balances`` through the tabular_balances CTE, which applies
    no type-based negation at all (the ``IN ('credit','loan')`` negation is
    scoped to plaid_balances). This value feeds ``account_name`` and the
    ``accounts --type`` filter — which is why the mint report reads it here too,
    from the one expression, rather than deriving a second answer.
    """
    if decision.recipe is not None and (
        decision.recipe.sign_convention == "negative_is_income"
    ):
        return "credit"
    return decision.metadata.account_type


# ---------------------------------------------------------------------------
# Confidence helpers
# ---------------------------------------------------------------------------

# Canonical-key regexes live in column_names (imported above) so both
# auto_derive (header → sign convention) and routing (header → canonical
# row-dict key) stay in sync when a header synonym is added. The rows in
# RouteDecision.rows use canonical names ("date", "amount", "debit",
# "credit", "post_date", "description") regardless of what the original
# PDF column headers were called ("Transaction Amount" / "Withdrawals"
# / "Deposit"), so reconcile() and the service layer can both read by
# stable keys instead of re-implementing the same regexes.
#
# "Posting Date" / "Post Date" deserve a separate regex from the generic
# date column: credit-card statements expose BOTH "Transaction Date" and
# "Posting Date", and without splitting them both columns would collapse
# to a single "date" key and the row loop would overwrite the transaction
# date with the posting date.


def _canonical_key(field: FieldExtraction) -> str:
    """Map a recipe FieldExtraction to the canonical row-dict key."""
    name = field.name
    if field.cast != "date" and _RUNNING_BALANCE_NAME_RE.fullmatch(name):
        return "balance"
    if field.cast == "date":
        if _POST_DATE_NAME_RE.search(name):
            return "post_date"
        return "date"
    if field.cast in ("decimal", "int"):
        if _DEBIT_NAME_RE.search(name):
            return "debit"
        if _CREDIT_NAME_RE.search(name):
            return "credit"
        if _AMOUNT_NAME_RE.search(name):
            return "amount"
    if _DESC_NAME_RE.search(name):
        return "description"
    return name.lower()


# DECIMAL(18,2) holds sixteen digits before the point; stay clear of rounding up.
_BALANCE_LIMIT = Decimal(10) ** 16 - 1
_AMOUNT_FIELD_KEYS: frozenset[str] = frozenset({"amount", "debit", "credit"})


def is_amount_field(field: FieldExtraction) -> bool:
    """True if the field extracts a numeric transaction amount.

    The single definition of "amount field", shared by the confidence model
    (required-fields gate) and the Phase 2b bridge parser (which rejects an
    agent recipe lacking one — otherwise confidence passes on the date field
    alone and a zero-delta statement reconciles all-zero rows). Public because
    ``bridge.parse_bridge_response`` imports it for that gate.
    """
    return (
        field.cast in ("decimal", "int") and _canonical_key(field) in _AMOUNT_FIELD_KEYS
    )


def is_primary_date_field(field: FieldExtraction) -> bool:
    """True if the field is the primary transaction date (canonical ``date``).

    A ``post_date``-only recipe does NOT qualify: the loader writes ``row['date']``
    into the NOT NULL ``transaction_date`` column, so the bridge parser requires
    a primary date field to reject an amount-only/post-date-only recipe with a
    clean error rather than a downstream DB constraint failure. Public because
    ``bridge.parse_bridge_response`` imports it for that gate.

    Requires ``cast == "date"`` (mirroring ``is_amount_field``'s cast check):
    ``_canonical_key`` maps a non-date-cast field named "Date" to ``date`` via
    its fallback, but ``execute_recipe`` only date-parses ``cast == "date"``
    fields, so a str/int "Date" would write an unparsed value to the column.
    """
    return field.cast == "date" and _canonical_key(field) == "date"


def amount_shape_matches_sign_convention(
    fields: list[FieldExtraction], sign_convention: str
) -> bool:
    """True if the recipe's amount fields match the keys ``reconcile`` reads for the convention.

    ``reconciliation._sum_pre_normalization`` reads convention-specific canonical
    keys: only ``amount`` for ``negative_is_expense``/``negative_is_income``, only
    ``credit``/``debit`` for ``split_debit_credit``. A recipe that declares one
    convention but supplies the other shape (e.g. ``negative_is_expense`` with only
    debit/credit, or ``split_debit_credit`` with only ``amount``) sums absent keys
    to 0, so a zero-delta statement reconciles and the loader writes every amount as
    0. The bridge parser rejects such a mismatch up front. Kept beside
    ``_canonical_key`` (the canonical-key authority ``reconcile`` also reads by) so
    the two cannot drift. Public because ``bridge.parse_bridge_response`` imports it.
    """
    if sign_convention in ("negative_is_expense", "negative_is_income"):
        return any(
            f.cast in ("decimal", "int") and _canonical_key(f) == "amount"
            for f in fields
        )
    # split_debit_credit — reconcile reads the credit/debit keys, not amount.
    return any(
        f.cast in ("decimal", "int") and _canonical_key(f) in ("debit", "credit")
        for f in fields
    )


def metadata_under_sign(
    decision: RouteDecision, doc: PdfDocument, sign_convention: SignConvention
) -> StatementMetadata:
    """Re-read the balances of a loading statement under an overriding sign.

    CR and DR swap meaning with the convention. Balances that then stop adding
    up with the rows have no knowable sign, so both come back None.
    """
    reread = capture_metadata(
        "\n".join(doc.text_lines),
        anchors=decision.metadata_anchors,
        sign_convention=sign_convention,
    )
    known = reconcile(decision.rows, reread, sign_convention).passed
    return replace(
        decision.metadata,
        opening_balance=reread.opening_balance if known else None,
        closing_balance=reread.closing_balance if known else None,
    )


def normalize_pdf_amount(row: dict[str, Any], sign_convention: str) -> Decimal:
    """Return one PDF row's canonical amount before or during loading."""
    zero = Decimal("0")
    if sign_convention == "split_debit_credit":
        return Decimal(str(row.get("credit", zero))) - Decimal(
            str(row.get("debit", zero))
        )
    amount = Decimal(str(row.get("amount", zero)))
    return -amount if sign_convention == "negative_is_income" else amount


def normalize_pdf_balance(
    row: dict[str, Any], sign_convention: SignConvention
) -> Decimal | None:
    """One row's running balance under the statement's sign, or None if unreadable."""
    printed = read_amount_cell(str(row.get("balance", "")), sign_convention)
    if printed is None or abs(printed) >= _BALANCE_LIMIT:
        return None
    signed = -printed if sign_convention == "negative_is_income" else printed
    return signed.quantize(Decimal("0.01"))


def incoming_pdf_transactions(
    decision: RouteDecision,
) -> tuple[IncomingTransaction, ...]:
    """Normalize routed PDF rows for pre-load candidate evidence."""
    if decision.recipe is None:
        return ()
    transactions: list[IncomingTransaction] = []
    for row in decision.rows:
        transaction_date = row.get("date")
        if not isinstance(transaction_date, date):
            continue
        currency = decision.metadata.currency_code
        transactions.append(
            IncomingTransaction(
                transaction_date=transaction_date,
                amount=normalize_pdf_amount(row, decision.recipe.sign_convention),
                currency_code=str(currency) if currency is not None else None,
            )
        )
    return tuple(transactions)


def _canonicalize_rows(
    recipe: Recipe, rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Map each row's PDF-header keys to canonical names (date/amount/etc.).

    Build the per-field mapping once from recipe.fields and reuse it across
    every row so the work is O(rows · fields) once, not per-cell-per-call.

    Multiple source columns can canonicalise to ``description`` — a wrapped row
    reconstructed by shape splits into several middle cells (merchant + a
    post-date or reference column), each named ``Description_n`` so
    ``execute_recipe`` keeps them distinct, and every such name matches
    ``DESC_NAME_RE``. Their values are JOINED in field order rather than
    overwritten, so no merchant/detail component is silently dropped. Only
    ``description`` is joined: it is the sole string-cast key a recipe can
    legitimately repeat (two ``amount``/``date`` columns would be a malformed
    recipe, and joining cast Decimals/dates is meaningless).
    """
    if not rows:
        return rows
    key_map = {f.name: _canonical_key(f) for f in recipe.fields}
    canonical: list[dict[str, Any]] = []
    for row in rows:
        merged: dict[str, Any] = {}
        for k, v in row.items():
            ckey = key_map.get(k, k.lower())
            if ckey == "description" and ckey in merged:
                merged[ckey] = f"{merged[ckey]} {v}".strip()
            else:
                merged[ckey] = v
        canonical.append(merged)
    return canonical


def _compute_confidence(recipe: Recipe, rows: list[dict[str, Any]]) -> float:
    """Compute confidence from recipe fields and extracted rows.

    Phase 2a simplification: since execute_recipe only emits rows where all
    fields matched, per-field "filled" is binary — a field either produced at
    least one non-None value (i.e. any rows exist) or it didn't (no rows).
    Required fields are date + amount/debit+credit; everything else is important.
    """
    required_total = 0
    important_total = 0

    for f in recipe.fields:
        is_date = f.cast == "date"
        # `f.name` carries the original PDF column header ("Transaction
        # Amount", "Withdrawals", "Deposits", "Post Date" …); a literal
        # lowercase compare against {"amount","debit","credit"} would never
        # match those, defeating the required-fields gate. is_amount_field uses
        # _canonical_key so the same canonicalisation that maps row keys also
        # drives the confidence model.
        is_amount = is_amount_field(f)
        if is_date or is_amount:
            required_total += 1
        else:
            important_total += 1

    # Binary fill: all fields are filled if any rows were extracted.
    required_filled = required_total if rows else 0
    important_filled = important_total if rows else 0

    return score(
        required_filled=required_filled,
        required_total=required_total,
        important_filled=important_filled,
        important_total=important_total,
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def has_transaction_header(doc: PdfDocument) -> bool:
    """True when *doc* prints a transaction header, with or without rows under it.

    Reads the raw text too: the extractor drops a ruled table that has a header
    and no rows, so such a header survives only in ``text_lines``.
    """
    return any(_is_transactional_header(table.header) for table in doc.tables) or any(
        _is_transactional_header(re.split(_ROW_SPLIT, line.strip()))
        for line in doc.text_lines
    )


def route_pdf_import(doc: PdfDocument, db: Database) -> RouteDecision:
    """Run the Phase 2a state machine and return a routing decision.

    Args:
        doc: Parsed PDF document (Phase 1 IR).
        db: Open Database instance; used only for ``PdfFormatsRepo`` reads.

    Returns:
        A ``RouteDecision`` whose ``outcome`` is either ``"transactions"`` or
        ``"seed"``.  On ``"seed"``, ``reason`` explains why; the caller decides
        whether the document is stored or refused.
    """
    document_text = "\n".join(doc.text_lines)

    # ------------------------------------------------------------------
    # 1. Fingerprint + format lookup
    # ------------------------------------------------------------------
    fp = compute_fingerprint(doc)
    repo = PdfFormatsRepo(db)
    saved_format = match_format(fp, repo)

    is_replay = saved_format is not None
    recipe: Recipe | None = None

    if saved_format is not None:
        # Try to deserialise the saved recipe. Validation failure is not fatal —
        # it may mean the schema evolved; fall through to auto-derive and log a
        # warning (Req 19: no silent failure).
        try:
            recipe = Recipe.model_validate(saved_format.extraction_recipe)
        except ValidationError:
            logger.warning(
                f"Saved recipe for format {saved_format.name!r} failed "
                f"model_validate — falling back to auto-derive"
            )
            recipe = None
            is_replay = False  # treat as auto-derive for replay_guard semantics
            # Clear saved_format too so the success path below doesn't set
            # matched_format_name from this invalid saved row — the service
            # treats a populated matched_format_name as "this is a replay,
            # skip save_new", which would leave the broken recipe in place
            # for every future import.
            saved_format = None

    if recipe is not None and not recipe_polarity_fits(recipe, doc):
        # The fingerprint matched but the sign convention doesn't fit this
        # document — see recipe_polarity_fits. Fall through to auto-derive, whose
        # own all-positive guard refuses the document instead of importing every
        # charge with its sign inverted.
        logger.warning(
            f"Saved recipe {saved_format.name!r} is negative_is_expense but this "
            f"document has no negative amounts — refusing to replay"
            if saved_format is not None
            else "Refusing to replay a sign-mismatched recipe"
        )
        recipe = None
        is_replay = False
        saved_format = None

    if recipe is None:
        # Auto-derive: metadata not yet captured; derive_recipe accepts an
        # empty StatementMetadata (documented as forward-compatible unused).
        recipe = derive_recipe(doc, _EMPTY_METADATA)
        if recipe is None:
            # derive_recipe collapses every failure into None. Ask why it failed
            # so the three outcomes stay apart — not a statement, a locale the
            # executor can't replay (the bridge provably can't help), or a
            # statement the deterministic rung couldn't crack (bridge).
            reason = derivation_failure_reason(doc)
            unplaced, rows_read = (
                locate_underivable_rows(doc, _EMPTY_METADATA)
                if reason == "transaction_table_underivable"
                else ((), 0)
            )
            return RouteDecision(
                outcome="seed",
                recipe=None,
                rows=[],
                metadata=StatementMetadata(
                    account_id=None,
                    period_start=None,
                    period_end=None,
                    opening_balance=None,
                    closing_balance=None,
                ),
                confidence=0.0,
                reason=reason,
                unplaced=unplaced,
                rows_read=rows_read,
                # matched_format_name stays None: early return before saved_format lookup
                fp=fp,
                card_markers=credit_card_markers(doc),
            )

    # Steps 2-5 (execute → reconcile) are shared with the Phase 2b
    # bridge-apply path; see _run_recipe_pipeline.
    matched_name = saved_format.name if saved_format is not None else None
    decision = _run_recipe_pipeline(
        recipe,
        document_text,
        fp,
        line_positions=doc.line_positions,
        recipe_source="replay" if is_replay else "auto_derive",
        recipe_origin=saved_format.source if saved_format is not None else None,
        matched_format_name=matched_name,
        card_markers=credit_card_markers(doc),
    )

    if saved_format is not None:
        trigger = _self_heal_trigger(decision)
        if trigger is not None:
            healed = _attempt_self_heal(
                doc, document_text, fp, saved_format, decision, trigger=trigger
            )
            if healed is not None:
                return healed
    return decision


@dataclass(frozen=True)
class _SelfHealTrigger:
    """Why a saved recipe is being re-derived, in the two vocabularies it needs.

    ``log_phrase`` completes the sentence "Saved format 'x' …" in the transient
    operator log. ``audit_reason`` is the durable one — the service writes it
    through ``bump_version`` into app.audit_log, which is what ``system audit``
    replays to an operator months later. They are separate fields because one
    hardcoded reason for both triggers made that durable row assert a
    reconciliation failure for a statement that reconciled to the cent.
    """

    log_phrase: str
    audit_reason: str


_RECONCILIATION_FAILED = _SelfHealTrigger(
    log_phrase="failed reconciliation",
    audit_reason=(
        "saved recipe stopped reconciling; re-derived from the "
        "statement and proven against it"
    ),
)

_ROWS_UNPLACED = _SelfHealTrigger(
    log_phrase="could not place every row",
    audit_reason=(
        "saved recipe could not place every row; re-derived from the "
        "statement and proven against it"
    ),
)

_DIGITLESS_ACCOUNT_ID = _SelfHealTrigger(
    log_phrase="captured an account id with no digits",
    audit_reason=(
        "saved recipe read the account number as a digit-free mask; "
        "re-derived from the statement and proven against it"
    ),
)


def _self_heal_trigger(decision: RouteDecision) -> _SelfHealTrigger | None:
    """Why this replay should be re-derived; None to leave it be.

    The triggers share one cause — a saved recipe is a frozen snapshot of the
    derivation logic, so a fix to auto_derive can never reach it — and so share
    one repair. They differ only in how the staleness shows up.
    """
    if decision.unplaced:
        return _ROWS_UNPLACED
    if decision.reason == "replay_reconciliation_failed":
        return _RECONCILIATION_FAILED
    if _captured_a_digitless_account_id(decision):
        return _DIGITLESS_ACCOUNT_ID
    return None


def _has_digits(value: str | None) -> bool:
    """True when *value* is present and carries at least one digit."""
    return value is not None and any(char.isdigit() for char in value)


def _captured_a_digitless_account_id(decision: RouteDecision) -> bool:
    """True when a replay captured an account id carrying no digits.

    A masked account line ("Account Number: XXXX XXXX XXXX 1234") read by an
    anchor that stops at the first whitespace yields the bare mask. The rows
    still reconcile to the cent, so no other signal notices — but the id becomes
    a placeholder account with a null last four, which the account matcher cannot
    bind to the same card arriving from any other source.

    A re-derivation trigger for the same reason a reconciliation failure is: the
    saved recipe is a frozen snapshot of the derivation logic, so a fix to the
    anchors can never reach a format already in app.pdf_formats.

    A *missing* id is deliberately not a trigger. Some statements genuinely
    disclose no account number, and re-deriving each time would repeat the work
    on every import without ever producing one. A digit-free id that the current
    anchors *also* read as digit-free — a fully-masked "XXXX" — is the same case
    wearing a different shape, and _attempt_self_heal declines it for the same
    reason once the fresh derivation has proven it can't do better.
    """
    account_id = decision.metadata.account_id
    return account_id is not None and not _has_digits(account_id)


def _attempt_self_heal(
    doc: PdfDocument,
    document_text: str,
    fp: dict[str, Any],
    saved_format: PdfFormat,
    replayed: RouteDecision,
    *,
    trigger: _SelfHealTrigger,
) -> RouteDecision | None:
    """Re-derive a saved recipe that went stale; None if unrepairable.

    ``replayed`` is the decision the saved recipe produced — unreadable when it
    stopped reconciling, or a perfectly reconciled ``transactions`` decision
    whose only defect is the account id. ``trigger`` names which of the two
    exposed the staleness; see ``_self_heal_trigger``.

    A persisted recipe is a frozen snapshot of the derivation logic that produced
    it, so a fix to auto_derive can never reach a format already in
    app.pdf_formats — the saved copy keeps mis-parsing forever and every future
    statement of that layout fails. This adds the missing rung to the existing
    escalation ladder: replay → **re-derive** → fail.

    Repair is deliberately narrow, because a recipe rewrite the user never sees
    is exactly the kind of magic that has to stay bounded:

    - **Only machine-derived formats** (``source == "detected"``). A bridge- or
      manually-authored recipe encodes human intent; replacing it with an
      auto-derived guess would silently discard that work. This holds only
      because the first-contact save stamps ``source="bridge"`` on the bridge
      rung — the column's original vocabulary folded "bridge-proposed + vetted"
      *into* ``"detected"``, which made this guard a no-op for the case it
      names. Rows written before that split are indistinguishable from an
      auto-derive and remain eligible; the ``bump_version`` audit trail is what
      makes such a repair reversible.
    - **Never a silent sign-convention change.** ``bump_version`` mirrors the
      recipe's ``sign_convention`` into the column every reader trusts, so an
      unguarded heal could invert every amount with no human in the loop.
      Repairing a *pattern* is safe; flipping *polarity* needs ratification, so
      a flip is handed up via ``rederived_from_sign`` and held by
      ``ImportService._gate_pdf_sign_convention`` rather than applied here.
      Refusing outright (the first shape of this guard) was worse than it looked:
      routing refused, the gate ignores refused decisions, and so no ``--sign`` or
      ``--confirm`` could ever authorize the repair — the statement became
      permanently unimportable.

    The fresh recipe earns its place by clearing the same ±1c reconciliation gate
    a first-contact recipe must clear — it is proven against this document, not
    assumed. Anything short of that returns None and the caller keeps
    ``replayed`` — which means failing when reconciliation was what failed, but
    loading the statement under the known-bad account id when it wasn't.
    """
    # Reuses the replayed decision's markers: a pure function of doc, which has
    # not changed, and scanning the whole document a second time buys nothing.
    card_markers = replayed.card_markers
    saved_recipe = replayed.recipe

    # What returning None actually does, which the trigger decides. A replay that
    # failed reconciliation has no loadable decision, so declining fails it. One
    # whose only defect was the account id already reconciled — declining leaves
    # the statement to load under the id the saved recipe read. Telling an
    # operator "not loading" in that second case reports a problematic import as
    # withheld when it landed. Names no id: account identifiers never log.
    declined = (
        "not loading the statement"
        if replayed.outcome != "transactions"
        else "loading the statement under the account id the saved recipe read"
    )

    if saved_format.source != "detected":
        logger.info(
            f"Saved format {saved_format.name!r} {trigger.log_phrase} but its "
            f"source is {saved_format.source!r}, not 'detected' — declining to "
            f"overwrite a human-authored recipe; {declined}"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="refused_not_detected").inc()
        return None

    fresh = derive_recipe(doc, _EMPTY_METADATA)
    if fresh is None:
        logger.info(
            f"Saved format {saved_format.name!r} {trigger.log_phrase} and the "
            f"document could not be re-derived ({derivation_failure_reason(doc)})"
            f" — {declined}"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="underivable").inc()
        return None

    sign_changed = (
        saved_recipe is not None
        and fresh.sign_convention != saved_recipe.sign_convention
    )
    if saved_recipe is not None and not sign_changed:
        # Carry the human's ratification forward. The sign convention is identical,
        # so the decision the user already made still holds; letting it reset to
        # False would re-prompt for an inversion they signed off on.
        #
        # Deliberately NOT carried when the convention changed: they ratified the
        # OLD convention, and treating that as approval of a new one would launder
        # a silent inversion through a decision made about something else.
        fresh.sign_ratified = saved_recipe.sign_ratified

    # recipe_source="auto_derive": the recipe is freshly derived, so it carries no
    # metadata_anchors of its own and must fall back to DEFAULT_ANCHORS — and the
    # replay-guard metrics already fired for the failed attempt above.
    # matched_format_name is kept so the repair updates the EXISTING format row
    # instead of colliding with it via save_new (which raises on a duplicate name).
    retry = _run_recipe_pipeline(
        fresh,
        document_text,
        fp,
        line_positions=doc.line_positions,
        recipe_source="auto_derive",
        recipe_origin=None,
        matched_format_name=saved_format.name,
        card_markers=card_markers,
    )
    if retry.outcome != "transactions":
        logger.info(
            f"Saved format {saved_format.name!r} {trigger.log_phrase} and the "
            f"re-derived recipe did not pass either (reason={retry.reason})"
            f" — {declined}"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="still_unreconciled").inc()
        return None

    # A retry can reconcile with no gap of its own by ending the table above the row.
    if not {(r.page, r.line) for r in replayed.unplaced} <= set(retry.placed_at):
        logger.info(
            f"Saved format {saved_format.name!r} {trigger.log_phrase} and the "
            f"re-derived recipe left out the same rows — {declined}"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="still_unreconciled").inc()
        return None

    if trigger is _DIGITLESS_ACCOUNT_ID and not _has_digits(retry.metadata.account_id):
        # The statement itself discloses no account digits — a fully-masked
        # "XXXX" that to_account_number_mask deliberately preserves — so the
        # fresh recipe reads exactly what the saved one did. Accepting this as a
        # repair would bump the version and write an audit row on every future
        # import of the layout while the account identity never improves. Same
        # reason a *missing* id is not a trigger, established one step later:
        # only the re-derivation can tell the two cases apart.
        logger.info(
            f"Saved format {saved_format.name!r} {trigger.log_phrase} but a "
            f"re-derived recipe reads the same digit-free id — this statement "
            f"discloses no account digits; leaving the saved recipe alone"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="no_identity_gain").inc()
        return None

    if sign_changed:
        # Reaches the service as a normal transactions decision so the sign gate
        # can see it at all (the gate ignores seed decisions), but flagged so the
        # gate refuses to load it until a human ratifies the flip. Returning it
        # unflagged would apply the new polarity silently — the gate's own
        # short-circuit only proposes for negative_is_income, so an
        # income → expense repair would sail straight through.
        assert saved_recipe is not None  # noqa: S101  # sign_changed implies it
        logger.warning(
            f"Saved format {saved_format.name!r} was repaired by re-derivation, "
            f"but the sign convention changed ({saved_recipe.sign_convention} → "
            f"{fresh.sign_convention}) — holding for human ratification"
        )
        PDF_SELF_HEAL_TOTAL.labels(outcome="repaired_pending_sign").inc()
        return replace(
            retry,
            rederived=True,
            rederived_reason=trigger.audit_reason,
            rederived_from_sign=saved_recipe.sign_convention,
        )

    logger.info(
        f"Saved format {saved_format.name!r} {trigger.log_phrase} but a "
        f"re-derived recipe reconciles — repairing the saved recipe in place"
    )
    PDF_SELF_HEAL_TOTAL.labels(outcome="repaired").inc()
    return replace(retry, rederived=True, rederived_reason=trigger.audit_reason)


def route_forced_recipe(doc: PdfDocument, recipe: Recipe) -> RouteDecision:
    """Route a PDF through a caller-supplied (bridge-authored) recipe.

    The Phase 2b bridge apply entry point. The driving agent proposed this
    recipe; rather than trust the agent's returned rows, the service re-runs
    the recipe here through the same execute → confidence → reconcile gate a
    replay uses, so the persisted recipe is proven to reconcile against the
    document before any rows load. Skips fingerprint lookup and auto-derive —
    the recipe is given, not selected.

    ``matched_format_name`` stays None: a bridge apply is first contact, so the
    service persists the recipe via ``save_new``. The replay metrics never
    fire (this is not a replay of a *saved* recipe); a reconciliation failure
    reports ``reconciliation_failed`` (an invalid proposal), not
    ``replay_reconciliation_failed`` (a drifted saved recipe).
    """
    document_text = "\n".join(doc.text_lines)
    fp = compute_fingerprint(doc)
    return _run_recipe_pipeline(
        recipe,
        document_text,
        fp,
        line_positions=doc.line_positions,
        recipe_source="bridge",
        recipe_origin="bridge",
        matched_format_name=None,
        card_markers=credit_card_markers(doc),
    )


def _run_recipe_pipeline(
    recipe: Recipe,
    document_text: str,
    fp: dict[str, Any],
    *,
    line_positions: list[tuple[int, int]],
    recipe_source: RecipeSource,
    recipe_origin: str | None,
    matched_format_name: str | None,
    card_markers: tuple[str, ...] = (),
) -> RouteDecision:
    """Execute a recipe and apply the confidence + reconciliation gates.

    Shared engine downstream of recipe *selection*: given a recipe and the
    document text, run execute → canonicalize → confidence → metadata →
    reconcile and return the routing decision. All three recipe sources feed
    this — fingerprint ``replay``, first-contact ``auto_derive``, and the
    Phase 2b ``bridge`` apply — so a bridge-authored recipe passes the *same*
    gate as a saved one; a persisted recipe is always proven to reconcile
    before the service loads it.

    ``recipe_source`` drives two source-specific behaviors:

    - **metadata anchors** — ``replay`` and ``bridge`` recipes carry their own
      ``metadata_anchors`` (non-default balance/account labels); ``auto_derive``
      has none and falls back to ``DEFAULT_ANCHORS``.
    - **replay metrics + reason** — only a true ``replay`` of a *saved* recipe
      trips the replay guard (``PDF_REPLAY_GUARD_FAILURE_TOTAL``,
      ``replay_reconciliation_failed``). A ``bridge`` proposal that doesn't tie
      out is just an invalid proposal (``reconciliation_failed``), not a drift
      signal.

    Args:
        recipe: Recipe to execute (from replay, auto-derive, or bridge).
        document_text: The document's text lines joined by newlines.
        fp: Layout fingerprint, threaded onto every returned decision.
        line_positions: (page, line) of each document line, for unplaced rows.
        recipe_source: Where the recipe came from — see behaviors above.
        recipe_origin: Saved format provenance; only ``detected`` recipes gain
            defaults introduced after they were persisted.
        matched_format_name: Saved format name on replay; None otherwise
            (signals first-contact save to the service).
        card_markers: Card disclosures matched on the document, threaded onto
            every returned decision (empty when not a card).
    """
    use_recipe_anchors = recipe_source in ("replay", "bridge")
    is_saved_replay = recipe_source == "replay"
    # ------------------------------------------------------------------
    # 2. Execute recipe → rows
    # ------------------------------------------------------------------
    try:
        extracted = execute_recipe(recipe, document_text, line_positions)
    except NotImplementedError:
        # Recipe declares a number_format the executor can't handle yet
        # (e.g. european, swiss_french). Report it as its own reason: no recipe
        # could run, so the bridge can't help either.
        logger.warning(
            f"execute_recipe: unsupported number_format "
            f"{recipe.number_format!r} — not loading the statement"
        )
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=[],
            metadata=StatementMetadata(
                account_id=None,
                period_start=None,
                period_end=None,
                opening_balance=None,
                closing_balance=None,
            ),
            confidence=0.0,
            reason="unsupported_number_format",
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
        )
    rows = _canonicalize_rows(recipe, extracted.rows)

    if extracted.unplaced:
        # Stop before reconciling: a missing row whose amount nets to zero would
        # still pass. Both reasons are bridge-eligible, so an agent can propose a
        # layout that fits; a replay also counts as a guard failure.
        if is_saved_replay:
            PDF_RECIPE_HIT_TOTAL.labels(outcome="replay_failed").inc()
            PDF_REPLAY_GUARD_FAILURE_TOTAL.inc()
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=rows,
            metadata=StatementMetadata(
                account_id=None,
                period_start=None,
                period_end=None,
                opening_balance=None,
                closing_balance=None,
            ),
            confidence=0.0,
            reason=(
                "replay_reconciliation_failed"
                if is_saved_replay
                else "transaction_table_underivable"
            ),
            replay_guard_failed=is_saved_replay,
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
            unplaced=extracted.unplaced,
            rows_read=extracted.rows_read,
        )

    if not rows:
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=[],
            metadata=StatementMetadata(
                account_id=None,
                period_start=None,
                period_end=None,
                opening_balance=None,
                closing_balance=None,
            ),
            confidence=0.0,
            reason="no_rows",
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
        )

    # ------------------------------------------------------------------
    # 3. Confidence score
    # ------------------------------------------------------------------
    conf = _compute_confidence(recipe, rows)
    # Observe every routing call — histogram reveals confidence distribution
    # across all PDFs and helps tune the is_high_confidence threshold.
    PDF_EXTRACTION_CONFIDENCE.observe(conf)
    if not is_high_confidence(conf):
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=rows,
            metadata=StatementMetadata(
                account_id=None,
                period_start=None,
                period_end=None,
                opening_balance=None,
                closing_balance=None,
            ),
            confidence=conf,
            reason="low_confidence",
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
        )

    # ------------------------------------------------------------------
    # 4. Capture metadata
    # ------------------------------------------------------------------
    # Replay path: use the saved recipe's metadata_anchors so a bridge-authored or
    # manually corrected format with non-default balance/account labels can find
    # its values on replay. group_anchors regroups the flat FieldExtraction list
    # into capture_metadata's {name: [pattern, ...]} shape — preserving multiple
    # alternative patterns per field (e.g. the two default account_id anchors) and
    # the tri-state None / [] / populated semantics of metadata_anchors (see its
    # docstring). First-contact path (use_recipe_anchors False) leaves anchors_dict
    # None so capture falls back to DEFAULT_ANCHORS.
    anchors_dict: dict[str, list[str]] | None = None
    if use_recipe_anchors:
        anchors_dict = _replay_metadata_anchors(recipe, recipe_origin)
    metadata = capture_metadata(
        document_text, anchors=anchors_dict, sign_convention=recipe.sign_convention
    )
    if recipe_source == "bridge" or recipe_origin == "bridge":
        metadata = replace(metadata, account_id_complete=False)

    if not metadata.is_complete_for_reconciliation():
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=rows,
            metadata=metadata,
            confidence=conf,
            reason="metadata_incomplete",
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
        )

    # ------------------------------------------------------------------
    # 5. Reconcile
    # ------------------------------------------------------------------
    # rows are already canonical-keyed (date/amount/debit/credit/description)
    # by _canonicalize_rows above, so reconcile() can read by stable keys
    # regardless of the original PDF column headers ("Transaction Amount",
    # "Withdrawals", "Deposit Amount", etc.).
    recon = reconcile(rows, metadata, recipe.sign_convention)

    if recon.passed:
        if is_saved_replay:
            PDF_RECIPE_HIT_TOTAL.labels(outcome="replay_success").inc()
        return RouteDecision(
            outcome="transactions",
            recipe=recipe,
            rows=rows,
            metadata=metadata,
            confidence=conf,
            reason="passed",
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
            placed_at=extracted.placed_at,
            metadata_anchors=anchors_dict,
        )

    # Reconciliation failed.
    if is_saved_replay:
        PDF_RECIPE_HIT_TOTAL.labels(outcome="replay_failed").inc()
        PDF_REPLAY_GUARD_FAILURE_TOTAL.inc()
        # Balance values intentionally omitted — `.claude/rules/security.md`
        # forbids logging financial values; the reason code suffices.
        _format_name = matched_format_name or "unknown"
        # States the failure, not the outcome: route_pdf_import re-derives before
        # deciding, so a "not loaded" claim here is contradicted by the very next
        # log line whenever the repair succeeds.
        logger.warning(
            f"Replay recipe for format {_format_name!r} failed reconciliation "
            f"(reason={recon.reason}) — attempting re-derivation"
        )
        return RouteDecision(
            outcome="seed",
            recipe=recipe,
            rows=rows,
            metadata=metadata,
            confidence=conf,
            reason="replay_reconciliation_failed",
            replay_guard_failed=True,
            matched_format_name=matched_format_name,
            fp=fp,
            card_markers=card_markers,
        )

    return RouteDecision(
        outcome="seed",
        recipe=recipe,
        rows=rows,
        metadata=metadata,
        confidence=conf,
        reason="reconciliation_failed",
        replay_guard_failed=False,
        # Reached by first-contact auto-derive and by route_forced_recipe
        # (bridge); neither is a saved-recipe replay, so there is no matched
        # format to carry.
        matched_format_name=None,
        fp=fp,
        card_markers=card_markers,
    )
