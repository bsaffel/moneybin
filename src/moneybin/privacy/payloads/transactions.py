"""Typed payload dataclasses for the transactions and curation surface.

Each field carries ``Annotated[T, DataClass.X]`` metadata so the Phase 6
middleware can derive sensitivity via ``derive_tier`` without inspecting
tool source code directly.

``account_id`` is RECORD_ID (spec D6 — opaque canonical surrogate, not PII).
Payloads with ``TXN_AMOUNT`` (HIGH) as strongest class:
  - ``TransactionRow`` (account_id = RECORD_ID; amount = TXN_AMOUNT → HIGH)
  - ``ManualBatchEntryResult`` (account_id not surfaced directly; batch level
    carries no account_id, so ``ManualBatchPayload`` resolves to ``Tier.LOW``)
  - ``TagsPayload`` (transaction_id only — RECORD_ID → LOW)

Payloads with ``TXN_AMOUNT`` (HIGH) as strongest class:
  - ``SplitPayload``, ``SplitsPayload`` (amount present)

Payloads with ``USER_NOTE`` (MEDIUM) as strongest:
  - ``NotePayload``, ``NoteDeletePayload``, ``TagRenamePayload``
  - ``ReviewStatusPayload`` (aggregate counts only — LOW)

``TransactionGetPayload`` contains ``TransactionRow`` which has ``account_id``
(RECORD_ID, spec D6) and ``amount`` (TXN_AMOUNT → HIGH tier).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, Literal

from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.row_set import NO_ROW_SET, row_set

# ---------------------------------------------------------------------------
# transactions_get
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class TransactionRow:
    """One row from core.fct_transactions (transactions_get result)."""

    transaction_id: Annotated[str, DataClass.RECORD_ID]
    # RECORD_ID (spec D6): opaque canonical surrogate, not PII; passes through.
    account_id: Annotated[str, DataClass.RECORD_ID]
    transaction_date: Annotated[str, DataClass.TXN_DATE]
    amount: Annotated[Decimal, DataClass.TXN_AMOUNT]
    # A mixed-currency page reports display_currency=None, so without this the
    # amount above has no denomination anywhere in the response.
    currency_code: Annotated[str | None, DataClass.CURRENCY]
    description: Annotated[str, DataClass.DESCRIPTION]
    memo: Annotated[str | None, DataClass.DESCRIPTION]
    source_type: Annotated[str, DataClass.TXN_TYPE]
    category: Annotated[str | None, DataClass.CATEGORY]
    subcategory: Annotated[str | None, DataClass.CATEGORY]
    # notes / tags / splits are nested structures; annotate as USER_NOTE /
    # DESCRIPTION — they carry user-authored free text.
    notes: Annotated[list[dict[str, object]] | None, DataClass.USER_NOTE]
    tags: Annotated[list[str] | None, DataClass.USER_NOTE]
    splits: Annotated[list[dict[str, object]] | None, DataClass.TXN_AMOUNT]


@row_set("transactions")
@dataclass(frozen=True, slots=True)
class TransactionGetPayload:
    """Operational transaction payload shared by live and dormant reads."""

    transactions: list[TransactionRow]
    next_cursor: Annotated[str | None, DataClass.AGGREGATE]


# ---------------------------------------------------------------------------
# transactions_annotate
# ---------------------------------------------------------------------------


@row_set(NO_ROW_SET)
@dataclass(frozen=True, slots=True)
class TransactionAnnotationOutcome:
    """One requested annotation mutation, retained in request order."""

    kind: Annotated[str, DataClass.TXN_TYPE]
    target_ids: Annotated[list[str], DataClass.RECORD_ID]
    changed: Annotated[bool, DataClass.TXN_TYPE]
    operation_id: Annotated[str, DataClass.RECORD_ID]


@row_set("outcomes")
@dataclass(frozen=True, slots=True)
class TransactionAnnotationBatchPayload:
    """Payload for ``transactions_annotate`` — atomic annotation outcomes."""

    applied_count: Annotated[int, DataClass.AGGREGATE]
    operation_id: Annotated[str, DataClass.RECORD_ID]
    outcomes: list[TransactionAnnotationOutcome]


# ---------------------------------------------------------------------------
# review
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReviewStatusPayload:
    """Payload for `review` — aggregate queue counts only."""

    matches_pending: Annotated[int, DataClass.AGGREGATE]
    categorize_pending: Annotated[int, DataClass.AGGREGATE]
    account_links_pending: Annotated[int, DataClass.AGGREGATE]
    merchant_links_pending: Annotated[int, DataClass.AGGREGATE]
    security_links_pending: Annotated[int, DataClass.AGGREGATE]
    investment_matches_pending: Annotated[int, DataClass.AGGREGATE]
    account_names_pending: Annotated[int, DataClass.AGGREGATE]
    auto_rules_pending: Annotated[int, DataClass.AGGREGATE]
    rule_conflicts_pending: Annotated[int, DataClass.AGGREGATE]
    source_categories_pending: Annotated[int, DataClass.AGGREGATE]
    total: Annotated[int, DataClass.AGGREGATE]


# ---------------------------------------------------------------------------
# transactions_create
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ManualBatchEntryResult:
    """One row in the transactions_create result list."""

    transaction_id: Annotated[str, DataClass.RECORD_ID]
    source_transaction_id: Annotated[str, DataClass.RECORD_ID]


@row_set("results")
@dataclass(frozen=True, slots=True)
class ManualBatchPayload:
    """Payload for transactions_create."""

    batch_id: Annotated[str, DataClass.RECORD_ID]
    results: list[ManualBatchEntryResult]


# ---------------------------------------------------------------------------
# transactions_notes_add / transactions_notes_edit
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class NotePayload:
    """Payload for transactions_notes_add and transactions_notes_edit."""

    note_id: Annotated[str, DataClass.RECORD_ID]
    transaction_id: Annotated[str, DataClass.RECORD_ID]
    # USER_NOTE — drives NotePayload to Tier.MEDIUM
    text: Annotated[str, DataClass.USER_NOTE]
    author: Annotated[str, DataClass.TXN_TYPE]
    created_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]


@row_set("notes")
@dataclass(frozen=True, slots=True)
class NotesListPayload:
    """Payload for transactions_notes_list — all notes on one transaction.

    Wraps the rows in a typed container so the JSON/audit path derives the
    NotePayload tier (USER_NOTE → MEDIUM) instead of seeing a bare list and
    falling back to a manually supplied sensitivity.
    """

    notes: list[NotePayload]


# ---------------------------------------------------------------------------
# transactions_notes_delete
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class NoteDeletePayload:
    """Payload for transactions_notes_delete."""

    note_id: Annotated[str, DataClass.RECORD_ID]


# ---------------------------------------------------------------------------
# transactions_tags_set
# ---------------------------------------------------------------------------


@row_set("tags")
@dataclass(frozen=True, slots=True)
class TagsPayload:
    """Payload for transactions_tags_set — final sorted tag list."""

    transaction_id: Annotated[str, DataClass.RECORD_ID]
    # USER_NOTE — user-authored free text slugs
    tags: Annotated[list[str], DataClass.USER_NOTE]


# ---------------------------------------------------------------------------
# transactions_tags_rename
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TagRenamePayload:
    """Payload for transactions_tags_rename.

    ``old_tag`` / ``new_tag`` echo the rename arguments so JSON consumers can
    confirm which rename actually applied without rebuilding it from their
    own state. Tag names are USER_NOTE — no privacy reason to omit.
    """

    old_tag: Annotated[str, DataClass.USER_NOTE]
    new_tag: Annotated[str, DataClass.USER_NOTE]
    row_count: Annotated[int, DataClass.AGGREGATE]
    parent_audit_id: Annotated[str, DataClass.RECORD_ID]


# ---------------------------------------------------------------------------
# transactions_splits_set
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SplitRow:
    """One row of app.transaction_splits in the transactions_splits_set result."""

    split_id: Annotated[str, DataClass.RECORD_ID]
    transaction_id: Annotated[str, DataClass.RECORD_ID]
    # HIGH — drives SplitsPayload to Tier.HIGH
    amount: Annotated[str, DataClass.TXN_AMOUNT]
    category: Annotated[str | None, DataClass.CATEGORY]
    subcategory: Annotated[str | None, DataClass.CATEGORY]
    note: Annotated[str | None, DataClass.USER_NOTE]
    ord: Annotated[int, DataClass.AGGREGATE]
    created_at: Annotated[str, DataClass.TIMESTAMP_OBSERVABILITY]
    created_by: Annotated[str, DataClass.TXN_TYPE]


@row_set("splits")
@dataclass(frozen=True, slots=True)
class SplitsPayload:
    """Payload for transactions_splits_set — ordered list of split rows."""

    splits: list[SplitRow]


@dataclass(frozen=True, slots=True)
class SplitAddPayload:
    """Payload for transactions_splits_add — the created split + the remainder.

    Wraps the row in a typed container so the JSON/audit path derives the
    SplitRow tier (amount = TXN_AMOUNT → HIGH) instead of seeing a bare dict
    and falling back to a manually supplied sensitivity.
    """

    split: SplitRow
    # TXN_AMOUNT — the un-split remainder of the parent transaction amount.
    residual: Annotated[str, DataClass.TXN_AMOUNT]


@dataclass(frozen=True, slots=True)
class SplitRemovePayload:
    """Payload for transactions_splits_remove — the removed split + remainder.

    ``residual`` is TXN_AMOUNT (HIGH), so the typed container drives the tier
    instead of a bare dict falling back to a manual sensitivity.
    """

    split_id: Annotated[str, DataClass.RECORD_ID]
    transaction_id: Annotated[str, DataClass.RECORD_ID]
    residual: Annotated[str, DataClass.TXN_AMOUNT]


# ---------------------------------------------------------------------------
# Pending matches
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class MatchSide:
    """One transaction of a pending pair, as its source reported it."""

    account_id: Annotated[str, DataClass.RECORD_ID]
    account_name: Annotated[str | None, DataClass.USER_NOTE]
    transaction_date: Annotated[str, DataClass.TXN_DATE]
    amount: Annotated[Decimal, DataClass.TXN_AMOUNT]
    currency_code: Annotated[str | None, DataClass.CURRENCY]
    description: Annotated[str | None, DataClass.DESCRIPTION]


@dataclass(frozen=True, slots=True)
class MatchPendingRow:
    """One pending pair decision.

    ``transaction_a`` and ``transaction_b`` are what a reviewer decides from;
    either is None when its source row is not loaded.

    ``component_key`` groups edges that belong to the same N-way dedup
    cluster. All pending edges sharing a cluster have the same
    ``component_key``; transfer rows use their own ``match_id`` as the key.
    """

    match_id: Annotated[str, DataClass.RECORD_ID]
    match_type: Annotated[str, DataClass.TXN_TYPE]
    match_tier: Annotated[str | None, DataClass.TXN_TYPE]
    # Nullable, not 0.0-defaulted: an exact-id match records no score, and a
    # zero reads as the engine having compared the pair and found nothing in
    # common — evidence against the match, where none was gathered.
    confidence_score: Annotated[float | None, DataClass.AGGREGATE]
    source_type_a: Annotated[str, DataClass.TXN_TYPE]
    source_transaction_id_a: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    source_type_b: Annotated[str, DataClass.TXN_TYPE]
    source_transaction_id_b: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    match_status: Annotated[str, DataClass.TXN_TYPE]
    component_key: Annotated[str, DataClass.RECORD_ID]
    transaction_a: MatchSide | None
    transaction_b: MatchSide | None


# ---------------------------------------------------------------------------
# Match history / transactions_matches_run
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class MatchUndoPayload:
    """Result of ``moneybin transactions matches undo``."""

    match_id: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[Literal["reversed"], DataClass.TXN_TYPE]
    undo_operation_id: Annotated[str, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class MatchHistoryRow:
    """One past match decision."""

    match_id: Annotated[str, DataClass.RECORD_ID]
    match_type: Annotated[str, DataClass.TXN_TYPE]
    match_status: Annotated[str, DataClass.TXN_TYPE]
    match_tier: Annotated[str | None, DataClass.TXN_TYPE]
    # Nullable, not 0.0-defaulted: an exact-id match records no score, and a
    # zero reads as the engine having compared the pair and found nothing in
    # common — evidence against the match, where none was gathered.
    confidence_score: Annotated[float | None, DataClass.AGGREGATE]
    decided_by: Annotated[str, DataClass.TXN_TYPE]
    decided_at: Annotated[str | None, DataClass.TIMESTAMP_OBSERVABILITY]
    source_type_a: Annotated[str, DataClass.TXN_TYPE]
    source_type_b: Annotated[str, DataClass.TXN_TYPE]
