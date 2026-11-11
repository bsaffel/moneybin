# src/moneybin/mcp/tools/accounts.py
"""Accounts namespace tools — v2 per docs/specs/account-management.md + reports-net-worth.md.

Sensitivity is derived per tool from its payload's classified fields, not
declared here — tools returning ``account_id`` (ACCOUNT_IDENTIFIER) or
``routing_number`` (ROUTING_NUMBER) are CRITICAL; ``accounts_summary``
(counts only) is LOW.

Read tools (entity):       accounts, accounts_get, accounts_summary
Write tools (entity):      accounts_set
Read tools (balance):      accounts_balances, accounts_balance_history,
                           accounts_balance_reconcile, accounts_balance_assertions
Write tools (balance):     accounts_balance_assert, accounts_balance_assertion_delete
Read tools (links):        accounts_links_pending, accounts_links_history
Write tools (links):       accounts_links_set, accounts_links_run

All tools delegate to AccountService / BalanceService / AccountLinksService — no
business logic here. Of the link tools only accounts_links_run is registered;
the read pair is served through ``reviews``, and accounts links undo is
deliberately NOT YET registered: deferred to the M1L audit-undo consumer.

The granular callbacks named in ``_LEGACY_INTERNAL_CALLBACKS`` are internal
helpers retained for standard-boundary composition and parity. They are never
individually registered and remain undecorated; ``test_tool_surface_budget``
guards against accidental publication.
"""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date as _date
from decimal import Decimal
from typing import Annotated, Any, Literal, cast, get_type_hints

from fastmcp import FastMCP
from pydantic import Field, JsonValue, StrictBool

from moneybin import error_codes
from moneybin.adapters.rematch_report import (
    rematch_actions,
    rematch_count,
    rematch_recovery_actions,
)
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import RecoveryAction, UserError
from moneybin.mcp._registration import register
from moneybin.mcp.confirmation import (
    ConfirmationBinding,
    ConfirmationGrant,
    grant_confirmation_or_raise,
)
from moneybin.mcp.decorator import mcp_tool
from moneybin.orchestration.account_mutations import update_account_settings
from moneybin.orchestration.refresh import RefreshResult
from moneybin.privacy.classified_envelope import build_classified_envelope
from moneybin.privacy.envelope_metadata import summary_disclosures
from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_value,
    encoded_value,
    formatted_text,
    mapping_value,
    public_literal,
    sequence_value,
)
from moneybin.privacy.payloads.accounts import (
    AccountDetail,
    AccountLinksHistoryPayload,
    AccountLinksPendingPayload,
    AccountLinksRunPayload,
    AccountLinksSetPayload,
    AccountListPayload,
    AccountResolvePayload,
    AccountsBalancesAssertionsView,
    AccountsBalancesCoarsePayload,
    AccountsBalancesHistoryView,
    AccountsBalancesLatestView,
    AccountsBalancesReconcileView,
    AccountsCoarsePayload,
    AccountsDetailView,
    AccountSettingsPayload,
    AccountsListView,
    AccountsResolveView,
    AccountsSummaryView,
    AccountSummary,
    AccountSummaryStats,
    BalanceAssertionStatePayload,
)
from moneybin.privacy.payloads.balances import (
    BalanceAssertionDeletePayload,
    BalanceAssertionListPayload,
    BalanceAssertionPayload,
    BalanceObservationListPayload,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import (
    UNSET,
    ResponseEnvelope,
    Unset,
    build_envelope,
)
from moneybin.protocol.pagination import (
    InvalidKeysetCursorError,
    KeysetPosition,
    SortDirection,
    canonical_iso_date,
    canonicalize_keyset_element,
    decode_keyset_cursor,
    encode_keyset_cursor,
    paginate_keyset,
    validate_keyset_position,
    validate_keyset_shape,
)
from moneybin.protocol.write_contracts import FiniteDecimal
from moneybin.services.account_links_service import (
    AccountLinkAcceptImpact,
    AccountLinksService,
)
from moneybin.services.account_resolution_types import matchable_account_name
from moneybin.services.account_service import CLEAR, AccountService
from moneybin.services.balance_service import (
    BalanceAssertionSnapshot,
    BalanceService,
    balances_display_currency,
)
from moneybin.services.entity_reference import (
    AmbiguousEntity,
    EntityCandidate,
    MissingEntity,
    resolve_entity_reference,
)
from moneybin.services.identity_confirmation import (
    AccountMergeFacts,
    identity_confirm_message,
)
from moneybin.services.mutation_context import current_operation_id

# Display order of each paged accounts view's immutable keyset.
_ACCOUNT_LIST_KEY_DIRECTIONS: tuple[SortDirection, ...] = ("asc",)
# Which key element of each balances view is a day. Rows render it with
# `date.isoformat()`, so a cursor must be normalized to that one spelling
# before it is ordered against them: ISO admits spellings whose text order
# contradicts their chronological order.
_BALANCE_DATE_INDEX: dict[
    Literal["latest", "history", "assertions", "reconcile"], int | None
] = {"latest": None, "history": 0, "assertions": 1, "reconcile": 1}

_BALANCE_KEY_DIRECTIONS: dict[
    Literal["latest", "history", "assertions", "reconcile"],
    tuple[SortDirection, ...],
] = {
    "latest": ("asc",),
    "history": ("asc", "asc"),
    "assertions": ("asc", "desc"),
    "reconcile": ("asc", "desc"),
}

# ─── Read tools (entity) ──────────────────────────────────────────────────


def accounts(
    include_archived: bool = False, type_filter: str | None = None
) -> ResponseEnvelope[AccountListPayload]:
    """List accounts in MoneyBin.

    Args:
        include_archived: Include archived accounts (default: hide them)
        type_filter: Match account_type (canonical: depository, credit, loan, investment, other) or account_subtype (source detail: checking, savings, credit card, ...), case-insensitive

    Returns the resolved view from core.dim_accounts including display_name,
    institution_name, account_type, account_subtype, holder_category,
    currency_code, archived, include_in_net_worth, last_four, and
    credit_limit. CRITICAL-tier fields (last_four) are masked by the
    middleware; the raw values never leave the service layer unredacted.
    """
    with get_database(read_only=True) as db:
        result = AccountService(db).list_accounts(
            include_archived=include_archived, type_filter=type_filter
        )
    return build_envelope(
        data=result,
        actions=[
            "Use accounts_balances for current balances",
            "Use reports(report_id='core:spending_trend') to drill into spending",
        ],
    )


def accounts_get(account_id: str) -> ResponseEnvelope[AccountDetail]:
    """Single account record with full settings + dim record.

    Returns full fields including CRITICAL-tier values (account_id, last_four,
    routing_number). The tool's sensitivity is derived from AccountDetail's
    classified fields (CRITICAL), and CRITICAL fields are masked by the
    middleware.

    Args:
        account_id: The account ID to look up

    Returns the account record if found, or raises not_found if not.
    """
    with get_database(read_only=True) as db:
        record = AccountService(db).get_account(account_id)
    if record is None:
        raise UserError(
            f"Account not found: {account_id}", code=error_codes.INFRA_NOT_FOUND
        )
    # credit_limit is money, so the envelope must not keep build_envelope's "USD"
    # default for an account denominated in anything else — or in nothing yet.
    return build_envelope(data=record, display_currency=record.currency_code)


def accounts_summary() -> ResponseEnvelope[AccountSummaryStats]:
    """Aggregate account snapshot: counts only, no per-account data, no PII.

    Useful as context for AI conversations about finances. Returns total counts,
    counts by type and subtype, count archived, count excluded from net worth,
    and count with recent activity (last 30 days).
    """
    with get_database(read_only=True) as db:
        stats = AccountService(db).summary()
    return build_envelope(data=stats)


# ─── Write tools (entity) ──────────────────────────────────────────────────


_CLEARABLE_FIELDS: frozenset[str] = frozenset({
    "official_name",
    "last_four",
    "account_subtype",
    "account_type",
    "holder_category",
    "currency_code",
    "credit_limit",
    "display_name",
    "default_cost_basis_method",
    "investment_source_type",
})


@mcp_tool(read_only=False, timeout_seconds=180.0)
async def accounts_set(
    account_id: str,
    official_name: str | None = None,
    last_four: str | None = None,
    account_subtype: str | None = None,
    account_type: str | None = None,
    holder_category: str | None = None,
    currency_code: str | None = None,
    credit_limit: float | None = None,
    display_name: str | None = None,
    default_cost_basis_method: str | None = None,
    investment_source_type: Literal["manual", "plaid"] | None = None,
    include_in_net_worth: bool | None = None,
    is_archived: bool | None = None,
    clear_fields: list[str] | None = None,
    confirmation_token: str | None = None,
) -> ResponseEnvelope[AccountSettingsPayload]:
    """Partial update of an account's settings (structural + behavioral fields).

    Replaces the formerly-separate ``accounts_rename``, ``accounts_include``,
    ``accounts_archive``, and ``accounts_unarchive`` tools — one entrypoint for
    every per-account settings mutation.

    Structural fields (Plaid-parity metadata):
      ``official_name``, ``last_four``, ``account_subtype``, ``holder_category``,
      ``currency_code``, ``credit_limit``. ``account_type`` overrides the canonical
      type (depository, credit, loan, investment, other), preserving subtype and
      source evidence; clear it to restore that evidence.

    Behavioral fields:
      ``display_name`` — text override for the account's resolved name.
      ``default_cost_basis_method`` — per-account cost-basis default for
        investment disposals: one of ``"fifo"``, ``"hifo"``, ``"specific"``,
        ``"average"``. ``None`` falls back to the global FIFO default. An
        unrecognized value raises ``mutation_invalid_input`` before the write.
      ``investment_source_type`` — which investment history feeds the
        account's ledger: ``"manual"`` (recorded trades) or ``"plaid"``
        (synced). Nothing is deleted; clearing it uses both. A set or clear
        answers in ``actions`` with the trades now used and ignored. Accepted
        Matches remain linked; changed investment values and lot selections are
        previewed once for payload-bound confirmation. ``confirmation_token``
        redeems that preview when the client cannot elicit confirmation.
      ``include_in_net_worth``— toggle inclusion in net-worth aggregates.
      ``is_archived`` — archive / unarchive flag.

    Pass ``None`` to leave a field unchanged. To explicitly clear a text field
    back to NULL, include its name in ``clear_fields``. Valid clearable names:
    ``"official_name"``, ``"last_four"``, ``"account_subtype"``, ``"account_type"``,
    ``"holder_category"``, ``"currency_code"``, ``"credit_limit"``,
    ``"display_name"``, ``"default_cost_basis_method"``,
    ``"investment_source_type"``. Booleans
    (``include_in_net_worth``, ``is_archived``) are not clearable — pass the
    explicit value.

    ``is_archived`` and ``include_in_net_worth`` are independent flags with
    different jobs. Archiving today excludes the account from net worth
    entirely, past balances included — ``archived_at`` is recorded on the
    transition so a future release can make that exclusion date-scoped
    instead of retroactive, but no report reads it that way yet. Use
    ``include_in_net_worth=False`` to exclude an account from net worth
    regardless of its archived status, including one that stays active and
    listed.

    Soft-validation warnings (for non-canonical ``account_subtype`` or
    ``holder_category`` values) are embedded in ``data['warnings']``.
    """
    kwargs: dict[str, object] = {
        "official_name": official_name,
        "last_four": last_four,
        "account_subtype": account_subtype,
        "account_type": account_type,
        "holder_category": holder_category,
        "currency_code": currency_code,
        "credit_limit": Decimal(str(credit_limit))
        if credit_limit is not None
        else None,
        "display_name": display_name,
        "default_cost_basis_method": default_cost_basis_method,
        "investment_source_type": investment_source_type,
        "include_in_net_worth": include_in_net_worth,
        # MCP param `is_archived` → service kwarg `archived`.
        "archived": is_archived,
    }
    if clear_fields:
        unknown = set(clear_fields) - _CLEARABLE_FIELDS
        if unknown:
            raise UserError(
                f"Unknown clearable fields: {sorted(unknown)}",
                code=error_codes.ACCOUNT_INVALID_FIELD,
            )
        for field in clear_fields:
            kwargs[field] = CLEAR
    from moneybin.investments.source_choice import SourceChoicePreview
    from moneybin.services.investment_membership_service import (
        InvestmentMembershipService,
    )

    def binding(preview: SourceChoicePreview) -> ConfirmationBinding:
        return ConfirmationBinding(
            arguments={
                "source_choice_fingerprint": preview.fingerprint,
                "settings": {
                    key: None if value is CLEAR else str(value)
                    for key, value in kwargs.items()
                    if value is not None
                },
            },
            resolved_ids=(account_id,),
            actor="mcp",
            profile=get_settings().profile,
            authorization_context="local-profile",
            operation_kind="investment_source_choice",
            blast_radius={
                "events": len(preview.changes),
                "lot_selections": len(preview.curation.before),
            },
        )

    def load_preview() -> SourceChoicePreview:
        with get_database(read_only=True) as db:
            return InvestmentMembershipService(db).preview_source_choice(
                account_id,
                None
                if kwargs["investment_source_type"] is CLEAR
                else investment_source_type,
            )

    approved: ConfirmationGrant | None = None
    if kwargs["investment_source_type"] is not None:
        preview = await asyncio.to_thread(load_preview)
        if preview.changes or confirmation_token is not None:
            approved = await grant_confirmation_or_raise(
                binding=binding(preview),
                message=preview.message(),
                confirmation_token=confirmation_token,
                cli_equivalent="moneybin accounts set --investment-source-type",
            )
    elif confirmation_token is not None:
        raise UserError(
            "confirmation_token requires an investment source change.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )

    def verify(fresh: SourceChoicePreview) -> None:
        if approved is None:
            raise UserError(
                "Investment source confirmation is required.",
                code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            )
        approved.verify(binding(fresh))

    def apply_settings():
        with get_database(read_only=False) as db:
            settings, warnings = update_account_settings(
                db,
                account_id,
                actor="mcp",
                verify_source_choice=verify if approved else None,
                **kwargs,  # type: ignore[arg-type]  # CLEAR sentinel for partial settings updates
            )
            confirmation = (
                AccountService(db).investment_source_confirmation(account_id)
                if kwargs["investment_source_type"] is not None
                else None
            )
            return settings, warnings, confirmation

    settings, warnings, confirmation = await asyncio.to_thread(apply_settings)
    d = settings.to_dict()
    payload = AccountSettingsPayload(
        account_id=str(d["account_id"]),
        display_name=d.get("display_name"),  # type: ignore[arg-type]
        official_name=d.get("official_name"),  # type: ignore[arg-type]
        last_four=d.get("last_four"),  # type: ignore[arg-type]
        account_subtype=d.get("account_subtype"),  # type: ignore[arg-type]
        account_type=d.get("account_type"),  # type: ignore[arg-type]
        holder_category=d.get("holder_category"),  # type: ignore[arg-type]
        currency_code=d.get("currency_code"),  # type: ignore[arg-type]
        credit_limit=d.get("credit_limit"),  # type: ignore[arg-type]
        default_cost_basis_method=d.get("default_cost_basis_method"),  # type: ignore[arg-type]
        investment_source_type=d.get("investment_source_type"),  # type: ignore[arg-type]
        include_in_net_worth=bool(d["include_in_net_worth"]),
        archived=bool(d["archived"]),
        archived_at=d.get("archived_at"),  # type: ignore[arg-type]
        warnings=[w.get("message", str(w)) for w in warnings] if warnings else [],
    )
    return build_envelope(
        data=payload, actions=[confirmation] if confirmation else None
    )


# ─── Read tools (balance) ──────────────────────────────────────────────────


def accounts_balances(
    account_ids: list[str] | None = None, as_of_date: str | None = None
) -> ResponseEnvelope[BalanceObservationListPayload]:
    """Most recent balance per account; optionally as-of an ISO date.

    Args:
        account_ids: Filter to specific accounts
        as_of_date: ISO date (YYYY-MM-DD) — shows balance on or before this date
    """
    parsed_date = _date.fromisoformat(as_of_date) if as_of_date else None
    with get_database(read_only=True) as db:
        result = BalanceService(db).current_balances(
            account_ids=account_ids, as_of_date=parsed_date
        )
    return build_envelope(
        data=result, display_currency=balances_display_currency(result)
    )


def accounts_balance_history(
    account_id: str, from_date: str | None = None, to_date: str | None = None
) -> ResponseEnvelope[BalanceObservationListPayload]:
    """Per-account balance history (daily series with carry-forward + reconciliation deltas).

    Args:
        account_id: Required — the account to query
        from_date: ISO date (YYYY-MM-DD); inclusive
        to_date: ISO date (YYYY-MM-DD); inclusive
    """
    parsed_from = _date.fromisoformat(from_date) if from_date else None
    parsed_to = _date.fromisoformat(to_date) if to_date else None
    with get_database(read_only=True) as db:
        result = BalanceService(db).history(
            account_id, from_date=parsed_from, to_date=parsed_to
        )
    return build_envelope(
        data=result, display_currency=balances_display_currency(result)
    )


def accounts_balance_reconcile(
    account_ids: list[str] | None = None, threshold: float = 0.01
) -> ResponseEnvelope[BalanceObservationListPayload]:
    """Show balance days with non-zero reconciliation delta above threshold.

    Args:
        account_ids: Filter to specific accounts
        threshold: Minimum absolute delta to include (default: 0.01 = 1 cent)
    """
    parsed_threshold = Decimal(str(threshold))
    with get_database(read_only=True) as db:
        result = BalanceService(db).reconcile(
            account_ids=account_ids, threshold=parsed_threshold
        )
    return build_envelope(
        data=result, display_currency=balances_display_currency(result)
    )


def accounts_balance_assertions(
    account_id: str | None = None,
) -> ResponseEnvelope[BalanceAssertionListPayload]:
    """List user-entered balance assertions.

    Args:
        account_id: Optional filter to a single account
    """
    with get_database(read_only=True) as db:
        result = BalanceService(db).list_assertions(account_id)
    return build_envelope(data=result)


# ─── Write tools (balance) ──────────────────────────────────────────────────


def accounts_balance_assert(
    account_id: str, assertion_date: str, balance: float, notes: str | None = None
) -> ResponseEnvelope[BalanceAssertionPayload]:
    """Insert or update a manual balance assertion.

    Args:
        account_id: The account ID
        assertion_date: ISO date (YYYY-MM-DD)
        balance: Balance amount as decimal value
        notes: Optional free-text notes
    """
    parsed_date = _date.fromisoformat(assertion_date)
    parsed_balance = Decimal(str(balance))
    with get_database(read_only=False) as db:
        result = BalanceService(db).assert_balance(
            account_id=account_id,
            assertion_date=parsed_date,
            balance=parsed_balance,
            notes=notes,
            actor="mcp",
        )
    return build_envelope(data=result)


def accounts_balance_assertion_delete(
    account_id: str, assertion_date: str
) -> ResponseEnvelope[BalanceAssertionDeletePayload]:
    """Delete a manual balance assertion. Silent no-op if no row exists.

    Args:
        account_id: The account ID
        assertion_date: ISO date (YYYY-MM-DD)
    """
    parsed_date = _date.fromisoformat(assertion_date)
    with get_database(read_only=False) as db:
        BalanceService(db).delete_assertion(account_id, parsed_date, actor="mcp")
    return build_envelope(
        data=BalanceAssertionDeletePayload(
            account_id=account_id, assertion_date=parsed_date, deleted=True
        )
    )


# ─── Resolution (free-text → account_id) ───────────────────────────────────


def accounts_resolve(
    query: str, limit: int = 5
) -> ResponseEnvelope[AccountResolvePayload]:
    """Resolve a free-text account reference to an account_id.

    Fuzzy-matches against display_name, account_subtype, and institution_name
    from core.dim_accounts. Use this to convert natural-language references
    ("my Chase account", "checking", "Schwab brokerage") into an account_id
    before calling tools that require one.

    Args:
        query: Free-text account reference.
        limit: Maximum number of candidates to return (default 5).

    Returns ranked candidates with confidence scores in [0, 1]. Empty result
    or a top-match confidence below
    ``TabularProviderConfig.account_match_threshold`` (the shared fuzzy-match
    cutoff used by the tabular importer) emits an action hint suggesting the
    agent verify with the user.
    """
    return _resolve_accounts(query=query, limit=limit)


def _resolve_accounts(
    query: str,
    limit: int | None,
) -> ResponseEnvelope[AccountResolvePayload]:
    """Resolve account candidates for both legacy and coarse read surfaces."""
    with get_database(read_only=True) as db:
        payload = AccountService(db).resolve(query=query, limit=limit)
    threshold = get_settings().providers.tabular.account_match_threshold
    actions: list[str] = []
    if not payload.matches:
        actions.append(
            "No accounts matched the query. Try a broader query or call the `accounts` tool."
        )
    elif payload.matches[0].confidence < threshold:
        actions.append(
            "Top match has low confidence; verify with the user before taking action."
        )
    return build_envelope(data=payload, actions=actions)


# ─── Review tools (links) ──────────────────────────────────────────────────


def accounts_links_pending() -> ResponseEnvelope[AccountLinksPendingPayload]:
    """List pending account-link decisions, grouped by provisional account.

    Returns the review queue of provisional accounts with candidate merge
    proposals. Each group represents one provisional account (recently
    imported but not yet confirmed as a canonical entity) and its candidate
    existing accounts that may represent the same real-world account.

    For each candidate: decision_id, candidate_account_id, display name, the
    matching signal that fired, and measured ledger evidence —
    overlap_matched of overlap_comparable transactions already held by both
    accounts over the period they share. A match is equal amount and currency
    within overlap_window_days of posting lag, NOT an exact date; read the ratio
    against that width. overlap_comparable of 0 means the two ledgers share no
    comparable period, not that they disagree. Each group also carries how many
    transactions the merge would move. ref_value (the raw native reference,
    which can be a full account number) is never included.

    Signals: institution_last4 (same bank, same last four), last_four (same last
    four, at least one side naming no bank), name (fuzzy display-name match),
    institution_reissue (same bank, last four changed, ledgers sequential), and
    manual (a caller asserted this pair; no signal fired).

    Decide each group via accounts_links_set. Propose a pair no signal found
    with accounts_links_run(account_id=..., candidate_account_id=...).
    accounts links undo is not yet registered — deferred to M1L.
    """
    with get_database(read_only=True) as db:
        svc = AccountLinksService(db, actor="mcp")
        groups = svc.pending()
        n_pending = svc.count_pending()
    payload = AccountLinksPendingPayload.from_service(groups, n_pending)
    return build_envelope(
        data=payload,
        total_count=n_pending,
        returned_count=len(payload.groups),
        actions=[
            "Use identity_links_decide with kind='account_link', decision='accept', "
            "decision_id, and target_id to merge after confirmation",
            "Use identity_links_decide with kind='account_link', decision='reject', "
            "and decision_id to keep the provisional account standalone",
        ],
    )


@dataclass(frozen=True, slots=True)
class _AccountMergeProposal:
    """One pending account-merge decision, flattened for the confirmation prompt.

    No display names: the shared renderer names each side by what *differs*
    between the two ledgers, precisely because a split account renders the same
    label on both sides. Carrying them here as well would offer a second, worse
    way to describe the same account.
    """

    decision_id: str
    provisional_account_id: str
    candidate_account_id: str
    signal: str | None
    #: The whole impact, not a flattened blast radius: the grant issued here has
    #: to digest the same row identities the commit-time verify recomputes, so
    #: dropping them at this boundary would make every account grant unverifiable.
    impact: AccountLinkAcceptImpact
    #: Both ledgers and the overlap between them — what the prompt describes.
    #: Read on the same connection as the impact so the sentence and the grant
    #: describe one state rather than two reads with a gap between them.
    facts: AccountMergeFacts


def _load_pending_account_proposal(decision_id: str) -> _AccountMergeProposal:
    """Read the decision out of the live review queue, or raise if it isn't there."""
    with get_database(read_only=True) as db:
        service = AccountLinksService(db, actor="mcp")
        groups = service.pending()
        for group in groups:
            for candidate in group.candidates:
                if candidate.decision_id == decision_id:
                    impact = service.accept_impact(
                        decision_id,
                        target_account_id=candidate.candidate_account_id,
                    )
                    return _AccountMergeProposal(
                        decision_id=decision_id,
                        provisional_account_id=group.provisional_account_id,
                        candidate_account_id=candidate.candidate_account_id,
                        signal=candidate.signal,
                        impact=impact,
                        facts=service.merge_facts(
                            absorbed_account_id=group.provisional_account_id,
                            survivor_account_id=candidate.candidate_account_id,
                        ),
                    )
    raise UserError(
        f"No pending account-link decision '{decision_id}'.",
        code=error_codes.MUTATION_NOTHING_TO_DO,
        hint="List open decisions with reviews(kind='account_links').",
    )


def _account_link_binding(
    *,
    decision_id: str,
    target_account_id: str,
    impact: AccountLinkAcceptImpact,
) -> ConfirmationBinding:
    """Bind approval to one exact live account merge.

    ``resolved_ids`` carries the link and decision rows, not only the two
    accounts, because ``blast_radius`` is counts: a pending sibling resolved
    elsewhere while another arrives leaves every count intact and still changes
    which decision the commit auto-rejects. Naming the rows makes that swap
    fail the digest instead of passing it.

    **Known accepted gap**, shared with the CLI's ``_ApprovedMerge``: the
    ledger facts the prompt renders are not bound here, so three things can
    change between the grant and the commit without anything refusing the
    write. A survivor emptied by another accept loses its check-the-direction
    warning; and the overlap ratio can worsen on its own, because the probe's
    window is bounded by the *survivor's* dates and one row arriving outside it
    admits absorbed rows that match nothing.

    The third is worse in kind than those two, and is called out separately
    because they are display drift and it is not. ``resolved_ids`` names the
    account-link decisions and links; it does not name **match** decisions. But
    ``set`` repoints those onto the survivor, and a repoint can reverse a
    transfer the user had accepted (``repoint_account`` →
    ``accepted_transfers_retired``). So a match decision that is added, or
    changes, while this grant is open alters what the commit actually writes
    while the digest still verifies — an accepted transfer can be retired
    outside the approved blast radius. Bounded, not silent: the reversal is
    disclosed with its ``system audit undo`` route the way every other
    retirement on this path is, and it needs the decision to move inside the
    preview→confirm window. Closing it means carrying the affected
    match-decision ids and state through ``accept_impact`` and both live-state
    recomputations (here and the batch's ``_prepare_account``); deferred
    deliberately rather than overlooked.

    A digest is symmetric and would also refuse the harmless directions — a
    survivor that gained its first transactions, an import that strengthened
    the evidence — so closing this needs an asymmetric check beside the digest
    rather than another field inside it. This binding is frozen and hashed over
    every field, so carrying the approved baseline across the opaque-token
    round trip means a transported-but-undigested field on
    ``ConfirmationBinding`` itself, which every destructive tool shares.
    """
    return ConfirmationBinding(
        arguments={
            "decision_id": decision_id,
            "action": "accept",
            "target_account_id": target_account_id,
            "lot_selections_before": [
                list(row) for row in impact.lot_selections_before
            ],
            "lot_selections_after": [list(row) for row in impact.lot_selections_after],
            "manual_identity": [list(row) for row in impact.manual_identity],
            "settings_moved": list(impact.settings_moved),
            "settings_kept": list(impact.settings_kept),
            "settings_revision": [list(row) for row in impact.settings_revision],
        },
        resolved_ids=(
            impact.provisional_account_id,
            target_account_id,
            *impact.link_ids,
            *impact.decision_ids,
        ),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="account_identity_merge",
        blast_radius=impact.blast_radius,
    )


def _account_confirm_message(p: _AccountMergeProposal) -> str:
    """Prompt text a human reads before two accounts' histories are fused.

    Delegates the merge itself to the shared renderer so this tool, the identity
    batch, and the CLI describe one decision in one wording. The three used to
    diverge, and this one was the worst of them: it named both accounts by
    display label — identical on a split account — and quoted a "confidence"
    that was a per-signal constant.

    What stays local is what only this tool knows: which weak signal proposed
    the pair, and that its own reject path is the alternative.
    """
    merge = identity_confirm_message(
        {"accounts": 2, "transactions": p.facts.absorbed.transactions},
        surface="mcp",
        merges=[p.facts],
        kinds=["account_link"],
    )
    return (
        f"{merge}\n\n"
        f"Proposed on the {p.signal or 'unspecified'} signal. The resolver "
        "proposes a merge ONLY when it cannot bind on its own — this is an "
        "ambiguous match, not a certain one. If these are not the same "
        "real-world account, the merged history and net worth will be wrong; "
        "action='reject' keeps them separate.\n\n"
        "Accept this merge?"
    )


def _apply_account_accept(
    decision_id: str,
    target_account_id: str,
    grant: ConfirmationGrant,
) -> RefreshResult | None:
    # decided_by="user" is truthful only on this path: a human just ratified the
    # merge through the elicitation gate above.
    def verify(impact: AccountLinkAcceptImpact) -> None:
        grant.verify(
            _account_link_binding(
                decision_id=decision_id,
                target_account_id=target_account_id,
                impact=impact,
            )
        )

    with get_database(read_only=False) as db:
        return AccountLinksService(db, actor="mcp").set(
            decision_id,
            target_account_id=target_account_id,
            decided_by="user",
            verify_accept=verify,
        )


def _apply_account_reject(decision_id: str) -> None:
    # decided_by="auto": no human ratified this reject — the agent called it.
    # The column's CHECK admits only 'auto' | 'user', and recording 'user' for a
    # decision no human made is precisely the falsehood the accept gate exists to
    # prevent. The MCP channel itself is preserved in app.audit_log (actor='mcp').
    with get_database(read_only=False) as db:
        AccountLinksService(db, actor="mcp").set(
            decision_id, target_account_id=None, decided_by="auto"
        )


async def accounts_links_set(
    decision_id: str,
    action: Literal["accept", "reject"],
    target_account_id: str | None = None,
    confirmation_token: str | None = None,
) -> ResponseEnvelope[AccountLinksSetPayload]:
    """Accept (merge) or standalone-reject one pending account-link decision.

    `action` is explicit — accept vs reject is never inferred from whether
    `target_account_id` has a value:

    - `action="accept"` + `target_account_id=<the decision's own
      candidate_account_id>` MERGES. This REQUIRES explicit human confirmation:
      the tool prompts the user through an MCP elicitation naming both accounts
      and the matching signal, and merges only if they agree. That prompt is
      the ONLY route: unlike other destructive tools this one has no fallback
      token, `confirmation_token` is refused with mutation_invalid_input, and a
      client that cannot prompt is refused with mutation_confirmation_required
      naming the CLI instead. A token is returned to the caller, so honoring
      one would let the caller confirm its own merge. `target_account_id` is also a
      confirming safety check: it must equal the decision's own candidate, so a
      mistyped or stale decision_id cannot merge into the wrong account.
      Mismatched, empty, or missing `target_account_id` raises
      mutation_invalid_input — it is never treated as a reject.
    - `action="reject"` (pass no `target_account_id`) STANDALONE-REJECTS — the
      provisional stays its own canonical account. Cheap and reversible, so no
      confirmation is required. Rejects every pending decision for the
      provisional account.

    A merge fuses two accounts: it re-points every accepted source reference
    from the provisional onto the survivor, so their transactions and balances
    become one account. If they are not the same real-world account, the merged
    history and net worth are wrong.

    Accepting also re-runs matching, because the merge is what makes the two
    sources' rows comparable at all — the matcher only pairs rows within one
    account. That pass auto-merges duplicates it is confident about and queues
    the rest for review; `rematch_auto_merged`, `rematch_pending_review` and
    `rematch_pending_transfers` report all three, and are null on a reject (no
    pass ran). `rematch_transfers_retired` counts transfers you had already
    accepted that the merge reversed — their two sides turned out to be one
    transaction, or their two accounts one account — check it before reporting
    the merge as clean.

    Mutation surface: writes app.account_link_decisions + app.account_links, and
    on an accept also app.match_decisions (the re-match pass, including
    reversing any transfer it invalidates) plus a rebuild of core.* via SQLMesh.
    Reverse with system_audit_undo(operation_id) — find the operation_id via
    system_audit. Find pending decisions with accounts_links_pending.

    Args:
        decision_id: The decision id to act on (from accounts_links_pending).
        action: "accept" (merge, requires `target_account_id` + human
            confirmation) or "reject" (keep the provisional account standalone;
            pass no `target_account_id`).
        target_account_id: With action="accept", the candidate account_id to
            merge into — must equal the decision's own candidate_account_id.
            Invalid with action="reject".
        confirmation_token: Not accepted here. A merge is confirmed only by a
            prompt a person answers, so passing this is refused rather than
            honored; it stays on the signature to make that refusal explicit.
    """
    if action not in ("accept", "reject"):
        raise UserError(
            f"action must be 'accept' or 'reject' (got {action!r}).",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if action == "reject":
        if target_account_id is not None:
            raise UserError(
                "'target_account_id' is only valid with action='accept'. To "
                "reject, pass action='reject' with no 'target_account_id'.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        # DB work off the event loop: this tool is a coroutine (it awaits the
        # elicitation), so a blocking DuckDB write here would stall the server.
        await asyncio.to_thread(_apply_account_reject, decision_id)
        status = "rejected"
        rematch = None
    else:
        if not target_account_id:
            raise UserError(
                "action='accept' requires 'target_account_id' = the target_id "
                "shown by reviews(kind='account_links'). An empty "
                "'target_account_id' is not a reject — pass action='reject' for "
                "that.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if confirmation_token is not None:
            # A merge takes the prompt or nothing. The opaque-token fallback
            # returns the confirmation to the *calling agent*, which can redeem
            # it on its next call with no person ever seeing this merge — and a
            # merge moves a whole ledger history onto another account. Refused
            # ahead of the proposal load: a merge that cannot proceed should not
            # first cost a database read.
            raise UserError(
                "confirmation_token is not accepted for an account merge: it "
                "must be confirmed through a prompt answered by a person.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint="Retry without confirmation_token, or run `moneybin "
                "accounts links set`, which prompts on the terminal.",
            )
        proposal = await asyncio.to_thread(_load_pending_account_proposal, decision_id)
        if target_account_id != proposal.candidate_account_id:
            # Refuse BEFORE prompting: a doomed merge must not cost the user a
            # confirmation. The service re-checks this; this is the boundary copy.
            raise UserError(
                f"'target_account_id' does not match decision '{decision_id}' — "
                "it must be the target_id shown by reviews(kind='account_links').",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint="Re-read the decision with reviews(kind='account_links').",
            )
        grant = await grant_confirmation_or_raise(
            binding=_account_link_binding(
                decision_id=decision_id,
                target_account_id=target_account_id,
                impact=proposal.impact,
            ),
            message=_account_confirm_message(proposal),
            confirmation_token=None,
            elicitation_only=True,
            cli_equivalent="moneybin accounts links set",
        )
        rematch = await asyncio.to_thread(
            _apply_account_accept,
            decision_id,
            target_account_id,
            grant,
        )
        status = "accepted"
    actions = [
        *rematch_actions(rematch),
        "Use reviews(kind='account_links') for remaining pending decisions",
        "Reverse this decision with system_audit_undo(operation_id) — find "
        "the operation_id with system_audit",
    ]
    return build_envelope(
        data=AccountLinksSetPayload(
            decision_id=decision_id,
            status=status,
            rematch_auto_merged=rematch_count(rematch, "auto_merged"),
            rematch_pending_review=rematch_count(rematch, "pending_review"),
            rematch_pending_transfers=rematch_count(rematch, "pending_transfers"),
            rematch_transfers_retired=(
                None if rematch is None else rematch.transfers_retired
            ),
        ),
        actions=actions,
        recovery_actions=rematch_recovery_actions(rematch) or None,
    )


def accounts_links_history(
    limit: int = 50,
) -> ResponseEnvelope[AccountLinksHistoryPayload]:
    """Recent account-link decisions (all statuses), newest first.

    Args:
        limit: Maximum rows (default 50).
    """
    with get_database(read_only=True) as db:
        rows = AccountLinksService(db, actor="mcp").history(limit=limit)
    payload = AccountLinksHistoryPayload.from_rows(rows)
    return build_envelope(
        data=payload,
        actions=["Use reviews(kind='account_links') for the active review queue"],
    )


@mcp_tool(read_only=False, idempotent=False)
def accounts_links_run(
    account_id: str | None = None,
    candidate_account_id: str | None = None,
) -> ResponseEnvelope[AccountLinksRunPayload]:
    """Propose account merges: sweep for duplicates, or link two accounts by id.

    With no arguments, surfaces weak-signal merge proposals for accounts that
    already exist but have no pending proposal yet — cross-source twins minted
    separately, or accounts imported before the resolver candidate-pass existed.
    Skips pairs already decided in either direction and never double-proposes an
    unordered pair within one sweep.

    With both ids, proposes exactly that pair under signal ``manual`` and no
    confidence score. This is the escape hatch for a duplicate no signal
    reaches — different last four, different institution, nothing in common but
    the user's knowledge that it is one account. Order is direction: the first
    id is the account absorbed and the second the one kept, whenever both sides
    are absorbable. When only one holds the accepted ``source_native`` link a
    merge re-points, that one is absorbed whichever way round it was passed.
    Passing one id is an error, not a sweep: silently backfilling the whole
    book because the second id was forgotten writes proposals nobody asked for.

    Neither form merges anything. Both write ``pending``
    ``app.account_link_decisions`` rows that still clear the same confirmation
    gate; revert is via ``app.audit_log`` (no undo tool yet; deferred to M1L).

    Args:
        account_id: The account to absorb — merged away if the proposal is
            accepted. Requires candidate_account_id.
        candidate_account_id: The account to keep. Requires account_id.

    Returns:
        Envelope with ``data.new_proposals`` (pending decisions written) and
        ``data.decision_id`` (the pair form's new decision; None for a sweep).
    """
    # Validate before opening the database. A half-named pair is a pure input
    # error, and taking the single writer lock first turns it into a lock
    # timeout that tells the caller nothing about what it actually got wrong.
    # The CLI twin validates in this same order.
    if (account_id is None) != (candidate_account_id is None):
        raise UserError(
            "Naming one account is ambiguous: pass both account_id and "
            "candidate_account_id to propose that pair, or neither to sweep "
            "every account for duplicates.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    with get_database(read_only=False) as db:
        svc = AccountLinksService(db, actor="mcp")
        if account_id is None or candidate_account_id is None:
            return build_envelope(
                data=AccountLinksRunPayload(new_proposals=svc.run()),
                actions=["Use reviews(kind='account_links') to review proposed merges"],
            )
        decision_id = svc.propose_pair(account_id, candidate_account_id)
    return build_envelope(
        data=AccountLinksRunPayload(new_proposals=1, decision_id=decision_id),
        actions=[
            "Use reviews(kind='account_links') to see the proposal, then "
            "identity_links_decide to accept or reject it"
        ],
    )


# ─── Standard coarse reads ────────────────────────────────────────────────


async def _run_account_read[T](
    callback: Callable[..., T],
    /,
    *args: Any,
    **kwargs: Any,
) -> T:
    """Delegate to an existing read body without a second privacy audit."""
    body = cast(Callable[..., T], inspect.unwrap(callback))
    return await asyncio.to_thread(body, *args, **kwargs)


def _coarse_envelope[T](
    data: T,
    *,
    contract_type: type[Any],
    total_count: int,
    returned_count: int,
    next_cursor: str | None = None,
    period: str | None = None,
    display_currency: str | None | Unset = UNSET,
    actions: list[str] | None = None,
    has_more: bool | None = None,
) -> ResponseEnvelope[T]:
    """Build and redact a dynamically classified account-read envelope."""
    return build_classified_envelope(
        data,
        contract_type=contract_type,
        total_count=total_count,
        returned_count=returned_count,
        next_cursor=next_cursor,
        period=period,
        display_currency=display_currency,
        actions=actions,
        has_more=next_cursor is not None if has_more is None else has_more,
    )


def _coarse_position(
    cursor: str | None,
    *,
    tool: Literal["accounts", "accounts_balances"],
    view: str,
    filters: dict[str, object],
    directions: tuple[SortDirection, ...],
    date_index: int | None = None,
) -> KeysetPosition | None:
    """Decode one scope-bound cursor and validate its string key shape."""
    if cursor is None:
        return None
    code = (
        error_codes.ACCOUNT_CURSOR_INVALID
        if tool == "accounts"
        else error_codes.ACCOUNT_BALANCE_CURSOR_INVALID
    )
    try:
        position = decode_keyset_cursor(
            cursor,
            namespace=tool,
            scope={"filters": filters, "view": view},
        )
        # Shape before canonicalization: the temporal element is addressed by
        # index, so a short forged key must be rejected before it is indexed.
        validate_keyset_shape(position, key_types=(str,) * len(directions))
        if date_index is not None:
            position = canonicalize_keyset_element(
                position, index=date_index, canonicalize=canonical_iso_date
            )
        validate_keyset_position(
            position, key_types=(str,) * len(directions), directions=directions
        )
    except ValueError as exc:
        raise UserError("Invalid pagination cursor.", code=code) from exc
    return position


def _keyset_page[T](
    rows: list[T],
    *,
    tool: Literal["accounts", "accounts_balances"],
    view: str,
    limit: int,
    position: KeysetPosition | None,
    filters: dict[str, object],
    key: Callable[[T], tuple[str, ...]],
    directions: tuple[Literal["asc", "desc"], ...],
) -> tuple[list[T], str | None, int]:
    """Page immutable keys behind the cursor's first-page prepend boundary."""
    code = (
        error_codes.ACCOUNT_CURSOR_INVALID
        if tool == "accounts"
        else error_codes.ACCOUNT_BALANCE_CURSOR_INVALID
    )
    try:
        return paginate_keyset(
            rows,
            limit=limit,
            key_of=key,
            directions=directions,
            namespace=tool,
            scope={"filters": filters, "view": view},
            position=position,
        )
    except InvalidKeysetCursorError as exc:
        raise UserError("Invalid pagination cursor.", code=code) from exc


def _account_candidates(payload: AccountListPayload) -> list[EntityCandidate]:
    """Project account rows into the shared deterministic resolver contract."""
    candidates: list[EntityCandidate] = []
    for account in payload.rows:
        display_name = matchable_account_name(account.display_name)
        aliases = tuple(
            dict.fromkeys(
                value
                for value in (
                    account.institution_name,
                    account.account_type,
                    account.account_subtype,
                )
                if value is not None and value != display_name
            )
        )
        candidates.append(
            EntityCandidate(
                entity_id=account.account_id,
                display_name=display_name,
                aliases=aliases,
            )
        )
    return candidates


async def _resolve_account_reference(
    reference: str,
    *,
    include_closed: bool,
) -> str:
    """Resolve a user-facing account reference through the shared ladder."""
    response = await _run_account_read(
        accounts,
        include_archived=True,
        type_filter=None,
    )
    for account in response.data.rows:
        if account.account_id == reference:
            return account.account_id
    candidates = _account_candidates(
        AccountListPayload(
            rows=[
                account
                for account in response.data.rows
                if include_closed or not account.archived
            ]
        )
    )
    resolution = resolve_entity_reference(
        reference,
        candidates,
    )
    if isinstance(resolution, AmbiguousEntity):
        raise UserError(
            "The account reference matches multiple accounts.",
            code=error_codes.ENTITY_REFERENCE_AMBIGUOUS,
            details={"candidate_ids": list(resolution.candidate_ids)},
        )
    if isinstance(resolution, MissingEntity):
        raise UserError(
            "The account reference did not match an account.",
            code=error_codes.ENTITY_REFERENCE_NOT_FOUND,
            details={"candidate_ids": []},
        )
    return resolution.entity_id


def _account_actions(
    actions: list[str],
    *,
    limit: int,
    next_cursor: str | None,
    include_closed: bool = False,
) -> list[str]:
    """Preserve legacy hints and add an account-list continuation."""
    selected = list(actions)
    if next_cursor is not None:
        selected.append(
            f"Continue with accounts(view='list', "
            f"include_closed={include_closed!r}, limit={limit}, "
            f"cursor='{next_cursor}')"
        )
    return list(dict.fromkeys(selected))


def _account_cursor_encoding(value: JsonValue) -> str:
    source = cast(dict[str, Any], value)
    return encode_keyset_cursor(
        namespace="accounts",
        scope=source["scope"],
        snapshot=tuple(source["snapshot"]),
        after=tuple(source["after"]),
        total=source["total"],
    )


def _account_read_metadata[T](
    envelope: ResponseEnvelope[T],
    *,
    rows: list[AccountSummary] | None = None,
    page: list[AccountSummary] | None = None,
    position: KeysetPosition | None = None,
    include_closed: bool = False,
    limit: int = 100,
) -> ResponseEnvelope[T]:
    """Prove only reviewed hints and cursors whose identifiers came from rows."""
    try:
        facts = summary_disclosures(envelope.summary)
        hints = [
            public_literal("Use accounts_balances for current balances"),
            public_literal(
                "Use reports(report_id='core:spending_trend') to drill into spending"
            ),
            public_literal(
                "No accounts matched the query. Try a broader query or call the `accounts` tool."
            ),
            public_literal(
                "Top match has low confidence; verify with the user before taking action."
            ),
            public_literal(
                "Refine the account query or increase limit to inspect more candidates."
            ),
        ]
        if envelope.next_cursor is not None:
            if not rows or not page:
                raise PrivacyContractError("Account cursor has no source rows.")
            snapshot = (
                position.snapshot[0]
                if position is not None
                else min(row.account_id for row in rows)
            )
            if snapshot not in {row.account_id for row in rows}:
                raise PrivacyContractError("Account cursor snapshot is not witnessed.")
            identifier = get_type_hints(AccountSummary, include_extras=True)[
                "account_id"
            ]
            included = classified_value(
                include_closed, contract_type=Annotated[bool, DataClass.TXN_TYPE]
            )
            source = mapping_value({
                "scope": mapping_value({
                    "filters": mapping_value({"include_closed": included}),
                    "view": classified_value(
                        "list", contract_type=Annotated[str, DataClass.TXN_TYPE]
                    ),
                }),
                "snapshot": sequence_value([
                    classified_value(snapshot, contract_type=identifier)
                ]),
                "after": sequence_value([
                    classified_value(page[-1].account_id, contract_type=identifier)
                ]),
                "total": classified_value(
                    envelope.summary.total_count,
                    contract_type=Annotated[int, DataClass.AGGREGATE],
                ),
            })
            cursor = encoded_value(
                envelope.next_cursor, source, _account_cursor_encoding
            )
            facts["next_cursor"] = cursor
            hints.append(
                formatted_text(
                    "Continue with accounts(view='list', include_closed={included}, limit={limit}, cursor='{cursor}')",
                    included=included,
                    limit=classified_value(
                        limit, contract_type=Annotated[int, DataClass.AGGREGATE]
                    ),
                    cursor=cursor,
                )
            )
        selected: list[ClassifiedValue] = []
        for action in envelope.actions:
            proof = next((item for item in hints if item.matches(action)), None)
            if proof is None:
                raise PrivacyContractError("Account hint has no reviewed source.")
            selected.append(proof)
        facts["actions"] = sequence_value(selected)
        envelope.metadata_disclosures = facts
    except PrivacyContractError:
        # Local wire remains useful; remote egress refuses an unproven extra.
        envelope.metadata_disclosures = None
    return envelope


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.CRITICAL)
async def accounts_coarse(
    view: Literal["list", "detail", "summary", "resolve"] = "list",
    reference: str | None = None,
    query: str | None = None,
    include_closed: StrictBool = False,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[AccountsCoarsePayload]:
    """List, inspect, summarize, or resolve accounts through one read contract."""
    if view in ("list", "summary"):
        if reference is not None:
            raise UserError(
                "reference is not valid for this account view.",
                code=error_codes.ACCOUNT_REFERENCE_NOT_ALLOWED,
            )
        if query is not None:
            raise UserError(
                "query is not valid for this account view.",
                code=error_codes.ACCOUNT_QUERY_NOT_ALLOWED,
            )
    elif view == "detail":
        if reference is None:
            raise UserError(
                "Account detail requires a reference.",
                code=error_codes.ACCOUNT_REFERENCE_REQUIRED,
            )
        if query is not None:
            raise UserError(
                "query is not valid for account detail.",
                code=error_codes.ACCOUNT_QUERY_NOT_ALLOWED,
            )
    else:
        if query is None:
            raise UserError(
                "Account resolution requires a query.",
                code=error_codes.ACCOUNT_QUERY_REQUIRED,
            )
        if reference is not None:
            raise UserError(
                "reference is not valid for account resolution.",
                code=error_codes.ACCOUNT_REFERENCE_NOT_ALLOWED,
            )

    if view in ("detail", "summary", "resolve") and cursor is not None:
        raise UserError(
            "This account view does not accept a pagination cursor.",
            code=error_codes.ACCOUNT_CURSOR_NOT_ALLOWED,
        )
    if view in ("summary", "resolve") and include_closed:
        raise UserError(
            "include_closed is not valid for this account view.",
            code=error_codes.ACCOUNT_INCLUDE_CLOSED_NOT_ALLOWED,
        )
    if view in ("detail", "summary") and limit != 100:
        raise UserError(
            "limit is not valid for this account view.",
            code=error_codes.ACCOUNT_LIMIT_NOT_ALLOWED,
        )

    envelope: ResponseEnvelope[AccountsCoarsePayload]
    if view == "list":
        filters: dict[str, object] = {"include_closed": bool(include_closed)}
        position = _coarse_position(
            cursor,
            tool="accounts",
            view="list",
            filters=filters,
            directions=_ACCOUNT_LIST_KEY_DIRECTIONS,
        )
        response = await _run_account_read(
            accounts,
            include_archived=bool(include_closed),
            type_filter=None,
        )
        page, next_cursor, total_count = _keyset_page(
            response.data.rows,
            tool="accounts",
            view="list",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id,),
            directions=_ACCOUNT_LIST_KEY_DIRECTIONS,
        )
        payload = AccountsListView(rows=page)
        envelope = _coarse_envelope(
            payload,
            contract_type=AccountsListView,
            total_count=total_count,
            returned_count=len(page),
            next_cursor=next_cursor,
            display_currency=response.summary.display_currency,
            actions=_account_actions(
                response.actions,
                limit=limit,
                next_cursor=next_cursor,
                include_closed=bool(include_closed),
            ),
        )
        return _account_read_metadata(
            envelope,
            rows=response.data.rows,
            page=page,
            position=position,
            include_closed=bool(include_closed),
            limit=limit,
        )

    if view == "detail":
        account_id = await _resolve_account_reference(
            cast(str, reference),
            include_closed=bool(include_closed),
        )
        response = await _run_account_read(accounts_get, account_id)
        payload = AccountsDetailView(account=response.data)
        envelope = _coarse_envelope(
            payload,
            contract_type=AccountsDetailView,
            total_count=response.summary.total_count,
            returned_count=response.summary.returned_count,
            display_currency=response.summary.display_currency,
            actions=response.actions,
        )
        return _account_read_metadata(envelope)

    if view == "summary":
        response = await _run_account_read(accounts_summary)
        payload = AccountsSummaryView(summary=response.data)
        envelope = _coarse_envelope(
            payload,
            contract_type=AccountsSummaryView,
            total_count=response.summary.total_count,
            returned_count=response.summary.returned_count,
            display_currency=response.summary.display_currency,
            actions=response.actions,
        )
        return _account_read_metadata(envelope)

    response = await _run_account_read(
        _resolve_accounts,
        query=cast(str, query),
        limit=None,
    )
    total_count = len(response.data.matches)
    page = response.data.matches[:limit]
    has_more = total_count > len(page)
    actions = list(response.actions)
    if has_more:
        actions.append(
            "Refine the account query or increase limit to inspect more candidates."
        )
    payload = AccountsResolveView(matches=page)
    envelope = _coarse_envelope(
        payload,
        contract_type=AccountsResolveView,
        total_count=total_count,
        returned_count=len(page),
        has_more=has_more,
        display_currency=response.summary.display_currency,
        actions=actions,
    )
    return _account_read_metadata(envelope)


def _history_period(start: _date | None, end: _date | None) -> str | None:
    """Render the selected history window in envelope metadata."""
    if start is not None and end is not None:
        return f"{start.isoformat()} to {end.isoformat()}"
    if start is not None:
        return f"from {start.isoformat()}"
    if end is not None:
        return f"through {end.isoformat()}"
    return None


def _balance_actions(
    actions: list[str],
    *,
    view: Literal["latest", "history", "assertions", "reconcile"],
    limit: int,
    next_cursor: str | None,
    reference: str | None,
    start: _date | None,
    end: _date | None,
    as_of: _date | None,
    threshold: Decimal | None,
) -> list[str]:
    """Preserve balance hints and add a public continuation hint."""
    selected = list(actions)
    if next_cursor is not None:
        arguments = [f"view='{view}'"]
        if reference is not None:
            arguments.append(f"reference={reference!r}")
        if start is not None:
            arguments.append(f"start={start.isoformat()!r}")
        if end is not None:
            arguments.append(f"end={end.isoformat()!r}")
        if as_of is not None:
            arguments.append(f"as_of={as_of.isoformat()!r}")
        if threshold is not None:
            arguments.append(f"threshold={threshold}")
        arguments.extend((f"limit={limit}", f"cursor='{next_cursor}'"))
        selected.append(f"Continue with accounts_balances({', '.join(arguments)})")
    return list(dict.fromkeys(selected))


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
async def accounts_balances_coarse(
    view: Literal["latest", "history", "assertions", "reconcile"] = "latest",
    reference: str | None = None,
    start: _date | None = None,
    end: _date | None = None,
    as_of: _date | None = None,
    threshold: Annotated[FiniteDecimal, Field(ge=0)] | None = None,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[AccountsBalancesCoarsePayload]:
    """Return balances, history, assertions, or reconciliation deltas."""
    if view != "history" and (start is not None or end is not None):
        raise UserError(
            "start and end are only valid for balance history.",
            code=error_codes.ACCOUNT_BALANCE_DATES_NOT_ALLOWED,
        )
    if view != "latest" and as_of is not None:
        raise UserError(
            "as_of is only valid for latest balances.",
            code=error_codes.ACCOUNT_BALANCE_AS_OF_NOT_ALLOWED,
        )
    if view != "reconcile" and threshold is not None:
        raise UserError(
            "threshold is only valid for balance reconciliation.",
            code=error_codes.ACCOUNT_BALANCE_THRESHOLD_NOT_ALLOWED,
        )
    if view == "history" and reference is None:
        raise UserError(
            "Balance history requires an account reference.",
            code=error_codes.ACCOUNT_REFERENCE_REQUIRED,
        )
    if start is not None and end is not None and start > end:
        raise UserError(
            "Balance history start must not be after end.",
            code=error_codes.ACCOUNT_BALANCE_DATE_RANGE_INVALID,
        )

    filters: dict[str, object] = {
        "as_of": as_of.isoformat() if as_of is not None else None,
        "end": end.isoformat() if end is not None else None,
        "reference": reference.casefold().strip() if reference is not None else None,
        "start": start.isoformat() if start is not None else None,
        "threshold": str(threshold) if threshold is not None else None,
    }
    directions = _BALANCE_KEY_DIRECTIONS[view]
    position = _coarse_position(
        cursor,
        tool="accounts_balances",
        view=view,
        filters=filters,
        directions=directions,
        date_index=_BALANCE_DATE_INDEX[view],
    )
    account_id = (
        await _resolve_account_reference(reference, include_closed=True)
        if reference is not None
        else None
    )

    if view == "latest":
        response = await _run_account_read(
            accounts_balances,
            account_ids=[account_id] if account_id is not None else None,
            as_of_date=as_of.isoformat() if as_of is not None else None,
        )
        page, next_cursor, total_count = _keyset_page(
            response.data.observations,
            tool="accounts_balances",
            view="latest",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id,),
            directions=directions,
        )
        payload = AccountsBalancesLatestView(observations=page)
        contract_type = AccountsBalancesLatestView
    elif view == "history":
        response = await _run_account_read(
            accounts_balance_history,
            cast(str, account_id),
            from_date=start.isoformat() if start is not None else None,
            to_date=end.isoformat() if end is not None else None,
        )
        page, next_cursor, total_count = _keyset_page(
            response.data.observations,
            tool="accounts_balances",
            view="history",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.balance_date.isoformat(), row.account_id),
            directions=directions,
        )
        payload = AccountsBalancesHistoryView(observations=page)
        contract_type = AccountsBalancesHistoryView
    elif view == "assertions":
        response = await _run_account_read(
            accounts_balance_assertions,
            account_id,
        )
        page, next_cursor, total_count = _keyset_page(
            response.data.assertions,
            tool="accounts_balances",
            view="assertions",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id, row.assertion_date.isoformat()),
            directions=directions,
        )
        payload = AccountsBalancesAssertionsView(assertions=page)
        contract_type = AccountsBalancesAssertionsView
    else:
        response = await _run_account_read(
            accounts_balance_reconcile,
            account_ids=[account_id] if account_id is not None else None,
            threshold=threshold if threshold is not None else Decimal("0.01"),
        )
        page, next_cursor, total_count = _keyset_page(
            response.data.observations,
            tool="accounts_balances",
            view="reconcile",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id, row.balance_date.isoformat()),
            directions=directions,
        )
        payload = AccountsBalancesReconcileView(observations=page)
        contract_type = AccountsBalancesReconcileView

    return _coarse_envelope(
        payload,
        contract_type=contract_type,
        total_count=total_count,
        returned_count=len(page),
        next_cursor=next_cursor,
        period=_history_period(start, end) if view == "history" else None,
        display_currency=response.summary.display_currency,
        actions=_balance_actions(
            response.actions,
            view=view,
            limit=limit,
            next_cursor=next_cursor,
            reference=reference,
            start=start,
            end=end,
            as_of=as_of,
            threshold=threshold,
        ),
    )


def register_accounts_coarse_reads(mcp: FastMCP) -> None:
    """Register the standard account reads."""
    register(
        mcp,
        accounts_coarse,
        "accounts",
        "List accounts, inspect one deterministic reference, summarize the "
        "portfolio, or return resolution candidates. Amounts are in "
        "the currency named by summary.display_currency.",
        privacy_actor="accounts",
    )
    register(
        mcp,
        accounts_balances_coarse,
        "accounts_balances",
        "Return balances by date, history, assertions, or reconciliation deltas. "
        "Resolve one account by reference; amounts are positions in "
        "summary.display_currency. `balance` is null for an account that "
        "holds value but has no recorded balance.",
        privacy_actor="accounts_balances",
    )


# ─── Standard coarse writes ───────────────────────────────────────────────


_BALANCE_ASSERTION_MAX = Decimal("9999999999999999.99")

BalanceAmount = Annotated[
    FiniteDecimal,
    Field(
        ge=-_BALANCE_ASSERTION_MAX,
        le=_BALANCE_ASSERTION_MAX,
        max_digits=18,
        decimal_places=2,
    ),
]


def _load_balance_assertion_snapshot(
    account_id: str,
    as_of: _date,
) -> BalanceAssertionSnapshot | None:
    """Load one assertion without retaining a read connection."""
    with get_database(read_only=True) as db:
        return BalanceService(db).get_assertion_snapshot(account_id, as_of)


def _balance_assertion_remove_binding(
    snapshot: BalanceAssertionSnapshot,
) -> ConfirmationBinding:
    """Bind approval to the exact live assertion about to be removed."""
    return ConfirmationBinding(
        arguments={
            "account_id": snapshot.account_id,
            "as_of": snapshot.assertion_date.isoformat(),
            "state": "absent",
            "assertion": {
                "amount": str(snapshot.balance),
                "notes": snapshot.notes,
                "created_at": snapshot.created_at,
                "updated_at": snapshot.updated_at,
            },
        },
        resolved_ids=(snapshot.account_id, snapshot.assertion_date.isoformat()),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="balance_assertion_remove",
        blast_radius={"assertions": 1},
    )


def _assert_balance_present(
    account_id: str,
    as_of: _date,
    amount: Decimal,
) -> Literal["present", "absent"]:
    """Upsert an assertion unless its amount already matches the target."""
    with get_database(read_only=False) as db:
        service = BalanceService(db)
        prior = service.get_assertion(account_id, as_of)
        if prior is not None and prior.balance == amount:
            raise UserError(
                "The balance assertion already matches the requested state.",
                code=error_codes.MUTATION_NOTHING_TO_DO,
            )
        service.assert_balance(
            account_id=account_id,
            assertion_date=as_of,
            balance=amount,
            notes=prior.notes if prior is not None else None,
            actor="mcp",
        )
    return "present" if prior is not None else "absent"


def _remove_balance_assertion(
    account_id: str,
    as_of: _date,
    grant: ConfirmationGrant,
) -> None:
    """Recompute, verify, and remove one assertion in one transaction."""

    def verify(assertion: BalanceAssertionSnapshot) -> None:
        grant.verify(_balance_assertion_remove_binding(assertion))

    with get_database(read_only=False) as db:
        removed = BalanceService(db).delete_assertion(
            account_id,
            as_of,
            actor="mcp",
            verify=verify,
        )
    if not removed:
        raise UserError(
            "The balance assertion is already absent.",
            code=error_codes.MUTATION_NOTHING_TO_DO,
        )


@mcp_tool(read_only=False, destructive=True, idempotent=True)
async def accounts_balance_assert_coarse(
    account: str,
    as_of: _date,
    state: Literal["present", "absent"] = "present",
    amount: BalanceAmount | None = None,
    confirmation_token: str | None = None,
) -> ResponseEnvelope[BalanceAssertionStatePayload]:
    """Declare one resolved account's balance assertion present or absent."""
    if state == "present" and amount is None:
        raise UserError(
            "state='present' requires amount.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if state == "absent" and amount is not None:
        raise UserError(
            "amount is only valid with state='present'.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if state == "present" and confirmation_token is not None:
        raise UserError(
            "confirmation_token is only valid with state='absent'.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )

    account_id = await _resolve_account_reference(account, include_closed=True)
    if state == "present":
        prior_state = await asyncio.to_thread(
            _assert_balance_present,
            account_id,
            as_of,
            cast(Decimal, amount),
        )
    else:
        if confirmation_token is None:
            snapshot = await asyncio.to_thread(
                _load_balance_assertion_snapshot,
                account_id,
                as_of,
            )
            if snapshot is None:
                raise UserError(
                    "The balance assertion is already absent.",
                    code=error_codes.MUTATION_NOTHING_TO_DO,
                )
            binding = _balance_assertion_remove_binding(snapshot)
            message = (
                "Remove the manual balance assertion for account "
                f"{account_id} on {as_of.isoformat()}? This hard-deletes the "
                "assertion; recover it with system_audit_undo(operation_id)."
            )
        else:
            binding = None
            message = ""
        grant = await grant_confirmation_or_raise(
            binding=binding,
            message=message,
            confirmation_token=confirmation_token,
        )
        await asyncio.to_thread(
            _remove_balance_assertion,
            account_id,
            as_of,
            grant,
        )
        prior_state = "present"

    operation_id = current_operation_id()
    return build_envelope(
        data=BalanceAssertionStatePayload(
            account_id=account_id,
            as_of=as_of,
            prior_state=prior_state,
            state=state,
            operation_id=operation_id,
        ),
        recovery_actions=[
            RecoveryAction(
                tool="system_audit",
                arguments={"view": "detail", "operation_id": operation_id},
                rationale="Inspect the exact mutation and its undoability.",
                confidence="suggested",
                idempotent=True,
            ),
            RecoveryAction(
                tool="system_audit_undo",
                arguments={"operation_id": operation_id},
                rationale="Reverse this balance assertion mutation.",
                confidence="certain",
                idempotent=False,
            ),
        ],
    )


def register_accounts_coarse_writes(mcp: FastMCP) -> None:
    """Register the standard declarative balance assertion write."""
    register(
        mcp,
        accounts_balance_assert_coarse,
        "accounts_balance_assert",
        "Declare a manual balance assertion present or absent for one resolved "
        "account and date. Present requires amount and upserts "
        "app.balance_assertions; absent forbids amount, requires exact "
        "payload-bound confirmation, and hard-deletes the assertion. Repeat an "
        "unchanged target state returns mutation_nothing_to_do. Reverse a "
        "mutation with system_audit_undo(operation_id=...). Amounts are positions "
        "in the currency named by summary.display_currency.",
        privacy_actor="accounts_balance_assert",
        input_schema_extra={
            "allOf": [
                {
                    "if": {
                        "properties": {"state": {"const": "absent"}},
                        "required": ["state"],
                    },
                    "then": {
                        "not": {"anyOf": [{"required": ["amount"]}]},
                    },
                    "else": {
                        "required": ["amount"],
                        "properties": {
                            "amount": {"not": {"type": "null"}},
                        },
                        "not": {
                            "anyOf": [{"required": ["confirmation_token"]}],
                        },
                    },
                }
            ]
        },
    )


# ─── Registration ──────────────────────────────────────────────────────────

_LEGACY_INTERNAL_CALLBACKS = (
    accounts,
    accounts_get,
    accounts_summary,
    accounts_balances,
    accounts_balance_history,
    accounts_balance_reconcile,
    accounts_balance_assertions,
    accounts_balance_assert,
    accounts_balance_assertion_delete,
    accounts_resolve,
    accounts_links_pending,
    accounts_links_set,
    accounts_links_history,
)


def register_accounts_tools(mcp: FastMCP) -> None:
    """Register the standard account read and write boundaries."""
    register_accounts_coarse_reads(mcp)
    register(
        mcp,
        accounts_set,
        "accounts_set",
        "Update account settings. None leaves fields unchanged; clear_fields resets "
        "nullable fields, never booleans. account_type: depository/credit/loan/investment/other; "
        "clear restores source evidence. Noncanonical subtype/holder values warn; invalid "
        "types or cost-basis methods fail. default_cost_basis_method: fifo/hifo/specific/average. "
        "investment_source_type: manual/plaid; clear uses both. Source changes preserve "
        "Matches and require a financial/lot-selection preview and bound confirmation. "
        "is_archived excludes all net-worth history; include_in_net_worth acts independently. "
        "Other fields set names, last_four, currency and credit_limit. Audited app.account_settings "
        "writes; restore values or system_audit_undo. Amounts use summary.display_currency.",
    )
    register(
        mcp,
        accounts_links_run,
        "accounts_links_run",
        "Propose account merges: sweep for duplicates, or link two "
        "accounts by id. With no arguments, writes weak-signal merge proposals "
        "for every account in core.dim_accounts that has no pending proposal "
        "yet — cross-source twins minted separately — skipping pairs already "
        "decided in either direction. With both account_id and "
        "candidate_account_id, proposes exactly that pair under signal "
        "'manual' with no confidence score: the escape hatch for a duplicate "
        "no signal reaches (different last four, different institution). "
        "Passing only one id is an error, not a sweep. Merges nothing — both "
        "forms write pending app.account_link_decisions rows that still clear "
        "the same confirmation gate. Read them with "
        "reviews(kind='account_links') and decide with identity_links_decide. "
        "Revert via app.audit_log; no undo tool yet.",
    )
    register_accounts_coarse_writes(mcp)
