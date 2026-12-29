# src/moneybin/mcp/tools/accounts.py
"""Accounts namespace tools — v2 per docs/specs/account-management.md + reports-net-worth.md.

Sensitivity is derived per tool from its payload's classified fields, not
declared here — tools returning ``account_id`` (ACCOUNT_IDENTIFIER) or
``routing_number`` (ROUTING_NUMBER) are CRITICAL.

All tools delegate to AccountService / BalanceService / AccountLinksService — no
business logic here. Account link decisions are read through ``reviews`` and made
through ``identity_links_decide``.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import date as _date
from decimal import Decimal
from typing import Annotated, Any, Literal, cast, get_type_hints

from fastmcp import FastMCP
from pydantic import Field, JsonValue, StrictBool

from moneybin import error_codes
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
from moneybin.mcp.direct_input import require_no_pending_input
from moneybin.orchestration.account_mutations import update_account_settings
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
    AccountLinksRunPayload,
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
    BalanceAssertionListPayload,
    BalanceObservationListPayload,
    BalanceObservationRow,
)
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import (
    ResponseEnvelope,
    build_envelope,
    render_period,
    resolve_display_currency,
)
from moneybin.protocol.pagination import (
    InvalidKeysetCursorError,
    KeysetPosition,
    SortDirection,
    canonical_iso_date,
    canonicalize_keyset_element,
    encode_keyset_cursor,
    paginate_keyset,
    read_cursor,
    validate_keyset_position,
    validate_keyset_shape,
)
from moneybin.protocol.write_contracts import FiniteDecimal
from moneybin.services.account_links_service import (
    AccountLinksService,
)
from moneybin.services.account_service import CLEAR, AccountService
from moneybin.services.balance_service import (
    BalanceAssertionSnapshot,
    BalanceService,
    balances_display_currency,
    resolve_assertion_notes,
)
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.withheld_accounts import withheld_accounts_or_none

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

# ─── Write tools (entity) ──────────────────────────────────────────────────


_CLEARABLE_FIELDS: frozenset[str] = frozenset({
    "official_name",
    "last_four",
    "account_subtype",
    "account_type",
    "holder_category",
    "currency_code",
    "credit_limit",
    "default_cost_basis_method",
    "investment_source_type",
})


@mcp_tool(read_only=False, timeout_seconds=180.0)
async def accounts_set(
    account: str,
    official_name: str | None = None,
    last_four: str | None = None,
    account_subtype: str | None = None,
    account_type: str | None = None,
    holder_category: str | None = None,
    currency_code: str | None = None,
    credit_limit: float | None = None,
    account_name: str | None = None,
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
      ``account_name`` — the account's name, 1-80 characters. The old name
        still finds the account, and no other account can take either. A name
        that is taken or reserved raises ``mutation_invalid_input`` with one
        that is free. It cannot be cleared.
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
    ``"default_cost_basis_method"``,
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
        "account_name": account_name,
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
    account_id = await asyncio.to_thread(_resolve_account_id, account)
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

    require_no_pending_input()
    settings, warnings, confirmation = await asyncio.to_thread(apply_settings)
    d = settings.to_dict()
    payload = AccountSettingsPayload(
        account_id=str(d["account_id"]),
        account_name=d.get("account_name"),  # type: ignore[arg-type]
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
        handle=settings.handle,
        warnings=[w.get("message", str(w)) for w in warnings] if warnings else [],
    )
    return build_envelope(
        data=payload, actions=[confirmation] if confirmation else None
    )


# ─── Review tools (links) ──────────────────────────────────────────────────


@mcp_tool(read_only=False, idempotent=False)
def accounts_links_run(
    account: str | None = None,
    candidate_account: str | None = None,
) -> ResponseEnvelope[AccountLinksRunPayload]:
    """Propose account merges: sweep for duplicates, or link two named accounts.

    With no arguments, surfaces weak-signal merge proposals for accounts that
    already exist but have no pending proposal yet — cross-source twins minted
    separately, or accounts imported before the resolver candidate-pass existed.
    Skips pairs already decided in either direction and never double-proposes an
    unordered pair within one sweep.

    With both accounts, proposes exactly that pair under signal ``manual`` and no
    confidence score. This is the escape hatch for a duplicate no signal
    reaches — different last four, different institution, nothing in common but
    the user's knowledge that it is one account. Order is direction: the first
    is the account absorbed and the second the one kept, whenever both sides
    are absorbable. When only one holds the accepted ``source_native`` link a
    merge re-points, that one is absorbed whichever way round it was passed.
    Passing one is an error, not a sweep: silently backfilling the whole
    book because the second was forgotten writes proposals nobody asked for.

    Neither form merges anything. Both write ``pending``
    ``app.account_link_decisions`` rows that still clear the same confirmation
    gate; revert is via ``app.audit_log`` (no undo tool yet; deferred to M1L).

    Args:
        account: The account to absorb, by name, handle or id — merged away if
            the proposal is accepted. Requires candidate_account.
        candidate_account: The account to keep. Requires account.

    Returns:
        Envelope with ``data.new_proposals`` (pending decisions written) and
        ``data.decision_id`` (the pair form's new decision; None for a sweep).
    """
    # Validate before opening the database. A half-named pair is a pure input
    # error, and taking the single writer lock first turns it into a lock
    # timeout that tells the caller nothing about what it actually got wrong.
    # The CLI twin validates in this same order.
    if (account is None) != (candidate_account is None):
        raise UserError(
            "Naming one account is ambiguous: pass both account and "
            "candidate_account to propose that pair, or neither to sweep "
            "every account for duplicates.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    with get_database(read_only=False) as db:
        svc = AccountLinksService(db, actor="mcp")
        if account is None or candidate_account is None:
            return build_envelope(
                data=AccountLinksRunPayload(new_proposals=svc.run()),
                actions=["Use reviews(kind='account_links') to review proposed merges"],
            )
        accounts_service = AccountService(db)
        decision_id = svc.propose_pair(
            accounts_service.resolve_account(account),
            accounts_service.resolve_account(candidate_account),
        )
    return build_envelope(
        data=AccountLinksRunPayload(new_proposals=1, decision_id=decision_id),
        actions=[
            "Use reviews(kind='account_links') to see the proposal, then "
            "identity_links_decide to accept or reject it"
        ],
    )


# ─── Reads ────────────────────────────────────────────────


def _list_accounts(include_archived: bool) -> tuple[AccountListPayload, list[str]]:
    """Read every account, with the hints that go with a list."""
    with get_database(read_only=True) as db:
        result = AccountService(db).list_accounts(
            include_archived=include_archived, type_filter=None
        )
        held = withheld_accounts_or_none(db)
    return result, [
        *held.agent_hints,
        "Use accounts_balances for current balances",
        "Use reports(report_id='core:spending_trend') to drill into spending",
    ]


def _account_detail(account: str) -> AccountDetail:
    """Resolve one account reference and read its full record."""
    with get_database(read_only=True) as db:
        service = AccountService(db)
        account_id = service.resolve_account(account)
        record = service.get_account(account_id)
    if record is None:
        raise UserError(
            f"Account not found: {account_id}", code=error_codes.INFRA_NOT_FOUND
        )
    return record


def _account_summary() -> AccountSummaryStats:
    """Read the counts-only portfolio snapshot."""
    with get_database(read_only=True) as db:
        return AccountService(db).summary()


def _resolve_candidates(query: str) -> tuple[AccountResolvePayload, list[str]]:
    """Rank every account candidate for a free-text reference."""
    with get_database(read_only=True) as db:
        payload = AccountService(db).resolve(query=query, limit=None)
    threshold = get_settings().providers.tabular.account_match_threshold
    actions: list[str] = []
    if not payload.matches:
        actions.append(
            "No accounts matched the query. Check the name or number, or call "
            "accounts(view='list')."
        )
    elif payload.matches[0].matched_on == "last_four":
        actions.append(
            "Matched on the last four digits only, which several accounts can "
            "share; confirm with the user."
        )
    elif payload.matches[0].confidence < threshold:
        actions.append(
            "Top match has low confidence; verify with the user before taking action."
        )
    return payload, actions


def _load_balances(
    view: Literal["latest", "history", "reconcile"],
    *,
    account_id: str | None,
    start: _date | None,
    end: _date | None,
    as_of: _date | None,
    threshold: Decimal | None,
) -> BalanceObservationListPayload:
    """Read the observations behind one balance view."""
    account_ids = [account_id] if account_id is not None else None
    with get_database(read_only=True) as db:
        service = BalanceService(db)
        if view == "latest":
            return service.current_balances(account_ids=account_ids, as_of_date=as_of)
        if view == "history":
            return service.history(cast(str, account_id), from_date=start, to_date=end)
        return service.reconcile(
            account_ids=account_ids,
            threshold=threshold if threshold is not None else Decimal("0.01"),
        )


def _load_assertions(account_id: str | None) -> BalanceAssertionListPayload:
    """Read user-entered balance assertions, for one account or all."""
    with get_database(read_only=True) as db:
        return BalanceService(db).list_assertions(account_id)


def _read_position(
    cursor: str | None,
    *,
    tool: Literal["accounts", "accounts_balances"],
    view: str,
    filters: dict[str, object],
    directions: tuple[SortDirection, ...],
    date_index: int | None = None,
) -> KeysetPosition | None:
    """Decode one scope-bound cursor and validate its string key shape."""
    key_types = (str,) * len(directions)

    def check(position: KeysetPosition) -> KeysetPosition:
        # Shape before canonicalization: the temporal element is addressed by
        # index, so a short forged key must be rejected before it is indexed.
        validate_keyset_shape(position, key_types=key_types)
        if date_index is not None:
            position = canonicalize_keyset_element(
                position, index=date_index, canonicalize=canonical_iso_date
            )
        validate_keyset_position(position, key_types=key_types, directions=directions)
        return position

    return read_cursor(
        cursor,
        namespace=tool,
        scope={"filters": filters, "view": view},
        invalid=UserError(
            "Invalid pagination cursor.",
            code=(
                error_codes.ACCOUNT_CURSOR_INVALID
                if tool == "accounts"
                else error_codes.ACCOUNT_BALANCE_CURSOR_INVALID
            ),
        ),
        check=check,
    )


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


def _resolve_account_id(account: str) -> str:
    """Resolve an account name, handle or id to its ``account_id``."""
    with get_database(read_only=True) as db:
        return AccountService(db).resolve_account(account)


def _account_actions(
    actions: list[str],
    *,
    limit: int,
    next_cursor: str | None,
    include_closed: bool = False,
) -> list[str]:
    """Add an account-list continuation to the read's own hints."""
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


def _attach_account_metadata(
    envelope: ResponseEnvelope[AccountsCoarsePayload],
    *,
    rows: list[AccountSummary] | None = None,
    page: list[AccountSummary] | None = None,
    position: KeysetPosition | None = None,
    include_closed: bool = False,
    limit: int = 100,
) -> None:
    """Prove only reviewed hints and cursors whose identifiers came from rows."""
    try:
        facts = summary_disclosures(envelope.summary)
        hints = [
            public_literal("Use accounts_balances for current balances"),
            public_literal(
                "Use reports(report_id='core:spending_trend') to drill into spending"
            ),
            public_literal(
                "No accounts matched the query. Check the name or number, or call "
                "accounts(view='list')."
            ),
            public_literal(
                "Matched on the last four digits only, which several accounts can "
                "share; confirm with the user."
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


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.CRITICAL)
async def accounts(
    view: Literal["list", "detail", "summary", "resolve"] = "list",
    account: str | None = None,
    query: str | None = None,
    include_closed: StrictBool = False,
    limit: Annotated[int, Field(strict=True, ge=1)] = 100,
    cursor: str | None = None,
) -> ResponseEnvelope[AccountsCoarsePayload]:
    """List, inspect, summarize, or resolve accounts through one read contract."""
    if view in ("list", "summary"):
        if account is not None:
            raise UserError(
                "account is not valid for this account view.",
                code=error_codes.ACCOUNT_REFERENCE_NOT_ALLOWED,
            )
        if query is not None:
            raise UserError(
                "query is not valid for this account view.",
                code=error_codes.ACCOUNT_QUERY_NOT_ALLOWED,
            )
    elif view == "detail":
        if account is None:
            raise UserError(
                "Account detail requires an account.",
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
        if account is not None:
            raise UserError(
                "account is not valid for account resolution.",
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
        position = _read_position(
            cursor,
            tool="accounts",
            view="list",
            filters=filters,
            directions=_ACCOUNT_LIST_KEY_DIRECTIONS,
        )
        result, hints = await asyncio.to_thread(_list_accounts, bool(include_closed))
        page, next_cursor, total_count = _keyset_page(
            result.rows,
            tool="accounts",
            view="list",
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id,),
            directions=_ACCOUNT_LIST_KEY_DIRECTIONS,
        )
        payload = AccountsListView(rows=page)
        envelope = build_envelope(
            data=payload,
            total_count=total_count,
            returned_count=len(page),
            next_cursor=next_cursor,
            has_more=next_cursor is not None,
            # Over every account, so the answer doesn't change between pages.
            display_currency=resolve_display_currency(
                row.currency_code for row in result.rows
            ),
            actions=_account_actions(
                hints,
                limit=limit,
                next_cursor=next_cursor,
                include_closed=bool(include_closed),
            ),
        )
        _attach_account_metadata(
            envelope,
            rows=result.rows,
            page=page,
            position=position,
            include_closed=bool(include_closed),
            limit=limit,
        )
        return envelope

    if view == "detail":
        record = await asyncio.to_thread(_account_detail, cast(str, account))
        envelope = build_envelope(
            data=AccountsDetailView(account=record),
            display_currency=record.currency_code,
        )
        _attach_account_metadata(envelope)
        return envelope

    if view == "summary":
        stats = await asyncio.to_thread(_account_summary)
        envelope = build_envelope(data=AccountsSummaryView(summary=stats))
        _attach_account_metadata(envelope)
        return envelope

    candidates, actions = await asyncio.to_thread(_resolve_candidates, cast(str, query))
    total_count = len(candidates.matches)
    page = candidates.matches[:limit]
    if total_count > len(page):
        actions.append(
            "Refine the account query or increase limit to inspect more candidates."
        )
    envelope = build_envelope(
        data=AccountsResolveView(matches=page),
        total_count=total_count,
        returned_count=len(page),
        actions=actions,
    )
    _attach_account_metadata(envelope)
    return envelope


def _balance_actions(
    *,
    view: Literal["latest", "history", "assertions", "reconcile"],
    limit: int,
    next_cursor: str | None,
    account: str | None,
    start: _date | None,
    end: _date | None,
    as_of: _date | None,
    threshold: Decimal | None,
) -> list[str]:
    """Return the call that reads the next page, if there is one."""
    if next_cursor is not None:
        arguments = [f"view='{view}'"]
        if account is not None:
            arguments.append(f"account={account!r}")
        if start is not None:
            arguments.append(f"start={start.isoformat()!r}")
        if end is not None:
            arguments.append(f"end={end.isoformat()!r}")
        if as_of is not None:
            arguments.append(f"as_of={as_of.isoformat()!r}")
        if threshold is not None:
            arguments.append(f"threshold={threshold}")
        arguments.extend((f"limit={limit}", f"cursor='{next_cursor}'"))
        return [f"Continue with accounts_balances({', '.join(arguments)})"]
    return []


# Each view's payload type, and the key that orders its rows.
_OBSERVATION_VIEWS: dict[
    Literal["latest", "history", "reconcile"],
    tuple[
        type[
            AccountsBalancesLatestView
            | AccountsBalancesHistoryView
            | AccountsBalancesReconcileView
        ],
        Callable[[BalanceObservationRow], tuple[str, ...]],
    ],
] = {
    "latest": (AccountsBalancesLatestView, lambda row: (row.account_id,)),
    "history": (
        AccountsBalancesHistoryView,
        lambda row: (row.balance_date.isoformat(), row.account_id),
    ),
    "reconcile": (
        AccountsBalancesReconcileView,
        lambda row: (row.account_id, row.balance_date.isoformat()),
    ),
}


@mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
async def accounts_balances(
    view: Literal["latest", "history", "assertions", "reconcile"] = "latest",
    account: str | None = None,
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
    if view == "history" and account is None:
        raise UserError(
            "Balance history requires an account.",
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
        "account": account.casefold().strip() if account is not None else None,
        "start": start.isoformat() if start is not None else None,
        "threshold": str(threshold) if threshold is not None else None,
    }
    directions = _BALANCE_KEY_DIRECTIONS[view]
    position = _read_position(
        cursor,
        tool="accounts_balances",
        view=view,
        filters=filters,
        directions=directions,
        date_index=_BALANCE_DATE_INDEX[view],
    )
    account_id = (
        await asyncio.to_thread(_resolve_account_id, account)
        if account is not None
        else None
    )

    if view == "assertions":
        assertions = await asyncio.to_thread(_load_assertions, account_id)
        display_currency = resolve_display_currency(
            row.currency_code for row in assertions.assertions
        )
        page, next_cursor, total_count = _keyset_page(
            assertions.assertions,
            tool="accounts_balances",
            view=view,
            limit=limit,
            position=position,
            filters=filters,
            key=lambda row: (row.account_id, row.assertion_date.isoformat()),
            directions=directions,
        )
        payload = AccountsBalancesAssertionsView(assertions=page)
    else:
        balances = await asyncio.to_thread(
            _load_balances,
            view,
            account_id=account_id,
            start=start,
            end=end,
            as_of=as_of,
            threshold=threshold,
        )
        display_currency = balances_display_currency(balances)
        view_type, key = _OBSERVATION_VIEWS[view]
        page, next_cursor, total_count = _keyset_page(
            balances.observations,
            tool="accounts_balances",
            view=view,
            limit=limit,
            position=position,
            filters=filters,
            key=key,
            directions=directions,
        )
        payload = view_type(observations=page)

    return build_envelope(
        data=payload,
        total_count=total_count,
        returned_count=len(page),
        next_cursor=next_cursor,
        has_more=next_cursor is not None,
        period=render_period(start, end) if view == "history" else None,
        display_currency=display_currency,
        actions=_balance_actions(
            view=view,
            limit=limit,
            next_cursor=next_cursor,
            account=account,
            start=start,
            end=end,
            as_of=as_of,
            threshold=threshold,
        ),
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
    """Bind approval to every stored assertion about to be removed."""

    def state(row: BalanceAssertionSnapshot) -> dict[str, JsonValue]:
        return {
            "stored_account_id": row.stored_account_id,
            "amount": str(row.balance),
            "notes": row.notes,
            "created_at": row.created_at,
            "updated_at": row.updated_at,
        }

    return ConfirmationBinding(
        arguments={
            "account_id": snapshot.account_id,
            "as_of": snapshot.assertion_date.isoformat(),
            "state": "absent",
            "assertion": state(snapshot),
            "superseded": [state(row) for row in snapshot.superseded],
        },
        resolved_ids=(snapshot.account_id, snapshot.assertion_date.isoformat()),
        actor="mcp",
        profile=get_settings().profile,
        authorization_context="local-profile",
        operation_kind="balance_assertion_remove",
        blast_radius={"assertions": 1 + len(snapshot.superseded)},
    )


def _assert_balance_present(
    account_id: str,
    as_of: _date,
    amount: Decimal,
    notes: str | None,
) -> Literal["present", "absent"]:
    """Upsert an assertion unless its amount and note already match the target."""
    with get_database(read_only=False) as db:
        service = BalanceService(db)
        prior = service.get_assertion(account_id, as_of)
        if (
            prior is not None
            and prior.balance == amount
            and prior.notes == resolve_assertion_notes(notes, prior.notes)
        ):
            raise UserError(
                "The balance assertion already matches the requested state.",
                code=error_codes.MUTATION_NOTHING_TO_DO,
            )
        service.assert_balance(
            account_id=account_id,
            assertion_date=as_of,
            balance=amount,
            notes=notes,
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


@mcp_tool(read_only=False, destructive=True, idempotent=True, timeout_seconds=180.0)
async def accounts_balance_assert(
    account: str,
    as_of: _date,
    state: Literal["present", "absent"] = "present",
    amount: BalanceAmount | None = None,
    notes: str | None = None,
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
    if state == "absent" and notes is not None:
        raise UserError(
            "notes is only valid with state='present'.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if state == "present" and confirmation_token is not None:
        raise UserError(
            "confirmation_token is only valid with state='absent'.",
            code=error_codes.MUTATION_INVALID_INPUT,
        )

    account_id = await asyncio.to_thread(_resolve_account_id, account)
    if state == "present":
        prior_state = await asyncio.to_thread(
            _assert_balance_present,
            account_id,
            as_of,
            cast(Decimal, amount),
            notes,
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
            merged = (
                f" and {len(snapshot.superseded)} more for that date from "
                "accounts merged into it"
                if snapshot.superseded
                else ""
            )
            message = (
                "Remove the manual balance assertion for account "
                f"{account_id} on {as_of.isoformat()}{merged}? This hard-deletes "
                "the assertion; recover it with system_audit_undo(operation_id)."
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


# ─── Registration ──────────────────────────────────────────────────────────


def register_accounts_tools(mcp: FastMCP) -> None:
    """Register the standard account read and write boundaries."""
    register(
        mcp,
        accounts,
        "accounts",
        "List accounts, inspect one (name, handle or id), summarize the "
        "portfolio, or resolve a name or account number. A number is matched "
        "but never returned. Amounts are in "
        "the currency named by summary.display_currency.",
    )
    register(
        mcp,
        accounts_balances,
        "accounts_balances",
        "Return balances by date, history, assertions, or reconciliation deltas. "
        "account takes a name, handle or id; amounts are positions in "
        "summary.display_currency. `balance` is null for an account that "
        "holds value but has no recorded balance.",
    )
    register(
        mcp,
        accounts_set,
        "accounts_set",
        "Update one account's settings; account is its name, handle or id. None leaves fields unchanged; clear_fields resets "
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
        "accounts. With no arguments, writes weak-signal merge proposals "
        "for every account in core.dim_accounts that has no pending proposal "
        "yet — cross-source twins minted separately — skipping pairs already "
        "decided in either direction. With both account and "
        "candidate_account (name, handle or id), proposes exactly that pair under signal "
        "'manual' with no confidence score: the escape hatch for a duplicate "
        "no signal reaches (different last four, different institution). "
        "Passing only one is an error, not a sweep. Merges nothing — both "
        "forms write pending app.account_link_decisions rows that still clear "
        "the same confirmation gate. Read them with "
        "reviews(kind='account_links') and decide with identity_links_decide. "
        "Revert via app.audit_log; no undo tool yet.",
    )
    register(
        mcp,
        accounts_balance_assert,
        "accounts_balance_assert",
        "Declare a manual balance assertion present or absent for one resolved "
        "account and date. Present requires amount and upserts "
        'app.balance_assertions; omitted notes keep the existing note and "" '
        "clears it. Absent forbids amount and notes, requires exact "
        "payload-bound confirmation, and hard-deletes the assertion. Repeat an "
        "unchanged target state returns mutation_nothing_to_do. Reverse a "
        "mutation with system_audit_undo(operation_id=...). Amounts are positions "
        "in the currency named by summary.display_currency.",
        input_schema_extra={
            "allOf": [
                {
                    "if": {
                        "properties": {"state": {"const": "absent"}},
                        "required": ["state"],
                    },
                    "then": {
                        "not": {
                            "anyOf": [
                                {"required": ["amount"]},
                                {"required": ["notes"]},
                            ]
                        },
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
