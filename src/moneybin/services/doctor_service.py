"""Pipeline integrity checks — DoctorService."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Collection, Iterable
from dataclasses import dataclass, field, replace
from typing import Any, Literal, cast

import duckdb

from moneybin.audits import recipes as recipe_registry
from moneybin.audits.runner import run_standalone_audits
from moneybin.config import get_settings
from moneybin.database import Database, has_column
from moneybin.errors import RecoveryAction, exception_origin
from moneybin.extractors.pdf.fingerprint import PAGE_BUCKETS, serialize_fingerprint
from moneybin.investments.source_overlap import (
    investment_source_choice_counts,
    investment_source_overlap,
    stale_source_choice_accounts,
    unreconciled_investment_accounts,
)
from moneybin.metrics.registry import (
    DUPLICATE_ACCOUNT_PAIRS,
    FX_RATE_SPINE_ROWS,
    INVESTMENT_SOURCE_CHOICE_ACCOUNTS,
    NET_WORTH_STALE_BALANCE_ACCOUNTS,
    NET_WORTH_UNANCHORED_ACCOUNTS,
    NET_WORTH_UNPRICED_DATES,
    PROFILE_CURRENCIES,
    RECONCILIATION_UNRECONCILED_ACCOUNTS,
    UNKNOWN_CURRENCY_ROWS,
)
from moneybin.repositories.base import BaseRepo, quote_ident
from moneybin.services.categorization import CategorizationService
from moneybin.services.doctor_checks import (
    APP_ROW_CHECKS,
    INVESTMENT_ROW_CHECKS,
    RowCheck,
)
from moneybin.services.profile_settings_service import ProfileSettingsService
from moneybin.services.withheld_accounts import (
    withheld_accounts,
    withheld_recovery_actions,
)
from moneybin.sqlmesh_registry import model_presence
from moneybin.staleness import (
    SECURITY_TYPE_STALENESS_DAYS,
    is_stale,
    resolve_threshold_days,
)
from moneybin.tables import (
    ACCOUNT_LINK_DECISIONS,
    ACCOUNT_LINKS,
    ACCOUNT_SETTINGS,
    AUDIT_LOG,
    DIM_ACCOUNTS,
    DIM_HOLDINGS,
    DIM_SECURITIES,
    FCT_BALANCES,
    FCT_BALANCES_DAILY,
    FCT_EXCHANGE_RATES_DAILY,
    FCT_TRANSACTIONS,
    INT_TRANSACTIONS_MATCHED,
    INT_TRANSACTIONS_UNIONED,
    INVESTMENT_EVENT_LEGS,
    INVESTMENT_EVENT_MEMBERS,
    MANUAL_TRANSACTIONS,
    MATCH_DECISIONS,
    PDF_FORMATS,
    REPORTS_NET_WORTH,
    SECURITIES,
    SECURITY_PRICE_OVERRIDES,
    STG_PLAID_INVESTMENT_TRANSACTIONS,
    STG_PLAID_OPENING_LOT_REVIEW,
    STG_SECURITY_PRICES,
    TRANSACTION_CATEGORIES,
    TRANSACTION_NOTES,
    TRANSACTION_TAGS,
    USER_CATEGORIES,
    USER_MERCHANTS,
)
from moneybin.vocabulary import MEDIATED_SYNC_SOURCE_TYPES

logger = logging.getLogger(__name__)

_FINGERPRINT_KEYS = frozenset({"issuer", "headers", "page_bucket"})


def _is_live_fingerprint(raw: str | None) -> bool:
    """Return whether ``raw`` is a fingerprint the replay path could match.

    A live fingerprint is both structurally what ``compute_fingerprint``
    produces (exactly ``issuer``/``headers``/``page_bucket`` with a string
    ``issuer``, a string-only ``headers`` list, and a ``page_bucket`` drawn
    from ``PAGE_BUCKETS`` — the only values the producer emits) and
    byte-for-byte the canonical encoding ``serialize_fingerprint`` emits — the
    lookup compares it textually. See ``_run_pdf_formats_fingerprint_shape``
    for why both halves are required.
    """
    if raw is None:
        return False
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError:
        return False
    if not isinstance(loaded, dict):
        return False
    fp = cast("dict[str, Any]", loaded)
    if frozenset(fp) != _FINGERPRINT_KEYS:
        return False
    if not isinstance(fp["issuer"], str) or fp["page_bucket"] not in PAGE_BUCKETS:
        return False
    headers = fp["headers"]
    if not isinstance(headers, list) or not all(isinstance(h, str) for h in headers):
        return False
    return serialize_fingerprint(fp) == raw


#: What an account id may contain and still be embedded in a backtick-quoted
#: command or a JSON id. Everything else — a backtick, a quote, whitespace, a
#: shell metacharacter, a control character — is replaced before publishing.
#: ``*`` is NOT in the allowed set: it is the default-enabled glob, so a
#: pasted command naming an id like ``AB*C`` would have the shell expand it
#: before ``moneybin`` saw it, silently changing the arguments.
_PUBLISHABLE_ACCOUNT_ID_CHARS = re.compile(r"[^A-Za-z0-9_.:@+-]")


def _publishable_account_id(account_id: str) -> str:
    """An account id safe to put in the detail text, a command, or account_ids.

    The id is imported-file content, and it is interpolated into a
    backtick-quoted ``moneybin accounts links run`` suggestion that reaches CLI
    stdout and the MCP response verbatim. A backtick would close the code span
    (the Markdown-injection case ``security.md`` names), and a shell
    metacharacter would change what a pasted command does, so anything outside
    :data:`_PUBLISHABLE_ACCOUNT_ID_CHARS` becomes ``_``. ``_`` rather than a more
    visible marker because it is inert in both a shell word and a Markdown span;
    a ``?`` or ``*`` would glob.

    A ``-`` stays in the allowed set — a source-native key carries interior
    hyphens routinely — but a *leading* one is rewritten, because an argument is
    parsed as an option when it starts with ``-``: ``accounts links run -1234
    SURV`` exits 2 with ``No such option: -1`` before the command body runs.
    """
    sanitized = _PUBLISHABLE_ACCOUNT_ID_CHARS.sub("_", account_id)
    if sanitized.startswith("-"):
        sanitized = "_" + sanitized[1:]
    return sanitized


def _publishable_account_ids(account_ids: Iterable[str]) -> list[str]:
    """Each id made safe to publish, for ``InvariantResult.account_ids``.

    The field is declared ``ACCOUNT_IDENTIFIER`` in the MCP payload, so MCP
    masks it by declaration; ``affected_ids`` is ``RECORD_ID`` and carries no
    account ids.
    """
    return [_publishable_account_id(account_id) for account_id in account_ids]


def _command_account_id(account_id: str, placeholder: str) -> str:
    """The id to put in a runnable command, or a placeholder when there is none.

    A sanitized id names a different account than the one in the database, so
    it can never run: an altered id becomes a ``<...>`` placeholder, the shape
    ``cli_command_helpers.py``'s ``_PLACEHOLDER`` recognizes as a value the
    reader substitutes. ``affected_ids`` keeps the sanitized form instead — that
    channel identifies accounts rather than publishing commands, so a
    placeholder there would name nothing.
    """
    published = _publishable_account_id(account_id)
    return published if published == account_id else placeholder


def _altered_id_note(
    account_ids: Iterable[str], *, commands_use_placeholders: bool
) -> str:
    """Explain a published id that differs from the one in the database.

    Empty unless some id was actually altered.

    ``commands_use_placeholders`` is False on the branch whose only published
    command is ``moneybin transform apply``, which carries no ids — pointing
    that reader at a ``<...>`` they cannot see would be its own confusion.
    """
    if not any(
        _publishable_account_id(account_id) != account_id for account_id in account_ids
    ):
        return ""
    placeholder_clause = (
        " Such an id names a different account, so any command above shows "
        "`<...>` in its place."
        if commands_use_placeholders
        else ""
    )
    return (
        " An id shown here can differ from the one in your database: a "
        "character that would break a command is replaced with "
        f"`_`.{placeholder_clause} Run `moneybin "
        "accounts list --wide` to read the real id from your own database."
    )


def _orient_overlap_pair(
    a: str, b: str, unknown_currency_ids: Collection[str]
) -> tuple[str, str]:
    """Return ``(absorbed, survivor)`` — the unknown-currency id named first.

    ``AccountLinksService.propose_pair(account_id, candidate_account_id)``
    absorbs whichever of the two holds an accepted ``source_native`` link,
    checking ``account_id`` (the first CLI positional) before
    ``candidate_account_id``. Naming the unknown-currency id first therefore
    absorbs the likely duplicate into the established, correctly-configured
    account in the common case — the reverse of what ``_query_duplicate_
    account_pairs``' alphabetical ``(LEAST, GREATEST)`` ordering would name.

    Does NOT guarantee the direction: if the unknown-currency account holds no
    accepted ``source_native`` link, ``propose_pair`` falls through to absorb
    the OTHER id instead, regardless of the order named here. This orientation
    only improves the common case; the CLI merge preview is still where the
    user confirms which account actually gets absorbed.

    When both ids are unknown-currency, either order absorbs an account with
    no currency to protect either way, so the incoming ``(a, b)`` order is
    kept as-is for determinism rather than for correctness.

    A third outcome is not an orientation question at all: if NEITHER id
    holds an accepted ``source_native`` link, ``propose_pair`` does not fall
    through to the other side — it raises ``UserError`` outright, and no
    order named here changes that. This is reachable, not merely
    hypothetical: ``SyncService.pull`` calls ``_resolve_accounts`` inside a
    bare ``except Exception`` that only logs a warning, so a resolver
    failure partway through leaves that account's raw/staged rows durable
    with zero ``app.account_links`` rows at all — not "merged away"
    (``_query_merged_away_accounts`` only catches an account whose links
    were once accepted and then reversed) but never linked in the first
    place. A pair reaching this function is nonetheless guaranteed to have
    at least one mergeable side, because ``_run_currency_integrity`` queries
    mergeability the same way ``AccountLinksService.run()``'s backfill sweep
    does (see ``_query_mergeable_accounts``) and routes a pair failing it
    out of ``review_pairs`` before this function ever runs — the same
    precedent ``run()`` set: never publish a proposal that would dead-end at
    the merge step.
    """
    if b in unknown_currency_ids and a not in unknown_currency_ids:
        return b, a
    return a, b


def _capped_pair_descriptions(
    pairs: list[tuple[str, str, float]], *, cap: int = 5
) -> tuple[list[tuple[str, str, float]], str, str]:
    """Cap a pair list at ``cap``, describe it, and count what got dropped.

    Shared by every ``_run_currency_integrity`` branch that shows a
    duplicate-pair list — an unbounded pair count must not make the message
    unbounded (mirrors ``transform_model_presence``'s ``missing[:5]`` above),
    and the spec commits to counting the remainder rather than silently
    dropping it, so both branches must move together if either changes.
    Takes an already-ordered list — orientation (``_orient_overlap_pair``),
    when a branch needs it, happens before calling this.

    Returns ``(shown, pair_descriptions, overflow_note)``. Callers build any
    per-pair command text themselves from ``shown``, since branches differ
    in what command (if any) each pair's ids go into.
    """
    shown = pairs[:cap]
    pair_descriptions = ", ".join(
        f"{_publishable_account_id(a)}:{_publishable_account_id(b)} "
        f"({round(ratio * 100)}% overlap)"
        for a, b, ratio in shown
    )
    overflow = len(pairs) - len(shown)
    overflow_note = (
        f", plus {overflow} more pair(s) not shown — resolve these first "
        "and re-run to see the rest"
        if overflow
        else ""
    )
    return shown, pair_descriptions, overflow_note


_ASSIGN_ONCE_CLEAR = (
    " Then re-run `moneybin system doctor`; once its advice for the "
    "account is the ordinary unknown-currency remediation — no overlap, "
    "no no-link pair, and no pending merge named alongside it — assign a "
    "currency with `moneybin accounts set <account> --currency <ISO "
    "4217>` and re-run `moneybin transform apply`."
)

#: The routing clause shared by both places a pending decision is reported —
#: `_currency_assignment_closing` (mixed with another bucket) and the
#: pending-only branch (its sole subject). Each site keeps its own count and
#: pair-description placement; only this fixed tail is common.
_PENDING_DECISION_ROUTING = (
    " — `accounts links run` would refuse to re-propose it. Decide it "
    "first: `moneybin review list --type account-links` to see the decision, "
    "then `moneybin review decide <decision_id> accept --into <account> "
    "--type account-links` (or `reject`) to resolve it."
)


def _no_link_recovery_instruction(source_types: Collection[str]) -> str:
    """Which retry command actually re-attempts resolution, routed by source.

    See ``DoctorService._query_account_source_types`` for why sync and file
    imports need different retries: a resolver failure after the raw rows
    already loaded leaves the same "no link" state either way, but only one
    of the two retry commands does anything for a given account.
    ``moneybin sync pull`` re-attempts a sync account's resolution; it does
    nothing for a file-imported one, which needs a re-import instead.
    """
    is_sync = bool(set(source_types) & MEDIATED_SYNC_SOURCE_TYPES)
    is_file = bool(set(source_types) - MEDIATED_SYNC_SOURCE_TYPES)
    if is_sync and is_file:
        return (
            "Re-run `moneybin sync pull` for the sync-sourced account(s), "
            "and re-import the source file for the rest (see `moneybin "
            "import history` to find it)."
        )
    if is_sync:
        return "Re-run `moneybin sync pull` to retry it."
    return (
        "Re-import the source file for the account (see `moneybin import "
        "history` to find it)."
    )


def _currency_assignment_closing(
    *,
    no_link_pairs: list[tuple[str, str, float]],
    no_link_source_types: Collection[str] = (),
    pending_pairs: Collection[tuple[str, str, float]] = (),
) -> str:
    """The message's final step, converged onto the one sound clearance signal.

    Every branch that offers currency assignment calls this ONE function for
    its closing sentence, rather than inventing its own per-branch proxy for
    "safe to assign." The only sound clearance signal is doctor's own next
    run showing the plain unknown-currency remediation — no overlap, no
    no-link pair, no pending merge named alongside it. "This check no longer
    names the account" is not that signal: the account stays in
    ``affected_ids`` for as long as its currency is NULL, independent of any
    overlap decision, so that condition is unreachable by anything except
    the currency assignment itself.

    ``no_link_source_types`` routes the no-link recovery command (see
    ``_no_link_recovery_instruction``) by each stuck account's own source,
    since a sync retry does nothing for a file-imported account and a
    re-import does nothing for a sync one.

    Names the stuck pairs themselves via ``_capped_pair_descriptions`` for
    both buckets, rather than a bare count: a caller mixing this in with an
    actionable bucket still needs to know which pair or file the retry
    refers to. The pending-only branch passes nothing here, since its own
    body already names its pairs; ``pending_pairs`` exists for the
    review/transform-ready branches, where a pending pair can otherwise go
    unmentioned entirely.
    """
    notes = ""
    if pending_pairs:
        shown, pair_descriptions, overflow_note = _capped_pair_descriptions(
            list(pending_pairs)
        )
        masked_note = _altered_id_note(
            (account_id for a, b, _ in shown for account_id in (a, b)),
            commands_use_placeholders=False,
        )
        notes += (
            f" {len(pending_pairs)} pair(s) ({pair_descriptions}{overflow_note}) "
            f"already have a pending account-link decision"
            f"{_PENDING_DECISION_ROUTING}{masked_note}"
        )
    if no_link_pairs:
        shown, pair_descriptions, overflow_note = _capped_pair_descriptions(
            no_link_pairs
        )
        masked_note = _altered_id_note(
            (account_id for a, b, _ in shown for account_id in (a, b)),
            commands_use_placeholders=False,
        )
        notes += (
            f" {len(no_link_pairs)} pair(s) ({pair_descriptions}{overflow_note}) "
            "still have neither account holding a completed identity link, "
            "so `accounts links run` would refuse either order — a resolver "
            "failure after the raw rows already loaded is the current "
            f"cause. {_no_link_recovery_instruction(no_link_source_types)}"
            f"{masked_note}"
        )
    return notes + _ASSIGN_ONCE_CLEAR


@dataclass(frozen=True)
class InvariantResult:
    """Result of one pipeline invariant check.

    The optional ``recovery_actions`` field carries structured recovery
    hints when an audit fails or warns. ``DoctorService.run_all`` populates
    this from per-audit recipes registered in ``moneybin.audits.recipes``.
    ``None`` for pass/skipped results and for audits without a registered
    recipe.

    An account id goes in ``account_ids``, never in ``affected_ids``. A check
    about an account's positions or pairs lists both in the same order.
    """

    name: str
    status: Literal["pass", "fail", "warn", "skipped"]
    detail: str | None
    affected_ids: list[str]
    recovery_actions: list[RecoveryAction] | None = None
    account_ids: list[str] = field(default_factory=list)


def _passed(name: str) -> InvariantResult:
    """The one shape a passing check returns."""
    return InvariantResult(name=name, status="pass", detail=None, affected_ids=[])


def _not_built(name: str, subject: str) -> InvariantResult:
    """Skip a check whose table or view no import or refresh has built yet."""
    return InvariantResult(
        name=name,
        status="skipped",
        detail=f"{subject} unavailable; import data or refresh first",
        affected_ids=[],
    )


def _query_failed(name: str, subject: str, exc: Exception) -> InvariantResult:
    """Skip a check whose relation is absent; warn when its query broke.

    Only a missing table or view (``duckdb.CatalogException``) is the expected
    pre-first-transform state. Anything else means the check did not run, which
    must not read as "skipped" — but it is ``warn``, not ``fail``: a profile
    upgraded but not yet refreshed has old views lacking new columns, which
    raises the same ``BinderException`` a renamed column does, and a lock or
    I/O error is transient. Neither may exit doctor non-zero. The engine's
    message is never logged, at any level: it can quote row values.
    """
    logger.debug(
        f"{name}: {subject} query raised {type(exc).__name__} at "
        f"{exception_origin(exc.__cause__ or exc)}"
    )
    if isinstance(exc, duckdb.CatalogException):
        return _not_built(name, subject)
    return InvariantResult(
        name=name,
        status="warn",
        detail=(
            f"{subject} check could not run ({type(exc).__name__}); run "
            "`moneybin refresh` first — if this warning persists after a "
            "refresh, the check itself is broken and should be reported"
        ),
        affected_ids=[],
    )


@dataclass(frozen=True)
class DoctorReport:
    """Aggregated result of all pipeline invariant checks."""

    invariants: list[InvariantResult]
    transaction_count: int

    @property
    def failing(self) -> int:
        """Count of invariants with status 'fail'."""
        return sum(1 for r in self.invariants if r.status == "fail")

    @property
    def warning(self) -> int:
        """Count of invariants with status 'warn'."""
        return sum(1 for r in self.invariants if r.status == "warn")

    @property
    def passing(self) -> int:
        """Count of invariants with status 'pass'."""
        return sum(1 for r in self.invariants if r.status == "pass")

    @property
    def skipped(self) -> int:
        """Count of invariants with status 'skipped'."""
        return sum(1 for r in self.invariants if r.status == "skipped")


class DoctorService:
    """Run pipeline integrity invariants and aggregate results.

    Reads ``prep.*`` directly, by license. Layer Rule 2 in
    ``docs/specs/architecture-shared-primitives.md`` names doctor's diagnostic
    staging reads as an exception: inspecting pipeline internals is the check
    itself, not a leak of the analysis contract. The license is diagnostic
    only — a check reports what a staging model contains and never feeds a
    value back into ``core``, ``app``, or a report. A ``prep`` shape change may
    therefore break a check here, and repairing it belongs to the refactor that
    changed the shape.
    """

    def __init__(self, db: Database) -> None:
        """Store the open database connection for invariant queries."""
        self._db = db
        self._duplicate_account_pairs: list[tuple[str, str, float]] | None = None

    def run_all(self, verbose: bool = False, full: bool = False) -> DoctorReport:
        """Run all invariants and return a DoctorReport.

        ``full`` opts the protected-``app.*`` audit-coverage checks out of their
        sampled, lookback-windowed mode and into a full-table scan.
        """
        transaction_count = self._get_transaction_count()
        sqlmesh_results = self._run_sqlmesh_audits(verbose)
        dedup_reconciliation = self._run_dedup_reconciliation()
        duplicate_accounts = self._run_duplicate_account_overlap()
        unproposed_duplicates = self._run_unproposed_cross_source_duplicates()
        categorization = self._run_categorization_coverage()
        currency_integrity = self._run_currency_integrity()
        app_integrity = self._run_app_integrity(full=full)
        orphan_app_state = self._run_orphan_app_state()
        investment_checks = [
            self._run_investment_staging_rejects(),
            self._run_opening_lot_review(),
            self._run_investment_source_overlap(),
            self._run_investment_unresolved_securities(),
            self._run_investment_price_disagreement(),
            self._run_investment_stale_prices(),
        ]
        raw_invariants = [
            *sqlmesh_results,
            self._run_sqlmesh_model_presence(),
            dedup_reconciliation,
            duplicate_accounts,
            unproposed_duplicates,
            categorization,
            currency_integrity,
            *app_integrity,
            orphan_app_state,
            self._run_withheld_accounts(),
            self._run_account_ids_issued(),
            self._run_sync_completeness(),
            self._run_sync_health(),
            self._run_net_worth_unanchored_accounts(),
            self._run_net_worth_stale_balance(),
            *investment_checks,
            *(self._run_row_check(check) for check in INVESTMENT_ROW_CHECKS),
        ]
        invariants = [self._apply_recipe(r) for r in raw_invariants]
        return DoctorReport(invariants=invariants, transaction_count=transaction_count)

    def _run_withheld_accounts(self) -> InvariantResult:
        """Warn when imported accounts are left out because nothing links them."""
        name = "withheld_accounts"
        try:
            held = withheld_accounts(self._db)
        except duckdb.Error as exc:
            return _query_failed(name, "imported account links", exc)
        if not held:
            return _passed(name)
        return InvariantResult(
            name=name,
            status="warn",
            detail=held.summary,
            affected_ids=[],
            recovery_actions=withheld_recovery_actions(held),
        )

    def _run_account_ids_issued(self) -> InvariantResult:
        """Warn when a stored account id could be a source's account number.

        The detail holds counts only: an id here is what the check is about.
        """
        from moneybin.services.account_id_reissue import AccountIdReissueService

        name = "account_ids_issued"
        try:
            plan = AccountIdReissueService(self._db).plan()
        except duckdb.Error as exc:
            return _query_failed(name, "stored account ids", exc)
        details: list[str] = []
        if plan.replaceable:
            details.append(
                f"{plan.replaceable} account id(s) were not issued by MoneyBin and "
                "may be account numbers; run 'moneybin db reissue-account-ids' to "
                "replace them"
            )
        if plan.held:
            details.append(
                f"{len(plan.held)} account id(s) may be account numbers, and "
                "MoneyBin cannot tell which account they belong to; import those "
                "accounts again to link them, then run "
                "'moneybin db reissue-account-ids'"
            )
        if not details:
            return _passed(name)
        return InvariantResult(
            name=name, status="warn", detail="; ".join(details), affected_ids=[]
        )

    def _run_sync_completeness(self) -> InvariantResult:
        from moneybin.services.sync_completeness import SyncCompletenessService

        name = "sync_completeness"
        actions = [
            RecoveryAction(
                tool="sync_status",
                arguments={},
                rationale="Inspect local source coverage and resolve account setup or pending reviews.",
                confidence="suggested",
                idempotent=True,
            )
        ]
        try:
            completeness = SyncCompletenessService(self._db)
            result = completeness.assess()
            transactions = SyncCompletenessService(self._db, transaction_scope=True)
            transaction_result = transactions.assess()
            affected_windows = (
                completeness.affected_windows | transactions.affected_windows
            )
        except Exception:
            return InvariantResult(
                name=name,
                status="warn",
                detail="Local sync coverage is unknown; evidence could not be read.",
                affected_ids=[],
                recovery_actions=actions,
            )
        if not result.applicable:
            return InvariantResult(
                name=name,
                status="skipped",
                detail="No local sync evidence.",
                affected_ids=[],
            )
        if result.complete and transaction_result.complete:
            return InvariantResult(
                name=name,
                status="pass",
                detail="No known gaps in local sync evidence.",
                affected_ids=[],
            )
        transaction_reasons = [
            reason
            for reason in transaction_result.reasons
            if reason not in result.reasons
        ]
        return InvariantResult(
            name=name,
            status="warn",
            detail="Local SimpleFIN sync coverage is incomplete: "
            + "; ".join(
                f"{reason.kind} ({reason.affected_account_count} affected accounts, "
                f"{reason.unresolved_scope_count} unresolved scopes)"
                for reason in result.reasons
            )
            + (
                (". " if result.reasons else "")
                + "Transaction evidence: "
                + "; ".join(
                    f"{reason.kind} ({reason.affected_account_count} affected accounts, "
                    f"{reason.unresolved_scope_count} unresolved scopes)"
                    for reason in transaction_reasons
                )
                if transaction_reasons
                else ""
            )
            + (
                ". Affected evidence dates/windows (UTC): "
                + "; ".join(sorted(affected_windows))
                if affected_windows
                else ""
            )
            + ". Inspect sync_status for connection details and the account-link "
            "review queue for unresolved accounts; native identifiers are withheld.",
            affected_ids=[],
            recovery_actions=[
                *actions,
                RecoveryAction(
                    tool="accounts",
                    arguments={},
                    rationale="Inspect included resolved accounts; sync_status locates affected connections.",
                    confidence="suggested",
                    idempotent=True,
                ),
                RecoveryAction(
                    tool="reviews",
                    arguments={"kind": "account_links"},
                    rationale="Locate unresolved or overlapping accounts without exposing native identifiers.",
                    confidence="suggested",
                    idempotent=True,
                ),
            ],
        )

    def _run_sync_health(self) -> InvariantResult:
        from moneybin.connectors.sync_client import SyncClient

        name = "sync_health"
        settings = get_settings()
        if not settings.sync.server_url:
            return InvariantResult(
                name=name,
                status="skipped",
                detail="Sync is not configured.",
                affected_ids=[],
            )
        actions = [
            RecoveryAction(
                tool="sync_status",
                arguments={},
                rationale="Check the configured broker connection and existing login session, then rerun doctor.",
                confidence="suggested",
                idempotent=True,
            )
        ]
        # Diagnostics must neither create a broker identity nor launch login.
        try:
            profile_id = (settings.profile_dir / "profile_id").read_text().strip()
            if not profile_id:
                raise ValueError("No existing sync profile identity")
            institutions = SyncClient(
                settings.sync.server_url, profile_id=profile_id
            ).list_institutions()
        except Exception:
            return InvariantResult(
                name=name,
                status="warn",
                detail="Current broker health is unknown; the configured session could not be read.",
                affected_ids=[],
                recovery_actions=actions,
            )
        if any(item.status != "active" for item in institutions):
            return InvariantResult(
                name=name,
                status="warn",
                detail="The broker reports unavailable or revoked connections.",
                affected_ids=[],
                recovery_actions=actions,
            )
        return InvariantResult(
            name=name,
            status="pass",
            detail="Broker connection listing is reachable; local history coverage is checked separately.",
            affected_ids=[],
        )

    def _run_net_worth_stale_balance(self) -> InvariantResult:
        """Age observations for known balances counted on the latest net-worth date."""
        name = "net_worth_stale_balance"
        if not all(
            has_column(self._db, FCT_BALANCES_DAILY, column)
            for column in ("is_observed", "balance", "in_net_worth")
        ):
            return InvariantResult(
                name=name,
                status="skipped",
                detail=(
                    "The balance spine is unavailable or outdated; run "
                    "`moneybin refresh --step transform` before checking observation age."
                ),
                affected_ids=[],
            )
        threshold = get_settings().doctor.balance_staleness_threshold_days
        try:
            rows = self._db.execute(
                f"""
                WITH counted AS (
                    SELECT c.account_id
                    FROM {FCT_BALANCES_DAILY.full_name} AS c
                    WHERE c.balance_date = (
                        SELECT MAX(balance_date)
                        FROM {FCT_BALANCES_DAILY.full_name}
                        WHERE in_net_worth
                    )
                      AND c.in_net_worth
                      AND c.balance IS NOT NULL
                )
                SELECT d.account_id
                FROM {FCT_BALANCES_DAILY.full_name} AS d
                JOIN counted AS k ON k.account_id = d.account_id
                WHERE d.is_observed
                GROUP BY d.account_id
                HAVING ?::DATE - MAX(d.balance_date) > ?
                ORDER BY d.account_id
                """,  # trusted TableRefs; reporting date and threshold bound
                [ProfileSettingsService(self._db).today(), threshold],
            ).fetchall()
        except Exception:
            return InvariantResult(
                name=name,
                status="warn",
                detail="Balance observation age is unknown; local evidence could not be read.",
                affected_ids=[],
            )
        NET_WORTH_STALE_BALANCE_ACCOUNTS.set(len(rows))
        if rows:
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(rows)} included accounts have balance observations "
                    f"older than {threshold} days; their values remain in totals. "
                    "Import a recent statement, sync, or record one with "
                    "`moneybin accounts balance assert` and run `moneybin refresh`."
                ),
                affected_ids=[],
                recovery_actions=[
                    RecoveryAction(
                        tool="sync_pull",
                        arguments={},
                        rationale="Refresh the source or import a newer statement, then refresh local reports.",
                        confidence="suggested",
                        idempotent=False,
                    )
                ],
            )
        return _passed(name)

    def _apply_recipe(self, result: InvariantResult) -> InvariantResult:
        """Populate ``recovery_actions`` from the recipe registry, if a recipe exists.

        Single seam: every audit's result passes through here on its way into
        the report, so per-audit ``_run_*`` methods stay unaware of the registry.
        Pass/skipped results don't get recovery actions — there's nothing to fix.

        Per-invariant exception isolation: a recipe that raises (e.g. a future
        recipe that queries the DB via ``RecipeContext.db`` and hits a lock or
        column drift) MUST NOT abort ``run_all``'s aggregation — the invariant
        keeps its computed status and just loses its ``recovery_actions``.
        Matches the broad-except pattern every ``_run_*`` method uses.
        """
        if result.status in ("pass", "skipped"):
            return result
        recipe_fn = recipe_registry.get(result.name)
        if recipe_fn is None:
            return result
        try:
            actions = recipe_fn(
                result.affected_ids, recipe_registry.RecipeContext(db=self._db)
            )
        except (
            Exception
        ) as e:  # per-invariant isolation; one recipe must not abort the report
            logger.warning(
                f"Recipe for {result.name!r} raised; leaving recovery_actions=None: "
                f"{type(e).__name__} at {exception_origin(e.__cause__ or e)}"
            )
            return result
        # `replace()` (not constructor) so a future field on `InvariantResult`
        # carries through automatically — explicit by-field copy would drop it.
        return replace(result, recovery_actions=actions)

    def _run_sqlmesh_model_presence(self) -> InvariantResult:
        """Fail when a model the project registers has no relation in the catalog.

        Every other health signal reads the *built* set — SQLMesh audits run
        against materialised models, freshness compares timestamps that only
        exist once a model is built, and a query against a missing view raises
        rather than reporting. A model that never materialised is therefore
        invisible to all of them: the pipeline reports healthy while a table
        consumers depend on simply does not exist. This is the one check that
        starts from what *should* be there.

        A warehouse with *nothing* built is a different state — it is what a
        profile looks like between ``db init`` and its first ``refresh_run``,
        and calling that a failure would exit non-zero on a healthy first run.
        That reports ``skipped`` with the remedy instead.
        """
        try:
            presence = model_presence(self._db)
        except (
            Exception
        ) as e:  # per-invariant isolation; an unreadable catalog is not a fresh profile
            # DEPRECATED: doctor-skip-on-any-exception
            return InvariantResult(
                name="transform_model_presence",
                status="skipped",
                detail=f"model catalog unavailable: {e}",
                affected_ids=[],
            )
        if presence.never_built:
            return InvariantResult(
                name="transform_model_presence",
                status="skipped",
                detail="no transform models built yet; run refresh_run",
                affected_ids=[],
            )
        if not presence.missing:
            return InvariantResult(
                name="transform_model_presence",
                status="pass",
                detail=None,
                affected_ids=[],
            )
        missing = list(presence.missing)
        return InvariantResult(
            name="transform_model_presence",
            status="fail",
            detail=(
                f"{len(missing)} registered transform model(s) have no table or view: "
                f"{', '.join(missing[:5])}"
                f"{' …' if len(missing) > 5 else ''}"
            ),
            affected_ids=missing,
        )

    def _run_app_integrity(self, *, full: bool) -> list[InvariantResult]:
        """Audit coverage of every repository's table, then the app-state checks.

        The tables come from the repository classes, so a new one is covered
        without an entry here.
        """
        from moneybin.repositories import concrete_repo_classes

        repos = sorted(concrete_repo_classes(), key=lambda repo: repo.table_ref.name)
        return [
            *(self._run_app_audit_coverage(repo, full=full) for repo in repos),
            self._run_pdf_formats_recipe_validity(),
            self._run_pdf_formats_fingerprint_shape(),
            self._run_user_categories_uniqueness(),
            self._run_user_merchants_orphans(),
            *(self._run_row_check(check) for check in APP_ROW_CHECKS),
        ]

    def _run_row_check(self, check: RowCheck) -> InvariantResult:
        """Run one query and report the rows it returns."""
        try:
            rows = self._db.execute(check.sql, list(check.params)).fetchall()
        except Exception as e:  # its relations may not exist yet
            return _query_failed(check.name, check.subject, e)
        if not rows:
            return _passed(check.name)
        records = [row[1:] for row in rows] if check.names_accounts else rows
        return InvariantResult(
            name=check.name,
            status=check.status,
            detail=check.detail.format(count=len(rows)),
            affected_ids=[":".join(map(str, record)) for record in records if record],
            account_ids=_publishable_account_ids(str(row[0]) for row in rows)
            if check.names_accounts
            else [],
        )

    def _run_app_audit_coverage(
        self, repo: type[BaseRepo], *, full: bool = False
    ) -> InvariantResult:
        """Flag rows mutated without a paired ``app.audit_log`` row (Req 9).

        Sampled by default: only rows whose watermark falls within
        ``doctor.audit_coverage_lookback_days`` are checked, capped at
        ``doctor.audit_coverage_sample_cap``. ``full=True`` scans every row. The
        repository declares its table's watermark and audit ``target_id``.

        Limitations (by design — this is a sampled runtime *heuristic*, not a
        proof): it scans rows that currently exist and keys on the watermark, so
        a raw bypass that (a) deletes a row, or (b) mutates without bumping the
        watermark, leaves nothing for the scan to flag. (b) covers every edit of
        a table that keeps only a creation time, such as notes, splits and tags.
        The *structural* guard against raw bypass writes is the lint rule
        (rejects raw ``INSERT``/``UPDATE``/``DELETE`` against protected tables
        outside ``*_repo.py``); content-based coverage is a hosted-tier
        follow-up.
        """
        table_ref = repo.table_ref
        name = f"app_audit_coverage_{table_ref.name}"
        settings = get_settings().doctor
        target_id_sql = f" || '{repo.target_id_separator}' || ".join(
            f"CAST({quote_ident(column)} AS VARCHAR)"
            for column in repo.target_id_columns
        )
        # GREATEST ignores NULL, so a column that is not set yet has no effect.
        watermark_sql = (
            f"GREATEST({', '.join(quote_ident(c) for c in repo.watermark_columns)})"
        )
        sampled_sql = (
            f"SELECT {target_id_sql} AS target_id, {watermark_sql} AS changed_at "  # TableRef + quoted code-supplied columns
            f"FROM {table_ref.full_name}"
        )
        sample_params: list[object] = []
        if not full:
            sampled_sql += (
                " WHERE changed_at >= (now()::TIMESTAMPTZ - (? * INTERVAL 1 DAY))"
                " ORDER BY changed_at DESC LIMIT ?"
            )
            sample_params = [
                settings.audit_coverage_lookback_days,
                settings.audit_coverage_sample_cap,
            ]
        # Match (schema, table, id) — target_table alone collides across schemas —
        # AND require an audit at-or-after the row's latest mutation. A row audited
        # once then mutated again by a raw bypass advances its watermark past every
        # existing audit row, so "any audit exists" would false-pass. Repo writes
        # set the watermark and the audit's occurred_at from CURRENT_TIMESTAMP in
        # one transaction (equal in DuckDB), so legitimate mutations satisfy
        # occurred_at >= changed_at.
        try:
            rows = self._db.execute(
                f"""
                WITH sampled AS ({sampled_sql})
                SELECT s.target_id
                FROM sampled s
                WHERE NOT EXISTS (
                    SELECT 1 FROM {AUDIT_LOG.full_name} a
                    WHERE a.target_schema = ?
                      AND a.target_table = ?
                      AND a.target_id = s.target_id
                      AND a.occurred_at >= s.changed_at
                )
                ORDER BY s.target_id
                """,  # TableRef constants, parameterized values
                [*sample_params, table_ref.schema, table_ref.name],
            ).fetchall()
        except Exception as e:  # table may not exist before first write
            return _query_failed(name, "coverage check", e)
        if rows:
            affected = [str(r[0]) for r in rows]
            accounts: list[str] = []
            if repo.target_id_columns[0] == "account_id":
                other_columns = len(repo.target_id_columns) - 1
                split = [
                    target.rsplit(repo.target_id_separator, other_columns)
                    if other_columns
                    else [target]
                    for target in affected
                ]
                accounts = [account_id for account_id, *_ in split]
                affected = [
                    repo.target_id_separator.join(rest) for _, *rest in split if rest
                ]
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{len(rows)} {table_ref.name} row(s) mutated without a "
                    "paired app.audit_log row"
                ),
                affected_ids=affected,
                account_ids=_publishable_account_ids(accounts),
            )
        return _passed(name)

    def _run_user_categories_uniqueness(self) -> InvariantResult:
        """Flag duplicate ``(category, subcategory)`` rows in ``app.user_categories``.

        V015 relaxed the DB-level ``UNIQUE (category, subcategory)`` constraint
        (``category_id`` is the sole PK now); this is the soft enforcement that
        keeps ``resolve_category_id`` from arbitrating between colliding rows.
        """
        name = "app_user_categories_uniqueness"
        try:
            rows = self._db.execute(
                f"""
                SELECT category, subcategory,
                       string_agg(category_id, ',' ORDER BY category_id) AS ids
                FROM {USER_CATEGORIES.full_name}
                GROUP BY category, subcategory
                HAVING COUNT(*) > 1
                ORDER BY category, subcategory
                """  # TableRef constant, no user input
            ).fetchall()
        except Exception as e:  # table may not exist before first write
            return _query_failed(name, "uniqueness check", e)
        if rows:
            # `is not None` (not truthiness): DuckDB groups NULL and "" as
            # distinct collision sets, so render them distinctly in the detail.
            labels = [
                f"{cat}/{sub}" if sub is not None else str(cat) for cat, sub, _ in rows
            ]
            affected: list[str] = []
            for *_unused, ids in rows:
                affected.extend(ids.split(","))
            return InvariantResult(
                name=name,
                status="fail",
                detail=f"duplicate (category, subcategory): {', '.join(labels)}",
                affected_ids=affected,
            )
        return _passed(name)

    def _run_user_merchants_orphans(self) -> InvariantResult:
        """Warn on merchants with no categorization references (warn-only by design).

        Deleting a categorization does not delete the merchant it referenced
        (categorization-matching-mechanics.md), so orphaned merchants accumulate
        as normal wear, not corruption — hence ``warn``, never ``fail``. Gated on
        the audit lookback window so freshly-created merchants not yet fanned out
        to transactions are not flagged.
        """
        return self._run_row_check(
            RowCheck(
                name="app_user_merchants_orphans",
                subject="orphan check",
                sql=f"""
                    SELECT m.merchant_id
                    FROM {USER_MERCHANTS.full_name} m
                    WHERE m.updated_at < (now()::TIMESTAMPTZ - (? * INTERVAL 1 DAY))
                      AND NOT EXISTS (
                        SELECT 1 FROM {TRANSACTION_CATEGORIES.full_name} c
                        WHERE c.merchant_id = m.merchant_id
                      )
                    ORDER BY m.merchant_id
                    """,
                params=(get_settings().doctor.audit_coverage_lookback_days,),
                status="warn",
                detail="{count} merchant(s) referenced by no categorization",
            )
        )

    def _run_orphan_app_state(self) -> InvariantResult:
        """Flag orphan ``app.transaction_notes`` / ``app.transaction_tags`` rows.

        A note or tag whose ``transaction_id`` no longer resolves in
        ``core.fct_transactions`` is an orphan — UNLESS it points at a manual
        transaction whose row is still in ``raw.manual_transactions``.
        ``transactions_create`` returns the predicted ``transaction_id``
        immediately, so notes/tags written against it before ``refresh_run``
        materializes the row are legitimate state, not orphans (V026 column
        + suppression).

        **Known limitation — deduped-away manuals.** When a manual joins a
        dedup group during refresh, its predicted id is REPLACED in core by
        the group's canonical id, but the raw row keeps the predicted id
        forever. Notes/tags written against the original predicted id are
        then genuinely orphaned, but this audit still suppresses them
        because the raw row exists. The narrower production-correct
        discriminator would be "manual not yet processed by the matcher,"
        but the obvious signal (``prep.int_transactions__matched``) is a
        live VIEW that reflects raw rows immediately — it cannot distinguish
        pending from processed. Closing this gap requires a real
        materialization signal (e.g., a ``processed_at`` column on
        ``raw.manual_transactions`` set by transform) and is tracked as a
        PR9 follow-up. The trade-off is accepted: the primary protection
        (against destroying notes on freshly-created manuals) is correct,
        and the deduped-away case is rare in practice.

        Skipped before the first transform builds ``core.fct_transactions``.

        ``affected_ids`` are emitted with prefixes so the doctor recipe can
        dispatch to the right MCP tool without re-querying:

        - ``note:<note_id>`` → one row per orphan note, deleted by stable id
        - ``tag:<transaction_id>`` → one row per orphan transaction (tags are
          cleared wholesale per transaction; multiple tag rows on the same
          orphan transaction collapse to one affected_id)
        """
        name = "orphan_app_state"
        try:
            rows = self._db.execute(
                f"""
                -- Materialize valid transaction_ids ONCE (core.fct_transactions is
                -- an expensive view); the prior correlated NOT EXISTS re-evaluated
                -- it per note/tag row — O(N × view). A row is an orphan when its
                -- transaction_id is in neither the fact view nor raw manuals, so
                -- valid_txn = fct ∪ manual and orphan = anti-join miss.
                WITH valid_txn AS MATERIALIZED (
                    SELECT transaction_id FROM {FCT_TRANSACTIONS.full_name}
                    UNION
                    SELECT transaction_id FROM {MANUAL_TRANSACTIONS.full_name}
                )
                SELECT 'note:' || n.note_id AS aid
                FROM {TRANSACTION_NOTES.full_name} n
                LEFT JOIN valid_txn v ON v.transaction_id = n.transaction_id
                WHERE v.transaction_id IS NULL
                UNION
                SELECT 'tag:' || g.transaction_id
                FROM {TRANSACTION_TAGS.full_name} g
                LEFT JOIN valid_txn v ON v.transaction_id = g.transaction_id
                WHERE v.transaction_id IS NULL
                ORDER BY aid
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # per-invariant isolation; one audit's failure must not abort the whole DoctorReport
            # DEPRECATED: doctor-skip-on-any-exception
            # Every check returns a result and the report always continues. The
            # difference: checks routed through ``_query_failed`` skip only on a
            # missing relation and warn otherwise; this one skips on any
            # failure. The type and origin keep real faults diagnosable.
            logger.debug(
                f"orphan_app_state skipped: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}"
            )
            if isinstance(e, duckdb.CatalogException):
                return _not_built(name, "orphan check")
            return InvariantResult(
                name=name,
                status="skipped",
                detail=f"orphan check unavailable: {e}",
                affected_ids=[],
            )
        if rows:
            affected = [str(r[0]) for r in rows]
            # "Entries" not "rows" — each tag entry collapses 1..N raw
            # transaction_tags rows for the same orphan transaction_id, so a
            # raw row count would overstate the orphan count. Notes are 1:1.
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{len(affected)} orphan note/tag entry(s) reference a "
                    "transaction_id absent from core.fct_transactions"
                ),
                affected_ids=affected,
            )
        return _passed(name)

    def _unchosen_plaid_filter(self, *, keep_split_rejects: bool = False) -> str:
        """Predicate dropping staging rows (alias ``s``) in a non-Plaid account.

        Empty when ``core.dim_accounts`` predates the column (migrated, not yet
        refreshed): no choice is readable, so every row counts, as in the match
        planner. ``keep_split_rejects`` exempts ``split_underivable`` rows.
        """
        if not has_column(self._db, DIM_ACCOUNTS, "investment_source_type"):
            return ""
        unchosen = f"""NOT EXISTS (
                      SELECT 1 FROM {DIM_ACCOUNTS.full_name} AS a
                      WHERE a.account_id = s.account_id
                        AND a.investment_source_type IS NOT NULL
                        AND a.investment_source_type <> 'plaid'
                  )"""  # TableRef constant, no user input
        if keep_split_rejects:
            unchosen = f"(s.review_reason = 'split_underivable' OR {unchosen})"
        return f"AND {unchosen}"

    def _run_investment_staging_rejects(self) -> InvariantResult:
        """Plaid investment rows staging routed to review instead of the ledger.

        Staging refuses to guess, and files the row here instead. Three reasons
        today: ``split_underivable`` (a ``split`` whose multiplier MoneyBin
        will not derive), ``transfer_direction_underivable`` (a security-bearing
        ``transfer`` leg whose in/out direction cannot be inferred from
        quantity), and ``unmapped_subtype`` (an unmapped security-bearing
        subtype). All are deliberate refusals, not silent drops — this is where
        they surface. The query is deliberately open (``review_reason IS NOT
        NULL``), so a NEW reason added upstream surfaces here without a code
        change; only this list needs the follow-up. Skips Plaid rows in an
        account whose investment source is set to another source, except
        ``split_underivable``: ``core.dim_holdings`` withholds a position per
        security, so that reject still explains a withhold in any account.
        """
        name = "investment_staging_rejects"
        try:
            rows = self._db.execute(
                f"""
                SELECT s.investment_transaction_id, s.review_reason
                FROM {STG_PLAID_INVESTMENT_TRANSACTIONS.full_name} AS s
                WHERE s.review_reason IS NOT NULL
                  {self._unchosen_plaid_filter(keep_split_rejects=True)}
                ORDER BY s.investment_transaction_id
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # view absent before first transform
            return _query_failed(name, "staging view", e)
        if rows:
            reasons = sorted({str(r[1]) for r in rows})
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(rows)} Plaid investment row(s) held out of the ledger "
                    f"pending review ({', '.join(reasons)}) — MoneyBin will not "
                    "guess a derivation for these; cross-check the affected trade "
                    "dates against your broker statement until automatic "
                    "resolution ships"
                ),
                affected_ids=[str(r[0]) for r in rows],
            )
        return _passed(name)

    def _run_opening_lot_review(self) -> InvariantResult:
        """Positions the opening-lot bootstrap refused to synthesize.

        A known zero alone is a closed position. Short lots, negative or
        unknown quantities, splits, and unreconciled share activity require
        review, including disposals with no holdings snapshot for the position.
        ``security_id`` falls back to ``source_security_key`` (the same
        fallback ``investment_unreported_holdings`` uses) — an unbound
        security is exactly the kind of gap this check exists to surface, and
        a bare ``security_id`` would render it as an unactionable ``None``.
        Skips Plaid rows in an account whose investment source is set to
        another source; those rows never reach its ledger.
        """
        name = "investment_opening_lot_review"
        try:
            rows = self._db.execute(
                f"""
                SELECT s.account_id,
                       COALESCE(s.security_id, s.source_security_key) AS security_key,
                       s.reason
                FROM {STG_PLAID_OPENING_LOT_REVIEW.full_name} AS s
                WHERE TRUE
                  {self._unchosen_plaid_filter()}
                ORDER BY s.account_id, security_key
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # view absent before first transform
            return _query_failed(name, "bootstrap review view", e)
        if rows:
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(rows)} position(s) not bootstrapped "
                    "due to a short lot, negative or unknown quantity, split, "
                    "or unreconciled share activity. Check the affected "
                    "positions and disposals against your broker records "
                    "before relying on their cost basis."
                ),
                affected_ids=[f"{r[1]} ({r[2]})" for r in rows],
                account_ids=_publishable_account_ids(str(r[0]) for r in rows),
            )
        return _passed(name)

    def _run_investment_source_overlap(self) -> InvariantResult:
        """Detect transaction or holdings overlap before any transform runs.

        Unresolved overlaps come from the raw-scope detector, which excludes
        chosen accounts. Accounts whose built ledger does not reflect their saved
        choice (a restate that failed after it was saved or cleared) fail too:
        the ledger can double-count or drop rows like an unresolved overlap.
        Also refreshes the per-choice account gauge.
        """
        name = "investment_source_overlap"
        try:
            accounts = investment_source_overlap(self._db)
        except Exception as e:  # raw tables absent on fresh DBs
            return _query_failed(name, "raw tables", e)
        stale_error: Exception | None = None
        try:
            stale = stale_source_choice_accounts(self._db)
        except Exception as e:  # ledger unreadable; a found overlap still fails
            stale, stale_error = [], e
        try:
            for source_type, count in investment_source_choice_counts(self._db).items():
                INVESTMENT_SOURCE_CHOICE_ACCOUNTS.labels(
                    investment_source_type=source_type
                ).set(count)
        except Exception:  # telemetry never fails a check
            logger.warning("! Could not refresh the investment source choice gauge")
        try:
            RECONCILIATION_UNRECONCILED_ACCOUNTS.labels(ledger="investment").set(
                unreconciled_investment_accounts(self._db)
            )
        except Exception:  # telemetry never fails a check
            logger.warning("! Could not refresh the reconciliation gauge")
        if accounts or stale:
            parts: list[str] = []
            if accounts:
                many = len(accounts) != 1
                parts.append(
                    f"{len(accounts)} account{'s' if many else ''} "
                    f"{'have' if many else 'has'} investment history from two "
                    "sources (recorded and synced). "
                    f"{'Their' if many else 'Its'} holdings, lots and gains "
                    "double-count and are marked unreconciled until you choose "
                    "which history each account keeps: moneybin accounts set "
                    "<account> --investment-source-type manual|plaid. Choosing deletes "
                    "nothing, and clearing the setting brings both back"
                )
            if stale:
                many = len(stale) != 1
                parts.append(
                    f"{len(stale)} account{'s' if many else ''} "
                    f"{'have' if many else 'has'} a saved source choice the "
                    "investment ledger does not reflect yet; run "
                    "`moneybin refresh`"
                )
            return InvariantResult(
                name=name,
                status="fail",
                detail=". ".join(parts),
                affected_ids=[],
                account_ids=_publishable_account_ids([*accounts, *stale]),
            )
        if stale_error is not None:  # don't pass blind on an unread ledger
            # DEPRECATED: doctor-skip-on-any-exception
            if isinstance(stale_error, duckdb.CatalogException):
                return _not_built(name, "investment ledger")
            return InvariantResult(
                name=name,
                status="skipped",
                detail=f"investment ledger unavailable: {stale_error}",
                affected_ids=[],
            )
        return _passed(name)

    def _run_investment_unresolved_securities(self) -> InvariantResult:
        """Flag unresolved source securities before complete-binding projection.

        Comparison legs retain events withheld from the ledger, including fully
        disposed positions. Saved source choices exclude observations; reviewed
        memberships reserve native identities even when current evidence drifts.
        """
        name = "investment_unresolved_securities"
        try:
            rows = self._db.execute(
                f"""
                SELECT l.native_reference
                FROM {INVESTMENT_EVENT_LEGS.full_name} AS l
                LEFT JOIN {SECURITIES.full_name} AS s
                  ON s.security_id = l.security_id
                LEFT JOIN {ACCOUNT_SETTINGS.full_name} AS choice
                  ON choice.account_id = l.account_id
                WHERE l.has_source_security
                  AND s.security_id IS NULL
                  AND (choice.investment_source_type IS NULL
                       OR choice.investment_source_type = l.source_type)
                  AND NOT EXISTS (
                      SELECT 1 FROM {INVESTMENT_EVENT_MEMBERS.full_name} AS m
                      WHERE m.member_kind = 'source_event'
                        AND m.retired_at IS NULL
                        AND m.decision_id IS NOT NULL
                        AND m.source_type = l.source_type
                        AND m.source_origin = l.source_origin
                        AND m.native_reference = l.native_reference
                  )
                ORDER BY l.native_reference, l.source_type, l.source_origin
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # comparison view absent before first transform
            # DEPRECATED: doctor-skip-on-any-exception
            if isinstance(e, duckdb.CatalogException):
                return _not_built(name, "source comparison")
            return InvariantResult(
                name=name,
                status="skipped",
                detail=f"source comparison unavailable ({type(e).__name__})",
                affected_ids=[],
            )
        if rows:
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(rows)} investment transaction(s) carry a source "
                    "security reference not bound to a canonical security — "
                    "these events are withheld from the investment ledger and "
                    "cost-basis calculations; run "
                    "`moneybin review list --type security-links` to review "
                    "and resolve them"
                ),
                affected_ids=[str(r[0]) for r in rows],
            )
        return _passed(name)

    def _run_investment_price_disagreement(self) -> InvariantResult:
        """Two provider feeds holding materially different closes for one security-date.

        Two sources agreeing is uninteresting; two disagreeing means one is
        wrong, and resolution picks a winner by rank without saying so. This is
        where that inference becomes visible.

        Reads ``prep.stg_security_prices`` rather than the resolved fact table
        for two reasons: the fact table has already collapsed the pair to one
        winner, and staging carries provider observations *only*. Overrides and
        trade-implied prices are derived at model build and never land in
        ``raw.security_prices``, so they cannot reach this comparison — which is
        the point. Both are *expected* to differ from a provider close (an
        override exists to correct one; a trade-implied price reflects one
        execution's size and spread), so including them would raise a standing
        warning on every ordinary correction and every intraday fill.

        Deliberately not scoped to an enumerated provider list. The set of
        providers grows and an enumeration can only go stale in the direction
        that hides disagreements; the derived sources are excluded structurally
        by reading staging instead.

        A grain the user has already marked is excluded, because reading staging
        means the competing rows survive the correction that settled them. The
        mark fixes the winner in ``core``, `prep` keeps both provider closes, and
        without this the check would report the same disagreement on every run
        forever — after following its own remediation, with nothing left to do.
        The exclusion matches the mark's full key (security, date, currency), not
        the security: a mark settles the date it names, and silencing a security
        outright would hide the wrong-key binding this check exists to catch.
        """
        pct = get_settings().investments.price_disagreement_tolerance_pct
        return self._run_row_check(
            RowCheck(
                name="investment_price_disagreement",
                subject="price staging view",
                sql=f"""
                SELECT DISTINCT a.security_id
                FROM {STG_SECURITY_PRICES.full_name} AS a
                JOIN {STG_SECURITY_PRICES.full_name} AS b
                  ON b.security_id = a.security_id
                  AND b.price_date = a.price_date
                  AND b.quote_currency = a.quote_currency
                  AND b.source_type > a.source_type
                WHERE ABS(a.close - b.close) / ((a.close + b.close) / 2) > ?
                  AND NOT EXISTS (
                    SELECT 1
                    FROM {SECURITY_PRICE_OVERRIDES.full_name} AS o
                    WHERE o.security_id = a.security_id
                      AND o.price_date = a.price_date
                      AND o.quote_currency = a.quote_currency
                  )
                ORDER BY a.security_id
                """,
                params=(pct / 100,),
                status="warn",
                detail=(
                    f"{{count}} security(s) have two price feeds disagreeing "
                    f"by more than {pct}% on the same date and currency — one "
                    "of them is wrong, and valuation picks a winner by source "
                    "rank without flagging the conflict; compare the competing "
                    'quotes with `moneybin db query "SELECT price_date, '
                    "source_type, close FROM prep.stg_security_prices WHERE "
                    "security_id = '<id>' ORDER BY price_date DESC\"` — the "
                    "losing quote never reaches `investments prices list`, "
                    "which reads the already-resolved series, and staging is "
                    "outside the schemas `sql query` can read — then record a "
                    "mark with `moneybin investments prices set` if the winning "
                    "feed is the wrong one, which settles that date and drops it "
                    "from this check"
                ),
            )
        )

    def _run_investment_stale_prices(self) -> InvariantResult:
        """Positions valued from a close older than its security type allows.

        The surface ``investment_unpriced_holdings`` defers to when it skips
        ``carried_forward``. Without it a feedless position keeps its last
        observed close indefinitely — a years-old ``trade_implied`` purchase
        price — and is summed into portfolio totals as though it were current.
        Nothing else says otherwise: ``holdings`` publishes
        ``max_days_since_observed`` as a number rather than a warning, precisely
        so that reporting an age is not mistaken for judging one.

        Scoped to ``carried_forward``. ``valued`` means the close is dated today
        and can never be stale; ``unpriced`` and ``withheld`` publish no
        value, and their remedies — a price source, a reconciled share count —
        are owned by their own checks.

        The threshold resolves per security type rather than globally: markets
        close ~114 days a year, so an equity threshold tight enough to catch a
        neglected crypto position would fire on most days for most users and
        train the reader to ignore every staleness warning. Comparison lives in
        Python rather than SQL because ``moneybin.staleness`` is the shared
        vocabulary `asset-tracking.md` values appraisals against too, and one
        rule with two implementations is how the two drift.
        """
        name = "investment_stale_prices"
        default_days = get_settings().investments.price_staleness_default_days
        try:
            rows = self._db.execute(
                f"""
                SELECT h.security_id,
                       COALESCE(s.security_type, 'other') AS security_type,
                       MAX(h.days_since_observed) AS days_since_observed
                FROM {DIM_HOLDINGS.full_name} AS h
                LEFT JOIN {DIM_SECURITIES.full_name} AS s
                  ON s.security_id = h.security_id
                WHERE h.valuation_status = 'carried_forward'
                  AND h.days_since_observed IS NOT NULL
                GROUP BY h.security_id, s.security_type
                ORDER BY h.security_id
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # core views absent before first transform
            return _query_failed(name, "holdings view", e)
        stale = [
            str(security_id)
            for security_id, security_type, days in rows
            if is_stale(
                int(days),
                resolve_threshold_days(
                    str(security_type),
                    type_defaults=SECURITY_TYPE_STALENESS_DAYS,
                    global_default=default_days,
                ),
            )
        ]
        if stale:
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(stale)} held security(s) are valued from a close older "
                    "than their type allows, so their market values and every "
                    "total that sums them are carried forward from a price that "
                    "may no longer hold — run `moneybin investments prices pull` "
                    "to refresh them, or record a current valuation with "
                    "`moneybin investments prices set` for a security no "
                    "provider covers"
                ),
                affected_ids=stale,
            )
        return _passed(name)

    def _run_net_worth_unanchored_accounts(self) -> InvariantResult:
        """Accounts in net worth holding value with no balance observation.

        `fail`, because each one makes the net-worth total NULL: the account
        contributes nothing, and the release bar says a total is right or
        visibly incomplete. Read on the newest date any account counts, the date
        reports.net_worth's unranged read lands on, so a closed account's
        pre-archive history does not keep it red once a later date counts.
        """
        name = "net_worth_unanchored_accounts"
        try:
            rows = self._db.execute(
                f"""
                SELECT d.account_id
                FROM {FCT_BALANCES_DAILY.full_name} AS d
                WHERE d.balance_date = (
                    SELECT MAX(balance_date)
                    FROM {FCT_BALANCES_DAILY.full_name}
                    WHERE in_net_worth
                )
                  AND d.in_net_worth
                  AND d.balance IS NULL
                ORDER BY d.account_id
                """  # TableRef constants, no user input
            ).fetchall()
        except Exception as e:  # spine absent before first transform
            return _query_failed(name, "balance spine", e)
        unanchored = [str(r[0]) for r in rows]
        NET_WORTH_UNANCHORED_ACCOUNTS.set(len(unanchored))
        if unanchored:
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{len(unanchored)} account(s) in net worth hold value "
                    "(holdings or transactions) but have no balance observation, "
                    "so the net-worth total is withheld — record a balance with "
                    "`moneybin accounts balance assert`, or leave the account out "
                    "with `moneybin accounts set <account> --exclude`, then run "
                    "`moneybin refresh --step transform` — the rebuild the assert "
                    "receipt names — so the total and this check pick it up"
                ),
                affected_ids=[],
                account_ids=_publishable_account_ids(unanchored),
            )
        return _passed(name)

    def _run_pdf_formats_recipe_validity(self) -> InvariantResult:
        """Flag ``app.pdf_formats.extraction_recipe`` rows that fail Recipe schema.

        Every stored recipe is replayed by the deterministic executor on later
        imports, so a row whose JSON no longer round-trips through
        ``Recipe.model_validate`` is a silent landmine — it survives until the
        next matching fingerprint arrives, then the replay raises and the statement
        fails to import. Surfacing it at doctor time lets an operator
        either re-derive (delete + replay first contact) or restore from
        ``app.audit_log`` undo before the next import.
        """
        name = "app_pdf_formats_recipe_validity"
        try:
            rows = self._db.execute(
                f"""
                SELECT name, CAST(extraction_recipe AS VARCHAR)
                FROM {PDF_FORMATS.full_name}
                ORDER BY name
                """  # TableRef constant, no user input
            ).fetchall()
        except Exception as e:  # table may not exist before first write
            return _query_failed(name, "recipe validity check", e)
        if not rows:
            return InvariantResult(
                name=name, status="pass", detail=None, affected_ids=[]
            )
        # Imported lazily — extractors.pdf.recipe pulls in pydantic + the `regex`
        # package, which is unnecessary cost for doctor runs against installs
        # whose pdf_formats table is empty (the no-rows branch above returns
        # early).
        from moneybin.extractors.pdf.recipe import Recipe

        bad: list[str] = []
        for name_, recipe_json in rows:
            try:
                Recipe.model_validate_json(recipe_json)
            except Exception:  # pydantic ValidationError + JSONDecodeError + bound-validator ValueErrors
                bad.append(str(name_))
        if bad:
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{len(bad)} pdf_formats row(s) carry an extraction_recipe "
                    "that no longer validates against Recipe"
                ),
                affected_ids=bad,
            )
        return _passed(name)

    def _run_pdf_formats_fingerprint_shape(self) -> InvariantResult:
        """Flag ``app.pdf_formats.layout_fingerprint`` rows that can never match.

        The replay path looks a format up with ``layout_fingerprint = ?::JSON``,
        which DuckDB evaluates as a *textual* match against the canonical string
        ``serialize_fingerprint`` emits. A stored fingerprint is therefore live
        only if it is both (1) structurally what ``compute_fingerprint``
        produces — exactly ``issuer``/``headers``/``page_bucket``, with a string
        ``issuer``, a string-only ``headers`` list, and a ``page_bucket`` from
        the producer's closed ``PAGE_BUCKETS`` set — and (2) byte-for-byte that
        canonical serialization. Any other shape (missing or extra key, wrong
        value type, out-of-domain ``page_bucket``) or any non-canonical encoding
        (different key order, extra whitespace) is dead in the table and can
        never match a future import. Validating against ``serialize_fingerprint`` itself ties
        this invariant to the one encoding the replay path actually searches
        for, instead of re-enumerating corruption modes one SQL predicate at a
        time. Surfacing a dead row at doctor time lets an operator delete or
        re-derive before the format silently rots.
        """
        name = "app_pdf_formats_fingerprint_shape"
        try:
            rows = self._db.execute(
                f"""
                SELECT name, CAST(layout_fingerprint AS VARCHAR)
                FROM {PDF_FORMATS.full_name}
                ORDER BY name
                """  # TableRef constant, no user input
            ).fetchall()
        except Exception as e:  # table may not exist before first write
            return _query_failed(name, "fingerprint shape check", e)
        bad = [str(name_) for name_, raw in rows if not _is_live_fingerprint(raw)]
        if bad:
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{len(bad)} pdf_formats row(s) carry a layout_fingerprint "
                    "that is malformed or is not the canonical serialization "
                    "the replay path matches on"
                ),
                affected_ids=bad,
            )
        return _passed(name)

    def _get_transaction_count(self) -> int:
        try:
            row = self._db.execute(
                f"SELECT COUNT(*) FROM {FCT_TRANSACTIONS.full_name}"  # TableRef constant
            ).fetchone()
            return int(row[0]) if row else 0
        except Exception:  # core schema may not exist before first transform
            logger.debug(
                "core.fct_transactions not available; transaction count unavailable"
            )
            return 0

    def _run_sqlmesh_audits(self, verbose: bool) -> list[InvariantResult]:
        """Report every SQLMesh standalone audit, via the shared audit runner.

        The audit SQL under ``src/moneybin/sqlmesh/audits/`` is the canonical
        definition of each check; doctor renders none of it itself, so a
        scenario run and a ``moneybin system doctor`` cannot disagree about
        what an audit means.

        A malformed audit file raises instead of reporting ``skipped``: the
        files ship with MoneyBin, so one is a broken build.
        """
        outcomes = run_standalone_audits(self._db)
        results: list[InvariantResult] = []
        for outcome in outcomes:
            if outcome.missing_relation:
                results.append(_not_built(outcome.name, "audited tables"))
            elif outcome.error is not None:
                results.append(
                    InvariantResult(
                        name=outcome.name,
                        status="skipped",
                        detail=outcome.error,
                        affected_ids=[],
                    )
                )
            elif outcome.violation_ids:
                results.append(
                    InvariantResult(
                        name=outcome.name,
                        status="fail",
                        detail=f"{len(outcome.violation_ids)} violation(s)",
                        affected_ids=outcome.violation_ids if verbose else [],
                    )
                )
            else:
                results.append(
                    InvariantResult(
                        name=outcome.name,
                        status="pass",
                        detail=None,
                        affected_ids=[],
                    )
                )
        return results

    def _run_dedup_reconciliation(self) -> InvariantResult:
        """Reconcile raw→core row counts against recorded dedup decisions.

        Every imported row that disappears between the unioned staging layer
        and the core fact table must be explained by an accepted dedup match
        decision. The invariant:

            raw_total - core_count == dedup_absorbed

        where ``dedup_absorbed`` is ``Σ(group_size - 1)`` over every connected
        component in ``prep.int_transactions__matched`` — equivalently,
        ``COUNT(*) - COUNT(DISTINCT match_group_id)`` over rows where
        ``match_group_id IS NOT NULL``.

        This formula is exact for any group topology including N-way merges and
        cyclic accepted-edge sets (e.g. three accepted edges over a 3-node
        group still absorbs only 2 rows). A mismatch means rows collapsed
        without a recorded match (a leak) or a match failed to collapse its
        rows (an un-applied decision).
        """
        try:
            raw_total = self._scalar_int(
                f"SELECT COUNT(*) FROM {INT_TRANSACTIONS_UNIONED.full_name}"  # TableRef constant
            )
            core_count = self._scalar_int(
                f"SELECT COUNT(DISTINCT transaction_id) FROM {FCT_TRANSACTIONS.full_name}"  # TableRef constant
            )
            dedup_absorbed = self._scalar_int(
                f"""
                SELECT COUNT(*) - COUNT(DISTINCT match_group_id)
                FROM {INT_TRANSACTIONS_MATCHED.full_name}
                WHERE match_group_id IS NOT NULL
                """  # TableRef constant; = SUM(group_size - 1) over components
            )
        except Exception as e:  # degrade gracefully; surface cause at DEBUG
            # DEPRECATED: doctor-skip-on-any-exception
            # Expected case: prep/core views absent before the first transform.
            # Type and origin keep a real fault (renamed column, permissions)
            # diagnosable rather than masked by the static skip detail.
            logger.debug(
                f"dedup_reconciliation skipped: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}"
            )
            if isinstance(e, duckdb.CatalogException):
                return _not_built("dedup_reconciliation", "prep/core layer")
            return InvariantResult(
                name="dedup_reconciliation",
                status="skipped",
                detail="prep/core layer not available; run transform first",
                affected_ids=[],
            )
        observed_absorbed = raw_total - core_count
        if observed_absorbed < 0:
            # core can't legitimately hold more rows than staging — report the
            # impossible direction plainly instead of a nonsensical negative
            # "absorbed" count an agent can't act on.
            return InvariantResult(
                name="dedup_reconciliation",
                status="fail",
                detail=(
                    f"core has more rows than staging "
                    f"(core_count={core_count} > raw_total={raw_total}); "
                    "a transaction reached core without passing through the "
                    "staging layer"
                ),
                affected_ids=[],
            )
        if observed_absorbed == dedup_absorbed:
            return InvariantResult(
                name="dedup_reconciliation",
                status="pass",
                detail=None,
                affected_ids=[],
            )
        return InvariantResult(
            name="dedup_reconciliation",
            status="fail",
            detail=(
                f"expected {dedup_absorbed} absorbed row(s) from accepted dedup "
                f"decisions but observed {observed_absorbed} "
                f"(raw_total={raw_total}, core_count={core_count}). "
                "If you imported data since the last transform, this is expected "
                "until you re-run `moneybin transform apply`: staging counts new rows "
                "(and pending, not-yet-accepted matches) immediately, but core only "
                "reflects them after a transform. A mismatch that persists after a "
                "fresh transform indicates a dedup leak or an un-applied decision."
            ),
            affected_ids=[],
        )

    def _scalar_int(self, sql: str) -> int:
        """Execute a single-row query and return column 0 as an int (0 if no row)."""
        row = self._db.execute(sql).fetchone()
        return int(row[0]) if row else 0

    def _query_duplicate_account_pairs(self) -> list[tuple[str, str, float]]:
        """Raw (account_a, account_b, ratio) overlap pairs — see ``_run_duplicate_account_overlap``.

        Shared with ``_run_currency_integrity``, which asks whether an
        unknown-currency account is one side of a pair here before telling the
        user to assign it a currency. Raises when the query cannot run, and the
        two callers translate that differently:
        ``_run_duplicate_account_overlap`` routes it through ``_query_failed``
        (``skipped`` for a missing relation, ``warn`` otherwise), while
        ``_run_currency_integrity`` fails closed with a "could not run" ``fail``
        — it cannot report a clean currency verdict it was unable to check the
        overlap gate for.

        Memoized per instance because both callers run in one ``run_all`` pass
        and this self-joins the fact view — the pruning CTE below exists to keep
        that cost down, which a second execution would hand straight back. The
        cache is safe only because a DoctorService is built per command and
        never outlives the report it produces.
        """
        if self._duplicate_account_pairs is not None:
            return self._duplicate_account_pairs
        settings = get_settings()
        rows = self._db.execute(
            f"""
            -- Prune to institutions holding more than one account before
            -- touching the (expensive) fact view: a profile's transactions
            -- are overwhelmingly at institutions with a single account,
            -- and those can never form a pair.
            WITH contested_accounts AS (
                SELECT account_id, institution_slug
                FROM {DIM_ACCOUNTS.full_name}
                WHERE NOT institution_slug IS NULL
                  AND institution_slug IN (
                    SELECT institution_slug
                    FROM {DIM_ACCOUNTS.full_name}
                    WHERE NOT institution_slug IS NULL
                    GROUP BY institution_slug
                    HAVING COUNT(*) > 1
                  )
            ),
            scoped AS MATERIALIZED (
                SELECT t.transaction_id, t.account_id, t.transaction_date,
                       t.amount, t.currency_code, c.institution_slug
                FROM {FCT_TRANSACTIONS.full_name} AS t
                JOIN contested_accounts AS c ON c.account_id = t.account_id
            ),
            totals AS (
                SELECT account_id, COUNT(*) AS row_count
                FROM scoped GROUP BY account_id
            ),
            -- DISTINCT on the LEFT row: one transaction with three
            -- counterparts on the sibling still covers exactly one row, so
            -- a repeating amount cannot inflate the ratio past 100%.
            mirrored AS (
                SELECT DISTINCT x.account_id AS lhs, y.account_id AS rhs,
                       x.transaction_id, x.amount
                FROM scoped AS x
                JOIN scoped AS y
                  ON y.institution_slug = x.institution_slug
                 AND y.account_id <> x.account_id
                 AND y.amount = x.amount
                 -- Equal numerals across currencies are not mirroring: one
                 -- bank's USD checking and EUR travel accounts can align on
                 -- nominal amounts by coincidence, which is exactly what the
                 -- distinct-amount floor and coverage ratio below exist to
                 -- rule out. NULL-tolerant for the same reason as the
                 -- matcher's blocking join — an unrecorded currency is not a
                 -- known mismatch, and treating it as one would hide a real
                 -- split account behind a quiet source.
                 AND (
                     y.currency_code IS NULL
                     OR x.currency_code IS NULL
                     OR y.currency_code = x.currency_code
                 )
                 AND ABS(
                     DATEDIFF('day', x.transaction_date, y.transaction_date)
                 ) <= ?
            ),
            directional AS (
                SELECT lhs, rhs, COUNT(*) AS mirrored_rows,
                       COUNT(DISTINCT amount) AS distinct_amounts
                FROM mirrored GROUP BY lhs, rhs
            ),
            qualifying AS (
                SELECT d.lhs, d.rhs,
                       d.mirrored_rows * 1.0 / t.row_count AS ratio
                FROM directional AS d
                JOIN totals AS t ON t.account_id = d.lhs
                WHERE d.distinct_amounts >= ?
                  AND d.mirrored_rows >= t.row_count * ?
            )
            SELECT LEAST(lhs, rhs) AS account_a,
                   GREATEST(lhs, rhs) AS account_b,
                   MAX(ratio) AS ratio
            FROM qualifying
            GROUP BY account_a, account_b
            ORDER BY account_a, account_b
            """,  # TableRef constants, parameterized values
            [
                settings.matching.date_window_days,
                settings.doctor.duplicate_account_min_distinct_amounts,
                settings.doctor.duplicate_account_overlap_ratio,
            ],
        ).fetchall()
        self._duplicate_account_pairs = [
            (str(a), str(b), float(ratio)) for a, b, ratio in rows
        ]
        return self._duplicate_account_pairs

    def _query_distinctness_decided_pairs(
        self, account_ids: Collection[str]
    ) -> set[tuple[str, str]]:
        """Normalized ``(LEAST, GREATEST)`` pairs the user has declared genuinely distinct.

        Consulted only by ``_run_currency_integrity``'s overlap gate, never by
        ``_query_duplicate_account_pairs`` itself: ``duplicate_account_overlap``'s
        own message tells the user ``--standalone`` keeps that check a warning
        forever, so filtering the shared query would silently break its
        documented contract for a check that never asked for relief.

        A bare ``status='rejected'`` row is NOT enough to prove distinctness:
        ``AccountLinksService.set``'s merge (``--into``) branch, after accepting
        one decision, auto-rejects every OTHER pending decision touching the
        merged-away provisional — including ones where that provisional was the
        *candidate* of some other pending proposal. That auto-reject is a
        staleness claim ("this proposal now points at a dead account id"), not a
        distinctness claim ("the user looked at these two and said they differ")
        — the user never reviewed that sibling pair at all. Only the standalone
        branch (``target_account_id=None``) rejects because the user actually
        declared the pair distinct. This query tells the two apart: an account
        counts as "merged away" only via the ``provisional_account_id`` column of
        an accepted decision — the survivor sits in ``candidate_account_id`` of
        that same row and must keep any relief it separately earned.

        A rejected row can also be stale for a second reason: ``propose_pair``
        makes a rejected pair re-proposable, and a re-propose writes a FRESH
        ``decision_id`` rather than mutating the old one (``AccountLinkDecisions
        Repo.insert``), so a user who manually re-proposes a pair they earlier
        declared standalone leaves the old ``rejected`` row in place alongside a
        new ``pending``/``accepted`` one for the identical normalized pair. The
        old row must not keep granting relief once a live reconsideration exists.
        "Newer" is decided on ``decided_at`` — the column every write in
        ``LinkDecisionsRepoBase`` stamps with ``CURRENT_TIMESTAMP``, on both the
        original insert and every later status transition, so it is set on
        every row regardless of status and moves forward each time a row is
        touched.

        One query for every candidate pair, not one per pair.
        """
        if not account_ids:
            return set()
        ids = list(account_ids)
        placeholders = ", ".join("?" for _ in ids)
        rows = self._db.execute(
            f"""
            WITH merged_away AS (
                SELECT DISTINCT provisional_account_id AS account_id
                FROM {ACCOUNT_LINK_DECISIONS.full_name}
                WHERE status = 'accepted'
                  AND reversed_at IS NULL
            ),
            reconsidered AS (
                SELECT d.decision_id
                FROM {ACCOUNT_LINK_DECISIONS.full_name} AS d
                JOIN {ACCOUNT_LINK_DECISIONS.full_name} AS newer
                  ON LEAST(newer.provisional_account_id, newer.candidate_account_id)
                   = LEAST(d.provisional_account_id, d.candidate_account_id)
                 AND GREATEST(newer.provisional_account_id, newer.candidate_account_id)
                   = GREATEST(d.provisional_account_id, d.candidate_account_id)
                 AND newer.decision_id != d.decision_id
                 AND newer.status IN ('pending', 'accepted')
                 AND newer.reversed_at IS NULL
                 AND newer.decided_at > d.decided_at
                WHERE d.status = 'rejected'
                  AND d.reversed_at IS NULL
            )
            SELECT LEAST(d.provisional_account_id, d.candidate_account_id) AS account_a,
                   GREATEST(d.provisional_account_id, d.candidate_account_id) AS account_b
            FROM {ACCOUNT_LINK_DECISIONS.full_name} AS d
            WHERE d.status = 'rejected'
              AND d.reversed_at IS NULL
              AND d.provisional_account_id IN ({placeholders})
              AND d.candidate_account_id IN ({placeholders})
              AND d.provisional_account_id NOT IN (SELECT account_id FROM merged_away)
              AND d.candidate_account_id NOT IN (SELECT account_id FROM merged_away)
              AND d.decision_id NOT IN (SELECT decision_id FROM reconsidered)
            """,  # TableRef constant, parameterized values
            [*ids, *ids],
        ).fetchall()
        return {(str(a), str(b)) for a, b in rows}

    def _query_pending_decision_pairs(
        self, account_ids: Collection[str]
    ) -> set[tuple[str, str]]:
        """Oriented ``(LEAST, GREATEST)`` pairs already covered by a pending, non-reversed decision.

        Pending blocks only the exact pair named, unlike merged-away's
        per-account broadcast, so this follows
        :meth:`_query_distinctness_decided_pairs`'s oriented-pair shape
        rather than :meth:`_query_merged_away_accounts`'s. A pair landing
        here would dead-end both `accounts links run <a> <b>` and the
        no-arg sweep, since both refuse a pair a decision already covers.

        One query for every candidate pair, not one per pair.
        """
        if not account_ids:
            return set()
        ids = list(account_ids)
        placeholders = ", ".join("?" for _ in ids)
        rows = self._db.execute(
            f"""
            SELECT LEAST(provisional_account_id, candidate_account_id) AS account_a,
                   GREATEST(provisional_account_id, candidate_account_id) AS account_b
            FROM {ACCOUNT_LINK_DECISIONS.full_name}
            WHERE status = 'pending'
              AND reversed_at IS NULL
              AND provisional_account_id IN ({placeholders})
              AND candidate_account_id IN ({placeholders})
            """,  # TableRef constant, parameterized values
            [*ids, *ids],
        ).fetchall()
        return {(str(a), str(b)) for a, b in rows}

    def _query_merged_away_accounts(self, account_ids: Collection[str]) -> set[str]:
        """Which of ``account_ids`` are the provisional side of an accepted, non-reversed decision.

        Per-account, not per-pair: ``AccountResolver.knows_account_id`` treats
        an account as merged-away the moment its ``app.account_links`` rows are
        all non-``accepted`` — which ``AccountLinksService.set``'s merge branch
        produces the instant it repoints them, *before* ``rematch_after_merge``
        (its own post-commit tail) runs. A refresh/transform failure in that
        window leaves ``core.fct_transactions`` still showing the merged-away
        account mirroring EVERY account it overlaps, not only the one named in
        the accepted decision — the same real account imported a third time
        mirrors both its merge target and an unrelated duplicate. Matching only
        the exact decided pair therefore under-detects: ``propose_pair``
        rejects *either* argument that fails ``knows_account_id`` (raising
        ``UserError`` before it even looks at the pairing), so a merged-away
        account breaks every ``accounts links run`` command it appears in, not
        just the one for its own accepted decision. The caller uses this set to
        route every pair touching a merged-away account to ``moneybin
        transform apply`` instead.

        Same "merged away" predicate as the ``merged_away`` CTE in
        :meth:`_query_distinctness_decided_pairs` — kept as a second
        self-contained query rather than sharing one round trip, because that
        CTE needs the result inline as a same-query subquery filter, while this
        one needs it as a standalone python set to partition pairs in Python.

        One query for every candidate account, not one per account.
        """
        if not account_ids:
            return set()
        ids = list(account_ids)
        placeholders = ", ".join("?" for _ in ids)
        rows = self._db.execute(
            f"""
            SELECT DISTINCT provisional_account_id AS account_id
            FROM {ACCOUNT_LINK_DECISIONS.full_name}
            WHERE status = 'accepted'
              AND reversed_at IS NULL
              AND provisional_account_id IN ({placeholders})
            """,  # TableRef constant, parameterized values
            ids,
        ).fetchall()
        return {str(row[0]) for row in rows}

    def _query_mergeable_accounts(self, account_ids: Collection[str]) -> set[str]:
        """Which of ``account_ids`` hold an accepted ``source_native`` link.

        Same predicate ``AccountLinksService.propose_pair`` checks before
        picking which side of a pair to absorb, and the same one
        ``AccountLinksService.run()``'s backfill sweep checks before writing
        a proposal at all — see the "Only a provisional with an accepted
        source_native link can be merged" comment there. This check follows
        that precedent rather than inventing a second one: a pair where
        neither side passes this test is routed away from the
        ``accounts links run`` fallback before it is ever built, the same way
        ``run()`` never writes a doomed proposal for it in the first place.

        One query for every candidate account, not one per account.
        """
        if not account_ids:
            return set()
        ids = list(account_ids)
        placeholders = ", ".join("?" for _ in ids)
        rows = self._db.execute(
            f"""
            SELECT DISTINCT account_id
            FROM {ACCOUNT_LINKS.full_name}
            WHERE ref_kind = 'source_native'
              AND status = 'accepted'
              AND account_id IN ({placeholders})
            """,  # TableRef constant, parameterized values
            ids,
        ).fetchall()
        return {str(row[0]) for row in rows}

    def _query_account_source_types(self, account_ids: Collection[str]) -> set[str]:
        """Distinct ``source_type`` values among ``account_ids`` — for routing advice, not identity.

        A no-link account's resolver failure reaches this state through two
        distinct doors, each needing a different retry: ``SyncService.pull``
        swallows a resolver exception in a bare ``except Exception`` after
        its own raw rows already landed, so a later sync pull re-resolves it.
        ``ImportService._import_ofx``'s account-resolve step instead runs in
        its own ``try/except`` AFTER the raw rows are already committed; it
        marks the import failed rather than rolling those rows back, so only
        a re-import retries it. ``moneybin sync pull`` does nothing for that
        case, since there is no sync connection to retry.

        One query for every candidate account, not one per account.
        """
        if not account_ids:
            return set()
        ids = list(account_ids)
        placeholders = ", ".join("?" for _ in ids)
        rows = self._db.execute(
            f"""
            SELECT DISTINCT source_type
            FROM {DIM_ACCOUNTS.full_name}
            WHERE account_id IN ({placeholders})
            """,  # TableRef constant, parameterized values
            ids,
        ).fetchall()
        return {str(row[0]) for row in rows}

    def _run_duplicate_account_overlap(self) -> InvariantResult:
        """One real account imported under two canonical identities.

        The transaction matcher blocks candidate pairs on ``account_id``, so it
        is structurally blind to this: when the same account arrives from two
        sources and account identity fails to bind them, every transaction is
        held twice under two ids and no dedup pair is ever even considered.
        Nothing else in the pipeline reports it — the ledger simply reads
        double. This check is the only surface that can see across the split,
        which is why it queries the ledger directly rather than reusing
        ``dedup_reconciliation``'s staging counts (those reconcile perfectly
        while the split persists: nothing was lost, the same money was counted
        twice).

        The evidence is an overlapping date+amount set between two accounts at
        the same institution. Three conditions narrow it to the real failure:

        - **Same institution.** Two accounts at one bank are the only pair a
          split identity can produce.
        - **Exact amount, matcher date window.** Reuses
          ``matching.date_window_days`` deliberately: an exact-date formulation
          would have missed the case that motivated this check, where only 23%
          of the mirrored pairs landed on the same day and the rest were spread
          across posting lag. Amount equality carries the SIGN, which is what
          keeps same-institution transfers (equal magnitude, opposite sign) out.
        - **Enough of the account, over enough distinct amounts.** The ratio
          separates a duplicated account from two real ones that share a few
          amounts by coincidence; the distinct-amount floor rejects the
          degenerate mirror — twin savings accounts posting identical interest
          every month cover each other 100% on a single amount.

        ``warn``, not ``fail``: only the user knows whether two accounts at one
        bank are really one, and a merge is not reversible by re-running
        anything. Reported once per unordered pair, at the higher of the two
        directional coverage ratios (a small duplicate fully contained in a
        large sibling covers little of the sibling but all of itself).
        """
        name = "duplicate_account_overlap"
        try:
            rows = self._query_duplicate_account_pairs()
        except Exception as e:  # core views absent before first transform
            return _query_failed(name, "accounts/ledger", e)
        # Only after the query succeeded: a skipped check leaves the gauge alone
        # rather than publishing a zero that reads as "no duplicate accounts".
        DUPLICATE_ACCOUNT_PAIRS.set(len(rows))
        if rows:
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"{len(rows)} account pair(s) at the same institution mirror "
                    "each other's transactions on date and amount — most likely "
                    "one real account imported under two identities, which "
                    "double-counts its balance and its spending; the transaction "
                    "matcher blocks on account_id and cannot see across the "
                    "split. Try `moneybin accounts links run`, then "
                    "`moneybin review list --type account-links`; decide a proposal "
                    "with `moneybin review decide <decision_id> accept --into "
                    "<account> --type account-links`, or `reject` if the accounts are genuinely distinct and "
                    "this should stay a warning. Note that identity resolution "
                    "matches on institution+last-four and name similarity, not "
                    "on the transaction overlap this check measures, so a pair "
                    "flagged here may raise no proposal at all — that is the "
                    "same binding failure that produced the split. For that "
                    "residue, name the pair yourself with `moneybin accounts "
                    "links run <account> <candidate_account>`, which "
                    "queues the same reviewable proposal from the ids above"
                ),
                affected_ids=[
                    f"{round(float(ratio) * 100)}% overlap" for *_, ratio in rows
                ],
                account_ids=_publishable_account_ids(
                    account_id for a, b, _ in rows for account_id in (a, b)
                ),
            )
        return _passed(name)

    def _run_unproposed_cross_source_duplicates(self) -> InvariantResult:
        """Two sources co-resident in one account that the matcher never considered.

        The blind spot ``dedup_reconciliation`` cannot see. That check asserts
        ``raw_total - core_count == dedup_absorbed``, which balances whether or
        not a duplicate was ever *proposed* — a pair nobody looked at moves both
        sides of the equation together, so it stayed green through all 377 rows
        of the 2026-08-08 incident. ``duplicate_account_overlap`` saw that split
        while it was two accounts and stopped applying the instant the link was
        accepted, which is precisely when this one starts.

        The evidence is a pair the matcher's own blocking join would have
        produced — same account, equal amount (sign included), inside
        ``matching.date_window_days``, neither side manual — where **neither
        side carries any ``app.match_decisions`` row, in any status, in either
        direction**.

        That last clause is what makes silence mean something, because the
        matcher drops candidate pairs for two legitimate reasons and both leave
        the *other* side holding a decision:

        - ``assign_components`` skips a redundant edge when the two rows are
          already connected, and skips an edge that would co-locate two rows
          from one physical source. In both cases the row is spoken for by the
          pairing that won.
        - Tier 2b declines a within-source pair by writing nothing at all
          (``engine._classify_pair`` returns ``None``), which is why this check
          requires the matcher's own Tier 3 test — differing ``source_type``
          **or** differing ``source_origin``. For a pair matching on both, no
          row is the normal resting state and flagging it would nag on every
          ordinary near-duplicate. Testing ``source_type`` alone would be the
          opposite error: two CSV bank integrations, or two Plaid connections,
          are cross-source candidates the matcher does consider.

        Cross-source is the case where silence is diagnostic: every Tier 3 pair
        that survives assignment is persisted, ``pending`` if nothing else. So a
        cross-source pair with no decision on either side was never a candidate
        — the two rows were not in the same account when matching last ran.

        ``warn``, not ``fail``: equal amounts days apart can be two real
        charges, and only a match pass can tell. A user-rejected pair keeps its
        row, so dismissing a proposal silences this permanently rather than
        nagging.
        """
        name = "unproposed_cross_source_duplicates"
        settings = get_settings()
        try:
            rows = self._db.execute(
                f"""
                WITH RECURSIVE candidates AS (
                    SELECT a.account_id,
                           a.source_type AS type_a,
                           a.source_origin AS origin_a,
                           a.source_transaction_id AS id_a,
                           a.source_file AS file_a,
                           b.source_type AS type_b,
                           b.source_origin AS origin_b,
                           b.source_transaction_id AS id_b,
                           b.source_file AS file_b
                    FROM {INT_TRANSACTIONS_UNIONED.full_name} AS a
                    JOIN {INT_TRANSACTIONS_UNIONED.full_name} AS b
                      ON a.account_id = b.account_id
                     AND a.amount = b.amount
                     -- Mirrors the matcher's blocking join exactly, including
                     -- its NULL tolerance: currency_code is nullable at this
                     -- layer, and reading NULL as "differs" would hide the
                     -- duplicate wherever one source is quiet.
                     AND (
                         a.currency_code IS NULL
                         OR b.currency_code IS NULL
                         OR a.currency_code = b.currency_code
                     )
                     AND ABS(
                         DATEDIFF('day', a.transaction_date, b.transaction_date)
                     ) <= ?
                     AND a.source_type <> 'manual'
                     AND b.source_type <> 'manual'
                     -- The matcher's Tier 3 test verbatim (scoring.py
                     -- _get_candidates): differing type OR differing origin.
                     -- Type alone would miss two CSV bank integrations and two
                     -- Plaid connections, which are cross-source to the matcher
                     -- and so are exactly as capable of holding a duplicate.
                     AND (
                         a.source_type <> b.source_type
                         OR a.source_origin <> b.source_origin
                     )
                     AND (
                         a.source_type, a.source_origin, a.source_transaction_id
                     ) < (
                         b.source_type, b.source_origin, b.source_transaction_id
                     )
                ),
                -- Both directions flattened: the matcher writes a pair once, in
                -- whichever order the blocking join produced, so a row can be
                -- spoken for from either column. Node identity is the matcher's
                -- NodeKey exactly -- (source_type, source_transaction_id) keyed
                -- per account, per assignment.py's _node_a/_node_b. The account
                -- scoping is load-bearing: a source-native id is unique only
                -- within its account, so an un-namespaced FITID reused by
                -- another account would otherwise mark this row "already
                -- decided" and suppress the warning, most likely on two
                -- accounts at one institution -- precisely the pair an
                -- account-link merge just joined.
                --
                -- source_origin is deliberately absent, because NodeKey omits
                -- it: two rows alike on (source_type, source_transaction_id)
                -- under one account ARE one node to the matcher, so
                -- find(a) == find(b) and assign_components drops the candidate
                -- without writing anything. Adding origin here would split that
                -- single node in two and warn about a pair no refresh can
                -- clear. Rejected pairs key the same way below, and for the
                -- same reason: get_rejected_pairs selects origin, but scoring.py
                -- drops it when building rejected_set, so the matcher skips a
                -- rejected pair whatever origin the rows now carry. Demanding
                -- origin there would warn about a pair no refresh can clear --
                -- the identical failure, one CTE down.
                -- Two kinds of decision suppress, at two different grains,
                -- because the matcher treats them differently.
                --
                -- accepted/pending: a live union-find edge. These are read at
                -- *component* grain, not node grain -- see the two suppression
                -- clauses on the final SELECT, which together mirror the two
                -- reasons assign_components drops an edge.
                --
                -- rejected: NOT a union-find seed. The matcher excludes only the
                -- exact rejected pair, so a row rejected against one partner is
                -- still a live candidate against every other. Suppressing at
                -- node grain would hide a genuinely unproposed pair behind an
                -- unrelated rejection -- the blind spot this check exists to
                -- close. Pair grain, both orders.
                --
                -- reversed rows suppress nothing: the decision was undone, so
                -- the pair is undecided again.
                --
                -- match_type = 'dedup' throughout: Tier 4 transfers are
                -- cross-account and never run through the Tier 3 blocking join
                -- this mirrors, and on a transfer row account_id names only
                -- side A anyway.
                -- Live dedup edges, both directions, as opaque node keys.
                -- chr(31) is the ASCII unit separator, which no source_type or
                -- source-native id contains -- so the concatenation cannot
                -- alias two different pairs onto one key.
                --
                -- Pending counts here, unlike in the transfer retirement
                -- (AccountLinksService), which asks accepted-only. This
                -- invariant asks whether a pair has been *proposed*, and a
                -- pending row is a proposal sitting in the review queue -- the
                -- user has been told. The retirement asks what actually
                -- collapsed in core, which the prep fold answers with accepted
                -- alone. Both readings are correct for their question; do not
                -- align them.
                dedup_edges AS (
                    SELECT account_id AS acct,
                           source_type_a || chr(31)
                               || source_transaction_id_a AS n1,
                           source_type_b || chr(31)
                               || source_transaction_id_b AS n2
                    FROM {MATCH_DECISIONS.full_name}
                    WHERE match_type = 'dedup'
                      AND match_status IN ('accepted', 'pending')
                    UNION
                    SELECT account_id,
                           source_type_b || chr(31)
                               || source_transaction_id_b,
                           source_type_a || chr(31)
                               || source_transaction_id_a
                    FROM {MATCH_DECISIONS.full_name}
                    WHERE match_type = 'dedup'
                      AND match_status IN ('accepted', 'pending')
                ),
                -- Transitive closure, then each node labelled by the smallest
                -- node it can reach. Two nodes share a label exactly when
                -- union-find would put them in one component.
                reach AS (
                    SELECT acct, n1 AS src, n1 AS dst FROM dedup_edges
                    UNION
                    SELECT e.acct, r.src, e.n2
                    FROM reach AS r
                    JOIN dedup_edges AS e
                      ON e.acct = r.acct AND e.n1 = r.dst
                ),
                component AS (
                    SELECT acct, src AS node, MIN(dst) AS comp
                    FROM reach
                    GROUP BY acct, src
                ),
                rejected_pairs AS (
                    SELECT account_id AS acct,
                           source_transaction_id_a AS stid_a,
                           source_type_a AS stype_a,
                           source_transaction_id_b AS stid_b,
                           source_type_b AS stype_b
                    FROM {MATCH_DECISIONS.full_name}
                    WHERE match_type = 'dedup' AND match_status = 'rejected'
                    UNION
                    SELECT account_id,
                           source_transaction_id_b,
                           source_type_b,
                           source_transaction_id_a,
                           source_type_a
                    FROM {MATCH_DECISIONS.full_name}
                    WHERE match_type = 'dedup' AND match_status = 'rejected'
                ),
                -- Each endpoint's component, or the endpoint itself when it is
                -- in none -- a lone row is a component of one.
                resolved AS (
                    SELECT c.*,
                           COALESCE(
                               ca.comp, c.type_a || chr(31) || c.id_a
                           ) AS comp_a,
                           COALESCE(
                               cb.comp, c.type_b || chr(31) || c.id_b
                           ) AS comp_b
                    FROM candidates AS c
                    LEFT JOIN component AS ca
                      ON ca.acct = c.account_id
                     AND ca.node = c.type_a || chr(31) || c.id_a
                    LEFT JOIN component AS cb
                      ON cb.acct = c.account_id
                     AND cb.node = c.type_b || chr(31) || c.id_b
                ),
                -- The matcher's candidate list, which a rejected pair never
                -- reaches: scoring.py skips it before appending to `results`,
                -- and everything downstream reads that list. So the filter
                -- belongs here, ahead of both consumers, not only in the final
                -- SELECT -- a rejected row left in would lend its file to
                -- component_sources below and let the cardinality guard drop a
                -- live pair the matcher would propose.
                live_candidates AS (
                    SELECT r.*
                    FROM resolved AS r
                    WHERE NOT EXISTS (
                        SELECT 1 FROM rejected_pairs AS rp
                        WHERE rp.acct = r.account_id
                          AND rp.stid_a = r.id_a
                          AND rp.stype_a = r.type_a
                          AND rp.stid_b = r.id_b
                          AND rp.stype_b = r.type_b
                    )
                ),
                -- Physical sources per component, for the cardinality guard
                -- below -- registered from candidate *endpoints* only, which is
                -- what assign_components does: it walks this run's candidate
                -- list, so a node no candidate names contributes nothing and
                -- never blocks (assignment.py, "seed-only nodes"). Reading a
                -- component's other members instead would let a row the matcher
                -- never looks at supply the shared file that suppresses a live
                -- pair -- silence in the check whose whole job is to break it.
                -- A component of one carries its own file in via resolved's
                -- COALESCE. NULL source_file imposes no constraint, matching
                -- the Python. The registration set now matches the matcher's:
                -- both dedup tiers pass excluded_ids=None (engine.py) and
                -- neither the blocking SQL nor the scoring loop applies a
                -- score cutoff, so every surviving blocking pair registers.
                component_sources AS (
                    SELECT account_id AS acct,
                           comp_a AS comp,
                           type_a AS s_type,
                           origin_a AS s_origin,
                           file_a AS s_file
                    FROM live_candidates
                    WHERE file_a IS NOT NULL
                    UNION
                    SELECT account_id, comp_b, type_b, origin_b, file_b
                    FROM live_candidates
                    WHERE file_b IS NOT NULL
                )
                -- The two clauses below are assign_components' two skips, in
                -- its own order (assignment.py) -- but read from *persisted*
                -- decisions only. assign_components additionally unions
                -- candidates as it walks them inside one run, which nothing here
                -- can see: a cluster of N mutually-duplicate rows with no prior
                -- decision has no edges yet, so all N*(N-1)/2 pairs survive
                -- while the matcher will persist N-1. The count is therefore an
                -- upper bound on the proposals a rematch produces, and the
                -- detail below says so rather than promising one each. It is
                -- not a false positive -- those pairs genuinely have no decision
                -- -- and the next doctor run, reading the now-persisted edges,
                -- reports the settled number.
                --
                -- Both clauses are component-grain, not
                -- node-grain: two endpoints carrying *unrelated* decisions in
                -- disjoint components are still a live candidate the matcher
                -- would evaluate, and suppressing those hides exactly the
                -- unproposed pair this check exists to find.
                --
                -- 1. find(a) == find(b) -- the redundant edge inside one
                --    component, already spoken for by the pairing that won.
                -- 2. sources_a & sources_b -- the cardinality guard. Two rows
                --    of one import file are distinct transactions, so an edge
                --    joining their components is refused. Omitting this warns
                --    about a pair no refresh can ever clear, since the remedy
                --    this check recommends is the very pass that re-drops it.
                --    Origin compares NULL-equal because the Python intersects
                --    SourceKey *tuples*, and (type, None, file) equals itself
                --    where SQL '=' reads unknown. V003 leaves legacy OFX rows'
                --    source_origin NULL, so plain '=' would diverge -- today
                --    unobservably, because app.match_decisions demands a
                --    non-NULL origin and so keeps every such row a component
                --    of one. That is another table's constraint, not this
                --    query's, which is why the mirror is written out here.
                SELECT r.account_id, COUNT(*) AS pairs
                FROM live_candidates AS r
                WHERE r.comp_a <> r.comp_b
                  AND NOT EXISTS (
                    SELECT 1
                    FROM component_sources AS sa
                    JOIN component_sources AS sb
                      ON sb.acct = sa.acct
                     AND sb.s_type = sa.s_type
                     AND sb.s_origin IS NOT DISTINCT FROM sa.s_origin
                     AND sb.s_file = sa.s_file
                    WHERE sa.acct = r.account_id
                      AND sa.comp = r.comp_a
                      AND sb.comp = r.comp_b
                )
                GROUP BY r.account_id
                ORDER BY r.account_id
                """,  # TableRef constants, parameterized values
                [settings.matching.date_window_days],
            ).fetchall()
        except Exception as e:  # prep views absent before first transform
            if isinstance(e, duckdb.CatalogException):
                return _not_built(name, "matcher input")
            # DEPRECATED: doctor-skip-on-any-exception
            # `detail` is returned verbatim by doctor and system_status over
            # both surfaces, and this query joins on amounts, dates, and
            # descriptions — so a conversion failure can carry a user's row in
            # its message. Same split as `refresh._step_error`: the frame chain
            # to the local log, a fixed string on the wire. The frame chain
            # rather than the message for the reason `exception_origin`
            # documents — a traceback's last line *is* the message, and
            # AGENTS.md's no-financial-data rule has no local-log carve-out.
            logger.error(
                f"{name} skipped — matcher input unavailable at "
                f"{exception_origin(e.__cause__ or e)}"
            )
            return InvariantResult(
                name=name,
                status="skipped",
                detail="matcher input unavailable — the cause is in the local log",
                affected_ids=[],
            )
        if rows:
            total = sum(int(pairs) for _, pairs in rows)
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"up to {total} cross-source transaction pair(s) across "
                    f"{len(rows)} account(s) match on amount and date but have "
                    "never been considered by the matcher — neither side "
                    "carries a match decision. This is what an accepted "
                    "account link leaves behind when nothing re-runs matching "
                    "afterwards: the rows became comparable, but no pass ever "
                    "looked. The figure is an upper bound — three mutually "
                    "duplicate rows count as three pairs here and become two "
                    "proposals, because the matcher links them into one "
                    "component as it goes. Run `moneybin refresh --step match "
                    "--step transform` to propose them, then "
                    "`moneybin review list --type matches` to decide. Note that "
                    "`doctor`'s dedup reconciliation cannot see this — its "
                    "staging counts balance whether or not a duplicate was "
                    "ever proposed"
                ),
                affected_ids=[
                    f"up to {pairs} unreviewed pair{'' if pairs == 1 else 's'}"
                    for _, pairs in rows
                ],
                account_ids=_publishable_account_ids(
                    account_id for account_id, _ in rows
                ),
            )
        return _passed(name)

    def _run_currency_integrity(self) -> InvariantResult:
        """Report unknown-currency rows, then merely-mixed currency.

        multi-currency.md Requirement 6. Reports segment per ``currency_code``
        rather than blending (Requirement 5), so neither condition corrupts a
        figure — but both change what the user can be shown, and only one of
        them is fixable:

        - **fail** — a row or account whose currency is ``NULL``. Its amount has
          no unit, so it can never join a total. Ordinarily the user assigns one
          with ``accounts set --currency``, but an unknown-currency account is
          checked against ``duplicate_account_overlap`` first — assigning a
          currency to a duplicate would admit its rows into every total
          (GH #410), so an overlapping or unconfirmed pair sequences account
          identity resolution ahead of the currency fix instead. A pair the
          user already declared genuinely distinct via rejecting its account link is excluded from that gate — see
          ``_query_distinctness_decided_pairs``, which also excludes a
          rejection that is merely a merge's stale-sibling auto-reject rather
          than an actual distinctness declaration, and a rejection a later
          ``pending``/``accepted`` decision on the same pair has superseded —
          so the currency advice is not withheld forever for accounts that
          really are two different ones. A pair where either account is
          merged-away — the provisional side of an accepted, non-reversed
          decision that has not yet reached ``core.*`` (a refresh/transform
          that failed between accept and apply — see
          ``_query_merged_away_accounts``) — is named separately and pointed
          at ``moneybin transform apply`` rather than ``accounts links run``, which
          ``AccountResolver.knows_account_id`` would refuse for either
          argument named in the pair, not only the account's own accepted
          decision.
        - **warn** — two or more known currencies and nothing unknown. Legal,
          but every cross-currency total is withheld until conversion ships
          (M1K.2), which is worth saying out loud rather than leaving the user
          to wonder why net worth reads as segments.
        """
        name = "currency_integrity"
        # (table, id column) — the grains that carry a monetary amount. Balances
        # is a view over the others and has no stable row id, so it contributes
        # to the counts without naming ids.
        try:
            unknown_transactions = [
                str(row[0])
                for row in self._db.execute(
                    f"""
                    SELECT transaction_id
                    FROM {FCT_TRANSACTIONS.full_name}
                    WHERE currency_code IS NULL
                    ORDER BY transaction_id
                    LIMIT 100
                    """  # TableRef constant, not user input
                ).fetchall()
            ]
            unknown_accounts = [
                str(row[0])
                for row in self._db.execute(
                    f"""
                    SELECT account_id
                    FROM {DIM_ACCOUNTS.full_name}
                    WHERE currency_code IS NULL
                    ORDER BY account_id
                    LIMIT 100
                    """  # TableRef constant, not user input
                ).fetchall()
            ]
            currencies = [
                str(row[0])
                for row in self._db.execute(
                    f"""
                    SELECT DISTINCT currency_code FROM (
                        SELECT currency_code FROM {FCT_TRANSACTIONS.full_name}
                        UNION ALL
                        SELECT currency_code FROM {DIM_ACCOUNTS.full_name}
                        UNION ALL
                        SELECT currency_code FROM {FCT_BALANCES.full_name}
                    )
                    WHERE currency_code IS NOT NULL
                    ORDER BY currency_code
                    """  # TableRef constants, not user input
                ).fetchall()
            ]
            unknown_balances = self._scalar_int(
                f"""
                SELECT COUNT(*) FROM {FCT_BALANCES.full_name}
                WHERE currency_code IS NULL
                """  # TableRef constant, not user input
            )
            # Counted separately from the id lists above, which are capped at
            # 100 so the envelope stays bounded. Deriving the count from
            # len(ids) would saturate at 100 and hide the real backlog — the
            # user would fix rows and see the same number every run.
            unknown_transaction_count = self._scalar_int(
                f"""
                SELECT COUNT(*) FROM {FCT_TRANSACTIONS.full_name}
                WHERE currency_code IS NULL
                """  # TableRef constant, not user input
            )
            unknown_account_count = self._scalar_int(
                f"""
                SELECT COUNT(*) FROM {DIM_ACCOUNTS.full_name}
                WHERE currency_code IS NULL
                """  # TableRef constant, not user input
            )
        except Exception as e:  # degrade gracefully; surface cause at DEBUG
            # DEPRECATED: doctor-skip-on-any-exception
            logger.debug(
                f"currency_integrity skipped: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}"
            )
            if isinstance(e, duckdb.CatalogException):
                return _not_built(name, "core layer")
            return InvariantResult(
                name=name,
                status="skipped",
                detail="core layer not available; run transform first",
                affected_ids=[],
            )

        PROFILE_CURRENCIES.set(len(currencies))
        UNKNOWN_CURRENCY_ROWS.labels(grain="accounts").set(unknown_account_count)
        UNKNOWN_CURRENCY_ROWS.labels(grain="transactions").set(
            unknown_transaction_count
        )
        UNKNOWN_CURRENCY_ROWS.labels(grain="balances").set(unknown_balances)

        # Guarded independently from the block above: an install whose core
        # layer predates the rate spine or the net-worth rung must not turn
        # this whole check "skipped" over two gauges it never had. A tripped
        # guard leaves the gauge's last reading in place rather than zeroing
        # it — the same behavior PROFILE_CURRENCIES gets from the outer
        # try/except above, so a scrape during a transient failure reads as
        # stale, not as a false "currently zero".
        try:
            spine_rows = self._scalar_int(
                f"SELECT COUNT(*) FROM {FCT_EXCHANGE_RATES_DAILY.full_name}"
            )  # TableRef constant, not user input
        except Exception as e:  # degrade gracefully; see comment above
            logger.debug(
                f"fx_rate_spine_rows skipped: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}"
            )
        else:
            FX_RATE_SPINE_ROWS.set(spine_rows)

        try:
            unpriced_dates = self._scalar_int(
                f"""
                SELECT COUNT(DISTINCT balance_date)
                FROM {REPORTS_NET_WORTH.full_name}
                WHERE unpriced_currency_count > 0
                """  # TableRef constant, not user input
            )
        except Exception as e:  # degrade gracefully; see comment above
            logger.debug(
                f"net_worth_unpriced_dates skipped: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}"
            )
        else:
            NET_WORTH_UNPRICED_DATES.set(unpriced_dates)

        unknown_total = (
            unknown_transaction_count + unknown_account_count + unknown_balances
        )
        if unknown_total:
            parts: list[str] = []
            if unknown_account_count:
                parts.append(f"{unknown_account_count} account(s)")
            if unknown_transaction_count:
                parts.append(f"{unknown_transaction_count} transaction(s)")
            if unknown_balances:
                parts.append(f"{unknown_balances} balance observation(s)")
            # An unknown-currency account can be a duplicate of one already in
            # core — its unknown currency is the only reason its rows are
            # excluded from every total today, so telling the user to just
            # assign it a currency (below) would admit them. Reuse
            # duplicate_account_overlap's own detection rather than a second
            # notion of "duplicate" (GH #410).
            overlapping_unknown_accounts: list[str] = []
            overlap_pairs: list[tuple[str, str, float]] = []
            # A pair already covered by an accepted, non-reversed decision
            # cannot be sent through `accounts links run` — `propose_pair`
            # refuses to re-propose a pair a decision already covers — so it
            # is split from `review_pairs` and answered with `moneybin
            # transform` instead of the identity-resolution advice.
            transform_ready_pairs: list[tuple[str, str, float]] = []
            # A third dead end, distinct from both — see _query_pending_decision_pairs.
            pending_pairs: list[tuple[str, str, float]] = []
            review_pairs: list[tuple[str, str, float]] = []
            # A pair where NEITHER side holds an accepted `source_native` link
            # is a second dead end for `accounts links run`, distinct from
            # merged-away: `propose_pair` refuses outright ("neither account
            # holds an accepted source_native link"). Reachable via two
            # distinct doors that leave the same "raw rows, no link" state: (1)
            # `SyncService.pull`'s swallowed exception around
            # `_resolve_accounts`, and (2) `ImportService._import_ofx`'s own
            # account-resolve step, which runs in a separate try/except AFTER
            # the raw rows already committed via `ingest_dataframe` — a
            # mid-loop resolver failure there marks the import failed but
            # does not roll back what already loaded. Split
            # out and given different advice, following `AccountLinksService.
            # run()`'s own backfill sweep, which already skips proposing a
            # pair unless at least one side is mergeable rather than writing a
            # proposal that would dead-end at merge.
            no_link_pairs: list[tuple[str, str, float]] = []
            no_link_source_types: set[str] = set()
            overlap_probe_failed = False
            if unknown_account_count:
                try:
                    pairs = self._query_duplicate_account_pairs()
                    pair_account_ids = sorted(
                        {a for a, _, _ in pairs} | {b for _, b, _ in pairs}
                    )
                    if pair_account_ids:
                        placeholders = ", ".join("?" for _ in pair_account_ids)
                        overlapping_unknown_accounts = [
                            str(row[0])
                            for row in self._db.execute(
                                f"""
                                SELECT account_id FROM {DIM_ACCOUNTS.full_name}
                                WHERE currency_code IS NULL
                                  AND account_id IN ({placeholders})
                                ORDER BY account_id
                                """,  # TableRef constant, parameterized values
                                pair_account_ids,
                            ).fetchall()
                        ]
                        overlap_pairs = [
                            (a, b, ratio)
                            for a, b, ratio in pairs
                            if a in overlapping_unknown_accounts
                            or b in overlapping_unknown_accounts
                        ]
                        # A user who followed this check's own guidance and ran
                        # rejected the account link declared the pair
                        # genuinely distinct — admitting those rows into every
                        # total is then the CORRECT outcome, not a convenience
                        # override, so honor it here rather than re-detecting
                        # the same "overlap" on every later run.
                        if overlap_pairs:
                            distinctness_pairs = self._query_distinctness_decided_pairs(
                                {a for a, _, _ in overlap_pairs}
                                | {b for _, b, _ in overlap_pairs}
                            )
                            if distinctness_pairs:
                                overlap_pairs = [
                                    (a, b, ratio)
                                    for a, b, ratio in overlap_pairs
                                    if (a, b) not in distinctness_pairs
                                ]
                                overlapping_unknown_accounts = sorted({
                                    account_id
                                    for a, b, _ in overlap_pairs
                                    for account_id in (a, b)
                                    if account_id in overlapping_unknown_accounts
                                })
                        if overlap_pairs:
                            merged_away_accounts = self._query_merged_away_accounts(
                                {a for a, _, _ in overlap_pairs}
                                | {b for _, b, _ in overlap_pairs}
                            )
                            # Per account, not per pair: a merged-away account
                            # breaks `accounts links run` for EVERY pair it is
                            # in, not only the one naming its own accepted
                            # decision (see _query_merged_away_accounts).
                            transform_ready_pairs = [
                                pair
                                for pair in overlap_pairs
                                if pair[0] in merged_away_accounts
                                or pair[1] in merged_away_accounts
                            ]
                            not_merged_away = [
                                pair
                                for pair in overlap_pairs
                                if pair[0] not in merged_away_accounts
                                and pair[1] not in merged_away_accounts
                            ]
                            # Per pair, not per account (see _query_pending_decision_pairs).
                            pending_decision_pairs = self._query_pending_decision_pairs(
                                {a for a, _, _ in not_merged_away}
                                | {b for _, b, _ in not_merged_away}
                            )
                            pending_pairs: list[tuple[str, str, float]] = []
                            not_pending: list[tuple[str, str, float]] = []
                            for pair in not_merged_away:
                                oriented = (
                                    min(pair[0], pair[1]),
                                    max(pair[0], pair[1]),
                                )
                                target: list[tuple[str, str, float]] = (
                                    pending_pairs
                                    if oriented in pending_decision_pairs
                                    else not_pending
                                )
                                target.append(pair)
                            mergeable_accounts = self._query_mergeable_accounts(
                                {a for a, _, _ in not_pending}
                                | {b for _, b, _ in not_pending}
                            )
                            review_pairs = [
                                pair
                                for pair in not_pending
                                if pair[0] in mergeable_accounts
                                or pair[1] in mergeable_accounts
                            ]
                            no_link_pairs = [
                                pair
                                for pair in not_pending
                                if pair[0] not in mergeable_accounts
                                and pair[1] not in mergeable_accounts
                            ]
                            no_link_source_types = self._query_account_source_types(
                                {a for a, _, _ in no_link_pairs}
                                | {b for _, b, _ in no_link_pairs}
                            )
                except Exception as e:
                    # DIM_ACCOUNTS and FCT_TRANSACTIONS were already queried
                    # successfully above, so this is NOT the core-views-absent
                    # case the outer try guards — it is a failure inside the
                    # shared overlap query, the follow-up unknown-currency
                    # lookup, the distinctness-relief query, or the
                    # awaiting-transform query. Fail closed
                    # rather than falling through to the unqualified "just
                    # assign a currency" advice below: an unresolved overlap
                    # check must never read as a clean one (that silent
                    # fallthrough is the GH #410 regression). Every query in
                    # this block must share one isolation boundary — splitting
                    # it after the fact is how the distinctness query shipped
                    # unwrapped in the first place.
                    #
                    # Broad on purpose, matching _run_duplicate_account_overlap's
                    # catch on the identical call: two callers of one method must
                    # not disagree about what its failure means. Breadth is also
                    # what keeps the blast radius here local — run_all invokes
                    # every invariant bare, so anything escaping this frame costs
                    # the user the whole doctor report rather than this one row,
                    # and the queries above reach get_settings(), whose failure
                    # is not a duckdb.Error. Catching narrowly would buy no
                    # safety the fail-closed branch below does not already
                    # provide, and would spend the report to do it.
                    logger.debug(
                        "currency_integrity overlap probe failed: "
                        f"{type(e).__name__} at "
                        f"{exception_origin(e.__cause__ or e)}"
                    )
                    overlap_probe_failed = True
                    overlapping_unknown_accounts = []
                    overlap_pairs = []
                    transform_ready_pairs = []
                    pending_pairs = []
                    review_pairs = []
                    no_link_pairs = []
                    no_link_source_types = set()
            if overlap_probe_failed:
                # No _currency_assignment_closing(no_link_pairs=...) call: the
                # probe itself crashed, so there is no pair population to
                # partition into buckets — only its converged clearance
                # sentence applies (_ASSIGN_ONCE_CLEAR).
                return InvariantResult(
                    name=name,
                    status="fail",
                    detail=(
                        f"{', '.join(parts)} have an unknown currency, and "
                        "the duplicate-account overlap check that would "
                        "confirm whether any of them mirror an existing "
                        "account could not run. Do not assign a currency "
                        "yet — an account with an unchecked duplicate risk "
                        "is exactly the case whose rows a currency "
                        "assignment would admit into every total. Run "
                        "`moneybin accounts links run` to check for a "
                        "duplicate manually — its no-argument sweep matches "
                        "institution/last-four/name, not the transaction "
                        "overlap this check measures, so a clean sweep does "
                        "not by itself clear this."
                        f"{_ASSIGN_ONCE_CLEAR}"
                    ),
                    affected_ids=[
                        *(
                            f"transaction:{transaction_id}"
                            for transaction_id in unknown_transactions
                        ),
                    ],
                    account_ids=_publishable_account_ids(unknown_accounts),
                )
            if overlapping_unknown_accounts and review_pairs:
                # Capped like transform_model_presence's missing[:5] above: an
                # unbounded pair count must not make this message unbounded.
                # Oriented unknown-currency-first (see _orient_overlap_pair)
                # so the fallback command below absorbs the likely duplicate
                # into the established account in the common case, rather
                # than the query's alphabetical (LEAST, GREATEST) order,
                # which has no relationship to which side is trustworthy.
                oriented_review_pairs = [
                    (*_orient_overlap_pair(a, b, overlapping_unknown_accounts), ratio)
                    for a, b, ratio in review_pairs
                ]
                shown_pairs, pair_descriptions, overflow_note = (
                    _capped_pair_descriptions(oriented_review_pairs)
                )
                # The placeholders keep the positions meaningful when both
                # ids are altered; they reuse the label vocabulary the opening
                # clause already establishes for this pair.
                #
                # Every pair here has at least one mergeable side — not
                # because that is inherent, but because the review_pairs
                # partition above already filtered out the pairs where it
                # isn't (see _query_mergeable_accounts and
                # _orient_overlap_pair's docstring for why a filter is needed
                # at all).
                fallback_commands = "; ".join(
                    "`moneybin accounts links run "
                    f"{_command_account_id(absorbed, '<unknown-currency-account>')} "
                    f"{_command_account_id(survivor, '<other-account>')}`"
                    for absorbed, survivor, _ in shown_pairs
                )
                masked_note = _altered_id_note(
                    (
                        account_id
                        for absorbed, survivor, _ in shown_pairs
                        for account_id in (absorbed, survivor)
                    ),
                    commands_use_placeholders=True,
                )
                # transform_ready_pairs can be non-empty here too (a mix of
                # decided and undecided pairs) — named separately rather than
                # folded into fallback_commands, which only ever names pairs
                # `accounts links run` can still act on.
                transform_note = (
                    f" Separately, {len(transform_ready_pairs)} pair(s) "
                    "already have an accepted decision awaiting `moneybin "
                    "transform apply` — that may resolve those without "
                    "further review."
                    if transform_ready_pairs
                    else ""
                )
                closing = _currency_assignment_closing(
                    no_link_pairs=no_link_pairs,
                    no_link_source_types=no_link_source_types,
                    pending_pairs=pending_pairs,
                )
                return InvariantResult(
                    name=name,
                    status="fail",
                    detail=(
                        f"{', '.join(parts)} have an unknown currency, and "
                        f"{len(overlapping_unknown_accounts)} of those "
                        "account(s) mirror an existing account's transactions "
                        "at the same institution, each pair shown as "
                        # Not "unknown:known" — when both sides of a pair lack
                        # a currency (a realistic profile: two never-assigned
                        # duplicate imports), the second id is unknown-currency
                        # too, and _orient_overlap_pair's own docstring keeps
                        # the incoming order as-is for that case since there is
                        # no correct side to name first. "other-account" is
                        # true in every case; only the first id is guaranteed
                        # unknown-currency (see _orient_overlap_pair).
                        f"unknown-currency-account:other-account "
                        f"({pair_descriptions}{overflow_note}) — most likely "
                        "one account imported twice. The unknown currency is "
                        "the only thing holding those duplicate rows out of "
                        "every total, so resolve account identity FIRST: run "
                        "`moneybin accounts links run`, then decide with "
                        "`moneybin review decide <decision_id> accept --into "
                        "<account> --type account-links` (or `reject` if they are "
                        "genuinely distinct). Identity resolution matches on "
                        "institution+last-four and name similarity, not the "
                        "transaction overlap this check measures, so any "
                        "pair may raise no proposal at all — if so, name it "
                        "yourself, unknown-currency id first. That absorbs the "
                        "duplicate rather than the account already carrying a "
                        "currency whenever both hold an accepted source-native "
                        "link, and reverses when only the established one does, "
                        f"so read the preview either way: {fallback_commands}, "
                        "each queuing the same reviewable proposal from its "
                        "own ids. The order named here is a best-effort hint, "
                        "not a guarantee — the merge preview shown by "
                        "`moneybin review decide` names the actual absorbed and "
                        "surviving accounts, and that is what to check before "
                        f"confirming.{transform_note}{masked_note}{closing}"
                    ),
                    affected_ids=[
                        *(
                            f"transaction:{transaction_id}"
                            for transaction_id in unknown_transactions
                        ),
                    ],
                    account_ids=_publishable_account_ids(unknown_accounts),
                )
            if overlapping_unknown_accounts and transform_ready_pairs:
                # Every remaining pair touches a merged-away account — see
                # _query_merged_away_accounts for why `accounts links run`
                # would be a dead end for it.
                shown, pair_descriptions, overflow_note = _capped_pair_descriptions(
                    transform_ready_pairs
                )
                # pair_descriptions above can show an altered id here too,
                # and this branch used to leave it unexplained — the sibling
                # review-pairs branch carried the note alone.
                masked_note = _altered_id_note(
                    (account_id for a, b, _ in shown for account_id in (a, b)),
                    commands_use_placeholders=False,
                )
                closing = _currency_assignment_closing(
                    no_link_pairs=no_link_pairs,
                    no_link_source_types=no_link_source_types,
                    pending_pairs=pending_pairs,
                )
                return InvariantResult(
                    name=name,
                    status="fail",
                    detail=(
                        f"{', '.join(parts)} have an unknown currency, and "
                        f"{len(transform_ready_pairs)} pair(s) already have "
                        "an accepted account-link "
                        f"decision ({pair_descriptions}{overflow_note}) "
                        "that has not reached `core.*` yet — the merge is "
                        "recorded, but a refresh/transform did not "
                        "complete after it, so the transactions still "
                        "show as two accounts. Run `moneybin transform apply` "
                        "to apply it (`moneybin accounts links run` would "
                        f"refuse — a decision already covers this pair).{masked_note}"
                        f"{closing}"
                    ),
                    affected_ids=[
                        *(
                            f"transaction:{transaction_id}"
                            for transaction_id in unknown_transactions
                        ),
                    ],
                    account_ids=_publishable_account_ids(unknown_accounts),
                )
            if overlapping_unknown_accounts and pending_pairs:
                # review_pairs and transform_ready_pairs are empty here (see _query_pending_decision_pairs).
                shown, pair_descriptions, overflow_note = _capped_pair_descriptions(
                    pending_pairs
                )
                masked_note = _altered_id_note(
                    (account_id for a, b, _ in shown for account_id in (a, b)),
                    commands_use_placeholders=False,
                )
                closing = _currency_assignment_closing(
                    no_link_pairs=no_link_pairs,
                    no_link_source_types=no_link_source_types,
                )
                return InvariantResult(
                    name=name,
                    status="fail",
                    detail=(
                        f"{', '.join(parts)} have an unknown currency, and "
                        f"{len(pending_pairs)} pair(s) already have a "
                        "pending account-link decision "
                        f"({pair_descriptions}{overflow_note})"
                        f"{_PENDING_DECISION_ROUTING}{masked_note}"
                        f"{closing}"
                    ),
                    affected_ids=[
                        *(
                            f"transaction:{transaction_id}"
                            for transaction_id in unknown_transactions
                        ),
                    ],
                    account_ids=_publishable_account_ids(unknown_accounts),
                )
            if overlapping_unknown_accounts and no_link_pairs:
                # review_pairs, transform_ready_pairs, and pending_pairs are
                # all empty here — every overlap this account has is with an
                # account that never completed identity resolution at all
                # (see _query_mergeable_accounts). No `accounts links run`
                # command is publishable for any of them.
                shown, pair_descriptions, overflow_note = _capped_pair_descriptions(
                    no_link_pairs
                )
                masked_note = _altered_id_note(
                    (account_id for a, b, _ in shown for account_id in (a, b)),
                    commands_use_placeholders=False,
                )
                return InvariantResult(
                    name=name,
                    status="fail",
                    detail=(
                        f"{', '.join(parts)} have an unknown currency, and "
                        f"{len(overlapping_unknown_accounts)} of those "
                        "account(s) mirror an existing account's transactions "
                        "at the same institution, but neither account in "
                        f"({pair_descriptions}{overflow_note}) holds a "
                        "completed identity link, so `accounts links run` "
                        "would refuse either order. Do not assign a currency "
                        "yet, for the same reason as always: an unchecked "
                        "duplicate risk is exactly the case a currency "
                        "assignment would admit into every total. A resolver "
                        "failure after the raw rows already loaded is the "
                        f"current cause. {_no_link_recovery_instruction(no_link_source_types)} "
                        f"Then re-run `moneybin system doctor`.{masked_note}"
                    ),
                    affected_ids=[
                        *(
                            f"transaction:{transaction_id}"
                            for transaction_id in unknown_transactions
                        ),
                    ],
                    account_ids=_publishable_account_ids(unknown_accounts),
                )
            return InvariantResult(
                name=name,
                status="fail",
                detail=(
                    f"{', '.join(parts)} have an unknown currency. Their amounts "
                    "are segmented out of every total until you assign one — "
                    "run `moneybin accounts set <account> --currency <ISO 4217>`, "
                    "then the rebuild it names, `moneybin refresh --step "
                    "transform`: the setting is app state, and core.* only picks "
                    "it up on the next transform, so this check keeps failing "
                    "until you re-run one. "
                    "MoneyBin never guesses a currency, because a wrong guess "
                    "would silently blend into a figure nothing could flag."
                ),
                # Prefixed by grain, matching orphan_app_state's note:/tag:
                # convention: the two id kinds need different fixes, and a
                # recipe reading a bare mixed list cannot tell which is which
                # without re-querying.
                affected_ids=[
                    *(
                        f"transaction:{transaction_id}"
                        for transaction_id in unknown_transactions
                    ),
                ],
                account_ids=_publishable_account_ids(unknown_accounts),
            )
        if len(currencies) > 1:
            # A home currency already set doesn't mean this warning is wrong —
            # the five aggregating reports still sub-total regardless — but it
            # does mean two of this detail's claims are: telling the user to
            # set what is already set, and asserting every combined figure is
            # withheld when the five converting reports (the three net-worth
            # reports, large-transactions, balance-drift) already produce one whenever
            # their rates are on disk. Read the setting rather than guessing.
            home_currency = (
                ProfileSettingsService(self._db).get_settings().home_currency
            )
            if home_currency is None:
                remedy = (
                    "Reports sub-total each currency separately and withhold "
                    "any combined figure. A transaction denominated "
                    "differently from its account is also left out of that "
                    "account's carried daily balance — it cannot be added "
                    "without a rate — and shows up as the account's "
                    "reconciliation drift in `moneybin reports balance-drift`. "
                    "To read the converting reports in one currency, set a "
                    "home currency with `moneybin profile set home_currency "
                    "<ISO>` and run `moneybin refresh` to gather rates — for "
                    "a pair the provider does not publish, `moneybin fx set "
                    "<from> <to> <date> <rate>` is the only way to fill it. "
                    "A supported pair can still leave one date unfilled — an "
                    "ECB holiday, or an interior gap the coverage check "
                    "cannot see — in which case `fx set` for that exact date, "
                    "or asking a report for a date the provider did publish, "
                    "is the fix."
                )
            else:
                remedy = (
                    f"The five reports that aggregate per currency still "
                    f"sub-total separately; the three net-worth reports, "
                    f"`large-transactions`, and `balance-drift` price into "
                    f"{home_currency} whenever "
                    "every rate they need is on disk. A transaction "
                    "denominated differently from its account is also left "
                    "out of that account's carried daily balance — it cannot "
                    "be added without a rate — and shows up as the account's "
                    "reconciliation drift in `moneybin reports balance-drift`. "
                    "`moneybin refresh` gathers a missing rate; for a pair "
                    "the provider does not publish, `moneybin fx set <from> "
                    "<to> <date> <rate>` is the only way to fill it. A "
                    "supported pair can still leave one date unfilled — an "
                    "ECB holiday, or an interior gap the coverage check "
                    "cannot see — in which case `fx set` for that exact "
                    "date, or asking a report for a date the provider did "
                    "publish, is the fix."
                )
            return InvariantResult(
                name=name,
                status="warn",
                detail=(
                    f"This profile holds {len(currencies)} currencies "
                    f"({', '.join(currencies)}). {remedy}"
                ),
                affected_ids=[],
            )
        return _passed(name)

    def _run_categorization_coverage(self) -> InvariantResult:
        """Warn (not fail) when <50% of the transactions needing a category have one.

        Delegates the counting so this check and ``categorize stats`` cannot
        report different coverage for the same database: one query, scoped to
        ``core.fct_transactions.is_categorizable``, so the percentage describes
        work ``moneybin review`` will actually offer.
        """
        try:
            coverage = CategorizationService(self._db).queries.coverage()
        except Exception as e:  # core schema may not exist before first transform
            if isinstance(e, duckdb.CatalogException):
                return _not_built("categorization_coverage", "fct_transactions")
            # DEPRECATED: doctor-skip-on-any-exception
            return InvariantResult(
                name="categorization_coverage",
                status="skipped",
                # Coverage reads only fct_transactions now; this also lands here
                # when the fact predates is_categorizable (not yet refreshed).
                detail="fct_transactions not available or not yet refreshed",
                affected_ids=[],
            )
        if coverage.categorizable == 0:
            return InvariantResult(
                name="categorization_coverage",
                status="pass",
                detail=None,
                affected_ids=[],
            )
        # Use unrounded ratio for the threshold so values like 49.6% categorized
        # correctly trigger the warning instead of rounding up to 50 and passing.
        pct_categorized = coverage.categorized / coverage.categorizable * 100
        if pct_categorized < 50:
            pct_uncategorized = round(
                coverage.uncategorized / coverage.categorizable * 100
            )
            return InvariantResult(
                name="categorization_coverage",
                status="warn",
                detail=(
                    f"{pct_uncategorized}% of the transactions needing a "
                    "category are uncategorized"
                ),
                affected_ids=[],
            )
        return InvariantResult(
            name="categorization_coverage",
            status="pass",
            detail=None,
            affected_ids=[],
        )
