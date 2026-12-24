"""Explicit, bounded terminal decisions over the shipped review queues."""

from __future__ import annotations

from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

import typer

from moneybin import error_codes
from moneybin.cli.output import emit_human_result
from moneybin.cli.prompts import Choice, choose_required
from moneybin.cli.render import build_summary, compose_human_result, format_money
from moneybin.cli.utils import format_cli_attention, handle_cli_errors
from moneybin.database import get_database
from moneybin.errors import UserError

if TYPE_CHECKING:
    from moneybin.cli.terminal import TerminalPolicy
    from moneybin.database import Database
    from moneybin.services.account_name_reviews_service import PendingAccountName

_QUEUES = (
    "matches",
    "categorize",
    "account-links",
    "merchant-links",
    "security-links",
    "account-names",
)
_CHOICES = (Choice("accept", "Accept"), Choice("reject", "Reject"))
# What accepting and rejecting mean where the plain words would mislead.
_QUEUE_CHOICES = {
    "account-links": (
        Choice("accept", "Accept"),
        Choice("reject", "Keep standalone (reject all candidates)"),
    ),
    "merchant-links": (
        Choice("accept", "Accept"),
        Choice("reject", "New merchant (reject all candidates)"),
    ),
    "account-names": (
        Choice("keep", "Keep this name"),
        Choice("rename", "Give another name"),
    ),
}


@dataclass(frozen=True)
class ReviewCandidate:
    """An explicitly selectable decision and its own identity target."""

    decision_id: str
    target_id: str
    label: str


class SavedDecisionError(Exception):
    """A decision committed but its required follow-up failed."""

    def __init__(self, error: UserError | None = None) -> None:
        """Retain the original recovery error for the session handler."""
        super().__init__()
        self.error = error


@dataclass(frozen=True)
class ReviewItem:
    """A displayed decision and the evidence its authorization covers."""

    queue: str
    item_id: str
    evidence: tuple[tuple[str, str | int], ...]
    candidates: tuple[ReviewCandidate, ...] = ()
    transaction_id: str | None = None
    account_name: str | None = None


def account_name_facts(
    account: PendingAccountName,
) -> tuple[tuple[str, str | int], ...]:
    """What tells its owner which account this is."""
    return (
        ("Current name", account.account_name),
        ("Institution", account.institution_name or "-"),
        ("Subtype", account.account_subtype or "-"),
        ("Ending", account.last_four or "-"),
        ("Dates", account.date_range or "-"),
        ("Transactions", account.transaction_count),
    )


def load_items(
    type_: str,
    limit: int | None = None,
    *,
    transaction_id: str | None = None,
    match_id: str | None = None,
    decision_id: str | None = None,
    db: Database | None = None,
) -> list[ReviewItem]:
    """Read pending decisions without creating categorization attempts."""
    from moneybin.services.account_links_service import AccountLinksService
    from moneybin.services.account_name_reviews_service import AccountNameReviewsService
    from moneybin.services.categorization import CategorizationService
    from moneybin.services.matching_service import MatchingService
    from moneybin.services.merchant_links_service import MerchantLinksService
    from moneybin.services.security_links_service import SecurityLinksService

    items: list[ReviewItem] = []
    queues = _QUEUES if type_ == "all" else (type_,)
    connection = nullcontext(db) if db is not None else get_database(read_only=True)
    with connection as db:
        for queue in queues:
            remaining = None if limit is None else limit - len(items)
            if remaining == 0:
                break
            pending: list[ReviewItem] = []
            if queue == "matches":
                match_service = MatchingService(db)
                for row in match_service.get_pending(
                    limit=remaining, match_id=match_id
                ):
                    evidence = [
                        (key.replace("_", " "), str(value))
                        for key, value in sorted(row.items())
                    ]
                    for side in ("a", "b"):
                        account_id = row.get("account_id_b") if side == "b" else None
                        observation = match_service.get_source_observation(
                            source_type=str(row[f"source_type_{side}"]),
                            source_transaction_id=str(
                                row[f"source_transaction_id_{side}"]
                            ),
                            account_id=str(account_id or row["account_id"]),
                        )
                        if observation is None:
                            break
                        evidence.extend(
                            (
                                f"Transaction {side.upper()} {key.replace('_', ' ')}",
                                format_money(value, "flow", minus="-")
                                if key == "amount"
                                else str(value or "-"),
                            )
                            for key, value in observation.items()
                        )
                    else:
                        pending.append(
                            ReviewItem(queue, str(row["match_id"]), tuple(evidence))
                        )
            elif queue == "categorize":
                svc = CategorizationService(db)
                rows = (
                    svc.list_pending_review_transactions(
                        limit=remaining, transaction_id=transaction_id
                    )
                    or []
                )
                for row in rows:
                    pending.append(
                        ReviewItem(
                            queue,
                            str(row["decision_id"]),
                            tuple(
                                (
                                    key.replace("_", " "),
                                    format_money(value, "flow")
                                    if key == "amount"
                                    else str(value),
                                )
                                for key, value in sorted(row.items())
                                if key
                                not in {"age_days", "priority_score", "decision_id"}
                            ),
                            transaction_id=str(row["transaction_id"]),
                        )
                    )
            elif queue == "account-links":
                from moneybin.cli.commands.accounts.links import overlap_cell

                for group in AccountLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    candidates = sorted(group.candidates, key=lambda c: c.decision_id)
                    pending.append(
                        ReviewItem(
                            queue,
                            group.provisional_account_id,
                            (
                                (
                                    "Provisional account",
                                    group.provisional_account_name or "Unnamed account",
                                ),
                                ("Transactions affected", group.transactions),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_account_name} [{c.candidate_account_id}]; {c.signal}; {overlap_cell(c.overlap)}",
                                    )
                                    for c in candidates
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_account_id,
                                    c.candidate_account_name,
                                )
                                for c in candidates
                            ),
                        )
                    )
            elif queue == "merchant-links":
                for merchant_group in MerchantLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    merchants = sorted(
                        merchant_group.candidates, key=lambda c: c.decision_id
                    )
                    pending.append(
                        ReviewItem(
                            queue,
                            f"{merchant_group.source_type}:{merchant_group.ref_value}",
                            (
                                ("Provider entity", merchant_group.ref_value),
                                (
                                    "Provider merchant",
                                    merchant_group.provider_merchant_name or "-",
                                ),
                                ("Source", merchant_group.source_type),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_canonical_name} [{c.candidate_merchant_id}]; confidence {c.confidence}",
                                    )
                                    for c in merchants
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_merchant_id,
                                    c.candidate_canonical_name,
                                )
                                for c in merchants
                            ),
                        )
                    )
            elif queue == "account-names":
                for account in AccountNameReviewsService(db).pending(limit=remaining):
                    pending.append(
                        ReviewItem(
                            queue,
                            account.account_id,
                            account_name_facts(account),
                            account_name=account.account_name,
                        )
                    )
            else:
                from moneybin.price_sources import FEED_KEY_REF_KINDS

                for security_group in SecurityLinksService(db).pending(
                    limit=remaining, decision_id=decision_id
                ):
                    securities = sorted(
                        security_group.candidates, key=lambda c: c.decision_id
                    )
                    pending.append(
                        ReviewItem(
                            queue,
                            f"{security_group.source_type}:{security_group.ref_kind}:{security_group.ref_value}",
                            (
                                ("Reference kind", security_group.ref_kind),
                                ("Provider reference", security_group.ref_value),
                                (
                                    "Provider ticker",
                                    security_group.provider_ticker or "-",
                                ),
                                ("Provider name", security_group.provider_name or "-"),
                                ("Source", security_group.source_type),
                                (
                                    "Accept effect",
                                    "Bind price-feed key; delete nothing"
                                    if security_group.ref_kind in FEED_KEY_REF_KINDS
                                    else "Merge: move references, tax lots, manual ledger rows and price marks; delete provisional security",
                                ),
                                *(
                                    (
                                        f"Candidate [{c.decision_id}]",
                                        f"{c.candidate_ticker or '-'} / {c.candidate_name or '-'} [{c.candidate_security_id}]; reason {c.match_reason or '-'}; confidence {c.confidence}",
                                    )
                                    for c in securities
                                ),
                            ),
                            candidates=tuple(
                                ReviewCandidate(
                                    c.decision_id,
                                    c.candidate_security_id,
                                    c.candidate_name
                                    or c.candidate_ticker
                                    or "Candidate",
                                )
                                for c in securities
                            ),
                        )
                    )
            if queue not in {"matches", "categorize"}:
                pending.sort(key=lambda item: item.item_id)
            items.extend(pending if remaining is None else pending[:remaining])
    return items


def _current_item(item: ReviewItem, *, db: Database | None = None) -> ReviewItem | None:
    """Revalidate the displayed decision or complete group, independent of rank."""
    if item.queue == "categorize" and item.transaction_id is not None:
        rows = load_items(item.queue, 1, transaction_id=item.transaction_id, db=db)
    elif item.queue == "matches":
        rows = load_items(item.queue, 1, match_id=item.item_id, db=db)
    elif item.candidates:
        rows = load_items(
            item.queue, 1, decision_id=item.candidates[0].decision_id, db=db
        )
    else:
        rows = load_items(item.queue, db=db)
    return next((row for row in rows if row.item_id == item.item_id), None)


def _show(
    pairs: Sequence[tuple[str, str | int]], title: str, policy: TerminalPolicy
) -> None:
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title)]),
        policy=policy,
        finite_read=False,
        receipt=True,
    )


def _count_unavailable_matches(type_: str) -> int:
    """Pending matches the session cannot offer because a source row is gone."""
    if type_ not in {"all", "matches"}:
        return 0
    from moneybin.services.matching_service import MatchingService

    with get_database(read_only=True) as db:
        return MatchingService(db).count_unavailable()


def run_review(type_: str, limit: int, policy: TerminalPolicy) -> None:
    """Count displayed items, including skips, and retain partial receipts."""
    shown = saved = skipped = stale = unavailable = 0
    outcome = "complete"
    try:
        with handle_cli_errors(cli_actor="review"):
            unavailable = _count_unavailable_matches(type_)
            selection = load_items(type_, limit)[:limit]
            for item in selection:
                shown += 1
                _show([("Decision", item.item_id), *item.evidence], item.queue, policy)
                action = choose_required(
                    None,
                    choices=(
                        *_QUEUE_CHOICES.get(item.queue, _CHOICES),
                        Choice("skip", "Skip"),
                        Choice("quit", "Quit"),
                    ),
                    flag="decision",
                    policy=policy,
                )
                if action == "quit":
                    outcome = "quit"
                    break
                if action == "skip":
                    skipped += 1
                    continue
                if _current_item(item) != item:
                    stale += 1
                    typer.echo(
                        "Decision changed since display; skipped. Refresh the review queue.",
                        err=True,
                    )
                    continue
                try:
                    if apply_decision(item, action, policy):
                        saved += 1
                        _show(
                            [("Item", item.item_id), ("Decision", action)],
                            "Review decision saved",
                            policy,
                        )
                    else:
                        stale += 1
                except SavedDecisionError as exc:
                    saved += 1
                    if exc.error is not None:
                        raise exc.error from exc.error.__cause__
                    raise typer.Exit(1) from None
                except UserError as exc:
                    if (
                        item.queue == "matches"
                        and exc.code == error_codes.REFRESH_MODEL_FAILED
                    ):
                        from moneybin.matching.persistence import get_match_decision

                        with get_database(read_only=True) as db:
                            committed = get_match_decision(db, item.item_id)
                        if committed is not None:
                            state = str(committed["match_status"])
                            if state == (
                                "accepted" if action == "accept" else "rejected"
                            ):
                                saved += 1
                            _show(
                                [("Match", item.item_id), ("Committed status", state)],
                                "Match decision committed; FX accounting stale",
                                policy,
                            )
                    raise
    except (typer.Abort, KeyboardInterrupt, EOFError):
        outcome = "cancelled"
        raise typer.Abort() from None
    except typer.Exit as exc:
        outcome = "cancelled" if exc.exit_code == 0 else "stopped"
        raise
    except BaseException:
        outcome = "stopped"
        raise
    finally:
        _show(
            [
                ("Session", outcome),
                ("Items shown", shown),
                ("Decisions saved", saved),
                ("Skipped", skipped),
                ("Stale items", stale),
                *([("Unavailable matches", unavailable)] if unavailable else []),
            ],
            "Review session",
            policy,
        )
        if unavailable:
            typer.echo(
                f"{unavailable} pending match(es) skipped: a transaction they compare "
                "is no longer loaded. Run 'moneybin refresh' to clear the ones your "
                "bank connection removed; the others return when you import that "
                "file again.",
                err=True,
            )


def _ask_name(account_id: str) -> str:
    """Ask for an account's new name until one is free to use."""
    from moneybin.services.account_service import AccountService

    while True:
        answer = typer.prompt("New name")
        try:
            with get_database(read_only=True) as db:
                return AccountService(db).check_rename(account_id, answer)
        except UserError as exc:
            typer.echo(format_cli_attention(exc.message), err=True)
            if exc.hint:
                typer.echo(exc.hint, err=True)


def apply_decision(item: ReviewItem, action: str, policy: TerminalPolicy) -> bool:
    """Use each domain's existing decision service and confirmation boundary."""
    target: str | None = None
    category: dict[str, str | bool | None] | None = None
    decision_id = item.item_id
    if item.candidates:
        if action == "accept" or item.queue == "security-links":
            selected = choose_required(
                None,
                choices=tuple(
                    Choice(
                        c.decision_id,
                        f"{c.label} [{c.target_id}] (decision {c.decision_id})",
                    )
                    for c in item.candidates
                ),
                flag="identity target",
                policy=policy,
            )
            candidate = next(c for c in item.candidates if c.decision_id == selected)
        else:
            # The service rejects every sibling in this explicitly rejected group.
            candidate = item.candidates[0]
        decision_id = candidate.decision_id
        if action == "accept":
            target = candidate.target_id
    if item.queue == "categorize" and action == "accept":
        from moneybin.services.categorization import CategorizationService

        with get_database(read_only=True) as db:
            categories = CategorizationService(db).get_active_categories()
        category_id = choose_required(
            None,
            choices=tuple(
                Choice(
                    str(row["category_id"]),
                    f"{row['category']} / {row['subcategory'] or '-'} [{row['category_id']}]",
                )
                for row in categories
            ),
            flag="category",
            policy=policy,
        )
        category = next(
            row for row in categories if str(row["category_id"]) == category_id
        )
    new_name = item.account_name
    if action == "rename":
        new_name = _ask_name(item.item_id)
    # The last prompt can span a concurrent decision/import, so re-read again.
    if _current_item(item) != item:
        typer.echo(
            "Decision changed while choosing its target; no decision saved.", err=True
        )
        return False
    if item.queue == "account-links":
        from moneybin.cli.commands.accounts.links import (
            confirm_merge,
            merge_drift_check,
            report_rematch,
        )
        from moneybin.orchestration.refresh import step_outcome
        from moneybin.services.account_links_service import AccountLinksService

        approved = confirm_merge(decision_id, target) if target is not None else None
        with get_database(read_only=False) as db:
            if _current_item(item, db=db) != item:
                typer.echo(
                    "Decision changed before writing; no decision saved.", err=True
                )
                return False
            rematch = AccountLinksService(db, actor="cli").set(
                decision_id,
                target_account_id=target,
                decided_by="user",
                verify_accept=merge_drift_check(db, decision_id, approved),
            )
        for note in report_rematch(rematch):
            typer.echo(note, err=True)
        # The merge is durable even when its follow-up refresh fails.
        if rematch is not None and (
            rematch.error is not None or step_outcome(rematch).transform_blocked
        ):
            typer.echo("Account decision saved; follow-up rebuild failed.", err=True)
            raise SavedDecisionError()
        return True
    with get_database(read_only=False) as db:
        # The writer lock closes the gap after the last read-only check.
        if _current_item(item, db=db) != item:
            typer.echo("Decision changed before writing; no decision saved.", err=True)
            return False
        if item.queue == "matches":
            from moneybin.cli.utils import warn_transfers_retired
            from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
            from moneybin.services.matching_service import MatchingService

            result = MatchingService(db).set_status(
                item.item_id,
                status="accepted" if action == "accept" else "rejected",
                actor="cli",
            )
            warn_transfers_retired(
                result.transfers_retired,
                cause=RETIRED_SIDES_COLLAPSED,
                rematch_follow_up=True,
            )
            if result.match_status != (
                "accepted" if action == "accept" else "rejected"
            ):
                typer.echo(
                    f"Requested decision did not stand: {result.match_status}.",
                    err=True,
                )
                raise typer.Exit(1)
        elif item.queue == "categorize":
            if category is not None:
                from moneybin.services.categorization import CategorizationService

                # The review service resolves labels; they must still name the chosen ID.
                targets = [
                    row
                    for row in CategorizationService(db).get_active_categories()
                    if row["category"] == category["category"]
                    and row["subcategory"] == category["subcategory"]
                ]
                if len(targets) != 1 or any(
                    targets[0].get(field) != category.get(field)
                    for field in ("category_id", "category", "subcategory", "class")
                ):
                    typer.echo(
                        "Category target changed or is ambiguous; no decision saved.",
                        err=True,
                    )
                    return False
            from moneybin.protocol.write_contracts import CategorizationDecisionRequest
            from moneybin.services.review_decisions_service import (
                ReviewDecisionsService,
            )

            request = (
                CategorizationDecisionRequest(
                    kind="categorization",
                    decision_id=item.item_id,
                    decision="accept" if action == "accept" else "reject",
                )
                if category is None
                else CategorizationDecisionRequest(
                    kind="categorization",
                    decision_id=item.item_id,
                    decision="accept",
                    category=cast(str, category["category"]),
                    subcategory=cast(str | None, category["subcategory"]),
                )
            )
            ReviewDecisionsService(db, actor="cli").apply_ordinary([request])
        elif item.queue == "account-names":
            from moneybin.services.account_service import AccountService

            AccountService(db).settings_update(
                item.item_id, account_name=new_name, actor="cli"
            )
        elif item.queue == "merchant-links":
            from moneybin.services.merchant_links_service import MerchantLinksService

            MerchantLinksService(db, actor="cli").set(
                decision_id, target_merchant_id=target, decided_by="user"
            )
        else:
            from moneybin.services.security_links_service import SecurityLinksService

            service = SecurityLinksService(db, actor="cli")
            if target is not None:
                try:
                    result_kind = service.accept(
                        decision_id, into=target, decided_by="user"
                    )
                except UserError as exc:
                    if exc.code == error_codes.REFRESH_MODEL_FAILED:
                        committed = service.decision_by_id(decision_id)
                        if (
                            committed is not None
                            and committed["status"] == "accepted"
                            and committed.get("reversed_at") is None
                            and committed["candidate_security_id"] == target
                        ):
                            _show(
                                [
                                    ("Decision", decision_id),
                                    ("Committed status", "accepted"),
                                ],
                                "Security decision committed; reports stale",
                                policy,
                            )
                            raise SavedDecisionError(exc) from None
                    raise
                typer.echo(f"Security decision saved: {result_kind}.")
            else:
                service.reject_merge(decision_id, decided_by="user")
    return True
