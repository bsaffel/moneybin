"""Inbox MCP tools — drain the watched import folder and read what is waiting."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from typing import cast

from moneybin.adapters.refresh_adapters import (
    refresh_investment_hints,
    refresh_rate_gap_hints,
    refresh_step_actions,
    refresh_steps_fields,
)
from moneybin.adapters.rematch_report import retired_transfers_action
from moneybin.database import get_database
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.payloads.imports import (
    ImportInboxFailedEntry,
    ImportInboxPendingEntry,
    ImportInboxPendingPayload,
    ImportInboxProcessedEntry,
    ImportInboxSyncPayload,
)
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.services.categorization.queries import CategorizationQueries
from moneybin.services.inbox_service import InboxService

logger = logging.getLogger(__name__)


def _uncategorized_count() -> int:
    """Return the size of the canonical uncategorized queue.

    Reads through ``CategorizationQueries`` so the hint quotes the same N the
    review queue it points at will show. Returns 0 on any error so a DB hiccup
    never breaks the import summary.
    """
    try:
        with get_database(read_only=True) as db:
            return CategorizationQueries(db).count_uncategorized()
    except Exception:  # never surface DB errors in summary hint
        return 0


def _minted_count(processed: Sequence[Mapping[str, object]]) -> int:
    """Count accounts the drain minted across every imported file.

    The rows arrive as service-shaped ``dict[str, object]``, so the list is
    checked rather than assumed: a malformed entry must undercount, never raise
    on the drain's own success path.

    """
    total = 0
    for entry in processed:
        created = entry.get("accounts_created")
        if isinstance(created, list):
            total += len(created)  # pyright: ignore[reportUnknownArgumentType]
    return total


# A drain can leave dozens of files waiting; the sidecars cover the rest.
_PENDING_FILES_EXPLAINED = 3


@mcp_tool(read_only=False, idempotent=False, timeout_seconds=180.0)
def import_inbox_sync(refresh: bool = True) -> ResponseEnvelope[ImportInboxSyncPayload]:
    """Drain the active profile's import inbox.

    ``refresh=False`` defers the one closing refresh, for a caller chaining
    several writes before ``refresh_run``.
    """
    from moneybin.config import get_settings

    with get_database(read_only=False) as db:
        service = InboxService(db=db, settings=get_settings())
        sync_result = service.sync(refresh=refresh)

    # `transactions`, not `transactions.search` — the latter is not a registered
    # tool and never was, so an agent following it called nothing.
    actions: list[str] = []
    if any(
        entry.get("row_kind") == "transactions" and entry.get("row_count")
        for entry in sync_result.processed
    ):
        actions.append("Use transactions to view newly imported transactions")
    # The drain mints accounts under exactly the conditions import_files does,
    # and the same "gate the merge, not the mint" bargain applies: no confirm, so
    # the surface has to name what it created. Same helper as import_files —
    # unattended drain is where an unannounced account is least likely to be
    # noticed, not where a weaker hint is acceptable.
    from moneybin.mcp.tools.import_tools import accounts_created_action

    if minted_action := accounts_created_action(
        _minted_count([*sync_result.processed, *sync_result.failed])
    ):
        actions.insert(0, minted_action)
    # Same reasoning as the minted-accounts hint above, one step stronger: the
    # drain's closing refresh can reverse a transfer the user accepted, and an
    # unattended surface is where an unannounced reversal goes unnoticed
    # longest. Inserted at the front for that reason.
    if retired := retired_transfers_action(
        sync_result.transfers_retired, operation="inbox sync"
    ):
        actions.insert(0, retired)
    if sync_result.stops:
        from moneybin.services.import_confirmation import (
            files_waiting_sentence,
            repeated_sign_questions,
        )
        from moneybin.services.import_next_steps import import_next_steps

        # A sign question is asked once, under the first file waiting on it.
        repeats = repeated_sign_questions(sync_result.pending)
        asking = [
            (str(entry["filename"]), entry.get("files_waiting"))
            for index, entry in enumerate(sync_result.pending)
            if index not in repeats and entry["filename"] in sync_result.stops
        ]
        steps: list[str] = []
        for filename, count in asking[:_PENDING_FILES_EXPLAINED]:
            pending = sync_result.stops[filename]
            if waiting := files_waiting_sentence(count, in_inbox=True):
                steps.append(f"{filename}: {waiting}")
            steps += [
                f"{filename}: {step.line()}"
                for step in import_next_steps(
                    pending.stop, str(pending.path), pending.request, surface="mcp"
                )
            ]
        if len(asking) > _PENDING_FILES_EXPLAINED:
            steps.append(
                "Every other pending file lists its own steps in the .pending.yml "
                "beside it."
            )
        actions = steps + actions
    from moneybin.mcp.tools.import_tools import choose_action, explanation

    if sync_result.failed:
        actions.insert(
            0,
            "Some files failed — see each .error.yml sidecar's `suggestion` "
            "field for the recovery step",
        )
    # Leaving the file alone is not worth asking about.
    if any(len(choices) > 1 for _, choices in sync_result.explanations.values()):
        actions.insert(0, choose_action("data.failed[]"))
    failed = [
        {
            **entry,
            **explanation(
                *sync_result.explanations.get(str(entry["filename"]), (None, ()))
            ),
        }
        for entry in sync_result.failed
    ]

    actions.extend(refresh_rate_gap_hints(sync_result.refresh_steps))
    if sync_result.refresh_steps is not None:
        actions.extend(sync_result.refresh_steps.withheld.agent_hints)
    actions.extend(refresh_investment_hints(sync_result.refresh_steps))

    threshold = get_settings().categorization.assist_offer_threshold
    uncategorized = _uncategorized_count()
    if uncategorized >= threshold:
        actions.append(
            f"{uncategorized} uncategorized transactions — use "
            "transactions_categorize_assist for AI-assisted categorization, or "
            "`moneybin transactions categorize export-uncategorized` for the CLI bridge"
        )
    actions.append(
        "Use import_status(sections=['inbox', 'imports']) to inspect the "
        "result and any remaining pending files."
    )

    return build_envelope(
        # The service returns loosely-typed per-file dicts; declaring their shape
        # is this adapter's job, and it is what lets the redaction walk reach
        # `account_name` (USER_NOTE) and `source_account_key`
        # (ACCOUNT_IDENTIFIER) instead of classing each row as a single opaque
        # value. cast, not copy: the shapes already match key for key.
        data=ImportInboxSyncPayload(
            processed=cast(
                "list[ImportInboxProcessedEntry]",
                sync_result.processed,
            ),
            failed=cast("list[ImportInboxFailedEntry]", failed),
            pending=cast("list[ImportInboxPendingEntry]", sync_result.pending),
            skipped=sync_result.skipped,
            ignored=sync_result.ignored,
            transforms_applied=sync_result.transforms_applied,
            transforms_duration_seconds=sync_result.transforms_duration_seconds,
            transforms_error=sync_result.transforms_error,
            transfers_retired=sync_result.transfers_retired,
            **refresh_steps_fields(sync_result.refresh_steps),
        ),
        actions=list(dict.fromkeys(actions)),
        # `or None` to omit the key when empty, matching `refresh_envelope`.
        recovery_actions=refresh_step_actions(
            sync_result.refresh_steps,
            apply_failed=sync_result.transforms_error is not None,
        )
        or None,
    )


def read_import_inbox_pending() -> ImportInboxPendingPayload:
    """Return the inbox preview payload without invoking a public tool wrapper."""
    return InboxService.for_active_profile_no_db().enumerate()
