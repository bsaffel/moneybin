"""Export uncategorized transactions for LLM-assisted categorization."""

import json
import logging
import sys
from dataclasses import asdict
from pathlib import Path

import typer

from moneybin.cli.output import emit_human_result
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import get_terminal_policy, handle_cli_errors
from moneybin.database import get_database

logger = logging.getLogger(__name__)


def categorize_export_uncategorized(
    output: Path | None = typer.Option(
        None,
        "--output",
        "-o",
        help="Write JSON to this file path instead of stdout.",
    ),
    accounts: list[str] = typer.Option(
        [], "--account", help="Account name, handle or id (repeatable)."
    ),
    limit: int | None = typer.Option(
        None,
        "--limit",
        min=1,
        help="Maximum transactions to export (defaults to configured assist_default_batch_size).",
    ),
) -> None:
    """Export uncategorized transactions as PII-scrubbed JSON for LLM review.

    Output is a JSON array of objects with the full ``RedactedTransaction``
    shape — ``transaction_id``, ``description_scrubbed``, ``memo_scrubbed``,
    ``source_type``, plus structural signals (``transaction_type``,
    ``check_number``, ``is_transfer``, ``possible_transfer``,
    ``transfer_pair_id``, ``payment_channel``, ``amount_sign``).
    ``possible_transfer`` marks a row its source typed as a transfer with no
    confirmed other leg. Merchant text is sent in full —
    only embedded PII (e.g. account numbers) is masked. No amounts, dates, or
    account identifiers. Feed the output to an LLM, fill in
    category/subcategory, then pipe back through
    ``moneybin transactions categorize commit-from-file`` (extra export keys
    are stripped at the commit boundary).
    """
    from moneybin.config import get_settings
    from moneybin.privacy.sensitivity import audit_log
    from moneybin.services.account_service import AccountService
    from moneybin.services.categorization import CategorizationService

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            svc = CategorizationService(db)
            effective_limit = (
                limit
                if limit is not None
                else get_settings().categorization.assist_default_batch_size
            )
            resolver = AccountService(db)
            account_ids = [resolver.resolve_account(a) for a in accounts] or None
            rows = svc.assist.categorize_assist(
                limit=effective_limit,
                account_filter=account_ids,
            )
            total = svc.assist.count_assistable(account_filter=account_ids)

    audit_log(
        tool="categorize_export_uncategorized_cli",
        sensitivity="medium",
        metadata={
            "txn_count": len(rows),
            "account_filter": account_ids,
        },
    )

    # Not `render_or_json`, and not because this misses stdout — it reaches
    # stdout whenever `--output` names no file. This JSON is an interchange
    # document: `moneybin transactions categorize commit-from-file` reads it
    # back after an LLM fills in the categories, so an envelope around it would
    # break the round trip. Its own privacy controls are already in place —
    # every row is a `RedactedTransaction` (PII scrubbed at the service
    # boundary, no amounts, dates, or account identifiers) and the `audit_log`
    # call above records the read.
    payload = [asdict(row) for row in rows]
    json_text = json.dumps(payload, indent=2)

    if output is not None:
        output.write_text(json_text, encoding="utf-8")
        emit_human_result(
            compose_human_result([
                build_summary(
                    [
                        ("Transactions", f"{len(payload):,} of {total:,}"),
                        ("File", str(output)),
                    ],
                    title="Uncategorized transactions exported",
                    terminal=get_terminal_policy(),
                )
            ]),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )
    else:
        sys.stdout.write(json_text + "\n")
