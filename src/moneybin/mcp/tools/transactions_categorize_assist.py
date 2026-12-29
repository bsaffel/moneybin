"""MCP tool: transactions_categorize_assist — PII-scrubbed batch for LLM categorization."""

from __future__ import annotations

import logging

from fastmcp import FastMCP

from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.mcp._registration import register
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.payloads.categorize import CatAssistPayload
from moneybin.privacy.sensitivity import audit_log
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.services.account_service import AccountService
from moneybin.services.categorization import CategorizationService

logger = logging.getLogger(__name__)


@mcp_tool(domain="categorize")
def transactions_categorize_assist(
    limit: int | None = None,
    accounts: list[str] | None = None,
    date_range: dict[str, str] | None = None,
) -> ResponseEnvelope[CatAssistPayload]:
    """Return uncategorized transactions as PII-scrubbed rows for LLM categorization.

    Merchant text is PRESERVED and sent to the model — it is the categorization
    signal, and stripping it would make the task impossible. What is scrubbed is
    embedded PII: account numbers in the memo are masked (e.g.
    "ON-LINE xxxxxxxxx5648"). No amounts, dates, or account identifiers are sent;
    only an amount SIGN.

    The LLM proposes (category, subcategory, canonical_merchant_name) for each.
    The user reviews; the LLM commits via transactions_categorize_commit with
    categorized_by='ai'.

    Sensitivity: medium — descriptions leave the machine.

    Args:
        limit: Max records to return. Defaults to assist_default_batch_size (100).
        accounts: Only transactions in these accounts, by name, handle or id.
        date_range: Dict with "start" and "end" keys (ISO date strings).
    """
    settings = get_settings().categorization
    effective_limit = limit if limit is not None else settings.assist_default_batch_size

    date_tuple = None
    if date_range:
        if "start" not in date_range or "end" not in date_range:
            raise ValueError(
                "date_range must include both 'start' and 'end' keys "
                "(ISO date strings)."
            )
        date_tuple = (date_range["start"], date_range["end"])

    with get_database(read_only=True) as db:
        svc = CategorizationService(db)
        resolver = AccountService(db)
        account_ids = [resolver.resolve_account(a) for a in accounts or []] or None
        redacted = svc.assist.categorize_assist(
            limit=effective_limit, account_filter=account_ids, date_range=date_tuple
        )
        total = svc.assist.count_assistable(
            account_filter=account_ids, date_range=date_tuple
        )

    audit_log(
        tool="transactions_categorize_assist",
        sensitivity="medium",
        metadata={
            "txn_count": len(redacted),
            "account_filter": account_ids,
        },
    )

    payload = CatAssistPayload(transactions=redacted)
    possible = sum(r.possible_transfer for r in redacted)
    possible_transfers = (
        [
            f"{possible} row(s) have possible_transfer=true: look for the other leg "
            "with reviews(kind='matches') before proposing spending or income"
        ]
        if possible
        else []
    )
    remaining = (
        [
            f"This is {len(redacted)} of {total} transactions; commit these, "
            "then call again for more"
        ]
        if total > len(redacted)
        else []
    )
    return build_envelope(
        data=payload,
        total_count=total,
        returned_count=len(redacted),
        actions=[
            "Propose (category, subcategory, canonical_merchant_name) per item",
            *possible_transfers,
            "Use transactions_categorize_commit to commit user-accepted proposals",
            *remaining,
            "Scrubbing: description + memo have embedded PII masked, merchant text preserved; structural fields exposed for matcher and LLM signal",
        ],
    )


def register_transactions_categorize_assist_tools(mcp: FastMCP) -> None:
    """Register transactions_categorize_assist with the FastMCP server."""
    register(
        mcp,
        transactions_categorize_assist,
        "transactions_categorize_assist",
        "Fetch uncategorized transactions as PII-scrubbed records for LLM-assisted "
        "categorization. Merchant text (description/memo) IS sent in full — it's "
        "the categorization signal; only embedded PII (e.g. account numbers in "
        "the memo) is masked. No amounts, dates, or account IDs sent. "
        "possible_transfer marks a row its source typed as a transfer with no "
        "confirmed other leg: check for one before proposing spending or income.",
    )
