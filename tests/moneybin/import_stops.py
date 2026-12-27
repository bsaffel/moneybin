"""Import questions to answer, one per reason, without reading a file."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from moneybin.extractors.confidence import Confidence, Tier
from moneybin.services.account_resolution_types import AccountProposalDict
from moneybin.services.import_confirmation import (
    Channel,
    ConfirmationReason,
    ConfirmationRequired,
    ProposedMapping,
    SignConventionProposal,
)


def account_proposal(
    ref: str = "@0", *, key: str = "source-key", name: str = "Everyday Checking"
) -> AccountProposalDict:
    """One account the file names and MoneyBin has not settled."""
    return {
        "source_account_key": key,
        "proposal_ref": ref,
        "proposed_account_id": "prov12345678",
        "is_new": True,
        "adopted_via": None,
        "requires_confirm": True,
        "candidates": [],
        "suggested_name": name,
    }


def import_stop(
    reason: ConfirmationReason,
    *,
    channel: Channel = "tabular",
    tier: Tier = "medium",
    missing: tuple[str, ...] = (),
    prior_sign: Any = None,
    sign: Any = "negative_is_income",
    layout_key: str | None = None,
    proposals: Sequence[AccountProposalDict] = (),
    ratified: dict[str, str] | None = None,
    error: str = "",
) -> ConfirmationRequired:
    """An import that stopped for ``reason``."""
    return ConfirmationRequired(
        channel=channel,
        confidence=Confidence(
            score=0.7, tier=tier, flagged=(), missing_required=missing
        ),
        proposed=SignConventionProposal(
            sign_convention=sign,
            evidence=("New Balance",),
            sample_rows=[],
            prior_sign_convention=prior_sign,
            layout_key=layout_key,
        )
        if reason == "sign_convention"
        else ProposedMapping(
            field_mapping={"description": "Memo"}, sample_values={}, unmapped_columns=()
        ),
        reason=reason,
        account_proposals=list(proposals)
        or ([account_proposal()] if reason == "account_confirmation" else []),
        ratified_bindings=ratified or {},
        error_message=error,
    )
