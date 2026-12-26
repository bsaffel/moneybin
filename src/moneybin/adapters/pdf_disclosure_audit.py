"""The one write behind a PDF-sharing decision, for MCP and the CLI alike."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from moneybin.database import get_database
from moneybin.privacy.disclosure import AIHost
from moneybin.services.import_confirmation import (
    AIAssistanceRequired,
    DisclosureApproval,
)


def record_disclosure(
    host: AIHost,
    pending: Sequence[AIAssistanceRequired],
    *,
    outcome: Literal["approved", "declined", "timeout", "expired"],
    approved_via: DisclosureApproval,
    remembered: bool = False,
    grant_id: str | None = None,
    refusal_code: str | None = None,
    binding_id: str | None = None,
    released: bool = False,
) -> None:
    """Audit one consent decision on its own short-lived connection."""
    from moneybin.services.import_service import (
        ImportService,  # not cold-start cheap
    )

    with get_database(read_only=False) as db:
        ImportService(db).record_disclosure_decision(
            host=host,
            outcome=outcome,
            approved_via=approved_via,
            remembered=remembered,
            grant_id=grant_id,
            pending=pending,
            refusal_code=refusal_code,
            binding_id=binding_id,
            released=released,
        )
