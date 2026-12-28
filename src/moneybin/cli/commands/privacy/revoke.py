"""`moneybin privacy revoke` — revoke consent for a feature category."""

from __future__ import annotations

import asyncio
import logging

import typer

from moneybin import error_codes
from moneybin.cli.output import (
    OutputFormat,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.utils import handle_cli_errors
from moneybin.config import get_settings
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.privacy.disclosure import (
    host_for_recipient_name,
    known_host_names,
    remote_host_for_recipient_name,
)
from moneybin.privacy.payloads.consent import ConsentMutationPayload
from moneybin.privacy.revocation import RemoteWithdrawalReceipt, bind_remote_withdrawal
from moneybin.protocol.envelope import build_envelope
from moneybin.services.consent_service import (
    HOST_CATEGORIES,
    SHARING_CATEGORY,
    ConsentService,
)
from moneybin.services.remote_access.withdrawal import withdraw_remote_access

from ._presentation import emit_receipt, require_confirmation

logger = logging.getLogger(__name__)


def privacy_revoke(
    category: str = typer.Argument(..., help="Feature category to revoke"),
    backend: str | None = typer.Option(None, "--backend", help="AI backend"),
    recipient: str | None = typer.Option(
        None, "--recipient", help="AI app whose remembered consent to revoke"
    ),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Revoke consent for <category>; takes effect immediately."""
    recipient_key = None
    if recipient is not None:
        if backend is not None:
            raise typer.BadParameter(
                "--recipient and --backend are mutually exclusive."
            )
        if category not in HOST_CATEGORIES:
            raise typer.BadParameter(
                f"--recipient applies only to {', '.join(sorted(HOST_CATEGORIES))}."
            )
        host = (
            remote_host_for_recipient_name(recipient)
            if category == SHARING_CATEGORY
            else host_for_recipient_name(recipient)
        )
        if host is None:
            raise typer.BadParameter(
                f"Unknown recipient {recipient!r}. "
                f"Known recipients: {', '.join(known_host_names())}."
            )
        recipient_key = host.recipient_key or ""
    # Resolve before prompting so the confirmation names the backend actually
    # being revoked (default-backend resolution happens in the service).
    with handle_cli_errors(
        cli_actor="privacy_revoke", payload_type=ConsentMutationPayload
    ):
        ConsentService.validate_category(category)
        resolved_backend = (
            recipient_key
            if recipient_key is not None
            else ConsentService.resolve_backend(backend)
        )
        target = "Recipient" if recipient_key is not None else "Backend"
        confirmed = require_confirmation(
            yes=yes,
            output=output,
            prompt=(
                (
                    "Withdraw all remote access for this profile and revoke consent for "
                    if category == SHARING_CATEGORY
                    else "Revoke consent for "
                )
                + f"'{category}' ({target.lower()} '{resolved_backend}')?"
            ),
        )
        if not confirmed:
            emit_receipt(
                "Consent revoke cancelled", [("Outcome", "No consent was revoked")]
            )
            raise typer.Exit(0)
        settings = get_settings()
        receipt = (
            asyncio.run(withdraw_remote_access(settings.profile, settings.mcp.remote))
            if category == SHARING_CATEGORY
            else RemoteWithdrawalReceipt(profile=settings.profile, withdrawn=False)
        )
        try:
            with bind_remote_withdrawal(receipt), get_database(read_only=False) as db:
                service = ConsentService(db)
                if recipient_key is not None:
                    result = service.revoke_host_consent(
                        recipient_key=recipient_key,
                        actor="cli.privacy_revoke",
                        category=category,
                    )
                else:
                    result = service.revoke_consent(
                        feature_category=category,
                        backend=resolved_backend,
                        actor="cli.privacy_revoke",
                    )
        except Exception as exc:
            if not receipt.withdrawn:
                raise
            raise UserError(
                "Remote access withdrawn; consent ledger update incomplete.",
                code=error_codes.INFRA_UNCLASSIFIED_ERROR,
                hint="Remote access remains withdrawn. Retry to update the consent ledger.",
            ) from exc
    payload = ConsentMutationPayload(
        feature_category=category,
        backend=result.backend,
        consent_mode=None,
        action="revoked" if result.count else "noop",
    )
    if output == OutputFormat.JSON:
        render_or_json(build_envelope(data=payload), output, cli_actor="privacy_revoke")
        return
    emit_receipt(
        "Consent revoked" if result.count else "Consent unchanged",
        [
            ("Category", category),
            (target, result.backend),
            *(
                [("Remote access", "Withdrawn for this profile")]
                if receipt.withdrawn
                else []
            ),
            (
                "Outcome",
                "Revoked"
                if result.count
                else "No active consent found; no change made",
            ),
        ],
    )
