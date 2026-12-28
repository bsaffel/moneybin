"""accounts links — propose account merges for `moneybin review` to decide."""

from __future__ import annotations

import logging

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    output_option,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    format_cli_failure,
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.privacy.payloads.accounts import (
    AccountLinksRunPayload,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.account_links_service import (
    AccountLinksService,
)
from moneybin.services.account_service import AccountService

app = typer.Typer(
    help="Propose account merges for review",
    no_args_is_help=True,
)
logger = logging.getLogger(__name__)


@app.command("run")
def links_run(
    account: str | None = typer.Argument(
        None,
        help="Account absorbed on accept: name, handle or id "
        "(requires CANDIDATE_ACCOUNT)",
    ),
    candidate_account: str | None = typer.Argument(
        None, help="Account kept on accept (requires ACCOUNT)"
    ),
    output: OutputFormat = output_option,
) -> None:
    """Propose account merges: sweep for duplicates, or link two named accounts.

    With no arguments, finds weak-signal candidate pairs for every account in
    core.dim_accounts that has no pending proposal yet. Run this after importing
    accounts from multiple sources to surface cross-source twins.

    With two accounts, proposes exactly that pair — the escape hatch for a
    duplicate no signal reaches, where nothing matches but you know it is one
    account. Order is direction: the first is absorbed and the second kept,
    whenever both are absorbable. Neither form merges: both write proposals for
    `moneybin review`.
    """
    if (account is None) != (candidate_account is None):
        logger.error(
            format_cli_failure(
                "Naming one account is ambiguous. Pass both accounts to propose that "
                "pair, or neither to sweep every account for duplicates."
            )
        )
        raise typer.Exit(2)

    decision_id: str | None = None
    with handle_cli_errors():
        with get_database(read_only=False) as db:
            svc = AccountLinksService(db, actor="cli")
            if account is None or candidate_account is None:
                new_proposals = svc.run()
            else:
                accounts = AccountService(db)
                decision_id = svc.propose_pair(
                    accounts.resolve_account(account),
                    accounts.resolve_account(candidate_account),
                )
                new_proposals = 1

    payload = AccountLinksRunPayload(
        new_proposals=new_proposals, decision_id=decision_id
    )

    if output == OutputFormat.JSON:
        from moneybin.cli.output import render_or_json

        render_or_json(
            build_envelope(data=payload),
            output,
            cli_actor="accounts_links_run",
        )
        return

    result = (
        f"Proposed pair as decision {decision_id}."
        if decision_id is not None
        else f"Wrote {new_proposals} new pending account-link proposal(s)."
    )
    emit_human_result(
        compose_human_result(
            [build_summary([("Result", result)], title="Account-link proposals saved")],
            disclosures=["Next: moneybin review list --type account-links"],
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
