"""merchants links — propose merchant links for `moneybin review` to decide."""

from __future__ import annotations

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    output_option,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.protocol.envelope import build_envelope
from moneybin.services.merchant_links_service import MerchantLinksService

app = typer.Typer(
    help="Propose merchant links for review",
    no_args_is_help=True,
)


@app.command("run")
def links_run(
    output: OutputFormat = output_option,
) -> None:
    """Harvest existing categorization facts into merchant-link bindings.

    Binds provider entity ids that point unambiguously to a single canonical
    merchant (recorded immediately, no review), and routes one-id-many-merchant
    conflicts to the pending review queue. Reports the two outcomes distinctly.

    Run this after importing transactions with merchant_entity_id data to
    surface binding decisions for review.
    """
    with handle_cli_errors():
        with get_database(read_only=False) as db:
            result = MerchantLinksService(db, actor="cli").run()

    if output == OutputFormat.JSON:
        from moneybin.cli.output import render_or_json

        render_or_json(
            build_envelope(data=result),
            output,
            cli_actor="merchants_links_run",
        )
        return

    emit_human_result(
        compose_human_result(
            [
                build_summary(
                    [
                        ("Bindings recorded", result.bound),
                        ("Conflicts queued", result.conflicts),
                    ],
                    title="Merchant-link harvest complete",
                )
            ],
            disclosures=(
                ("Next: moneybin review list --type merchant-links",)
                if result.conflicts
                else ()
            ),
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
