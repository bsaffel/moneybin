"""Bounded review-only investment matching through the refresh operation."""

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import get_terminal_policy, handle_cli_errors
from moneybin.database import get_database

app = typer.Typer(help="Plan investment matches for review", no_args_is_help=True)


@app.command("run")
def investments_matches_run(
    output: OutputFormat = output_option, quiet: bool = quiet_option
) -> None:
    """Plan whole-event Proposals without changing the Golden ledger."""
    from moneybin.adapters.refresh_adapters import refresh_envelope
    from moneybin.orchestration.refresh import refresh

    with handle_cli_errors(cli_actor="investments_matches_run"):
        with get_database(read_only=False) as db:
            result = refresh(db, steps=["investment_match"], actor="cli")
    envelope = refresh_envelope(result, requested=frozenset({"investment_match"}))
    if output == OutputFormat.JSON:
        render_or_json(envelope, output, cli_actor="investments_matches_run")
        return
    stage = result.stage("investment_match")
    if stage is not None and stage.error:
        typer.echo(stage.error, err=True)
        raise typer.Exit(1)
    count = (
        stage.count("pending_unique") + stage.count("pending_competing")
        if stage is not None and stage.ran
        else None
    )
    emit_human_result(
        compose_human_result([
            build_summary(
                [
                    (
                        "Result",
                        "Comparison inputs are not ready; run refresh first."
                        if count is None
                        else f"{count} investment Proposals prepared for review.",
                    )
                ],
                title="Investment match planning",
            )
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )
