"""Operator commands for assistant connections."""

import typer

from moneybin.cli.commands.mcp_setup import remote_setup

app = typer.Typer(
    help="Guide assistant setup. Live access is disabled.", no_args_is_help=True
)
app.command("setup")(remote_setup)
