"""Stub commands for features not yet implemented.

These reserve the CLI namespace so a future release can fill it in without
breaking a script that already calls the path. Stubs are hidden from ``--help``
(cli-output-coherence req 31) so the CLI never advertises what it cannot do.
"""

from typing import Never

import typer

__all__ = ["_not_implemented"]


def _not_implemented(feature: str) -> Never:
    """Print a not-implemented message and exit 1.

    Args:
        feature: The capability in user vocabulary, as a lowercase noun phrase
            ("budget targets"). Never a spec filename or repo path — an
            installed user has no checkout to open (req 32).

    Raises:
        typer.Exit: Always, with code 1. The caller asked for work that was not
            done, and a script reads only the exit code: 0 told it that a
            budget was set or a key rotated.

    Written with `typer.echo(err=True)`, not `logger.warning`, so the message is
    level-independent. `ERROR` and `CRITICAL` are supported `LoggingConfig.level`
    values that drop a WARNING record entirely, which would leave a stub
    reporting a bare failure code with no reason, the exact gap req 32 exists
    to close.

    The cost is that stub invocations no longer reach the log file. That is the
    tradeoff `.claude/rules/cli.md` already accepts for a line a `typer.echo`
    carries.
    """
    from moneybin.cli.utils import format_cli_attention

    typer.echo(
        format_cli_attention(
            f"This command is not yet implemented. Support for {feature} is "
            "planned — run `moneybin --help` for what works today.",
        ),
        err=True,
    )
    raise typer.Exit(1)
