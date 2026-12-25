"""Stub commands for features not yet implemented.

These reserve the CLI namespace so a future release can fill it in without
breaking a script that already calls the path. Stubs are hidden from ``--help``
(cli-output-coherence req 31) so the CLI never advertises what it cannot do.
"""

from typing import Never

import typer

__all__ = ["_not_implemented"]


def _not_implemented(feature: str, *, whole_command: bool = True) -> Never:
    """Print a not-implemented message and exit 1.

    Args:
        feature: The capability in user vocabulary, as a lowercase noun phrase
            ("budget targets"). Never a spec filename or repo path — an
            installed user has no checkout to open (req 32).
        whole_command: Whether the command itself is a stub. False for one
            unfinished mode of a command that otherwise works, which prints the
            same message but is not the demand signal the counter below
            measures — see its comment.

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
    # Which hidden stubs users still reach is the demand signal for building
    # one — requirement 31 keeps them invocable while hiding them from `--help`,
    # so nothing else observes that a user tried. Deferred imports keep
    # prometheus_client off the startup path of every command.
    #
    # A partial mode is excluded because it answers a different question. The
    # counter ranks commands a user had to find without help advertising them;
    # `review --interactive` is one mode of a documented command, and its label
    # would read as demand for `review` itself — which already exists and
    # already runs. The alias would split that same mode across `review` and
    # `transactions_review` on top of it.
    if whole_command:
        from moneybin.cli.output import derive_cli_actor
        from moneybin.metrics.registry import CLI_STUB_INVOKED_TOTAL

        command = derive_cli_actor()
        if command is not None:
            CLI_STUB_INVOKED_TOTAL.labels(command=command).inc()

    from moneybin.cli.utils import format_cli_attention

    typer.echo(
        format_cli_attention(
            f"This command is not yet implemented. Support for {feature} is "
            "planned — run `moneybin --help` for what works today.",
        ),
        err=True,
    )
    raise typer.Exit(1)
