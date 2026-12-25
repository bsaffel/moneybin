"""Top-level `moneybin review` command — domain-neutral orientation sweep.

Its queues are declared in ``moneybin.services.review_queues``.

Counts are what a bare `moneybin review` prints; `--interactive` walks a bounded
selection with explicit decisions, skip, and quit.

See also: `moneybin transactions review` (deprecated alias — removed after
one minor release; points here).
"""

from __future__ import annotations

import typer

from moneybin.cli.output import (
    OutputFormat,
    no_pager_option,
    output_option,
    quiet_option,
)
from moneybin.services.review_queues import CLI_TYPE_HELP

from .transactions.review import review_impl


def review_command(
    type_: str | None = typer.Option(
        None,
        "--type",
        help=CLI_TYPE_HELP,
    ),
    status: bool = typer.Option(
        False, "--status", help="Show queue counts (the default)"
    ),
    interactive: bool = typer.Option(
        False,
        "--interactive",
        help="Review pending items with explicit decisions, skip, or quit",
    ),
    confirm_id: list[str] | None = typer.Option(
        None, "--confirm", help="Confirm exactly one item by ID; repeats are invalid"
    ),
    reject_id: str | None = typer.Option(
        None,
        "--reject",
        help="Non-interactive: reject one match or categorization decision by ID",
    ),
    confirm_all: bool = typer.Option(
        False, "--confirm-all", help="Non-interactive: confirm all items in scope"
    ),
    field_choice: list[str] | None = typer.Option(
        None,
        "--field-choice",
        help="Investment confirmation: conflict-id=choice-id (repeatable)",
    ),
    limit: int = typer.Option(50, "--limit", help="Cap items per session"),
    no_pager: bool = no_pager_option,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
) -> None:
    """Pending counts across all review queues.

    One sweep answers "what needs my attention?" across all review domains.
    Optional suggestions, such as automatic rules, are counted apart.
    Use --type to filter to a specific queue and --interactive to decide the
    items of any queue one at a time.

    To decide without prompting: --confirm/--reject/--confirm-all decide matches;
    --type categorize --reject <decision-id> rejects a categorization attempt;
    --type investment-matches --confirm or --reject decides one investment
    Proposal, and --field-choice resolves its conflicts. The other queues have
    their own commands: accounts links set, merchants links set, investments
    securities links set, accounts set --account-name, categories mappings set,
    transactions categorize rules resolve, and transactions categorize auto accept.
    """
    review_impl(
        type_=type_,
        status=status,
        interactive=interactive,
        confirm_id=confirm_id[0] if confirm_id else None,
        confirm_count=len(confirm_id or []),
        field_choices=field_choice,
        reject_id=reject_id,
        confirm_all=confirm_all,
        limit=limit,
        no_pager=no_pager,
        output=output,
        quiet=quiet,
    )
