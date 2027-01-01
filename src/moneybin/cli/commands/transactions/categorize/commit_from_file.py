"""Commit LLM-generated categorizations from a JSON file or stdin."""

import json
import logging
import sys
from pathlib import Path

import typer

from moneybin import error_codes
from moneybin.cli.output import OutputFormat, emit_human_result, output_option
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import abort_cli_error, get_terminal_policy, handle_cli_errors
from moneybin.database import get_database
from moneybin.errors import ErrorDetail

logger = logging.getLogger(__name__)

# Keys the CategorizationItem model accepts (extra="forbid"). Used to strip
# export-shape extras (description_scrubbed, source_type) from rows fed to
# commit-from-file.
_ALLOWED_ITEM_KEYS = {
    "transaction_id",
    "category",
    "subcategory",
    "canonical_merchant_name",
}


def categorize_commit_from_file(
    input_path: Path | None = typer.Argument(
        None,
        help="Path to a JSON file produced by export-uncategorized, or '-' to read stdin.",
    ),
    output: OutputFormat = output_option,
) -> None:
    r"""Commit LLM-generated categorizations from a JSON file to transactions.

    Reads a JSON array where each object has transaction_id, category, and
    optional subcategory and canonical_merchant_name.

    Designed for the export → LLM → commit workflow:

      moneybin transactions categorize export-uncategorized -o todo.json
      # edit todo.json: add category/subcategory to each item
      moneybin transactions categorize commit-from-file todo.json

    Or pipe through LLM tooling:

      moneybin transactions categorize export-uncategorized \
        | llm-tool --fill-categories \
        | moneybin transactions categorize commit-from-file -

    Exit code is 1 if any item failed or was skipped.
    """
    from moneybin.cli.output import render_or_json
    from moneybin.services.categorization._shared import validate_items
    from moneybin.services.categorization.orchestrator import CategorizationResult

    use_stdin = str(input_path) == "-"

    if input_path is None:
        typer.echo(
            "Provide a file path or '-' to read from stdin.",
            err=True,
        )
        raise typer.Exit(2)

    try:
        if use_stdin:
            raw = json.load(sys.stdin)
        else:
            with input_path.open(encoding="utf-8") as f:
                raw = json.load(f)
    except FileNotFoundError as e:
        abort_cli_error(
            e,
            output=output,
            exit_code=2,
            cli_actor="categorize_commit_from_file",
            message=f"File not found: {input_path}",
        )
    except json.JSONDecodeError as e:
        abort_cli_error(
            e,
            output=output,
            exit_code=1,
            cli_actor="categorize_commit_from_file",
            message=f"Invalid JSON: {e}",
        )

    # Map export-shape rows into CategorizationItem-shape rows. The export
    # command emits {transaction_id, description_scrubbed, source_type} for the
    # LLM to annotate with category/subcategory; the service model is
    # {transaction_id, category, subcategory, canonical_merchant_name} with
    # extra="forbid", so we must strip export-only keys before validation.
    normalized: object = raw
    if isinstance(raw, list):
        remapped: list[object] = []
        for row in raw:  # pyright: ignore[reportUnknownVariableType]
            if isinstance(row, dict):
                row_dict: dict[str, object] = {str(k): v for k, v in row.items()}  # pyright: ignore[reportUnknownVariableType,reportUnknownArgumentType]
                remapped.append({
                    k: v for k, v in row_dict.items() if k in _ALLOWED_ITEM_KEYS
                })
            else:
                remapped.append(row)  # pyright: ignore[reportUnknownArgumentType]
        normalized = remapped

    try:
        items, parse_errors = validate_items(normalized)
    except ValueError as e:
        abort_cli_error(
            e,
            output=output,
            exit_code=1,
            cli_actor="categorize_commit_from_file",
        )

    if items:
        from moneybin.services.categorization import CategorizationService

        with handle_cli_errors(cli_actor="categorize_commit_from_file"):
            with get_database(read_only=False) as db:
                result = CategorizationService(db).orchestrator.categorize_items(items)
    else:
        result = CategorizationResult(applied=0, skipped=0, errors=0, error_details=[])
    result.merge_parse_errors(parse_errors)

    from moneybin.protocol.envelope import build_envelope

    def _render_table(_: object) -> None:
        details = [
            ("Applied", result.applied),
            ("Skipped", result.skipped),
            ("Failed", result.errors),
        ]
        if result.merchants_created:
            details.append(("Merchant mappings created", result.merchants_created))
        emit_human_result(
            compose_human_result(
                [
                    build_summary(
                        details,
                        title=(
                            "File commit partially completed"
                            if result.errors or result.skipped
                            else "File categorizations committed"
                        ),
                    )
                ],
                disclosures=tuple(
                    f"{err['transaction_id']}: {err['reason']}"
                    for err in result.error_details
                ),
            ),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )

    envelope = build_envelope(
        data=result.to_payload(),
        sensitivity="medium",
        actions=[
            "Use `moneybin transactions categorize rules list` to review "
            "auto-created rules",
            "Use `moneybin transactions categorize pending` to fetch the next batch",
        ],
    )
    if result.errors > 0:
        envelope = envelope.with_error(
            ErrorDetail(
                message=f"{result.errors} item(s) failed to categorize",
                code=error_codes.TRANSACTION_CATEGORIZATION_ERRORS,
            )
        )
    render_or_json(
        envelope,
        output,
        render_fn=_render_table,
        cli_actor="categorize_commit_from_file",
    )

    if result.errors > 0 or result.skipped > 0:
        raise typer.Exit(1)
