"""Catalog, runner, and lifecycle subcommands spanning all three report tiers.

R5 of ``docs/specs/reports-dynamic.md``. ``list`` and ``run`` are the CLI twins
of the shipped ``reports`` MCP catalog/runner and serve every tier;
``create`` / ``set`` / ``delete`` are the lifecycle capability, which owns only the user tier because a built-in is a file in the repo.

These are CLI-only by design: no MCP identity is named for a lifecycle verb.
Each is a thin wrapper over :class:`UserReportsService`.
"""

from __future__ import annotations

from collections import Counter
from pathlib import Path
from textwrap import shorten
from typing import Any, Literal

import typer

from moneybin import error_codes
from moneybin.cli.filters import include_archived_option, limit_option
from moneybin.cli.output import (
    CLI_MAX_ROWS,
    OutputFormat,
    display_currency_option,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
    wide_option,
)
from moneybin.cli.render import (
    build_code,
    build_rows,
    build_summary,
    compose_human_result,
    format_instant,
    infer_columns,
)
from moneybin.cli.utils import (
    format_cli_attention,
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.temporal import parse_utc

_PARAM_BIND_HELP = (
    "Parameter value as key=value; repeat for multiple values. "
    "Values are coerced to the report's declared type."
)
_PARAM_DECLARE_HELP = (
    "Parameter declaration as name[:type][=default]; repeat for multiple. "
    "Types: str (default), int, float, bool, date, decimal. "
    "A parameter is required unless it declares a default."
)

# Every lifecycle response names one report by its minted id and its user-authored
# name. Declared once because the four of them return the same two things.
_LIFECYCLE_CLASSES = [DataClass.RECORD_ID.value, DataClass.USER_NOTE.value]


def reports_list(
    include_archived: bool = include_archived_option,
    tier: str | None = typer.Option(
        None,
        "--tier",
        help="Show one tier only: builtin, extension, or user.",
    ),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List every registered report — built-in, extension, and saved."""
    from moneybin.reports._framework.catalog import (
        catalog_classes_returned,
        catalog_sensitivity,
        catalog_to_payload,
        open_report_catalog,
    )

    if tier is not None and tier not in ("builtin", "extension", "user"):
        raise typer.BadParameter(
            "tier must be builtin, extension, or user", param_hint="--tier"
        )

    with handle_cli_errors(cli_actor="reports_list"):
        # Widen-and-mark, the same shape as `accounts list --include-archived`:
        # one answer to "show me the hidden ones" across the CLI rather than one
        # per command group. The catalog always spans archived rows so they stay
        # runnable; this decides only what a *listing* shows.
        with open_report_catalog() as (catalog, db):
            payload = catalog_to_payload(catalog, db, include_archived=include_archived)
            # Over the whole catalog: a name is refused even when its twin is
            # archived or outside `--tier`.
            claims = Counter(report.name for report in catalog.list(archived=None))

    entries = [entry for entry in payload.reports if tier is None or entry.tier == tier]
    # After `--tier`, not before: the envelope has to describe the rows it
    # carries, and `--tier builtin` drops every user-authored name.
    sensitivity = catalog_sensitivity(entries)

    def _render_text(_: ResponseEnvelope[Any]) -> None:
        if not entries:
            policy = get_terminal_policy(no_pager=no_pager)
            emit_human_result(
                build_summary(
                    [("Reports", "No reports match this scope.")],
                    title=(
                        "Try: moneybin reports create --help"
                        if include_archived
                        else "Try: moneybin reports list --include-archived"
                    ),
                ),
                policy=policy,
                finite_read=True,
                no_pager=no_pager,
            )
            return
        policy = get_terminal_policy(no_pager=no_pager)
        # Built-in is the ordinary case, so the tier earns its width only when a
        # listing mixes tiers. Archived is a state of the user tier.
        tiers = [
            f"{entry.tier} [archived]" if entry.archived else entry.tier
            for entry in entries
        ]
        show_tier = set(tiers) != {"builtin"}
        # `name` leads: it is the handle `run`, `explain`, and `export` take. A
        # name two reports share is refused, so those rows show their full id.
        ids = [entry.report_id if claims[entry.name] > 1 else None for entry in entries]
        show_ids = any(ids)
        columns = [
            "name",
            *(["id"] if show_ids else []),
            *(["tier"] if show_tier else []),
            "description",
        ]
        # Cut to one line here: as an unwrappable column the description would
        # take its width from the names. Each column costs three, the frame one.
        room = policy.width - max(len(entry.name) for entry in entries) - 7
        if show_tier:
            room -= max(len(tier) for tier in tiers) + 3
        if show_ids:
            room -= max(len(report_id or "-") for report_id in ids) + 3
        emit_human_result(
            build_rows(
                columns,
                [
                    (
                        entry.name,
                        *([report_id] if show_ids else []),
                        *([shown_tier] if show_tier else []),
                        shorten(
                            entry.description.strip().partition("\n\n")[0],
                            width=max(room, 20),
                            placeholder="…",
                            break_on_hyphens=False,
                        ),
                    )
                    for entry, report_id, shown_tier in zip(
                        entries, ids, tiers, strict=True
                    )
                ],
                nowrap=["id"] if show_ids else None,
                framing=[
                    "Run 'moneybin reports explain <name>' for parameters and details",
                    *(
                        ["Where an id is shown, use it: another report has that name"]
                        if show_ids
                        else []
                    ),
                ],
                terminal=policy,
            ),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )

    render_or_json(
        build_envelope(
            data=[entry.model_dump(mode="json") for entry in entries],
            sensitivity=sensitivity,
            total_count=len(entries),
            returned_count=len(entries),
            classes_returned=catalog_classes_returned(sensitivity),
        ),
        output,
        render_fn=_render_text,
        cli_actor="reports_list",
        # A bare-list payload carries no annotations, so the audit event would
        # record no classes at all for a response holding user-authored names.
        classes_returned=catalog_classes_returned(sensitivity),
    )


def reports_run(
    handle: str = typer.Argument(..., help="Report ID or name, any tier."),
    param: list[str] | None = typer.Option(None, "--param", help=_PARAM_BIND_HELP),
    limit: int | None = limit_option(
        None,
        # Built from the constant, not restated: a cap the help contradicts is
        # how a truncated financial answer comes to read as a complete one.
        detail=f". Default: {CLI_MAX_ROWS:,}",
    ),
    display_currency: str | None = display_currency_option,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    wide: bool = wide_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Run one registered report by ID or name."""
    from moneybin.cli.report_params import parse_report_parameters
    from moneybin.reports._framework.catalog import (
        get_report_catalog,
        profile_home_currency,
        report_tier,
    )
    from moneybin.reports._framework.cli_register import (
        column_view,
        grouped_columns,
        money_columns,
        numeric_columns,
        percent_columns,
        render_report_result,
    )

    with handle_cli_errors(cli_actor="reports_run"):
        with get_database(read_only=True) as db:
            catalog = get_report_catalog(db)
            parameters = parse_report_parameters(catalog, handle, param)
            # Resolved here rather than inside the renderer: the catalog needs
            # an open database to build a user-tier spec, and this is the only
            # scope that has one. `run` reaches built-ins too, so without it a
            # report would render its amounts one way through `reports spending-trend`
            # and another through `reports run spending-trend`.
            spec = catalog.resolve(handle)
            money = money_columns(spec)
            numeric = numeric_columns(spec)
            grouped = grouped_columns(spec)
            from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

            reporting_timezone = None
            percent = percent_columns(spec)
            result = catalog.execute(
                db,
                report_id=handle,
                parameters=parameters,
                limit=CLI_MAX_ROWS if limit is None else limit,
                display_currency=display_currency,
                home_currency=profile_home_currency(db),
            )
            from datetime import datetime

            if output != OutputFormat.JSON and any(
                isinstance(value, datetime)
                for row in result.records
                for value in row.values()
            ):
                reporting_timezone = ProfileSettingsRepo(db).get_reporting_timezone()
            # Resolved inside the database scope for the same reason `money` is:
            # a user-tier spec is built from a row, and this is the only scope
            # holding the connection that builds it.
            view = column_view(
                spec,
                result.columns,
                parameters=parameters,
                wide=wide,
                display_currency=result.display_currency,
            )
    framing: tuple[str, ...] = ()
    if report_tier(spec) == "user":
        # A saved report declares no rendering, so they are read exactly as `sql query` reads its own.
        # An extension report that declares nothing still prints as stored.
        inferred = infer_columns(result.columns, result.records, result.output_classes)
        money, numeric, grouped = inferred.money, inferred.numeric, inferred.grouped
        framing = inferred.framing
    render_report_result(
        result,
        output,
        cli_actor="reports_run",
        reporting_timezone=reporting_timezone,
        money=money,
        numeric=numeric,
        grouped=grouped,
        percent=percent,
        quiet=quiet,
        columns=view.columns,
        implied_currency=view.implied_currency,
        framing=framing,
        placeholder=view.placeholder,
        fit=view.fit,
        optional=view.optional,
        no_pager=no_pager,
    )


def reports_explain(
    handle: str = typer.Argument(..., help="Report ID or name, any tier."),
    param: list[str] | None = typer.Option(None, "--param", help=_PARAM_BIND_HELP),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # the evidence IS the output
    no_pager: bool = no_pager_option,
) -> None:
    """Show a report's query, columns, lineage, and portability.

    Runs nothing. The query is returned in two forms: the executed form with
    parameters rendered as literals, and the stored template with placeholders
    intact. A built-in report's sensitive parameter keeps its placeholder in both.
    """
    from moneybin.cli.report_params import coerce_report_parameters
    from moneybin.reports._framework.catalog import get_report_catalog
    from moneybin.reports._framework.explain import explain_spec

    with handle_cli_errors(cli_actor="reports_explain"):
        with get_database(read_only=True) as db:
            # Resolved here and handed to `explain_spec` rather than calling
            # `explain_report`, which would build the catalog a second time —
            # one build derives a spec per saved row.
            catalog = get_report_catalog(db)
            report = catalog.resolve(handle)
            parameters = coerce_report_parameters(report, param)
            explanation = explain_spec(db, report, parameters=parameters)
            from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

            reporting_timezone = (
                ProfileSettingsRepo(db).get_reporting_timezone()
                if output != OutputFormat.JSON and explanation.updated_at is not None
                else None
            )

    def _render_text(_: ResponseEnvelope[Any]) -> None:
        policy = get_terminal_policy(no_pager=no_pager)
        parts: list[object] = [
            build_summary(
                [
                    ("Report", explanation.report_id),
                    ("Tier", explanation.tier),
                    ("Description", explanation.description or "-"),
                    ("Parameters", ", ".join(p.name for p in report.params) or "-"),
                    ("Reads", ", ".join(explanation.lineage) or "-"),
                    ("Graduation", explanation.graduation),
                    (
                        "Updated",
                        format_instant(
                            parse_utc(explanation.updated_at),
                            reporting_timezone=reporting_timezone,
                        )
                        if explanation.updated_at is not None
                        else "-",
                    ),
                ],
                title="Report explanation",
            ),
            build_rows(
                ["column", "class", "origin", "upstream"],
                [
                    (
                        column.column,
                        column.data_class.value,
                        column.origin,
                        column.upstream or "-",
                    )
                    for column in explanation.columns
                ],
                terminal=policy,
            ),
        ]
        disclosures = [
            format_cli_attention(blocker, policy=policy)
            for blocker in explanation.graduation_blockers
        ]
        if explanation.degraded_reason:
            disclosures.append(
                format_cli_attention(explanation.degraded_reason, policy=policy)
            )
        if explanation.withheld_parameters:
            disclosures.append(
                "Withheld from the rendered SQL (classed above the lowest tier): "
                f"{', '.join(explanation.withheld_parameters)}"
            )
        if explanation.sql_suppressed_by:
            disclosures.append(
                "No executed form — supply a value for "
                f"{', '.join(explanation.sql_suppressed_by)} with --param"
            )
        # A code block, never `build_summary`: a summary value reflows as
        # prose (rule 10 treats a code block as data), which breaks
        # identifiers mid-token exactly the way a path value does. It rides
        # inside the one renderable so the pager holds the whole answer.
        for label, form in (
            ("SQL", explanation.sql),
            ("Template", explanation.sql_template),
        ):
            if form is not None:
                parts.append(build_code(f"\n{label}:\n{form}"))
        emit_human_result(
            compose_human_result(parts, disclosures=disclosures),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )

    render_or_json(
        build_envelope(
            data={
                "report_id": explanation.report_id,
                "name": explanation.name,
                "tier": explanation.tier,
                "sql": explanation.sql,
                "sql_template": explanation.sql_template,
                "withheld_parameters": list(explanation.withheld_parameters),
                "sql_suppressed_by": list(explanation.sql_suppressed_by),
                "columns": [
                    {
                        "column": column.column,
                        "data_class": column.data_class.value,
                        "origin": column.origin,
                        "upstream": column.upstream,
                    }
                    for column in explanation.columns
                ],
                "lineage": list(explanation.lineage),
                "degraded_reason": explanation.degraded_reason,
                "updated_at": explanation.updated_at,
                "graduation": explanation.graduation,
                "graduation_blockers": list(explanation.graduation_blockers),
            },
            sensitivity=explanation.sensitivity,
            classes_returned=_explanation_classes(explanation.sensitivity),
        ),
        output,
        render_fn=_render_text,
        cli_actor="reports_explain",
        # The name, description, and verbatim SQL of a *saved* report are
        # user-authored text; a bare-dict payload declares nothing on its own.
        classes_returned=_explanation_classes(explanation.sensitivity),
    )


def _explanation_classes(sensitivity: Literal["low", "medium"]) -> list[str]:
    """The classes an explanation's own prose carries, by the tier it reports."""
    from moneybin.reports._framework.catalog import catalog_classes_returned

    return catalog_classes_returned(sensitivity)


def reports_create(
    name: str = typer.Argument(..., help="Report name: lowercase slug, unique."),
    sql: str | None = typer.Option(
        None, "--sql", help="The report's read-only SELECT."
    ),
    sql_file: Path | None = typer.Option(
        None, "--sql-file", help="Read the SELECT from a file instead of --sql."
    ),
    description: str | None = typer.Option(
        None, "--description", help="What the report answers."
    ),
    param: list[str] | None = typer.Option(None, "--param", help=_PARAM_DECLARE_HELP),
    output: OutputFormat = output_option,
) -> None:
    """Save a query as a durable report.

    Its results hide account numbers the way `moneybin sql query` does.
    """
    from moneybin.cli.report_params import parse_parameter_declaration
    from moneybin.services.user_reports_service import UserReportsService

    # Reading the file and parsing the declarations both sit *inside* the handler:
    # each raises for a reason the user caused, and outside it that reaches them as
    # a bare traceback or a usage error with no JSON envelope.
    with handle_cli_errors(cli_actor="reports_create"):
        query_sql = _query_sql(sql, sql_file)
        params = [parse_parameter_declaration(raw) for raw in param or []]
        with get_database(read_only=False) as db:
            outcome = UserReportsService(db).create(
                name=name,
                query_sql=query_sql,
                description=description,
                params=params,
                actor="cli",
            )

    _render_save(outcome, output, cli_actor="reports_create", verb="Saved")


def reports_set(
    handle: str = typer.Argument(..., help="Report ID or name of a saved report."),
    name: str | None = typer.Option(None, "--name", help="Rename the report."),
    description: str | None = typer.Option(
        None, "--description", help="Replace the description."
    ),
    sql: str | None = typer.Option(None, "--sql", help="Replace the SELECT."),
    sql_file: Path | None = typer.Option(
        None, "--sql-file", help="Read the replacement SELECT from a file."
    ),
    param: list[str] | None = typer.Option(
        None,
        "--param",
        help=f"Replace the whole declared parameter list. {_PARAM_DECLARE_HELP}",
    ),
    clear_params: bool = typer.Option(
        False,
        "--clear-params",
        help="Drop every declared parameter (for SQL with no placeholders left).",
    ),
    archive: bool = typer.Option(
        False, "--archive", help="Hide the report from the default catalog."
    ),
    restore: bool = typer.Option(
        False, "--restore", help="Return an archived report to the catalog."
    ),
    output: OutputFormat = output_option,
) -> None:
    """Update one saved report: rename, re-describe, re-query, archive, restore.

    Changing the SQL or the parameters checks the query again before saving.
    """
    from moneybin.cli.report_params import parse_parameter_declaration
    from moneybin.repositories.user_reports_repo import UNSET
    from moneybin.services.user_reports_service import UserReportsService

    if archive and restore:
        raise typer.BadParameter(
            "--archive and --restore are opposites", param_hint="--archive"
        )
    if clear_params and param:
        raise typer.BadParameter(
            "--clear-params and --param are opposites", param_hint="--clear-params"
        )
    # Reading the file and parsing the declarations both sit inside the handler so
    # a failure the user caused reaches them as a message — or a JSON envelope —
    # rather than a traceback or a usage error. The two flag conflicts above stay
    # outside it: those really are usage errors, and exit 2 is theirs.
    with handle_cli_errors(cli_actor="reports_set"):
        # `is not None`, not truthiness: `--sql ""` must reach the service and be
        # refused as an invalid query, not be silently dropped from the update.
        query_sql = (
            _query_sql(sql, sql_file)
            if (sql is not None or sql_file is not None)
            else None
        )
        fields: dict[str, Any] = {
            "name": UNSET if name is None else name,
            "description": UNSET if description is None else description,
            "query_sql": UNSET if query_sql is None else query_sql,
            # `--clear-params` is the only way to say "no declarations": every
            # `--param` occurrence requires a value, so an omitted option can only
            # mean UNSET, and derivation refuses a declaration the new SQL no
            # longer interpolates — leaving an otherwise-valid update unspellable.
            "params": [] if clear_params else (UNSET if param is None else param),
            "is_active": False if archive else (True if restore else UNSET),
        }
        if all(value is UNSET for value in fields.values()):
            raise typer.BadParameter("nothing to change", param_hint="--name")
        if param is not None:
            fields["params"] = [parse_parameter_declaration(raw) for raw in param]
        with get_database(read_only=False) as db:
            outcome = UserReportsService(db).update(handle, actor="cli", **fields)

    _render_save(outcome, output, cli_actor="reports_set", verb="Updated")


def reports_delete(
    handle: str = typer.Argument(..., help="Report ID or name of a saved report."),
    yes: bool = typer.Option(
        False, "--yes", "-y", help="Delete without the confirmation prompt."
    ),
    output: OutputFormat = output_option,
) -> None:
    """Delete one saved report permanently.

    The audit log keeps the full prior row, so `moneybin system audit undo`
    restores it. To hide a report without deleting it, use `--archive` on
    `reports set`.
    """
    from moneybin.services.user_reports_service import UserReportsService

    with handle_cli_errors(cli_actor="reports_delete"):
        # Resolve on a read-only connection and prompt with it closed. A write
        # connection holds the exclusive DuckDB writer lock for its whole
        # lifetime, so confirming inside one blocks every other writer for an
        # unbounded human wait — every sibling confirm in the CLI prompts first.
        with get_database(read_only=True) as db:
            row = UserReportsService(db).resolve(handle)
        report_id = str(row["report_id"])
        if not yes and not _confirm_delete(row["name"], report_id):
            typer.echo("Delete cancelled.", err=True)
            # Exit 0: declining a confirmation is the requested outcome, not a
            # failure. `cli.md` reserves 1 for "operation ran and failed", and
            # every sibling destructive confirm exits 0 on decline, so a script
            # testing `$?` would read a decline here as an error nowhere else.
            raise typer.Exit(0)
        with get_database(read_only=False) as db:
            # By `report_id`, and the service re-resolves it: the row may have
            # been deleted while the prompt was open, and a stale name must not
            # be what decides which report goes.
            UserReportsService(db).delete(report_id, actor="cli")

    def _render_text(_: ResponseEnvelope[Any]) -> None:
        emit_human_result(
            compose_human_result([
                build_summary(
                    [("Report", str(row["name"])), ("Report ID", report_id)],
                    title="Report deleted",
                )
            ]),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )

    render_or_json(
        build_envelope(
            data={"report_id": report_id, "state": "absent"},
            sensitivity="medium",
            classes_returned=_LIFECYCLE_CLASSES,
        ),
        output,
        render_fn=_render_text,
        cli_actor="reports_delete",
        # `report_id` is an opaque minted id; the report's name reaches the text
        # render, and a bare-dict payload declares neither on its own.
        classes_returned=_LIFECYCLE_CLASSES,
    )


def _confirm_delete(name: object, report_id: str) -> bool:
    """Ask before a permanent delete, failing loudly when nobody can be asked.

    ``typer.confirm`` raises ``typer.Abort`` on EOF, which is what a piped or
    non-TTY invocation without ``--yes`` produces. ``classify_user_error`` does
    not recognize ``Abort``, so letting it escape spends the interaction on a bare
    ``Aborted.`` — no error code, and no JSON envelope for a caller that asked for
    one. Raised as a ``UserError`` instead.

    PATTERN: confirm-abort-envelope — confirmations must refuse when the active
    terminal policy cannot elicit an answer, before reading standard input.
    """
    if not get_terminal_policy().interactive:
        raise UserError(
            "Deleting a saved report needs explicit confirmation.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint="This surface had no way to ask. Re-run with --yes to confirm.",
        )
    try:
        return typer.confirm(f"Delete saved report {name} ({report_id})?", err=True)
    except typer.Abort as e:
        raise UserError(
            "Deleting a saved report needs explicit confirmation.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint="This surface had no way to ask. Re-run with --yes to confirm.",
        ) from e


def _query_sql(sql: str | None, sql_file: Path | None) -> str:
    """Read the report's SELECT from exactly one of the two sources.

    Call this *inside* the caller's ``handle_cli_errors`` block. Which of the two
    sources was supplied is a usage question, and ``BadParameter``'s exit 2 is
    right for it; whether the named file could be read is not — `cli.md` puts a
    failed read at exit 1, and `--output json` is owed an error envelope for one.

    The read raises rather than translating, because the shared classifier already
    has better answers than a local ``BadParameter`` did: ``FileNotFoundError``
    names the missing path, ``PermissionError`` carries the platform's
    Full-Disk-Access advice, and ``UnicodeDecodeError`` — a ``ValueError``, so
    never caught by the ``except OSError`` that used to sit here — classifies as
    invalid input instead of escaping as a traceback.
    """
    if (sql is None) == (sql_file is None):
        raise typer.BadParameter(
            "supply the query with either --sql or --sql-file", param_hint="--sql"
        )
    if sql is not None:
        return sql
    assert sql_file is not None  # noqa: S101  # narrowed by the exclusivity check
    return sql_file.read_text()


def _render_save(
    outcome: Any, output: OutputFormat, *, cli_actor: str, verb: str
) -> None:
    """Render one save outcome."""

    def _render_text(_: ResponseEnvelope[Any]) -> None:
        disclosures = (
            [
                f"Attention: {', '.join(outcome.hidden_columns)} "
                "read as stand-ins, not real account numbers, so filtering on a "
                "full number finds nothing. `moneybin accounts resolve` finds an "
                "account by its number."
            ]
            if outcome.hidden_columns
            else []
        )
        emit_human_result(
            compose_human_result(
                [
                    build_summary(
                        [("Report", outcome.name), ("Report ID", outcome.report_id)],
                        title=f"Report {verb.lower()}",
                    )
                ],
                disclosures=disclosures,
            ),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )

    render_or_json(
        build_envelope(
            data={
                "report_id": outcome.report_id,
                "name": outcome.name,
                "hidden_columns": list(outcome.hidden_columns),
            },
            # `name` is user-authored text, classed USER_NOTE — the same tier the
            # stored column carries, not the AGGREGATE a built-in's name is.
            sensitivity="medium",
            classes_returned=_LIFECYCLE_CLASSES,
        ),
        output,
        render_fn=_render_text,
        cli_actor=cli_actor,
        classes_returned=_LIFECYCLE_CLASSES,
    )
