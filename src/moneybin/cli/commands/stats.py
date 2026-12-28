"""Stats command for MoneyBin CLI.

Displays the usage totals saved in the app.metrics table.
"""

import json
import logging
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, datetime
from itertools import groupby
from typing import Annotated, Any

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    abort_cli_error,
    get_terminal_policy,
    handle_cli_errors,
)
from moneybin.database import get_database
from moneybin.tables import METRICS
from moneybin.temporal import format_utc
from moneybin.utils.parsing import parse_duration

logger = logging.getLogger(__name__)


# The leading words `str.title()` gets wrong. AGENTS.md writes acronyms in
# caps, and a line reading `Mcp` under the MCP header is the one place a user
# sees this word.
_ACRONYM_CASING = {
    "db": "DB",
    "mcp": "MCP",
    "sqlmesh": "SQLMesh",
}


def _scope_description(since: str | None, metric: str | None) -> str:
    """The scope line shared by the empty and populated headers (requirement 1)."""
    parts: list[str] = []
    if metric:
        parts.append(f"metric family '{metric}'")
    if since:
        parts.append(f"last {since}")
    if not parts:
        return "All recorded metrics"
    return "Recorded metrics — " + ", ".join(parts)


def _leading_word(metric_name: str) -> str:
    """The first word after the ``moneybin_`` namespace, cased for a reader."""
    word = metric_name.removeprefix("moneybin_").split("_", 1)[0]
    return _ACRONYM_CASING.get(word, word.title())


def _label(metric_name: str, labels_json: str) -> str:
    """The metric's name plus whatever distinguishes this row (requirement 23).

    ``app.metrics`` partitions on the label set, so one metric is as many rows
    as it has label combinations. Printing the name alone renders those as the
    same words repeated against different numbers, which reads as a display
    bug rather than as two dimensions of one measurement.
    """
    # The leading word takes its casing from `_ACRONYM_CASING` rather than
    # from a second `.title()` — otherwise the MCP header sits above a line
    # that reads `Mcp`.
    _, _, rest = metric_name.removeprefix("moneybin_").partition("_")
    display = _leading_word(metric_name)
    if rest:
        display = f"{display} {rest.replace('_', ' ').title()}"
    try:
        labels: dict[str, str] = json.loads(labels_json) if labels_json else {}
    except json.JSONDecodeError:
        # A row whose labels column holds something this version cannot parse
        # still has a name and a value worth printing. The dimension is what is
        # lost, not the line.
        logger.debug(f"Unparseable labels for {metric_name}", exc_info=True)
        return display
    if not labels:
        return display
    # Requirement 16 keeps identifier-shaped copy away from a reader, and
    # requirement 1 calls `key=value` a table spelled badly. The label *name*
    # is renderer-authored copy and gets spelled as prose; the label *value* is
    # the recorded dimension and prints as stored, the way a table cell does.
    dimensions = ", ".join(
        f"{key.replace('_', ' ')}: {value}" for key, value in sorted(labels.items())
    )
    return f"{display} ({dimensions})"


def _value(metric_type: str, value: float, snapshots: int) -> str:
    """The right-hand side of one summary line.

    ``snapshots`` counts the sessions that recorded this series, since each
    process saves its counters once.
    """
    if metric_type == "counter":
        return f"{value:,.0f} total"
    if metric_type == "histogram":  # every one the registry declares is a duration
        sessions = "session" if snapshots == 1 else "sessions"
        return f"{value:,.2f} s over {snapshots:,} {sessions}"
    return f"{value:,.2f}"


def _grouped(
    rows: Sequence[Sequence[Any]],
    domains: Mapping[str, str],
) -> Iterable[tuple[str, list[tuple[str, str]]]]:
    """Summary pairs per domain, in the order the registry declares them.

    Grouped by the registry's declaration rather than the name's leading word
    (requirement 25): one subsystem's metrics carry several prefixes.
    """
    order = {name: rank for rank, name in enumerate(domains)}
    ranked = sorted(rows, key=lambda row: order[str(row[0])])
    for domain, group in groupby(ranked, key=lambda row: domains[str(row[0])]):
        yield (
            domain,
            [
                (
                    _label(str(row[0]), str(row[2])),
                    _value(str(row[1]), float(row[3]), int(row[4])),
                )
                for row in group
            ],
        )


def stats_command(
    since: Annotated[
        str | None,
        typer.Option("--since", help="Time window (e.g., 7d, 24h)"),
    ] = None,
    metric: Annotated[
        str | None,
        typer.Option("--metric", help="Filter to a metric family (e.g., import)"),
    ] = None,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show how often MoneyBin's main operations ran, failed, and took."""
    # Deferred, matching every other CLI reference to the registry: importing it
    # at module scope pulls prometheus_client into every command's startup.
    from moneybin.metrics.registry import METRIC_DOMAINS

    # `app.metrics` keeps rows of counters that no longer exist.
    where_clauses = ["list_contains(?, metric_name)"]
    params: list[list[str] | str | datetime] = [list(METRIC_DOMAINS)]

    if since:
        try:
            delta = parse_duration(since)
        except ValueError as e:
            abort_cli_error(e, output=output, exit_code=2)
        cutoff = datetime.now(tz=UTC) - delta
        where_clauses.append("recorded_at >= ?")
        params.append(cutoff)

    if metric:
        escaped = metric.replace("!", "!!").replace("%", "!%").replace("_", "!_")
        where_clauses.append("metric_name LIKE ? ESCAPE '!'")
        params.append(f"%{escaped}%")

    where_sql = " AND ".join(where_clauses)

    with handle_cli_errors():
        with get_database(read_only=True) as db:
            # Each row holds one session's numbers, so counters and durations add
            # up; a gauge is the current state, so its latest value wins.
            try:
                rows = db.execute(
                    f"""
                    SELECT metric_name, metric_type, labels,
                           CASE
                               WHEN metric_type = 'gauge'
                               THEN arg_max(value, recorded_at)
                               ELSE SUM(value)
                           END AS current_value,
                           COUNT(*) AS snapshot_count,
                           MAX(recorded_at) AS last_recorded
                    FROM {METRICS.full_name}
                    WHERE {where_sql}
                    GROUP BY metric_name, metric_type, labels
                    ORDER BY metric_name, labels
                    """,  # noqa: S608  # where_sql is built from validated fragments
                    params,
                ).fetchall()
            except Exception:  # app.metrics table may not exist yet
                logger.debug("Failed to query app.metrics", exc_info=True)
                rows = []

            if output == OutputFormat.JSON:
                # Not `render_or_json`: operations metadata, judged by
                # disclosure rather than by column class (security.md). The
                # checkable condition is registry-boundedness — every metric
                # name and label here is declared in `metrics/registry.py` and
                # every value is numeric, so there is no free text for a typed
                # transform to mask. A metric that ever carries a free-text
                # label voids this exemption and the command must migrate.
                result = {
                    "metrics": [
                        {
                            "name": row[0],
                            "type": row[1],
                            "labels": row[2],
                            "value": row[3],
                            "snapshots": row[4],
                            "last_recorded": format_utc(row[5]) if row[5] else None,
                        }
                        for row in rows
                    ]
                }
                typer.echo(json.dumps(result, indent=2))
                return

            if not rows:
                # Left on stdout deliberately. `render_note` would be the
                # coherent move if the tree had one empty-result idiom, but it
                # has three — `transactions/list_.py:211` echoes to stdout,
                # `accounts/__init__.py:418` to stderr, `transactions/tags.py`
                # logs — so moving this one settles nothing and silently
                # changes what `moneybin stats > file` writes. Requirements
                # 23-25 are about the rendering of metrics that exist.
                emit_human_result(
                    compose_human_result([
                        build_summary(
                            [
                                ("Scope", _scope_description(since, metric)),
                                ("Result", "No metrics recorded yet."),
                                ("Next", "Run an import, refresh, or report."),
                            ],
                            title="Metrics",
                        )
                    ]),
                    policy=get_terminal_policy(no_pager=no_pager),
                    finite_read=True,
                    no_pager=no_pager,
                )
                return

            grouped = list(_grouped(rows, METRIC_DOMAINS))
            metric_count = sum(len(pairs) for _, pairs in grouped)
            header = build_summary(
                [
                    ("Scope", _scope_description(since, metric)),
                    (
                        "Recorded",
                        f"{metric_count:,} across "
                        f"{len(grouped)} domain{'s' if len(grouped) != 1 else ''}",
                    ),
                ],
                title="Metrics",
            )
            parts = [header] + [
                build_summary(pairs, title=domain) for domain, pairs in grouped
            ]
            emit_human_result(
                compose_human_result(parts),
                policy=get_terminal_policy(no_pager=no_pager),
                finite_read=True,
                no_pager=no_pager,
            )
