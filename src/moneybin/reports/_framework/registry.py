"""Discover ``@report`` runners and register them on the CLI and catalog.

In-tree reports are collected from an explicit list (the ``definitions``
package's exports); ``discover_reports`` scans a module's members for the same
``_report_spec`` marker. Extensions join the process-local catalog and their
own Typer app through ``register_extension_reports`` without touching MCP. The
MCP surface has one generic catalog/runner independent of report count.

Cold-start: ``cli_register`` defers ``execute``/``sqlglot``.
"""

from __future__ import annotations

from collections.abc import Iterable
from types import ModuleType
from typing import TYPE_CHECKING, cast

from moneybin.reports._framework.contract import USER_NAMESPACE, ReportSpec, Runner

if TYPE_CHECKING:
    import typer
    from fastmcp import FastMCP

_extension_reports: dict[str, ReportSpec] = {}


def register_extension_report(spec: ReportSpec) -> None:
    """Add one discovered SQL-backed extension report by stable full ID.

    The ``user:`` namespace is refused. ``report_tier`` reads the namespace, so
    an extension shipping ``user:x`` would appear on every surface as the
    caller's own saved report — and the user tier is the one whose class map is
    *derived* from its SQL at save time, never declared. A ``@report`` runner
    declares each column's class, so admitting one here would publish an
    author-declared masking floor as a derived one, which is the widening
    ``.claude/rules/reports.md`` exists to prevent.
    """
    _refuse_reserved_namespace(spec)
    if spec.report_id in _extension_reports:
        raise ValueError(f"duplicate extension report_id: {spec.report_id}")
    _extension_reports[spec.report_id] = spec


def _refuse_reserved_namespace(spec: ReportSpec) -> None:
    """Reject an ID claiming the user tier's namespace."""
    if spec.report_id.startswith(f"{USER_NAMESPACE}:"):
        raise ValueError(
            f"extension report_id may not use the reserved "
            f"'{USER_NAMESPACE}:' namespace: {spec.report_id}"
        )


def register_extension_reports(
    runners: Iterable[Runner], app: typer.Typer
) -> list[ReportSpec]:
    """Register extension runners in the process catalog and their own CLI app."""
    from moneybin.reports._framework.catalog import get_report_catalog
    from moneybin.reports._framework.cli_register import register_report_cli

    specs = [spec_of(runner) for runner in runners]
    # Checked with the duplicate IDs below, not left to the per-spec call: this
    # function commits nothing until the whole batch validates, and a package
    # whose third report claims `user:` must not leave its first two in the
    # process catalog with no CLI command beside them.
    for spec in specs:
        _refuse_reserved_namespace(spec)
    batch_ids = [spec.report_id for spec in specs]
    duplicate_ids = {
        report_id for report_id in batch_ids if batch_ids.count(report_id) > 1
    }
    current_ids = {report.report_id for report in get_report_catalog().list()}
    duplicate_ids.update(current_ids.intersection(batch_ids))
    if duplicate_ids:
        raise ValueError(
            f"duplicate extension report_id: {', '.join(sorted(duplicate_ids))}"
        )

    for spec in specs:
        register_extension_report(spec)
    for spec in specs:
        register_report_cli(spec, app)
    return specs


def extension_report_specs() -> tuple[ReportSpec, ...]:
    """Return explicitly registered extension reports in deterministic ID order."""
    return tuple(_extension_reports[key] for key in sorted(_extension_reports))


def spec_of(runner: Runner) -> ReportSpec:
    spec = getattr(runner, "_report_spec", None)
    if not isinstance(spec, ReportSpec):
        name = getattr(runner, "__name__", repr(runner))
        raise ValueError(f"{name} is not a @report runner (missing _report_spec).")
    return spec


def register_reports_cli(
    runners: Iterable[Runner], app: typer.Typer
) -> list[ReportSpec]:
    """Register ``runners`` on the CLI surface only (the CLI wires Typer alone)."""
    from moneybin.reports._framework.cli_register import register_report_cli

    specs = [spec_of(r) for r in runners]
    for spec in specs:
        register_report_cli(spec, app)
    return specs


def register_generic_reports_tool(mcp: FastMCP) -> None:
    """Register the single standard ``reports`` MCP contract."""
    from moneybin.mcp._registration import register
    from moneybin.mcp.tools.reports import reports

    register(
        mcp,
        reports,
        "reports",
        "Browse registered financial reports or run one by stable report ID. "
        "Omit `report_id` to return catalog metadata; supply it to execute a "
        "registered read-only report. Amounts are in the currency named by "
        "`summary.display_currency`; set `display_currency` to price a report's "
        "rows into one currency, which defaults to the profile's home currency. "
        "`summary.applied_rates` names the exact rate, source, and date behind "
        "any converted figure, and `summary.home_currency` names the home "
        "currency actually priced into a home-basis column such as "
        "`net_worth_home`, absent when no conversion put a value in one. "
        "A report that cannot be priced stays segmented "
        "per currency and says why in `summary.degraded_reason`. Its `status` "
        "filter, where it has one, selects before conversion. "
        "This tool never accepts SQL; use "
        "`sql_query` separately for arbitrary read-only SQL.",
    )


def discover_reports(module: ModuleType) -> list[Runner]:
    """Return the ``@report`` runners exported by ``module``, in definition order.

    Scans the module's attributes for the ``_report_spec`` marker; de-duplicates
    while preserving first-seen order (a runner re-exported under two names
    registers once).
    """
    seen: set[int] = set()
    runners: list[Runner] = []
    for obj in vars(module).values():
        if callable(obj) and hasattr(obj, "_report_spec") and id(obj) not in seen:
            seen.add(id(obj))
            runners.append(cast("Runner", obj))
    return runners
