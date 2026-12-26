"""R6: the verify surface — the same evidence for every report tier.

``docs/specs/reports-dynamic.md`` R6. This is the *verify* half of "create and
verify": for a report of any tier it returns the query in R9's two forms, the
class and origin of each column, the upstream tables it reads, and whether it
could be materialized.

It reads a report's contract; it never runs one. The runner is invoked to
*build* its SELECT (which is the only way to obtain the query for a decorated
report), and the resulting string is rendered for display — never executed.

No MCP identity is assigned here. The handle resolves by the shared reference
contract's order — an exact ``report_id`` first, then an exact name — so a report
whose name is contested by a registry collision (R5) stays inspectable by its
stable ``report_id``.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from pydantic import JsonValue
from sqlglot import exp

from moneybin.database import Database
from moneybin.privacy.report_materialization import materialization_blockers
from moneybin.privacy.sql_lineage import (
    ProjectionSource,
    SqlParseError,
    get_current_schema_snapshot,
    parse_cached,
    resolve_projection_sources,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.catalog import (
    ReportTier,
    get_report_catalog,
    report_columns,
    report_tier,
    validate_report_parameters,
)
from moneybin.reports._framework.contract import OutputColumn, ReportSpec
from moneybin.reports._framework.derive import type_sentinel
from moneybin.reports._framework.provenance import SqlForms, render_sql_forms
from moneybin.temporal import format_utc

logger = logging.getLogger(__name__)

type ColumnOrigin = Literal["upstream", "computed", "undetermined"]
"""Where one output column's value comes from.

``upstream`` — a passthrough of one named column. ``computed`` — an expression,
so no single upstream column describes it. ``undetermined`` — the value could
not be traced to its source.
"""

type GraduationState = Literal["eligible", "blocked", "already_materialized"]
"""Whether this report could become a SQLMesh ``reports.*`` model.

``eligible`` — a saved report that could. ``blocked`` — a saved report that
could not, with the reason in ``graduation_blockers``. ``already_materialized``
— a runner-backed report, which is a `reports.*` model today.
"""


@dataclass(frozen=True, slots=True)
class ColumnProvenance:
    """One output column's class and where its value descends from."""

    column: str
    data_class: DataClass
    origin: ColumnOrigin
    upstream: str | None


@dataclass(frozen=True, slots=True)
class ReportExplanation:
    """Everything the verify surface returns about one report, any tier."""

    report_id: str
    name: str
    description: str
    tier: ReportTier
    sql: str | None
    sql_template: str | None
    withheld_parameters: tuple[str, ...]
    sql_suppressed_by: tuple[str, ...]
    columns: tuple[ColumnProvenance, ...]
    lineage: tuple[str, ...]
    degraded_reason: str | None
    """Why a saved report can no longer be read or run, or ``None``."""
    updated_at: str | None
    graduation: GraduationState
    graduation_blockers: tuple[str, ...]

    @property
    def sensitivity(self) -> Literal["low", "medium"]:
        """The tier this explanation's own text carries.

        A saved report's name, description, and SQL are user-authored free text —
        ``USER_NOTE``, MEDIUM. A built-in's are authored in the repo and
        reviewed. Same reasoning as ``catalog_sensitivity``, applied to the one
        surface that publishes a report's query verbatim.
        """
        return "medium" if self.tier == "user" else "low"


@dataclass(frozen=True, slots=True)
class _Freshness:
    """Stored state of a saved report; every field absent for a repo file."""

    degraded_reason: str | None = None
    updated_at: str | None = None


def explain_report(
    db: Database, *, handle: str, parameters: Mapping[str, JsonValue]
) -> ReportExplanation:
    """Explain the report ``handle`` names — a ``report_id`` or an exact name.

    Archived reports resolve like any other: archiving suppresses catalog noise
    rather than revoking access (R5), so a report a user hid must still be
    inspectable — otherwise archiving would quietly delete the evidence trail.
    """
    return explain_spec(
        db, get_report_catalog(db).resolve(handle), parameters=parameters
    )


def explain_spec(
    db: Database, report: ReportSpec, *, parameters: Mapping[str, JsonValue]
) -> ReportExplanation:
    """Explain one already-resolved report.

    Split from :func:`explain_report` at the resolution seam so the evidence is
    assembled from a ``ReportSpec`` alone — the same input every tier
    reduces to, which is what makes "the same evidence for every tier" a
    property of the code rather than a claim about it.
    """
    tier = report_tier(report)
    freshness = _freshness(db, report) if tier == "user" else _Freshness()
    forms = _sql_forms(db, report, parameters=parameters, tier=tier)
    query_sql = forms.sql_template
    graduation, blockers = _graduation(report, query_sql, tier=tier)
    columns, unreadable = report_columns(db, report)

    return ReportExplanation(
        report_id=report.report_id,
        name=report.name,
        description=report.description,
        tier=tier,
        sql=forms.sql,
        sql_template=query_sql,
        withheld_parameters=forms.withheld_parameters,
        sql_suppressed_by=forms.suppressed_by,
        columns=_column_provenance(db, columns, query_sql=query_sql),
        lineage=report.semantics.provenance,
        degraded_reason=freshness.degraded_reason
        or (None if unreadable is None else str(unreadable)),
        updated_at=freshness.updated_at,
        graduation=graduation,
        graduation_blockers=blockers,
    )


def _sql_forms(
    db: Database,
    report: ReportSpec,
    *,
    parameters: Mapping[str, JsonValue],
    tier: ReportTier,
) -> SqlForms:
    """Build the query's two forms."""
    unbound = _unbound(report, parameters) if tier == "user" else ()
    validated = validate_report_parameters(
        report, {**parameters, **{name: _sentinel(report, name) for name in unbound}}
    )
    return render_sql_forms(report.runner(db, **validated), unbound=unbound)


def _unbound(
    report: ReportSpec, parameters: Mapping[str, JsonValue]
) -> tuple[str, ...]:
    """Required parameters the caller supplied no value for.

    Only the user tier reaches this. Its SQL is a stored template, so a missing
    value can render as its ``$name`` placeholder. The other tiers have no
    template — ``spec.runner(db, **params)`` raises on a missing keyword argument
    before a query exists, and a sentinel would fail the runner's own validation
    or ID resolution instead — so they require every ``required`` parameter and
    return a validation error naming the missing ones.
    """
    return tuple(
        parameter.name
        for parameter in report.params
        if parameter.required and parameter.name not in parameters
    )


def _sentinel(report: ReportSpec, name: str) -> JsonValue:
    """A type-valid stand-in so parameter validation still runs on the rest.

    The value is never rendered: :func:`render_sql_forms` withholds every
    ``unbound`` name and suppresses the executed form entirely, so this only
    has to satisfy the type check. A saved report's annotations always come from
    ``annotation_of``, so the sentinel table always covers them.
    """
    declared = next(parameter for parameter in report.params if parameter.name == name)
    return type_sentinel(declared.annotation)  # type: ignore[return-value]  # a JSON scalar by construction


def _freshness(db: Database, report: ReportSpec) -> _Freshness:
    """Read the stored row's state, which a spec cannot carry."""
    from moneybin.reports._framework.dynamic import spec_from_row
    from moneybin.repositories.user_reports_repo import UserReportsRepo

    row = UserReportsRepo(db).get(report.report_id)
    if row is None:
        return _Freshness()
    dynamic = spec_from_row(db, row)
    updated_at = row.get("updated_at")
    return _Freshness(
        degraded_reason=dynamic.degraded_reason,
        updated_at=None if updated_at is None else format_utc(updated_at),
    )


def _column_provenance(
    db: Database, declared: Sequence[OutputColumn], *, query_sql: str | None
) -> tuple[ColumnProvenance, ...]:
    """Join each output column to the projection it came from.

    A packaged report's classes are the declared ones redaction applies, never a
    second derivation that could disagree. Provenance may be absent; the class
    never is.
    """
    sources = _projection_sources(db, query_sql)
    columns: list[ColumnProvenance] = []
    for column in declared:
        source = sources.get(column.name)
        origin: ColumnOrigin
        if source is None:
            origin, upstream = "undetermined", None
        elif source.passthrough:
            origin, upstream = "upstream", source.upstream
        else:
            origin, upstream = "computed", None
        columns.append(
            ColumnProvenance(
                column=column.name,
                data_class=column.data_class,
                origin=origin,
                upstream=upstream,
            )
        )
    return tuple(columns)


def _projection_sources(
    db: Database, query_sql: str | None
) -> dict[str, ProjectionSource]:
    """Resolve the query's projections, or nothing if it cannot be read."""
    if query_sql is None:
        return {}
    try:
        return resolve_projection_sources(
            parse_cached(query_sql), get_current_schema_snapshot(db)
        )
    except SqlParseError:
        logger.warning("report inspection: query does not parse; provenance omitted")
        return {}


def _graduation(
    report: ReportSpec, query_sql: str, *, tier: ReportTier
) -> tuple[GraduationState, tuple[str, ...]]:
    """Whether this report could become a SQLMesh ``reports.*`` model.

    The save allowlist is deliberately wider than materialization's: composing
    on top of a built-in report is real value, and the graduation promise is
    explicitly conditional. The obligation is honesty, not restriction — so a
    report that runs correctly today and can never be materialized says so, with
    the specific reason.
    """
    if tier != "user":
        return "already_materialized", ()
    report_id = report.report_id
    try:
        tree = parse_cached(query_sql)
    except SqlParseError:
        return "blocked", (f"{report_id}: the stored query no longer parses.",)
    if not isinstance(tree, exp.Query):
        return "blocked", (f"{report_id}: the stored query is not a SELECT.",)
    blockers = materialization_blockers(tree, report_id)
    return ("blocked", blockers) if blockers else ("eligible", ())
