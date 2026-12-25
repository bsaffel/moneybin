"""The second ``ReportSpec`` constructor: one stored row becomes one report.

``introspect.build_spec`` builds a spec from a decorated runner; this builds the
same frozen dataclass from an ``app.user_reports`` row, so the catalog, the
envelope, and exports serve every tier the same way.

What differs is privacy. A packaged report declares a class per column and is
masked by it; a saved report declares none, because its SQL runs against views
that already hide account numbers (``ReportSpec.is_saved``).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.sql_lineage import (
    SchemaSnapshot,
    SqlParseError,
    get_current_schema_snapshot,
)
from moneybin.reports._framework.contract import (
    SAVED_PARAMETER_CLASS,
    Binding,
    ParamSpec,
    ReportQuery,
    ReportSemantics,
    ReportSpec,
    Runner,
)
from moneybin.reports._framework.derive import (
    annotation_of,
    json_scalar,
    read_tables,
    token_of,
    typed_value,
)

logger = logging.getLogger(__name__)

#: Leading token on ``degraded_reason`` when a stored token no longer decodes —
#: a retired parameter type, or SQL this release's parser refuses.
DEGRADED_UNREADABLE_ROW: Final = "unreadable_row"

#: Leading token on ``degraded_reason`` when undecided duplicate-match proposals
#: leave both rows of a pair in the ledger, so a total over them is provisional
#: (issue #409). Attached by the catalog to every report downstream of
#: ``core.fct_transactions``, packaged or saved.
DEGRADED_PENDING_DEDUP: Final = "pending_dedup_decisions"


@dataclass(frozen=True, slots=True)
class DynamicReport:
    """A spec built from a stored row, plus the row state the spec cannot carry.

    ``archived`` and the two ``degraded`` fields are facts about the *row*, not
    about the report's contract, which is why they live here and not on
    ``ReportSpec`` — a spec that could claim to be archived would be a spec whose
    provenance its own field contradicts.
    """

    spec: ReportSpec
    archived: bool = False
    degraded: bool = False
    degraded_reason: str | None = None


def unknown_semantics(*, provenance: tuple[str, ...] = ()) -> ReportSemantics:
    """Financial semantics for a user query: explicitly unknown.

    MoneyBin cannot derive ``unit``, ``sign``, ``kind`` or the rest from an
    arbitrary ``SELECT``, and defaulting them would publish a claim about the
    user's query that nobody made — an agent reading ``sign: "natural"`` on a
    report whose author flipped the sign gets a confidently wrong answer, which
    is worse than getting none.

    ``provenance`` is the one field that *is* derivable, so it is passed in from
    the SQL rather than stored: it names the tables the query reads, and storing
    a copy would let it drift from the query it describes.
    """
    return ReportSemantics(
        unit=None,
        currency=None,
        sign=None,
        kind="unknown",
        valuation_basis=None,
        fx_basis=None,
        time_basis=None,
        denominator=None,
        comparison_window=None,
        exclusions=(),
        provenance=provenance,
    )


def stored_params(params: Sequence[ParamSpec]) -> list[dict[str, Any]]:
    """Render declared parameters as the ``params`` JSON column."""
    entries: list[dict[str, Any]] = []
    for parameter in params:
        entry: dict[str, Any] = {
            "name": parameter.name,
            "annotation": token_of(parameter.annotation),
        }
        if not parameter.required:
            entry["default"] = json_scalar(parameter.default)
        if parameter.help:
            entry["help"] = parameter.help
        entries.append(entry)
    return entries


def spec_from_row(
    db: Database, row: Mapping[str, Any], *, snapshot: SchemaSnapshot | None = None
) -> DynamicReport:
    """Build one report from a stored ``app.user_reports`` row.

    ``row``'s JSON columns arrive decoded, as ``UserReportsRepo`` returns them.
    ``snapshot`` lets a caller building many specs read the live schema once.
    """
    query_sql = str(row["query_sql"])
    degraded_reason: str | None = None
    try:
        params = declared_params(row.get("params") or ())
        provenance = read_tables(db, query_sql, snapshot=snapshot)
    except (UserError, ValueError, KeyError, SqlParseError) as e:
        # Both steps read stored *text*, written from allowlists by this repo, so
        # this becomes reachable the moment a release retires a parameter type or
        # ships a parser that refuses text an earlier one wrote. Letting it escape
        # takes down the whole catalog, built-ins included. The row stays listed
        # instead, with no parameters, so a run fails rather than executing with
        # values whose declared types this build cannot read.
        params = ()
        provenance = _tables_if_parseable(db, row)
        # The exception's *type*, never its message: a parser error quotes the
        # fragment it choked on, inline literals included.
        degraded_reason = (
            f"{DEGRADED_UNREADABLE_ROW}: {type(e).__name__}; the stored report "
            "cannot be read by this version of MoneyBin. Save its query again to "
            "rebuild it."
        )
    return DynamicReport(
        spec=ReportSpec(
            report_id=str(row["report_id"]),
            name=str(row["name"]),
            description=str(row.get("description") or ""),
            # No `reports.*` view backs a query-time report, so it can never be
            # `kind FULL` or join scheduled refresh. Promotion is M2P.3.
            view=None,
            runner=_synthesized_runner(query_sql, params),
            classes={},
            columns=(),
            semantics=unknown_semantics(provenance=provenance),
            params=params,
        ),
        archived=not row.get("is_active", True),
        degraded=degraded_reason is not None,
        degraded_reason=degraded_reason,
    )


def _tables_if_parseable(db: Database, row: Mapping[str, Any]) -> tuple[str, ...]:
    """The tables an unreadable row's SQL reads, or none when it does not parse."""
    try:
        return read_tables(db, str(row["query_sql"]))
    except (UserError, ValueError, KeyError, SqlParseError):
        return ()


def user_report_specs(db: Database) -> tuple[DynamicReport, ...]:
    """Every saved report, archived included, in stable ``report_id`` order.

    Archived rows are *always* built (R5): archiving suppresses catalog noise
    rather than revoking access, so an archived report must stay resolvable and
    runnable by ``report_id``. Filtering here instead — which is what an
    ``include_archived`` flag on this function invited — meant every caller that
    forgot to pass it made archived reports unreachable, and three of four did.
    Visibility is the *listing's* decision; see ``ReportCatalog.list``.

    The live schema is read once here rather than once per row: the snapshot's
    expensive build is memoised, but its two catalog queries are not.
    """
    from moneybin.repositories.user_reports_repo import UserReportsRepo

    snapshot = get_current_schema_snapshot(db)
    rows = UserReportsRepo(db).list(include_archived=True)
    return tuple(spec_from_row(db, row, snapshot=snapshot) for row in rows)


def declared_params(entries: Sequence[Mapping[str, Any]]) -> tuple[ParamSpec, ...]:
    """Rebuild ``ParamSpec``s from the stored ``params`` JSON."""
    params: list[ParamSpec] = []
    for entry in entries:
        annotation = annotation_of(str(entry.get("annotation", "str")))
        params.append(
            ParamSpec(
                name=str(entry["name"]),
                annotation=annotation,
                default=typed_value(entry.get("default"), annotation),
                # `required` is true exactly when no default was declared, which
                # is also what distinguishes an omitted default from a stored null.
                required="default" not in entry,
                help=str(entry.get("help", "")),
                data_class=SAVED_PARAMETER_CLASS,
            )
        )
    return tuple(params)


def _synthesized_runner(query_sql: str, params: Sequence[ParamSpec]) -> Runner:
    """Close over the stored SQL to produce the callable a decorator would.

    ``run_report`` calls exactly ``spec.runner(db, **params)``, so this is what
    makes a stored row execute through the same path as a built-in. Binding is
    **by name** (R8): positional storage would need a name→position map beside
    the SQL, and editing that SQL to add a ``WHERE`` clause shifts every
    subsequent position — mis-binding arguments silently, producing wrong numbers
    rather than an error. Named binding cannot express that failure.
    """
    declared = {parameter.name: parameter for parameter in params}

    def run(_db: Database, /, **values: Any) -> ReportQuery:
        unknown = sorted(set(values) - set(declared))
        if unknown:
            raise UserError(
                "This report does not declare one of the supplied parameters.",
                code=error_codes.REPORT_PARAMETER_UNKNOWN,
                hint="Run `moneybin reports explain` to see what it declares.",
                details={"unknown": unknown, "declared": sorted(declared)},
            )
        bindings: dict[str, Binding] = {}
        missing: list[str] = []
        for name, parameter in declared.items():
            if name in values:
                bindings[name] = Binding(values[name], parameter.data_class)
            elif parameter.required:
                missing.append(name)
            else:
                bindings[name] = Binding(parameter.default, parameter.data_class)
        if missing:
            raise UserError(
                "A required report parameter was not supplied.",
                code=error_codes.REPORT_PARAMETER_MISSING,
                details={"missing": sorted(missing)},
            )
        return ReportQuery(sql=query_sql, params=bindings)

    return run
