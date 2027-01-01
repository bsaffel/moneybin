"""One internal catalog for SQL-backed reports."""

from __future__ import annotations

import logging
import types
import typing
from collections import defaultdict
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from types import MappingProxyType
from typing import (
    Annotated,
    Any,
    Final,
    Literal,
    LiteralString,
    cast,
    get_args,
    get_origin,
)

from pydantic import JsonValue, TypeAdapter

from moneybin import error_codes
from moneybin.database import (
    Database,
    DatabaseNotInitializedError,
    get_database,
)
from moneybin.errors import RecoveryAction, UserError
from moneybin.matching.persistence import (
    count_matches_settled_since,
    count_pending_matches,
)
from moneybin.metrics.registry import USER_REPORT_RUNS_TOTAL
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_value,
    encoded_value,
    formatted_text,
    mapping_value,
    public_literal,
    sequence_value,
)
from moneybin.privacy.payloads.reports import (
    ReportCatalogEntry,
    ReportCatalogPayload,
    ReportOutputColumn,
    ReportResultPayload,
    ReportSemanticsPayload,
)
from moneybin.privacy.sensitivity import tier_to_sensitivity
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import (
    OutputColumn,
    ParamSpec,
    ReportSemantics,
    ReportSpec,
)
from moneybin.reports._framework.derive import (
    json_scalar,
    saved_columns,
    type_sentinel,
    typed_value,
)
from moneybin.reports._framework.dynamic import DEGRADED_PENDING_DEDUP
from moneybin.reports._framework.execute import (
    CatalogReportExecution,
    CatalogReportResult,
    convert_execution,
    execute_catalog_report,
    merged_degraded_disclosure,
    next_step_disclosures,
    redact_catalog_execution,
    truncate_execution,
)
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.services.currency_service import (
    build_cache_only_currency_service,
    require_currency,
)
from moneybin.sqlmesh_registry import (
    materialized_model_names,
    relations_downstream_of,
    relations_upstream_of,
)
from moneybin.tables import FCT_TRANSACTIONS, MODEL_FRESHNESS

logger = logging.getLogger(__name__)


def profile_home_currency(db: Database) -> str | None:
    """The currency to price a report in when the caller named none.

    Every report surface resolves the default through this one function, so a
    new surface inherits Requirement 9 by spelling it the same way. ``None`` is
    a real answer, not a missing one: a user who has chosen no home currency
    gets their amounts in the currencies they are actually in, never a guess.
    """
    return ProfileSettingsRepo(db).get_home_currency()


def _conversion_target(
    display_currency: str | None, home_currency: str | None
) -> str | None:
    """The currency to price into, refusing a request that names none.

    Resolved *before* the rows are read, because the row loop is not a
    validator: ``convert_records`` reaches ``resolve_rate`` only when there is a
    row to price, so a report returning nothing would otherwise label itself
    denominated in whatever string arrived.

    Only the caller's own request is refused. A malformed ``home_currency`` is a
    standing profile setting rather than this call's ask, and raising on one
    would fail every money-bearing report the profile owns until it is fixed —
    including the reads that would show what is wrong. It falls back silently,
    on the same rule every other defaulted-currency fallback follows.
    """
    if display_currency is not None:
        return require_currency(display_currency)
    if home_currency is None:
        return None
    try:
        return require_currency(home_currency)
    except UserError:
        return None


def merged_degraded_reason(*reasons: str | None) -> str | None:
    """Every stated reason a result is degraded, or ``None`` if it is not."""
    stated = [reason for reason in reasons if reason]
    return "; ".join(stated) if stated else None


#: The MCP half of the undecided-duplicate next step: the queue an agent can
#: read and decide without parsing the CLI hint beside it.
def _dedup_recovery(
    *,
    tool: LiteralString,
    arguments: ClassifiedValue,
    rationale: LiteralString,
) -> tuple[RecoveryAction, ClassifiedValue]:
    fact = mapping_value({
        "tool": public_literal(tool),
        "arguments": arguments,
        "rationale": public_literal(rationale),
        "confidence": public_literal("suggested"),
        "idempotent": classified_value(
            True, contract_type=Annotated[bool, DataClass.TXN_TYPE]
        ),
    })
    return RecoveryAction.model_validate(fact.value), fact


_PENDING_DEDUP_RECOVERY, _PENDING_DEDUP_RECOVERY_FACT = _dedup_recovery(
    tool="reviews",
    arguments=mapping_value({
        "kind": public_literal("matches"),
        "status": public_literal("pending"),
    }),
    rationale=(
        "Undecided duplicate matches leave both rows of each pair in the ledger; "
        "decide them with reviews_decide and totals over them stop being "
        "provisional."
    ),
)

#: The decided half. `reviews_decide` writes `app.match_decisions` and nothing
#: else, so a `kind="FULL"` model between the decision and the report keeps
#: serving the doubled rows until a refresh rebuilds it.
_STALE_DEDUP_RECOVERY, _STALE_DEDUP_RECOVERY_FACT = _dedup_recovery(
    tool="refresh_run",
    arguments=mapping_value({}),
    rationale=(
        "Duplicate matches were decided after the tables this report reads were "
        "last built; refresh_run rebuilds them so the merge reaches the total."
    ),
)

#: Printed beside the caveat when a rebuild, not a review, is what is owed.
#: `test_stale_dedup_hint_names_a_runnable_command` executes what this
#: advertises, for the reason `PENDING_MATCHES_HINT` carries the same guard.
STALE_DEDUP_HINT: Final = (
    "Use refresh_run (CLI: 'moneybin refresh') to rebuild derived tables "
    "against the duplicate decisions already made"
)


@dataclass(frozen=True, slots=True)
class DedupCaveat:
    """What a report owes its reader about duplicate pairs it may double-count."""

    reason: str
    actions: tuple[str, ...]
    recovery_actions: tuple[RecoveryAction, ...]
    reason_disclosure: ClassifiedValue | None = field(
        default=None, repr=False, compare=False
    )
    action_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )
    recovery_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )


def _unrebuilt_models_read(provenance: Iterable[str]) -> frozenset[str]:
    """Models this report reads that hold rows until a refresh rewrites them.

    Every hop from ``app.match_decisions`` to ``core.fct_transactions`` is
    ``kind VIEW``, so deciding a pair collapses it on read and those reports owe
    no caveat once the queue is empty. ``core.fct_balances_daily`` is
    ``kind="FULL"``, so ``reports.net_worth`` and ``reports.balance_drift`` keep
    the doubled balance until the next transform. Answered per report rather
    than per profile, so a view-only total is not warned about a decision it
    already reflects.
    """
    downstream = relations_downstream_of(FCT_TRANSACTIONS.full_name)
    materialized = materialized_model_names()
    return frozenset(
        model
        for relation in provenance
        for model in relations_upstream_of(relation.lower())
        if model in downstream and model in materialized
    )


def _last_rebuilt_at(db: Database, models: Iterable[str]) -> datetime | None:
    """When the least-recently-rebuilt of ``models`` last ran, else ``None``.

    ``None`` means "no usable stamp" — the freshness view is absent, or a model
    has never been backfilled — and every caller reads it as "nothing can be
    assumed rebuilt", which is the fail-closed direction for a caveat.
    """
    names = sorted(models)
    placeholders = ", ".join("?" for _ in names)
    try:
        row = db.execute(
            f"""
            SELECT
                (MIN(last_executed_at) AT TIME ZONE 'UTC'),
                COUNT(*) FILTER (WHERE last_executed_at IS NOT NULL)
            FROM {MODEL_FRESHNESS.full_name}
            WHERE LOWER(model_name) IN ({placeholders})
            """,  # noqa: S608  # TableRef constant; names are `?` placeholders
            names,
        ).fetchone()
    except Exception:  # the view is absent until the first apply
        return None
    if row is None or row[0] is None or row[1] != len(names):
        return None
    return row[0]


def pending_dedup_caveat(db: Database, provenance: Iterable[str]) -> DedupCaveat | None:
    """The caveat a total over a duplicate pair owes its reader (#409).

    Two ways a pair is still doubled here, and the second is why leaving the
    review queue is not enough: an *undecided* pair keeps both rows everywhere,
    and a *decided* one keeps them inside any materialized model built before
    the decision. Counted per profile, not per row — a report returns
    aggregates, so which transactions it summed is not recoverable from its
    result, and warning wider is the safe direction of that imprecision.
    """
    relations = tuple(provenance)
    downstream = relations_downstream_of(FCT_TRANSACTIONS.full_name)
    if not any(relation.lower() in downstream for relation in relations):
        return None
    pending = count_pending_matches(db, match_type="dedup")
    unrebuilt = _unrebuilt_models_read(relations)
    unreflected = (
        count_matches_settled_since(
            db, _last_rebuilt_at(db, unrebuilt), match_type="dedup"
        )
        if unrebuilt
        else 0
    )
    if not pending and not unreflected:
        return None
    clauses: list[str] = []
    actions: list[str] = []
    recovery: list[RecoveryAction] = []
    clause_facts: list[ClassifiedValue] = []
    action_facts: list[ClassifiedValue] = []
    recovery_facts: list[ClassifiedValue] = []
    if pending:
        verb = "match leaves its" if pending == 1 else "matches leave their"
        clauses.append(f"{pending} undecided duplicate {verb} transactions unmerged")
        clause_facts.append(
            formatted_text(
                "{count} undecided duplicate {verb} transactions unmerged",
                count=classified_value(
                    pending, contract_type=Annotated[int, DataClass.AGGREGATE]
                ),
                verb=public_literal(
                    "match leaves its" if pending == 1 else "matches leave their"
                ),
            )
        )
        # The CLI half is `PENDING_MATCHES_HINT` verbatim, so it cannot drift
        # from the command a test executes; imported inside the function because
        # the service module drags the matching engine into every catalog import.
        from moneybin.services.matching_service import (
            PENDING_MATCHES_HINT,
        )

        actions.append(PENDING_MATCHES_HINT)
        action_facts.append(public_literal(PENDING_MATCHES_HINT))
        recovery.append(_PENDING_DEDUP_RECOVERY)
        recovery_facts.append(_PENDING_DEDUP_RECOVERY_FACT)
    if unreflected:
        verb = "match is" if unreflected == 1 else "matches are"
        clauses.append(
            f"{unreflected} decided duplicate {verb} not yet rebuilt into the "
            "tables this report reads"
        )
        clause_facts.append(
            formatted_text(
                "{count} decided duplicate {verb} not yet rebuilt into the tables this report reads",
                count=classified_value(
                    unreflected, contract_type=Annotated[int, DataClass.AGGREGATE]
                ),
                verb=public_literal("match is" if unreflected == 1 else "matches are"),
            )
        )
        actions.append(STALE_DEDUP_HINT)
        action_facts.append(public_literal(STALE_DEDUP_HINT))
        recovery.append(_STALE_DEDUP_RECOVERY)
        recovery_facts.append(_STALE_DEDUP_RECOVERY_FACT)
    reason_fact = formatted_text(
        "{code}: {clauses}, so totals over them are provisional",
        code=public_literal(DEGRADED_PENDING_DEDUP),
        clauses=encoded_value(
            ", and ".join(clauses),
            sequence_value(clause_facts),
            lambda values: ", and ".join(
                str(value) for value in cast(list[JsonValue], values)
            ),
        ),
    )
    return DedupCaveat(
        reason=(
            f"{DEGRADED_PENDING_DEDUP}: {', and '.join(clauses)}, so totals over "
            "them are provisional"
        ),
        actions=tuple(actions),
        recovery_actions=tuple(recovery),
        reason_disclosure=reason_fact,
        action_disclosures=tuple(action_facts),
        recovery_disclosures=tuple(recovery_facts),
    )


type ReportTier = Literal["builtin", "extension", "user"]


@dataclass(frozen=True, slots=True)
class ReportStatus:
    """Stored-row state a ``ReportSpec`` cannot carry, keyed by ``report_id``.

    Only the user tier has any: a built-in is a file in the repo, so it can be
    neither archived nor unreadable. Keeping it beside the catalog rather than on
    the spec is what lets one catalog both *resolve* an archived report and *hide*
    it from a listing.
    """

    archived: bool = False
    degraded: bool = False
    degraded_reason: str | None = None


_NO_STATUS: Final = ReportStatus()


class ReportCatalog:
    """Deterministic resolver and dispatcher for registered reports."""

    def __init__(
        self,
        reports: Iterable[ReportSpec],
        *,
        status: Mapping[str, ReportStatus] | None = None,
    ) -> None:
        self._status: Mapping[str, ReportStatus] = MappingProxyType(dict(status or {}))
        ordered = tuple(sorted(reports, key=lambda report: report.report_id))
        duplicate_ids = sorted(
            report_id
            for report_id in {report.report_id for report in ordered}
            if sum(report.report_id == report_id for report in ordered) > 1
        )
        if duplicate_ids:
            raise ValueError(f"duplicate report_id: {', '.join(duplicate_ids)}")
        self._reports = ordered
        for report_ids in _name_collisions(ordered).values():
            # The name itself is withheld: a saved report is named by its user,
            # and `amazon-spend` is both a plausible name and a merchant name
            # `.claude/rules/security.md` forbids in a log file. The IDs are
            # identifiers, and they are what an operator acts on anyway.
            logger.warning(
                f"one report name is claimed by {len(report_ids)} reports "
                f"({', '.join(report_ids)}); each stays runnable by report_id."
            )

    def list(self, *, archived: bool | None = False) -> tuple[ReportSpec, ...]:
        """Reports ordered by stable full ID, filtered by archived state.

        ``False`` (the default) is the active catalog, ``True`` the archived-only
        view, ``None`` everything. Visibility is decided *here* rather than when
        the catalog is built, because :meth:`resolve` must reach an archived
        report even when a listing must not show it — R5 makes archiving suppress
        catalog noise, not access.
        """
        if archived is None:
            return self._reports
        return tuple(
            report
            for report in self._reports
            if self.status(report.report_id).archived is archived
        )

    def status(self, report_id: str) -> ReportStatus:
        """Stored-row state for one report; all-default for the packaged tiers."""
        return self._status.get(report_id, _NO_STATUS)

    def resolve(self, report_id: str) -> ReportSpec:
        """Resolve an exact full ID or an unambiguous short report name."""
        exact = [report for report in self._reports if report.report_id == report_id]
        if exact:
            return exact[0]

        short = [report for report in self._reports if report.name == report_id]
        if len(short) == 1:
            return short[0]
        if len(short) > 1:
            raise UserError(
                "Report ID is ambiguous.",
                code=error_codes.REPORT_ID_AMBIGUOUS,
                details={
                    "report_id": report_id,
                    "candidates": sorted(report.report_id for report in short),
                },
            )
        raise UserError(
            "Report not found.",
            code=error_codes.REPORT_ID_NOT_FOUND,
            details={"report_id": report_id},
        )

    def execute(
        self,
        db: Database,
        *,
        report_id: str,
        parameters: Mapping[str, JsonValue],
        limit: int | None,
        display_currency: str | None = None,
        home_currency: str | None = None,
        read_gate: Callable[[Database, str], None] | None = None,
    ) -> CatalogReportResult:
        """Validate parameters, then dispatch through the selected report kind.

        ``limit=None`` returns every row uncapped — ``execute_raw`` already
        supports it; every public surface (CLI, MCP) still passes a real cap,
        and an internal caller with a naturally small, unranged result (demo's
        latest-day currency snapshot) may pass ``None`` instead of inventing one.

        Both currencies price every money column in one currency (Requirement 9),
        and a pair that cannot be resolved from stored rates segments instead of
        failing — see ``convert_execution``. They differ in who asked, and so in
        what a fallback owes the caller: ``display_currency`` is the caller's own
        request and its fallback is explained, while ``home_currency`` is the
        profile's standing default and its fallback is silent. A default that
        announced itself would put a warning on every read of every report whose
        rates are not yet cached, and on every user-created report — which
        deliberately declares neither a currency nor a date column, so it can
        never convert. Callers resolve ``home_currency`` themselves (see
        ``profile_home_currency``) rather than having it read here, so a
        policy default stays the caller's to choose.
        """
        from datetime import UTC, datetime
        from zoneinfo import ZoneInfo

        reporting_timezone = ProfileSettingsRepo(db).get_reporting_timezone()
        today = datetime.now(UTC).astimezone(ZoneInfo(reporting_timezone)).date()
        target = _conversion_target(display_currency, home_currency)
        spec, execution = self.execute_raw(
            db,
            report_id=report_id,
            parameters=parameters,
            limit=limit,
            # A conversion can change the row count when a report's own
            # `on_converted` callback reshapes rows after pricing (e.g.
            # merging several currency totals into one headline once they
            # share a unit) — so the cap has to describe what that repair
            # produced, not what fed it.
            defer_truncation=target is not None,
            read_gate=read_gate,
        )
        disclosed = execution.degraded_reason
        disclosed_fact = execution.degraded_disclosure
        if target is not None:
            # Between execution and redaction, the only window where the rows
            # are both final and still numeric.
            execution = convert_execution(
                execution,
                to_currency=target,
                service=build_cache_only_currency_service(db),
                today=today,
                home_currency=home_currency,
            )
            # A requested currency's fallback is explained and a default's is
            # silent (see above); either way the caveat `execute_raw` attached
            # outlives the conversion, which only knows its own reason.
            execution = replace(
                execution,
                degraded_reason=merged_degraded_reason(
                    disclosed,
                    execution.degraded_reason if display_currency is not None else None,
                ),
                degraded_disclosure=merged_degraded_disclosure(
                    (disclosed, disclosed_fact),
                    (
                        execution.degraded_reason
                        if display_currency is not None
                        else None,
                        execution.degraded_disclosure,
                    ),
                ),
            )
        execution = truncate_execution(execution)
        result = redact_catalog_execution(spec, execution)
        status = self.status(spec.report_id)
        if not status.degraded:
            return result
        # Beside a conversion's own reason, not in place of it: a reader told only
        # one of the two would trust what the other covers.
        return replace(
            result,
            degraded=True,
            degraded_reason=merged_degraded_reason(
                status.degraded_reason, result.degraded_reason
            ),
            degraded_disclosure=merged_degraded_disclosure(
                (status.degraded_reason, None),
                (result.degraded_reason, result.degraded_disclosure),
            ),
        )

    def execute_raw(
        self,
        db: Database,
        *,
        report_id: str,
        parameters: Mapping[str, JsonValue],
        limit: int | None,
        defer_truncation: bool = False,
        read_gate: Callable[[Database, str], None] | None = None,
        hide_account_numbers: bool = True,
    ) -> tuple[ReportSpec, CatalogReportExecution]:
        """Validate and execute one report without terminal redaction.

        ``defer_truncation`` returns the rows uncut and records the cap on the
        execution for ``truncate_execution`` to apply later. Callers that do not
        ask for it get an execution already capped, exactly as before.
        ``hide_account_numbers`` is :func:`execute_catalog_report`'s.
        """
        spec, validated = self.resolve_request(
            report_id=report_id,
            parameters=parameters,
            limit=limit,
        )
        tier = report_tier(spec)
        try:
            execution = execute_catalog_report(
                spec,
                db,
                max_rows=limit,
                defer_truncation=defer_truncation,
                read_gate=read_gate,
                hide_account_numbers=hide_account_numbers,
                parameters=validated,
            )
        except Exception:
            USER_REPORT_RUNS_TOTAL.labels(tier=tier, outcome="error").inc()
            raise
        USER_REPORT_RUNS_TOTAL.labels(tier=tier, outcome="ok").inc()
        # Attached beneath every reading surface, so an export inherits the
        # caveat without asking for it (#409).
        caveat = pending_dedup_caveat(db, execution.provenance)
        if caveat is not None:
            execution = replace(
                execution,
                degraded_reason=merged_degraded_reason(
                    execution.degraded_reason, caveat.reason
                ),
                degraded_disclosure=merged_degraded_disclosure(
                    (execution.degraded_reason, execution.degraded_disclosure),
                    (caveat.reason, caveat.reason_disclosure),
                ),
                actions=[*execution.actions, *caveat.actions],
                action_disclosures=(
                    *(
                        execution.action_disclosures
                        or next_step_disclosures(execution.actions)
                    ),
                    *caveat.action_disclosures,
                ),
                recovery_actions=(
                    *execution.recovery_actions,
                    *caveat.recovery_actions,
                ),
                recovery_disclosures=(
                    *(
                        execution.recovery_disclosures
                        or (None,) * len(execution.recovery_actions)
                    ),
                    *caveat.recovery_disclosures,
                ),
            )
        if defer_truncation:
            execution = replace(execution, pending_limit=limit)
        return spec, execution

    def resolve_request(
        self,
        *,
        report_id: str,
        parameters: Mapping[str, JsonValue],
        limit: int | None,
    ) -> tuple[ReportSpec, dict[str, JsonValue]]:
        """Resolve and validate one request without executing its report."""
        if limit is not None and limit < 0:
            raise UserError(
                "Report limit must be non-negative.",
                code=error_codes.REPORT_LIMIT_INVALID,
                details={"minimum": 0},
            )
        spec = self.resolve(report_id)
        validated = validate_report_parameters(spec, parameters)
        return spec, validated


def _name_collisions(
    reports: Sequence[ReportSpec],
) -> Mapping[str, tuple[str, ...]]:
    """Group report IDs by any name more than one of them claims."""
    by_name: dict[str, list[str]] = defaultdict(list)
    for report in reports:
        by_name[report.name].append(report.report_id)
    return MappingProxyType({
        name: tuple(report_ids)
        for name, report_ids in sorted(by_name.items())
        if len(report_ids) > 1
    })


def report_tier(report: ReportSpec) -> ReportTier:
    """Which of R5's three tiers ``report`` belongs to.

    Keyed on the ``report_id`` namespace for the user tier and on the extension
    registry for the rest, because a spec carries no tier field — and adding one
    would let a spec claim a tier its provenance contradicts.
    """
    from moneybin.reports._framework.registry import extension_report_specs

    if report.is_saved:
        return "user"
    if any(
        extension.report_id == report.report_id
        for extension in extension_report_specs()
    ):
        return "extension"
    return "builtin"


def _parameter_specs(spec: ReportSpec) -> tuple[ParamSpec, ...]:
    return spec.params


def validate_report_parameters(
    spec: ReportSpec,
    supplied: Mapping[str, JsonValue],
) -> dict[str, JsonValue]:
    """Reject unknown/missing/mistyped parameters and fill declared defaults.

    Public because the verify surface validates the same way before asking a
    runner to build its SELECT — one validator, so an explanation can never
    accept a request an execution would refuse.
    """
    declared = _parameter_specs(spec)
    declared_by_name = {parameter.name: parameter for parameter in declared}

    unknown = sorted(set(supplied) - set(declared_by_name))
    if unknown:
        raise UserError(
            "Unknown report parameter.",
            code=error_codes.REPORT_PARAMETER_UNKNOWN,
            details={"report_id": spec.report_id, "parameters": unknown},
        )

    missing = sorted(
        parameter.name
        for parameter in declared
        if parameter.required and parameter.name not in supplied
    )
    if missing:
        raise UserError(
            "Required report parameter is missing.",
            code=error_codes.REPORT_PARAMETER_MISSING,
            details={"report_id": spec.report_id, "parameters": missing},
        )

    validated: dict[str, JsonValue] = {}
    for parameter in declared:
        raw = (
            supplied[parameter.name]
            if parameter.name in supplied
            else parameter.default
        )
        # `date` and `decimal` are declarable but have no JSON form, so a JSON
        # caller can only send text where the report declared an object. Coerce
        # before the type check or those two types stay CLI-only — the CLI's own
        # binder builds real objects from `--param` strings.
        value = cast(JsonValue, typed_value(raw, parameter.annotation))
        if not _matches_annotation(value, parameter.annotation):
            raise UserError(
                "Report parameter has an invalid type.",
                code=error_codes.REPORT_PARAMETER_INVALID_TYPE,
                details={
                    "report_id": spec.report_id,
                    "parameter": parameter.name,
                    "expected": _annotation_name(parameter.annotation),
                },
            )
        validated[parameter.name] = value
    return validated


def _matches_annotation(value: object, annotation: object) -> bool:
    """Strictly match JSON-native values against one introspected annotation."""
    if annotation is None or annotation is Any:
        return True
    if annotation is type(None):
        return value is None

    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (types.UnionType, typing.Union):
        return any(_matches_annotation(value, arg) for arg in args)
    if origin is Literal:
        return value in args and any(type(value) is type(arg) for arg in args)
    if origin is list:
        item_type = args[0] if args else Any
        return isinstance(value, list) and all(
            _matches_annotation(item, item_type) for item in cast(list[object], value)
        )
    if origin is dict:
        key_type, value_type = args if args else (Any, Any)
        return isinstance(value, dict) and all(
            _matches_annotation(key, key_type) and _matches_annotation(item, value_type)
            for key, item in cast(dict[object, object], value).items()
        )
    if annotation is bool:
        return type(value) is bool
    if annotation is int:
        return type(value) is int
    if annotation is float:
        return type(value) in (int, float)
    if annotation is str:
        return isinstance(value, str)
    if isinstance(annotation, type):
        return isinstance(value, annotation)
    return False


def _annotation_name(annotation: object) -> str:
    if annotation is None or annotation is Any:
        return "any"
    if annotation is type(None):
        return "None"
    if isinstance(annotation, type):
        return annotation.__name__
    return str(annotation).replace("typing.", "")


def get_report_catalog(db: Database | None = None) -> ReportCatalog:
    """Build the union of every registered report across R5's three tiers.

    ``db`` adds the user tier — one ``ReportSpec`` per ``app.user_reports`` row,
    **archived rows included**. Pass it on any path that resolves a
    **caller-supplied** report reference, so a saved report is reachable by the
    same call a built-in is. Omitting it yields the packaged tiers alone, which is
    what extension registration needs (it runs before any database is open) and
    what a built-in's own generated CLI command needs (it resolves one fixed ID it
    already holds).

    Archived visibility is not a parameter here on purpose: an
    ``include_archived`` flag on the *builder* meant every caller had to remember
    to pass it to keep an archived report runnable, and three of four did not.
    ``ReportCatalog.list`` owns visibility instead.
    """
    from moneybin.reports._framework.dynamic import user_report_specs
    from moneybin.reports._framework.registry import (
        extension_report_specs,
        spec_of,
    )
    from moneybin.reports.definitions import ALL_REPORTS

    core = (spec_of(runner) for runner in ALL_REPORTS)
    user = user_report_specs(db) if db is not None else ()
    return ReportCatalog(
        (
            *core,
            *extension_report_specs(),
            *(report.spec for report in user),
        ),
        status={
            report.spec.report_id: ReportStatus(
                archived=report.archived,
                degraded=report.degraded,
                degraded_reason=report.degraded_reason,
            )
            for report in user
        },
    )


@contextmanager
def open_report_catalog() -> Generator[tuple[ReportCatalog, Database | None]]:
    """The full catalog over an open connection, or the packaged tiers alone.

    Browsing the catalog and resolving a report id are repo-metadata questions
    for two of the three tiers, and a profile with no database file has no saved
    reports to add. Requiring one turned "here are the eight built-in reports"
    into a database-not-initialized error for an agent orienting itself, and
    turned a mistyped ``export report`` id into advice to run ``db init``.

    ``DatabaseNotInitializedError`` is the only degradation admitted. A locked or
    wrong-key database is a real failure the caller must see, not a catalog with
    a silently missing tier.
    """
    # The open is guarded, the caller's body is not: wrapping the whole `with` in
    # the `except` would swallow the same error raised inside the body and then
    # yield a second time.
    try:
        opened = get_database(read_only=True)
    except DatabaseNotInitializedError:
        logger.info("no database yet; serving the packaged report tiers only")
        yield get_report_catalog(), None
        return
    with opened as db:
        yield get_report_catalog(db), db


def catalog_to_payload(
    catalog: ReportCatalog,
    db: Database | None,
    *,
    include_archived: bool = False,
) -> ReportCatalogPayload:
    """Expose the catalog's metadata for one listing view.

    ``db`` is the open database the catalog was built from; a saved report's
    columns are read from its schema.

    ``include_archived`` widens the listing rather than replacing it, matching
    ``accounts list --include-archived``: one answer to "show me the hidden ones"
    across the CLI, not one per command group. Each entry carries its own
    ``archived`` state, which is what makes widening safe — a caller reading a
    combined listing can still tell the two apart.
    """
    return ReportCatalogPayload(
        reports=[
            _catalog_entry_to_payload(
                report, db, archived=catalog.status(report.report_id).archived
            )
            for report in catalog.list(archived=_listing_view(include_archived))
        ]
    )


def _listing_view(include_archived: bool) -> bool | None:
    """The three-state selector arm one listing flag selects.

    ``None`` is every row, ``False`` the active ones. No listing surface asks for
    the archived-only arm, so the flag maps onto two of the three.
    """
    return None if include_archived else False


def catalog_sensitivity(
    entries: Sequence[ReportCatalogEntry],
) -> Literal["low", "medium"]:
    """The envelope sensitivity a listing of ``entries`` actually carries.

    A built-in's name and description are authored in the repo and reviewed, so
    the entry fields are annotated ``AGGREGATE``. A **user** report's name and
    description are user-authored free text — ``USER_NOTE``, MEDIUM, the same
    class the stored columns carry — so a listing that includes one is not a LOW
    response. The annotations stay AGGREGATE deliberately (masking a user's own
    report name would make the catalog unusable); what has to be honest is the
    tier the envelope reports.

    Takes the rows being returned, not the catalog they came from. Reading the
    catalog left every caller-side narrowing to disagree with the envelope:
    ``reports list --tier builtin`` reported MEDIUM and ``user_note`` over rows
    that held neither, because the filter runs after the listing. Passing the
    response's own rows makes the pair structurally impossible to desync — the
    ``include_archived`` view no longer has to be repeated here either.
    """
    if any(entry.tier == "user" for entry in entries):
        return "medium"
    return "low"


def catalog_classes_returned(sensitivity: Literal["low", "medium"]) -> list[str]:
    """The data classes a catalog listing's own fields carry, for the audit event.

    Derived from the sensitivity rather than restated per surface, so the CLI and
    MCP listings cannot disagree about what they returned.
    """
    return (
        [DataClass.AGGREGATE.value]
        if sensitivity == "low"
        else [DataClass.AGGREGATE.value, DataClass.USER_NOTE.value]
    )


def result_to_payload(result: CatalogReportResult) -> ReportResultPayload:
    """Expose an already-redacted catalog result without touching executor inputs."""
    return ReportResultPayload(
        report_id=result.report_id,
        parameters={
            name: _thaw_parameter_metadata(value)
            for name, value in result.parameters.items()
        },
        columns=[
            ReportOutputColumn(
                name=name,
                data_class=result.output_classes[name].value,
            )
            for name in result.columns
        ],
        rows=result.records,
        semantics=_semantics_to_payload(result.semantics),
        period=result.period,
        sensitivity=tier_to_sensitivity(result.tier).value,
        count=result.total_count,
        truncated=result.truncated,
    )


def report_columns(
    db: Database | None, report: ReportSpec
) -> tuple[tuple[OutputColumn, ...], UserError | None]:
    """A report's output columns, and why a saved one's could not be read.

    A saved report stores no column list, so its columns come from the schema as
    it stands: an upstream table that is gone leaves none to show.
    """
    if not report.is_saved or db is None:
        return report.columns, None
    query = report.runner(
        db,
        **{
            parameter.name: type_sentinel(parameter.annotation)
            for parameter in report.params
        },
    )
    try:
        classes = saved_columns(db, query_sql=query.sql, params=report.params)
    except UserError as e:
        return (), e
    return (
        tuple(
            OutputColumn(name=name, description=name, data_class=data_class)
            for name, data_class in classes.items()
        ),
        None,
    )


def _catalog_entry_to_payload(
    report: ReportSpec, db: Database | None, *, archived: bool = False
) -> ReportCatalogEntry:
    columns, _ = report_columns(db, report)
    return ReportCatalogEntry(
        report_id=report.report_id,
        name=report.name,
        tier=report_tier(report),
        description=report.description,
        archived=archived,
        parameter_schema=_parameter_schema(report),
        parameter_classes={
            parameter.name: parameter.data_class.value
            for parameter in _parameter_specs(report)
        },
        examples=list(report.examples),
        columns=[
            ReportOutputColumn(
                name=column.name,
                description=column.description,
                data_class=column.data_class.value,
            )
            for column in columns
        ],
        output_classes={column.name: column.data_class.value for column in columns},
        semantics=_semantics_to_payload(report.semantics),
    )


def _parameter_schema(report: ReportSpec) -> dict[str, JsonValue]:
    """Build the strict object schema published for one report's parameters."""
    properties: dict[str, JsonValue] = {}
    required: list[JsonValue] = []
    for parameter in _parameter_specs(report):
        annotation = Any if parameter.annotation is None else parameter.annotation
        property_schema = TypeAdapter(annotation).json_schema()
        property_schema["description"] = parameter.help
        if parameter.required:
            required.append(parameter.name)
        else:
            # The schema is published as JSON, and two declarable types have no
            # JSON form — a `date` default here would break the whole listing.
            property_schema["default"] = json_scalar(parameter.default)
        properties[parameter.name] = property_schema

    schema: dict[str, JsonValue] = {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
    }
    if required:
        schema["required"] = required
    return schema


def _semantics_to_payload(semantics: ReportSemantics) -> ReportSemanticsPayload:
    return ReportSemanticsPayload(
        unit=semantics.unit,
        currency=semantics.currency,
        sign=semantics.sign,
        kind=semantics.kind,
        valuation_basis=semantics.valuation_basis,
        fx_basis=semantics.fx_basis,
        fx_date=semantics.fx_date,
        time_basis=semantics.time_basis,
        denominator=semantics.denominator,
        comparison_window=semantics.comparison_window,
        exclusions=semantics.exclusions,
        provenance=semantics.provenance,
    )


def _thaw_parameter_metadata(value: object) -> JsonValue:
    """Convert only frozen JSON containers from safe result metadata to JSON shapes."""
    if isinstance(value, Mapping):
        return {
            name: _thaw_parameter_metadata(item)
            for name, item in cast(Mapping[str, object], value).items()
        }
    if isinstance(value, tuple):
        return [
            _thaw_parameter_metadata(item) for item in cast(tuple[object, ...], value)
        ]
    # A `date`/`decimal` parameter reaches the runner as a real Python object, so
    # the effective-parameter echo has to render it the way storage does.
    return cast(JsonValue, json_scalar(value))
