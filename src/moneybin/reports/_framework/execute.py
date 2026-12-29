"""Run a report: execute the runner's query, classify, redact, summarize.

The steps every tier's rows pass through (R7 of ``docs/specs/reports-dynamic.md``).
Account numbers are hidden in one of two ways. A packaged report's rows are masked
by its declared column classes (see ``classify``). A saved report's SQL is the
user's own, so it runs against masked views, exactly as ``sql_query`` does.

Production reaches these steps through ``ReportCatalog.execute``, which owns
reference resolution and parameter validation; the single ``reports`` MCP tool
and every CLI command go that way. ``run_report`` composes the same steps for a
caller that already holds a spec and wants neither — today only tests.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import date
from types import MappingProxyType
from typing import Any, Protocol, cast, get_type_hints

import duckdb
import sqlglot
from pydantic import JsonValue

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import NextStep, RecoveryAction, UserError, next_step_text
from moneybin.privacy.envelope_metadata import summary_disclosures
from moneybin.privacy.introspection import extract_data_classes
from moneybin.privacy.metadata import (
    ClassifiedValue,
    classified_next_step,
    classified_value,
    encoded_value,
    formatted_text,
    public_literal,
    sequence_value,
)
from moneybin.privacy.payloads.reports import ReportOutputColumn, ReportResultPayload
from moneybin.privacy.payloads.sync_completeness import (
    SyncCompleteness,
    SyncCompletenessReason,
)
from moneybin.privacy.payloads.withheld_total import WithheldTotal
from moneybin.privacy.redaction import MaskStrength, mask_strength, redact_records
from moneybin.privacy.sensitivity import tier_to_sensitivity
from moneybin.privacy.sql_lineage import SqlSchemaError, derive_query_tier
from moneybin.privacy.sql_query import STAND_IN_NOTE, MaskedQuery
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.protocol.envelope import (
    ResponseEnvelope,
    build_envelope,
    resolve_display_currency,
)
from moneybin.protocol.row_set import row_set
from moneybin.reports._framework.classify import classify_columns
from moneybin.reports._framework.contract import (
    ORIGINAL_CURRENCY_COLUMN,
    OutputColumn,
    ParamSpec,
    RecomputeDerived,
    ReportSemantics,
    ReportSpec,
    bound_value,
)
from moneybin.reports._framework.convert import convert_records, rates_pricing
from moneybin.reports._framework.derive import column_classes, plan_saved_query
from moneybin.services.currency_service import CurrencyService, ResolvedRate
from moneybin.sql_digest import sql_digest
from moneybin.sqlmesh_registry import unbuilt_read_error

logger = logging.getLogger(__name__)

type FrozenJsonValue = (
    None
    | bool
    | int
    | float
    | str
    | tuple["FrozenJsonValue", ...]
    | Mapping[str, "FrozenJsonValue"]
)


@row_set("records")
@dataclass(frozen=True)
class ReportResult:
    """Redacted rows plus the envelope-relevant metadata for one report call.

    Mirrors the envelope-facing fields of ``SqlQueryResult`` so the MCP and CLI
    registrars build identical envelopes to the SQL surface.
    """

    records: list[dict[str, Any]]
    columns: list[str]
    output_classes: dict[str, DataClass]
    tier: Tier
    total_count: int
    truncated: bool
    #: A `NextStep` from a runner or the framework, or a legacy pre-formatted
    #: string from a dedup caveat (`catalog.py`'s `pending_dedup_caveat`,
    #: sourced outside this module's allotment) — `next_step_text` renders
    #: either for the MCP envelope.
    actions: list[NextStep | str] = field(default_factory=list)
    period: str | None = None
    # Unknown, never a currency: a result built without one has not been told a
    # denomination, and a literal here would speak for every report that never
    # mentions currency at all (multi-currency.md Requirement 5).
    display_currency: str | None = None
    degraded: bool = False
    degraded_reason: str | None = None
    #: The class of every column a saved report's SQL read, filters included.
    #: ``None`` for a packaged report, whose ``output_classes`` say it.
    classes_read: frozenset[DataClass] | None = None
    #: The rates behind these rows' converted amounts, empty when none were
    #: converted. Rides the response only — never the durable log, which is why
    #: ``degraded_reason`` still names no date (see ``convert._missing_reason``).
    applied_rates: tuple[ResolvedRate, ...] = ()
    #: The profile home currency a `currency_basis="home"` column was priced
    #: FROM, or ``None``. Set by ``_priced_home_currency`` only when a report
    #: declaring such a column actually had a value in it priced — see
    #: ``contract.py``'s ``CurrencyBasis``.
    home_currency: str | None = None
    #: Structured next steps for an agent, beside the prose ``actions`` the CLI
    #: prints — a caveat's remedy an agent can call without parsing a hint.
    recovery_actions: tuple[RecoveryAction, ...] = ()
    sync_completeness: SyncCompleteness | None = None
    withheld_total: WithheldTotal | None = None
    action_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )
    degraded_disclosure: ClassifiedValue | None = field(
        default=None, repr=False, compare=False
    )
    recovery_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )

    @property
    def classes_returned(self) -> list[str]:
        """Sorted data-class values for the envelope/audit."""
        classes = (
            set(self.output_classes.values())
            if self.classes_read is None
            else self.classes_read
        )
        if self.withheld_total is not None:
            classes |= extract_data_classes(WithheldTotal)
        return sorted(c.value for c in classes) or ["aggregate"]

    def to_envelope(self) -> ResponseEnvelope[Any]:
        """Build the standard response envelope from this result.

        The ReportResult→envelope mapping is identical for both surfaces (only
        what each does with the envelope differs), so it lives here next to the
        fields it reads.
        """
        envelope = build_envelope(
            data=self.records,
            sensitivity=tier_to_sensitivity(self.tier).value,
            total_count=self.total_count,
            returned_count=len(self.records),
            classes_returned=self.classes_returned,
            actions=[next_step_text(action) for action in self.actions] or None,
            period=self.period,
            display_currency=self.display_currency,
            degraded=self.degraded,
            degraded_reason=self.degraded_reason,
            recovery_actions=list(self.recovery_actions) or None,
            applied_rates=[rate.as_provenance() for rate in self.applied_rates] or None,
            home_currency=self.home_currency,
            sync_completeness=self.sync_completeness,
            withheld_total=self.withheld_total,
        )
        return attach_report_disclosures(self, envelope)


def next_step_disclosures(
    actions: Sequence[NextStep | str],
) -> tuple[ClassifiedValue | None, ...]:
    """Retain authored evidence; a raw string or unproven step stays unproven."""
    return tuple(
        action.mcp_disclosure if isinstance(action, NextStep) else None
        for action in actions
    )


def merged_degraded_disclosure(
    *parts: tuple[str | None, ClassifiedValue | None],
) -> ClassifiedValue | None:
    """Join only the exact proven reasons that the existing wire join emits."""
    populated = [(text, fact) for text, fact in parts if text]
    if not populated or any(
        fact is None or not fact.matches(text) for text, fact in populated
    ):
        return None
    facts = [fact for _, fact in populated if fact is not None]
    rendered = "; ".join(text for text, _ in populated)
    return encoded_value(
        rendered,
        sequence_value(facts),
        lambda values: "; ".join(str(value) for value in cast(list[JsonValue], values)),
    )


def attach_report_disclosures(
    result: ReportResult, envelope: ResponseEnvelope[Any]
) -> ResponseEnvelope[Any]:
    """Attach internal source evidence without changing either surface's wire."""
    facts = summary_disclosures(envelope.summary)
    if result.period is not None:
        facts["summary.period"] = classified_value(
            result.period,
            contract_type=get_type_hints(ReportResultPayload, include_extras=True)[
                "period"
            ],
        )
    action_facts = result.action_disclosures or next_step_disclosures(result.actions)
    for key, values, evidence in (
        ("actions", envelope.actions, action_facts),
        ("recovery_actions", envelope.recovery_actions, result.recovery_disclosures),
    ):
        if (
            values
            and len(values) == len(evidence)
            and all(isinstance(fact, ClassifiedValue) for fact in evidence)
        ):
            facts[key] = sequence_value([
                fact for fact in evidence if isinstance(fact, ClassifiedValue)
            ])
    if result.degraded_reason and result.degraded_disclosure is not None:
        facts["summary.degraded_reason"] = result.degraded_disclosure
    envelope.metadata_disclosures = facts
    return envelope


# A declaration is read off the class's own __dict__, never inherited, so a
# subclass states its answer even when it matches the parent's.
@row_set("records")
@dataclass(frozen=True, kw_only=True)
class CatalogReportResult(ReportResult):
    """A report result tagged with its catalog identity and financial meaning."""

    report_id: str
    parameters: Mapping[str, FrozenJsonValue]
    semantics: ReportSemantics
    provenance: tuple[str, ...]
    #: True when every parameter holds its default: the caller filtered nothing.
    default_scope: bool = False


@row_set("records")
@dataclass(frozen=True, kw_only=True)
class CatalogReportExecution:
    """One raw catalog-runner execution before terminal redaction."""

    report_id: str
    parameters: Mapping[str, JsonValue]
    sql: str | None
    records: list[dict[str, Any]]
    columns: list[str]
    column_types: list[str]
    output_classes: dict[str, DataClass]
    """Masks a packaged report's rows. For a saved report it only says how to
    print and label a column, and ``UNRESOLVED`` means untraced, not hidden."""
    tier: Tier
    total_count: int
    truncated: bool
    #: See ``ReportResult.actions`` for the ``NextStep | str`` split.
    actions: list[NextStep | str]
    period: str | None
    semantics: ReportSemantics
    provenance: tuple[str, ...]
    output_columns: tuple[OutputColumn, ...] = ()
    """The report's declared column contract — needed only to find a column
    whose ``currency_basis`` is ``"home"`` (``convert_records``,
    ``rates_pricing``). ``()`` for every report predating that field, which
    names no home-basis column and converts exactly as it always has."""
    # Same contract as ReportResult.display_currency — see the note there.
    display_currency: str | None = None
    home_currency: str | None = None
    """The profile home currency a home-basis column was priced FROM.

    Recorded by ``convert_execution`` because ``truncate_execution`` runs later
    and needs it to tell a rate that priced a surviving home-basis value from
    one that priced only the row the cap discarded (``rates_pricing``). ``None``
    for every report that declares no home-basis column."""
    #: Why a requested display currency was not applied, when one was requested
    #: and the rows fell back to per-currency segmentation (Requirement 15).
    degraded_reason: str | None = None
    #: Every distinct rate that priced these rows (Requirement 10). Empty until
    #: ``convert_execution`` runs, and on any result that stayed segmented.
    applied_rates: tuple[ResolvedRate, ...] = ()
    #: See ``ReportResult.recovery_actions``.
    recovery_actions: tuple[RecoveryAction, ...] = ()
    sync_completeness: SyncCompleteness | None = None
    withheld_total: WithheldTotal | None = None
    action_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )
    degraded_disclosure: ClassifiedValue | None = field(
        default=None, repr=False, compare=False
    )
    recovery_disclosures: tuple[ClassifiedValue | None, ...] = field(
        default=(), repr=False, compare=False
    )
    #: See ``CatalogReportResult.default_scope``.
    default_scope: bool = False
    #: The row cap this execution still owes, or ``None`` once one has been
    #: applied. Set only on the converting path, where the cap has to wait for
    #: ``on_converted`` — see ``truncate_execution``.
    reporting_date: date | None = None
    pending_limit: int | None = None
    #: See ``ReportResult.classes_read``.
    classes_read: frozenset[DataClass] | None = None
    #: Whether a column a saved report read holds stand-ins for real identifiers.
    reads_stand_ins: bool = False
    on_converted: RecomputeDerived | None = None
    """The report's own repair for values *derived* from its money columns.

    Conversion multiplies each declared money column independently, which leaves
    anything computed from those columns describing the original currency: a
    ``balance_drift`` row keeps a status bucketed against the pre-conversion
    amount, and a row carrying both components and their total can round so the
    parts no longer sum to it.

    A callable rather than a declared relation because the two repairs have no
    shared shape — one re-buckets a label against thresholds, the other re-adds
    two columns — and inventing a vocabulary general enough for both would be a
    larger contract than the two functions it replaces.
    """


def _reordered(row: Mapping[str, Any], columns: Sequence[str]) -> dict[str, Any]:
    """One converted row rebuilt in `columns` order.

    A key `columns` does not name keeps its relative position at the end rather
    than being dropped: this reorders a payload, and silently losing a field a
    caller reads would be a far worse trade than an out-of-order one.
    """
    ordered = {name: row[name] for name in columns if name in row}
    ordered.update({key: value for key, value in row.items() if key not in ordered})
    return ordered


def _original_currency_position(columns: Sequence[str], currency: str | None) -> int:
    """Where the runtime provenance column goes: beside the currency it records.

    Both columns are `DataClass.CURRENCY`, so `column-ordering.md` Rule B puts
    them in the same descriptive block. Appending instead would end a converted
    read on provenance rather than on the report's headline measure — the one
    place the declared projections are swept but the runtime one is not. The
    semantics name the column rather than this module assuming `currency_code`;
    a report naming none, or naming one this projection does not carry, keeps
    the old append.
    """
    if currency is None or currency not in columns:
        return len(columns)
    return columns.index(currency) + 1


def convert_execution(
    execution: CatalogReportExecution,
    *,
    to_currency: str,
    service: CurrencyService,
    today: date,
    home_currency: str | None = None,
) -> CatalogReportExecution:
    """Price one execution's rows in ``to_currency``, or leave them segmented.

    Applied to the raw execution rather than the redacted result because masking
    replaces an amount with a string: a converted ``'*****'`` is not a number,
    and a partially masked one would be a different number than it claims.

    ``home_currency`` is required whenever ``execution.output_columns`` declares
    a ``currency_basis="home"`` column — see ``convert_records``.
    """
    outcome = convert_records(
        execution.records,
        classes=execution.output_classes,
        semantics=execution.semantics,
        to_currency=to_currency,
        service=service,
        today=today,
        columns=execution.output_columns,
        home_currency=home_currency,
    )
    # Only a conversion that happened can leave a derived value stale, and only
    # then is there a target currency to recompute against. A segmented result
    # still holds its original amounts, so its derived values are already right.
    # `applied_rates` — not `display_currency` — is what says one happened: the
    # home currency is defaulted in, so the ordinary single-currency read asks
    # to be priced into the currency it is already in, resolves identity rates,
    # and comes back with a target set and nothing moved. Reusing the same
    # non-identity predicate the provenance already publishes keeps one
    # definition of "converted" rather than a second one beside it.
    removed = 0
    if (
        outcome.applied_rates
        and outcome.display_currency is not None
        and execution.on_converted is not None
    ):
        before = len(outcome.records)
        execution.on_converted(outcome.records, outcome.display_currency)
        removed = before - len(outcome.records)

    # `convert_records` attaches the original currency to each row under the
    # same "a rate was applied" condition. Declaring it here is what makes it
    # visible: the envelope's column list, the typed CLI table, and redaction
    # all read `columns`/`output_classes`, and an undeclared key would either
    # be dropped or reach a caller with no masking policy behind it. Declared
    # by the framework rather than by each report, because no report's SQL
    # projects it — it exists only on the converted read this module produces.
    columns = execution.columns
    column_types = execution.column_types
    output_classes = execution.output_classes
    records = outcome.records
    if outcome.applied_rates:
        at = _original_currency_position(columns, execution.semantics.currency)
        columns = [*columns[:at], ORIGINAL_CURRENCY_COLUMN, *columns[at:]]
        column_types = [*column_types[:at], "VARCHAR", *column_types[at:]]
        output_classes = {
            **output_classes,
            ORIGINAL_CURRENCY_COLUMN: DataClass.CURRENCY,
        }
        # `convert_records` put the same key on every row dict, and a row's own
        # insertion order is what `to_json()` emits — so repositioning the
        # column list alone would ship a payload whose keys contradict the
        # column list beside them. The rows carry the order too.
        records = [_reordered(row, columns) for row in records]

    return replace(
        execution,
        records=records,
        columns=columns,
        column_types=column_types,
        output_classes=output_classes,
        # `total_count` was fixed before conversion ran, so a report whose own
        # `on_converted` callback collapses rows (e.g. merging several
        # per-currency totals into one once they share a unit) would leave the
        # envelope deriving `has_more` from rows that no longer exist,
        # reporting an untruncated result as truncated. Floored at what is
        # actually being returned, since a total below that is never true.
        total_count=max(execution.total_count - removed, len(outcome.records)),
        applied_rates=outcome.applied_rates,
        actions=[*execution.actions, *outcome.actions],
        action_disclosures=(
            *(execution.action_disclosures or next_step_disclosures(execution.actions)),
            *next_step_disclosures(outcome.actions),
        ),
        # A fallback leaves the rows in their own currencies, so the currency
        # already derived from those rows is still the true answer. Overwriting
        # it with the failed conversion's ``None`` would report a mixed result
        # for rows that all agree — worse than the answer the caller had before
        # asking. Only a conversion that happened replaces it.
        display_currency=outcome.display_currency or execution.display_currency,
        degraded_reason=outcome.degraded_reason,
        degraded_disclosure=outcome.degraded_disclosure,
        home_currency=home_currency,
        reporting_date=today,
    )


def truncate_execution(execution: CatalogReportExecution) -> CatalogReportExecution:
    """Apply the row cap an execution deferred, once conversion has finished.

    The cap describes the answer, not conversion's inputs. A report whose own
    ``on_converted`` callback emits one totals row per currency held and
    merges them only after pricing has put them in one unit needs the cap
    applied after that merge, not before: cutting first hands the merge a
    subset — a two-currency profile read at ``limit=1`` would publish one
    currency's subtotal as the whole position. Blend by omission is the same
    defect as blend by summation, and it is what a per-currency row split
    exists to prevent.

    A no-op for an execution that already applied its own cap, which is every
    execution that never converted.
    """
    max_rows = execution.pending_limit
    if max_rows is None:
        return execution
    truncated = len(execution.records) > max_rows
    if execution.applied_rates and execution.reporting_date is None:
        raise ValueError("Converted execution is missing its report calendar date")
    records = execution.records[:max_rows]
    return replace(
        execution,
        records=records,
        truncated=truncated,
        # Provenance describes the rows in the response, so it is cut with them:
        # the sentinel row conversion priced is gone, and any rate resolved only
        # for it must go too. Left alone on the untruncated path, where every
        # rate still belongs to a row that is being returned.
        applied_rates=rates_pricing(
            records,
            execution.applied_rates,
            date_column=execution.semantics.fx_date,
            columns=execution.output_columns,
            home_currency=execution.home_currency,
            today=execution.reporting_date,
        )
        if truncated
        else execution.applied_rates,
        # Floored at one past the cap, which the fetch proved exists: a callback
        # that merges rows subtracts only the ones it was handed.
        total_count=max(execution.total_count, max_rows + 1)
        if truncated
        else len(records),
        pending_limit=None,
    )


def _resolve_display_currency(
    records: list[dict[str, Any]], currency_column: str
) -> str | None:
    """The one currency every report row is denominated in, else None.

    Thin projection over the shared envelope rule so reports and the balance
    reads answer ``display_currency`` identically.
    """
    return resolve_display_currency(record.get(currency_column) for record in records)


class _CatalogSpec(Protocol):
    """The result-building fields a catalog report spec exposes."""

    @property
    def report_id(self) -> str: ...

    @property
    def name(self) -> str: ...

    @property
    def classes(self) -> Mapping[str, DataClass]: ...

    @property
    def columns(self) -> tuple[OutputColumn, ...]: ...

    @property
    def semantics(self) -> ReportSemantics: ...

    @property
    def parameters(self) -> tuple[ParamSpec, ...]: ...

    @property
    def on_converted(self) -> RecomputeDerived | None: ...


def _redact_and_freeze_parameter(
    value: JsonValue,
    data_class: DataClass,
) -> FrozenJsonValue:
    """Redact parameter leaves and recursively freeze JSON containers."""
    if isinstance(value, dict):
        if data_class.tier >= Tier.MEDIUM:
            return MappingProxyType({
                "entry_count": len(value),
                "redacted": True,
            })
        return MappingProxyType({
            key: _redact_and_freeze_parameter(item, data_class)
            for key, item in value.items()
        })
    if isinstance(value, list):
        return tuple(_redact_and_freeze_parameter(item, data_class) for item in value)
    redacted = redact_records(
        [{"value": value}],
        {"value": data_class},
        consent=None,
    )[0]["value"]
    return cast(FrozenJsonValue, redacted)


def redact_report_parameters(
    spec: _CatalogSpec,
    parameters: Mapping[str, JsonValue],
) -> Mapping[str, FrozenJsonValue]:
    """Build immutable, redacted effective-parameter metadata."""
    classes = {parameter.name: parameter.data_class for parameter in spec.parameters}
    return MappingProxyType({
        name: _redact_and_freeze_parameter(value, classes[name])
        for name, value in parameters.items()
    })


def build_catalog_execution(
    spec: _CatalogSpec,
    *,
    parameters: Mapping[str, JsonValue],
    sql: str | None,
    records: list[dict[str, Any]],
    columns: list[str],
    column_types: list[str],
    max_rows: int | None,
    actions: list[NextStep | str] | None = None,
    period: str | None = None,
    defer_truncation: bool = False,
    total_count: int | None = None,
    traced: tuple[MaskedQuery, dict[str, DataClass]] | None = None,
) -> CatalogReportExecution:
    """Build one raw, classified execution from already-fetched rows.

    ``total_count`` is every row the query matches, for a caller that fetched
    only part of them.

    ``traced`` is what a saved report read and the class of each result column.

    ``defer_truncation`` keeps ``max_rows`` as the fetch bound while leaving the
    rows uncut, for a caller that must run ``on_converted`` over the whole
    result before the cap can mean anything — see ``truncate_execution``.
    """
    truncated = (
        not defer_truncation and max_rows is not None and len(records) > max_rows
    )
    limited = records if max_rows is None or defer_truncation else records[:max_rows]

    # `spec` is typed as the structural `_CatalogSpec` Protocol here, not the
    # nominal `ReportSpec`; the cast keeps `classify_columns`' existing public
    # signature (which takes `ReportSpec`) stable while this function's
    # fail-closed undeclared-column behavior stays reachable from either type.
    col_classes = (
        classify_columns(cast(ReportSpec, spec), columns)
        if traced is None
        else traced[1]
    )
    classes_read = None if traced is None else traced[0].classes_read
    # A report that declares one currency field is authoritative about its own
    # denomination, including when the answer is "no single one". A mixed-unit
    # report deliberately declares no single field, even when one of its amount
    # columns happens to use the conventional `currency_code` name.
    # Resolved over every fetched row, not the truncated page: a mixed-currency
    # result whose first `max_rows` happen to share one currency would otherwise
    # advertise it confidently while the other currency's rows sit past the cap.
    #
    # The claim is scoped to the rows in THIS response, which is what the
    # envelope field means and what `has_more` already qualifies. `records` is
    # what the cursor fetched — max_rows + 1, one more than is returned — so
    # agreement across it is always true of the returned rows, never a guess
    # about rows past the fetch boundary. Withholding it whenever a result
    # truncates would cost every large single-currency report a correct label
    # and buy no safety, since the narrower claim was never wrong.
    declared_currency_columns = {
        name
        for name, data_class in col_classes.items()
        if data_class is DataClass.CURRENCY
    }
    currency_column = spec.semantics.currency
    if (
        currency_column is None
        and "currency_code" in columns
        and declared_currency_columns <= {"currency_code"}
    ):
        # Preserve the conventional fallback for extension and saved reports
        # that predate financial semantics. Multiple declared Currency fields
        # make that inference unsafe: no one of them can label every amount.
        currency_column = "currency_code"
    return CatalogReportExecution(
        on_converted=spec.on_converted,
        report_id=spec.report_id,
        parameters=MappingProxyType(dict(parameters)),
        sql=sql,
        records=limited,
        columns=columns,
        column_types=column_types,
        output_classes=col_classes,
        tier=(
            derive_query_tier(col_classes)
            if classes_read is None
            else max((c.tier for c in classes_read), default=Tier.LOW)
        ),
        classes_read=classes_read,
        reads_stand_ins=traced is not None and bool(traced[0].stand_ins),
        total_count=len(records) if total_count is None else total_count,
        default_scope=all(
            not parameter.required
            and parameters.get(parameter.name, parameter.default) == parameter.default
            for parameter in spec.parameters
        ),
        truncated=truncated,
        actions=actions or [],
        action_disclosures=next_step_disclosures(actions or []),
        period=period,
        output_columns=spec.columns,
        semantics=spec.semantics,
        provenance=spec.semantics.provenance,
        # `None` is also the field default, so a report that declares no single
        # currency lands on the unknown default either way.
        display_currency=(
            _resolve_display_currency(records, currency_column)
            if currency_column is not None and currency_column in columns
            else None
        ),
    )


def masked_columns(output_classes: Mapping[str, DataClass]) -> tuple[str, ...]:
    """The columns whose class masks their value, in declaration order.

    Measured from the class's own transform rather than from a tier comparison:
    all five CRITICAL classes share a tier but two of them mask only partially,
    and below CRITICAL every transform is passthrough. The
    transform is what the reader actually sees.
    """
    return tuple(
        name
        for name, data_class in output_classes.items()
        if mask_strength(data_class) > MaskStrength.PASSTHROUGH
    )


def inspection_hint(report_id: str, columns: tuple[str, ...]) -> NextStep:
    """R3's masked-output hint — a ``'*****'`` with no explanation is a two-call fix.

    Names the CLI command, not an MCP tool: R3 requires the hint bind only to an
    admitted surface, the verify surface has no MCP identity, and pointing an
    agent at a tool that does not exist is worse than saying nothing — so
    ``mcp`` carries the same CLI command an MCP-side agent is told to run.
    """
    names = sequence_value([
        classified_value(
            name,
            contract_type=get_type_hints(ReportOutputColumn, include_extras=True)[
                "name"
            ],
        )
        for name in columns
    ])
    joined = encoded_value(
        ", ".join(columns),
        names,
        lambda values: ", ".join(str(value) for value in cast(list[JsonValue], values)),
    )
    identity = classified_value(
        report_id,
        contract_type=get_type_hints(ReportResultPayload, include_extras=True)[
            "report_id"
        ],
    )
    return classified_next_step(
        reason=formatted_text(
            "the derived class of each column and why {columns} {verb} masked",
            columns=joined,
            verb=public_literal("is" if len(columns) == 1 else "are"),
        ),
        cli=("reports", "explain", report_id),
        mcp=formatted_text("moneybin reports explain {report_id}", report_id=identity),
    )


#: The unset-home-currency hint. A profile that never chose one — every new
#: profile — reads a converting report as a NULL total beside an unpriced
#: count, and nothing else on the response names the setting that fills it.
#: "no usable" rather than "none set": `_conversion_target` falls back to None on
#: a stored code that fails validation too, so a profile with a malformed setting
#: reaches this hint with one set. Both states have the same remedy.
HOME_CURRENCY_HINT = classified_next_step(
    reason=public_literal("converted totals; this profile has no usable home currency"),
    cli=("profile", "set", "home_currency", "<CODE>"),
    mcp=public_literal("profile_set(home_currency='<CODE>')"),
)


def home_basis_columns(columns: Sequence[OutputColumn]) -> set[str]:
    """The declared output columns priced FROM the profile home currency."""
    return {column.name for column in columns if column.currency_basis == "home"}


def _priced_home_currency(execution: CatalogReportExecution) -> str | None:
    """The profile home currency actually priced into a home-basis column.

    ``None`` unless conversion applied at least one real (non-identity) rate
    to this response — ``execution.applied_rates`` is the same "a rate was
    actually applied" signal ``ORIGINAL_CURRENCY_COLUMN`` gates on — *and* a
    surviving row holds a value in a column whose declared ``currency_basis``
    is ``"home"``. A home-basis column being declared is not evidence any row
    carries a value in it (``account_balance_home`` is documented nullable),
    so this mirrors the exact ``needs_home`` test ``convert_records`` applies
    before it ever resolves a home rate.
    """
    if not execution.applied_rates or execution.home_currency is None:
        return None
    home_basis = home_basis_columns(execution.output_columns)
    if not home_basis:
        return None
    if any(
        row.get(name) is not None for row in execution.records for name in home_basis
    ):
        return execution.home_currency
    return None


def redact_catalog_execution(
    spec: _CatalogSpec,
    execution: CatalogReportExecution,
) -> CatalogReportResult:
    """Mask a packaged report's rows; a saved report's arrive already masked."""
    is_saved = execution.classes_read is not None
    redacted = (
        execution.records
        if is_saved
        else redact_records(execution.records, execution.output_classes, consent=None)
    )

    # R3: masked output self-explains. Appended rather than inserted — a runner
    # that positions its own hints did so deliberately.
    masked = () if is_saved else masked_columns(execution.output_classes)
    unwanted = "empty" if redacted else "rows"
    disclosures = execution.action_disclosures or next_step_disclosures(
        execution.actions
    )
    actions: list[NextStep | str] = []
    action_facts: list[ClassifiedValue | None] = []
    for action, fact in zip(execution.actions, disclosures, strict=True):
        if isinstance(action, NextStep) and action.when == unwanted:
            continue
        actions.append(action)
        action_facts.append(fact)
    if masked:
        hint = inspection_hint(execution.report_id, masked)
        actions.append(hint)
        action_facts.append(hint.mcp_disclosure)
    if execution.reads_stand_ins:
        actions.append(STAND_IN_NOTE)
        action_facts.append(formatted_text(STAND_IN_NOTE))

    # The same shape for the other silently-empty result: a report that declares
    # a home-basis column on a profile that has chosen no home currency returns
    # NULL in it and names no cause. Gated on the *declared* column rather than
    # on `applied_rates`, which is false precisely in the case being explained.
    if (
        execution.home_currency is None
        and home_basis_columns(execution.output_columns)
        and not any(
            isinstance(action, NextStep) and action.cli == HOME_CURRENCY_HINT.cli
            for action in actions
        )
    ):
        actions.append(HOME_CURRENCY_HINT)
        action_facts.append(HOME_CURRENCY_HINT.mcp_disclosure)

    return CatalogReportResult(
        report_id=execution.report_id,
        parameters=redact_report_parameters(spec, execution.parameters),
        semantics=execution.semantics,
        provenance=execution.provenance,
        default_scope=execution.default_scope,
        records=redacted,
        columns=execution.columns,
        output_classes=execution.output_classes,
        tier=execution.tier,
        total_count=execution.total_count,
        truncated=execution.truncated,
        actions=actions,
        action_disclosures=tuple(action_facts),
        period=execution.period,
        display_currency=execution.display_currency,
        degraded=execution.degraded_reason is not None,
        degraded_reason=execution.degraded_reason,
        degraded_disclosure=execution.degraded_disclosure,
        applied_rates=execution.applied_rates,
        home_currency=_priced_home_currency(execution),
        recovery_actions=execution.recovery_actions,
        recovery_disclosures=execution.recovery_disclosures,
        sync_completeness=execution.sync_completeness,
        withheld_total=execution.withheld_total,
        classes_read=execution.classes_read,
    )


def _as_subquery(sql: str) -> str:
    """``sql`` without its terminator or anything after it.

    Tokenized because a saved report may end ``; -- note``: a plain strip leaves
    that semicolon in, and the comment would swallow the closing parenthesis.
    """
    tokens = sqlglot.tokenize(sql, read="duckdb")
    while tokens and tokens[-1].token_type.name == "SEMICOLON":
        tokens.pop()
    return sql[: tokens[-1].end + 1] if tokens else sql


def _fetch_rows(
    db: Database,
    sql: str,
    bindings: dict[str, Any] | list[Any],
    *,
    max_rows: int | None,
) -> tuple[list[str], list[str], list[dict[str, Any]], int]:
    """Column names, column types, rows, and how many rows the query matches."""
    cursor = db.execute(sql, bindings)
    descriptions = cursor.description or []
    columns = [str(description[0]) for description in descriptions]
    column_types = [
        str(description[1]) if len(description) > 1 else "UNKNOWN"
        for description in descriptions
    ]
    rows = cursor.fetchall() if max_rows is None else cursor.fetchmany(max_rows + 1)
    records = [dict(zip(columns, row, strict=False)) for row in rows]
    # Counted only when the cap cut the result, so a complete read pays nothing.
    total_count = len(records)
    if max_rows is not None and total_count > max_rows:
        counted = db.execute(
            f"SELECT COUNT(*) FROM ({_as_subquery(sql)})",  # noqa: S608  # the report query that just ran, with the same bindings
            bindings,
        ).fetchone()
        if counted is not None:
            total_count = max(total_count, int(counted[0]))
    return columns, column_types, records, total_count


def execute_catalog_report(
    spec: ReportSpec,
    db: Database,
    *,
    max_rows: int | None,
    defer_truncation: bool = False,
    read_gate: Callable[[Database, str], None] | None = None,
    hide_account_numbers: bool = True,
    parameters: Mapping[str, Any] | None = None,
) -> CatalogReportExecution:
    """Execute a catalog runner once; do not apply terminal redaction.

    ``read_gate`` raises to refuse the report's SQL before it runs, from what it
    reads (remote-consent-gate.md). ``hide_account_numbers=False`` runs a saved
    report on the stored values, for an export the person asked to leave
    unredacted; a packaged report's rows are masked later or not at all.
    ``parameters`` is a mapping because a saved report's author picks the names,
    and one may be spelled like an option here.
    """
    from moneybin.investments.freshness import require_current_query

    params = dict(parameters or {})
    rq = spec.runner(db, **params)
    if read_gate is not None:
        read_gate(db, rq.sql)
    require_current_query(db, rq.sql)
    # `list()` on a Mapping yields its KEYS, which would bind parameter names as
    # values. A named-binding runner's params must reach DuckDB as the mapping.
    # Each entry is unwrapped from its `Binding`: the class travels with the value
    # for the provenance renderer, and DuckDB is handed the value alone.
    bindings = (
        {name: bound_value(item) for name, item in rq.params.items()}
        if isinstance(rq.params, Mapping)
        else [bound_value(item) for item in rq.params]
    )
    masked: MaskedQuery | None = None
    try:
        if spec.is_saved:
            masked = plan_saved_query(db, rq.sql)
        with (
            masked.applied(db)
            if masked is not None and hide_account_numbers
            else nullcontext()
        ):
            columns, column_types, records, total_count = _fetch_rows(
                db, rq.sql, bindings, max_rows=max_rows
            )
    except (duckdb.Error, SqlSchemaError) as e:
        if (unbuilt := unbuilt_read_error(db, e)) is not None:
            raise unbuilt from e
        # A saved report's SQL is user-authored, and DuckDB's binder error echoes
        # the statement it failed to bind — inline literals included. The MCP
        # wrapper masks an unclassified failure, but `handle_cli_errors` re-raises
        # one, so an upstream rename would print a routing number in a CLI
        # traceback. Classify it here, where every tier's rows pass through, and
        # keep only the exception type and the digest in the log.
        logger.warning(
            f"report execution failed: {type(e).__name__} "
            f"(report_id={spec.report_id}, sql sha256={sql_digest(rq.sql)})"
        )
        raise UserError(
            "The report's query could not run against the current schema. An "
            "upstream table or column it reads may have been renamed or removed; "
            "`moneybin reports explain` shows what it reads.",
            code=error_codes.REPORT_QUERY_EXECUTION_FAILED,
            hint=masked.failure_hint
            if masked is not None and hide_account_numbers
            else None,
        ) from e
    execution = build_catalog_execution(
        spec,
        parameters=cast(Mapping[str, JsonValue], params),
        sql=rq.sql,
        records=records,
        columns=columns,
        column_types=column_types,
        actions=list(rq.actions),
        period=rq.period,
        max_rows=max_rows,
        defer_truncation=defer_truncation,
        total_count=total_count,
        traced=None
        if masked is None
        else (masked, column_classes(db, rq.sql, columns)),
    )
    if rq.explain_withheld_total is not None:
        # The rows a caller will see, not the extra one fetched to detect a cut.
        note = rq.explain_withheld_total(db, records[:max_rows], read_gate)
        if note is not None:
            actions = [*note.actions, *execution.actions]
            execution = replace(
                execution,
                withheld_total=note.withheld,
                degraded_reason=note.reason,
                degraded_disclosure=note.reason_disclosure,
                actions=actions,
                action_disclosures=next_step_disclosures(actions),
            )
    scope = rq.sync_scope
    if scope is None:
        return execution
    # Lazy import: report discovery and CLI startup do not load source extractors.
    from moneybin.services.sync_completeness import SyncCompletenessService

    from_date = scope.from_date
    if scope.latest_date_relation is not None:
        latest = db.execute(
            f"SELECT MAX(balance_date) FROM {scope.latest_date_relation.full_name}"  # noqa: S608  # runner-declared TableRef
        ).fetchone()
        from_date = latest[0] if latest else None
    coverage = SyncCompletenessService(
        db,
        net_worth=scope.net_worth,
        include_archived=scope.include_archived,
        from_date=from_date,
        to_date=scope.to_date,
        transaction_scope=scope.transaction_scope,
        transaction_windows=scope.transaction_windows,
    ).assess(account_ids=scope.account_ids)
    if scope.transaction_scope:
        if coverage.complete:
            return execution
        reason = public_literal(
            "Some transaction data may be incomplete. Run system doctor for details."
        )
        action = public_literal(
            "Run system_status(sections=['doctor']) "
            "(CLI: 'moneybin system doctor') for details and recovery"
        )
        return replace(
            execution,
            degraded_reason="; ".join(
                filter(
                    None,
                    (
                        execution.degraded_reason,
                        "Some transaction data may be incomplete. Run system doctor for details.",
                    ),
                )
            ),
            degraded_disclosure=merged_degraded_disclosure(
                (execution.degraded_reason, execution.degraded_disclosure),
                (str(reason.value), reason),
            ),
            actions=[
                *execution.actions,
                "Run system_status(sections=['doctor']) "
                "(CLI: 'moneybin system doctor') for details and recovery",
            ],
            action_disclosures=(
                *(
                    execution.action_disclosures
                    or next_step_disclosures(execution.actions)
                ),
                action,
            ),
        )
    if not coverage.applicable:
        return execution
    if coverage.complete:
        return replace(execution, sync_completeness=coverage)
    reason = "Local sync coverage is incomplete: " + ", ".join(
        reason.kind for reason in coverage.reasons
    )
    kinds = sequence_value([
        classified_value(
            item.kind,
            contract_type=get_type_hints(SyncCompletenessReason, include_extras=True)[
                "kind"
            ],
        )
        for item in coverage.reasons
    ])
    reason_fact = encoded_value(
        reason,
        kinds,
        lambda values: (
            "Local sync coverage is incomplete: "
            + ", ".join(str(value) for value in cast(list[JsonValue], values))
        ),
    )
    action = public_literal(
        "Run system_status(sections=['doctor']) "
        "(CLI: 'moneybin system doctor') and inspect sync_status "
        "for source coverage and local account setup"
    )
    return replace(
        execution,
        sync_completeness=coverage,
        degraded_reason="; ".join(filter(None, (execution.degraded_reason, reason))),
        degraded_disclosure=merged_degraded_disclosure(
            (execution.degraded_reason, execution.degraded_disclosure),
            (reason, reason_fact),
        ),
        actions=[
            *execution.actions,
            "Run system_status(sections=['doctor']) "
            "(CLI: 'moneybin system doctor') and inspect sync_status "
            "for source coverage and local account setup",
        ],
        action_disclosures=(
            *(execution.action_disclosures or next_step_disclosures(execution.actions)),
            action,
        ),
    )


def run_report(
    spec: ReportSpec, db: Database, *, max_rows: int, **params: Any
) -> CatalogReportResult:
    """Execute ``spec``'s runner with ``params`` and return redacted results.

    Fetches one extra row to detect truncation.
    """
    execution = execute_catalog_report(spec, db, max_rows=max_rows, parameters=params)
    return redact_catalog_execution(spec, execution)
