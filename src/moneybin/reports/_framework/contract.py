"""The runner-first report contract.

A report is a decorated runner ``(db, **params) -> ReportQuery``. The runner
owns parameter validation, free-text→id resolution, and SQL construction; the
framework introspects it into a :class:`ReportSpec` and generates the MCP tool,
CLI command, and ``TableRef`` wiring from that single definition. See
``docs/specs/extension-contracts.md`` §"Report contract".
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from types import MappingProxyType
from typing import Any, Literal, get_args

from moneybin.errors import NextStep
from moneybin.privacy.metadata import ClassifiedValue
from moneybin.privacy.payloads.withheld_total import WithheldTotal
from moneybin.privacy.taxonomy import MONEY_CLASSES, DataClass
from moneybin.tables import TableRef

# A runner takes an open Database plus keyword-only params and returns the
# parameterized SELECT to run. ``Any`` for the first arg avoids importing
# Database here purely for a type alias.
Runner = Callable[..., "ReportQuery"]
_REPORT_ID = re.compile(r"[a-z][a-z0-9_-]*:[a-z][a-z0-9_-]*")

#: Carries what a converted row started in, once the report's currency column
#: has been relabelled to the target. Requirement 10 wants the exact rate behind
#: any converted number, and `applied_rates` alone cannot give it: a report
#: holding two source currencies on one date publishes two rates, and the row
#: that used to say which one applied now says the target. Named for what it
#: holds rather than `source_*`, which in this codebase means the system a row
#: was imported from. Present only on a read that actually priced something — on
#: a segmented or already-in-target result it would duplicate the currency
#: column and imply a conversion the caller did not get.
#:
#: Beside `RecomputeDerived` rather than in `convert`, because an `on_converted`
#: callback is its main reader and report definitions are imported to build the
#: CLI: importing `convert` from one pulls `CurrencyService`, and polars behind
#: it, into every cold start (`test_cli_main_import_does_not_load_heavy_deps`).
ORIGINAL_CURRENCY_COLUMN = "original_currency_code"

#: A column declaring `currency_basis="home"` gives its row a second source
#: currency, so the attribution problem above returns for that half:
#: `applied_rates` holds both rates and `ORIGINAL_CURRENCY_COLUMN` names only
#: the row's own. Closed differently, because a home currency is report-level
#: metadata — one value per call, resolved once by `ReportCatalog.execute` —
#: and stamping a per-row column with a constant would publish the wrong
#: shape to avoid a second lookup. `summary.home_currency`
#: (`protocol/envelope.py`'s `SummaryMeta.home_currency`, populated by
#: `execute.py::_priced_home_currency`) publishes it instead, beside
#: `applied_rates`, whenever a converted result's spec declares a
#: `currency_basis="home"` column and a surviving row actually holds a value
#: in one — first exercised by `reports.net_worth_accounts` /
#: `reports.net_worth_currencies` (`account_balance_home`, `net_worth_home`,
#: `total_assets_home`, `total_liabilities_home` — reports-net-worth-sql-
#: surface.md Requirement 10). Two call sites publish it, and both must
#: carry it: the CLI reads it for free through `ReportResult.to_envelope()`,
#: but `mcp/tools/reports.py`'s `reports` tool builds its envelope by hand
#: (its own comment there says every `ReportResult` field must be repeated)
#: and must pass `home_currency=result.home_currency` explicitly, the same
#: way it already repeats `applied_rates`.

#: ``report_id`` namespace owned by the user tier — the one tier whose reports
#: are database rows rather than code. ``mint_user_report_id`` produces it and
#: ``report_tier`` reads it; defined here beside the id grammar it belongs to.
USER_NAMESPACE = "user"

#: The class of a saved report's own parameters. Its author or caller typed each
#: value, so, like a literal in its SQL, there is nothing to hide from them.
SAVED_PARAMETER_CLASS = DataClass.AGGREGATE

#: A saved report's ``name``. Both surfaces resolve a report by this string and
#: ``ReportSpec.cli_name`` derives a Typer command name from it, so it is held to
#: the same slug shape every shipped report's name already has.
USER_REPORT_NAME = re.compile(r"[a-z][a-z0-9_-]*")


@dataclass(frozen=True, slots=True)
class Binding:
    """One bound query value plus the class of the value **actually bound**.

    R9 of ``reports-dynamic.md``: the class attaches to the binding, not to the
    runner signature. ``balance_drift`` declares ``account: str`` — free text a
    user typed, which classifies as the account name it is — and binds
    ``AccountService.resolve_account(account)``, a minted opaque ``account_id``
    (``RECORD_ID``, LOW). Neither class describes the other's value, so a
    renderer that recovered the class from the signature would print one value
    under another's class. Positional inference fails one step earlier still:
    runners append conditionally, so binding *N* is not a fixed offset into the
    signature.

    Report inspection reads the class off the binding it is about to render and
    never reconstructs it from anything else.
    """

    value: object
    data_class: DataClass


def bound_value(binding: object) -> object:
    """The value to hand DuckDB, tolerating an unclassed extension binding."""
    return binding.value if isinstance(binding, Binding) else binding


def bound_class(binding: object) -> DataClass:
    """The class governing ``binding``; an unclassed value fails closed.

    ``DataClass.UNRESOLVED`` is ``privacy.sql_lineage.FAIL_CLOSED_CLASS``, named
    directly here so this module stays clear of the sqlglot import chain. A
    runner outside this repo is not type-checked against :class:`Binding`, so
    the runtime answers for a bare value rather than crashing on it — and the
    answer is the one that withholds.
    """
    return binding.data_class if isinstance(binding, Binding) else DataClass.UNRESOLVED


@dataclass(frozen=True, slots=True)
class SyncReportScope:
    """The runner's resolved source-coverage scope, independent of returned rows."""

    account_ids: tuple[str, ...] | None = None
    net_worth: bool = True
    include_archived: bool = False
    from_date: date | None = None
    latest_date_relation: TableRef | None = None
    transaction_scope: bool = False
    to_date: date | None = None
    transaction_windows: tuple[tuple[date | None, date | None], ...] = ()


@dataclass(frozen=True, slots=True)
class WithheldTotalNote:
    """What a report attaches when a returned row has no complete total."""

    withheld: WithheldTotal
    reason: str
    """Joins ``degraded_reason``, which the durable log keeps: no date, amount
    or account name."""
    reason_disclosure: ClassifiedValue
    actions: tuple[NextStep, ...]


#: ``(db, returned_rows, read_gate) -> note``, run after the rows are fetched.
#: ``Any`` for the database, as in :data:`Runner`.
type ExplainWithheldTotal = Callable[
    [Any, Sequence[Mapping[str, Any]], Callable[[Any, str], None] | None],
    WithheldTotalNote | None,
]


@dataclass(frozen=True, slots=True)
class ReportQuery:
    """A parameterized read-only SELECT that a report runner returns.

    ``actions`` and ``period`` let the runner declare its own envelope
    enrichment — next-step hints and the human-readable window — since those
    are report-specific and the runner is the report's single definition.
    """

    sql: str
    params: Sequence[Binding] | Mapping[str, Binding] = ()
    """Positional ``?`` bindings, or a name→binding mapping for ``$name`` SQL.

    A dynamic report stores named placeholders (R8 of ``reports-dynamic.md``):
    positional storage would need a name→position map maintained beside the SQL,
    and adding a ``WHERE`` clause shifts every later position — mis-binding
    silently rather than raising. Built-in runners keep binding positionally.

    Typed as :class:`Binding` so pyright-strict makes every in-repo binding site
    declare its class — the completeness check R9 asks for, applied at the
    author's keyboard rather than in a test run. The runtime still accepts a
    bare value (see :func:`bound_class`) because an extension runner outside
    this repo is not checked against this contract."""
    #: Every in-repo runner authors ``NextStep``; a bare ``str`` is accepted
    #: for a dynamic/extension runner outside this repo (same rationale as
    #: ``Binding`` above) and for test fixtures that stand in for one.
    actions: Sequence[NextStep | str] = ()
    period: str | None = None
    sync_scope: SyncReportScope | None = None
    explain_withheld_total: ExplainWithheldTotal | None = None


@dataclass(frozen=True, slots=True)
class ParamSpec:
    """One keyword-only runner parameter, introspected from the signature.

    Maps 1:1 to an MCP-tool argument, a Typer ``--flag``, and the runner
    keyword argument. ``annotation`` is the resolved Python type;
    ``required`` is true when the parameter has no default; ``data_class``
    controls redaction when the effective value is copied into result metadata.
    """

    name: str
    annotation: Any
    default: Any
    required: bool
    help: str
    data_class: DataClass


type MoneyKind = Literal["flow", "magnitude", "delta", "balance"]
"""What a money column's number means, so a renderer never has to guess.

Deliberately not named ``kind``: :class:`ReportSemantics` already has one, with
a different vocabulary and a different grain. That one is *report*-level, and
`spending` carries a ``magnitude`` and a ``delta`` in the same result, so one
report-level value cannot describe both columns. The two overlap in wording
(``flow``, and ``position`` ≈ ``balance``) without being the same thing; a
shared name would read as one concept and rot into two.

- ``flow`` — signed under the AGENTS.md accounting convention (negative =
  expense, positive = income).
- ``magnitude`` — a positive absolute quantity whose polarity is carried by the
  column rather than the value. `spending_trend.total_spend` is
  ``SUM(ABS(t.amount))``: an outflow that happens to be positive.
- ``delta`` — a signed *change in a magnitude*, where the sign means direction
  rather than income/expense. `spending_trend.mom_delta` is
  ``total_spend - prev_month_spend``, so positive means spending rose. Declares
  a :data:`Polarity`, because that is what decides whether a rise is good.
- ``balance`` — a position, not a movement.

Optional on :class:`OutputColumn`. There is no default kind: an undeclared
column is not money as far as the renderer is concerned, and reaches the table
through ``str()``. Defaulting to a kind would mean guessing which columns hold
amounts, which is the inference requirement 12 exists to remove — and the only
available signal, :class:`~moneybin.privacy.taxonomy.DataClass`, answers a
privacy question, not a rendering one. An extension keeps working undeclared,
rendering exactly as it did before the field existed, and opts in per column.
"""

type Polarity = Literal["expense", "income"]
"""Which direction is the favourable one for the quantity a ``delta`` measures.

A rise in spending and a rise in income are both ``+``; only the declaration
says which of them is good news.
"""

type CurrencyBasis = Literal["home"]
"""Names the currency a money column is already denominated in, when that is
not the row's own currency — today, only the profile's home currency.

``convert_records`` (``reports/_framework/convert.py``) otherwise has no way
to tell such a column apart from an ordinary row-currency amount: it prices
every declared money column using the rate resolved for
``ReportSemantics.currency``'s value on that row, which silently reprices a
column a SQLMesh model already converted (`docs/specs/reports-net-worth-sql-
surface.md`'s ``account_balance_home``, ``net_worth_home``). Declaring
``currency_basis="home"`` tells ``convert_records`` to price the column FROM
the profile's home currency instead of from the row's own — an identity rate
when the target already is the home currency (Requirement 9's default, so the
column is left numerically unchanged at zero extra cost), and a real
conversion when the caller asked for a different currency. Every money column
on a converted row ends up in the same currency either way, which is what
keeps a comparable row from becoming two figures under one label.
"""

# Read off the aliases above rather than restated, so the runtime gate in
# `OutputColumn.__post_init__` cannot drift from the type a contributor sees.
_MONEY_KINDS: tuple[str, ...] = get_args(MoneyKind.__value__)
_POLARITIES: tuple[str, ...] = get_args(Polarity.__value__)
_CURRENCY_BASES: tuple[str, ...] = get_args(CurrencyBasis.__value__)


@dataclass(frozen=True, slots=True)
class OutputColumn:
    """One named report output with its meaning and privacy class."""

    name: str
    description: str
    data_class: DataClass
    money_kind: MoneyKind | None = None
    """How to render this column's amounts; ``None`` means it is not money."""
    polarity: Polarity | None = None
    """Required when ``money_kind`` is ``"delta"``; refused on the other kinds."""
    numeric: bool = False
    """A bare number that is not money — a count, a rate, an interval in days.

    Right-aligned and never folded, like a money column
    (``cli_register.py``'s ``numeric_columns`` feeds ``build_rows(numeric=...)``),
    but through the plain-number path so `format_money` never rounds or signs
    it, and printed exactly as stored — thousands grouping is ``grouped``
    below. Mutually exclusive with ``money_kind`` per `.claude/rules/cli.md`'s
    "Two declarations": every column holding a bare number declares one or the
    other, never both.
    """
    grouped: bool = False
    """A ``numeric`` column that is a count, grouped by thousands.

    ``1,381`` beside an amount that reads ``1,381.00``. Declared on top of
    ``numeric`` rather than inferred from the type, because a ``DECIMAL`` FX
    rate and an integer row count share a Python type but not a convention:
    `.claude/rules/cli.md` reserves grouping for counts and keeps a rate or a
    per-unit price out of it. Requires ``numeric``.
    """
    percent: bool = False
    """A ``numeric`` column storing a ratio, rendered as a percent: ``0.094`` → ``+9.4%``.

    Text only — ``--output json`` and MCP carry the stored fraction. Requires
    ``numeric``; exclusive with ``grouped``, since a ratio is not a count.
    """
    uncategorized: bool = False
    """A NULL here means no category was assigned; the text table prints it
    ``Uncategorized``. Declared rather than read off ``DataClass.CATEGORY``, which
    also covers ``subcategory``, where a NULL means something else. Text only.
    """
    currency_basis: CurrencyBasis | None = None
    """``None`` (default) — this amount is in the row's own currency, the one
    ``ReportSemantics.currency`` names, and ``convert_records`` prices it from
    that column like every column declared before this field existed.
    ``"home"`` — a SQLMesh model already converted this amount to the profile's
    home currency; ``convert_records`` prices it FROM that currency rather than
    from the row's own, so it still lands in whatever currency the read was
    converted to. See :data:`CurrencyBasis`.
    """

    def __post_init__(self) -> None:
        """Reject an unrenderable declaration where it is written, not where it is read.

        ``Money`` refuses the delta-without-polarity pair too, but that check
        runs in the text renderer — ``money_columns(spec)``, which the generated
        CLI command reaches only *after* ``catalog.execute(...)`` has run the
        report and written its side effects — and a JSON or MCP caller never
        reaches it at all. Enforcing it at construction makes the broken
        contract unbuildable on every surface at once, which is what an
        out-of-repo author reading ``docs/specs/extension-contracts.md`` needs
        it to do.

        The vocabulary is checked here for that reason and one more: a
        ``Literal`` binds a type checker, and the author this contract is
        written for may not run one. Neither wrong value fails on its own —
        an unrecognized ``money_kind`` falls through the renderer to unsigned
        and uncoloured, and ``Money.style_for`` reads every polarity that is
        not ``"income"`` as expense, so ``polarity="up"`` inverts a delta's
        colours instead of raising. A polarity on a non-delta is refused rather
        than ignored because no kind but ``delta`` reads one, and silently
        dropping it tells an author their column is polarized when the rendered
        output will not be. ``Money`` is left alone: it is not part of the
        extension surface, and every in-repo construction of one is a literal
        pyright already checks. An unrecognized ``currency_basis`` would fail
        the same silent way — ``convert_records`` reads only the one value it
        recognizes and treats anything else as the row-currency default — so it
        is rejected here rather than left to price a column wrong with no
        error anywhere. A basis on a column whose ``data_class`` holds no money
        fails the same way and is refused for the same reason: ``convert_records``
        prices only the classes in ``MONEY_CLASSES``, so the declaration would
        be a silent no-op rather than an error the author could see.
        """
        if self.money_kind is not None and self.money_kind not in _MONEY_KINDS:
            raise ValueError(
                f"money column {self.name!r} declares an unknown money_kind "
                f"{self.money_kind!r}; expected one of {', '.join(_MONEY_KINDS)}"
            )
        if self.polarity is not None and self.polarity not in _POLARITIES:
            raise ValueError(
                f"money column {self.name!r} declares an unknown polarity "
                f"{self.polarity!r}; expected one of {', '.join(_POLARITIES)}"
            )
        if self.money_kind == "delta" and self.polarity is None:
            raise ValueError(
                f"money column {self.name!r} is a delta and must declare its polarity"
            )
        if (
            self.currency_basis is not None
            and self.currency_basis not in _CURRENCY_BASES
        ):
            raise ValueError(
                f"money column {self.name!r} declares an unknown currency_basis "
                f"{self.currency_basis!r}; expected one of "
                f"{', '.join(_CURRENCY_BASES)}"
            )
        if self.money_kind != "delta" and self.polarity is not None:
            raise ValueError(
                f"money column {self.name!r} is not a delta, so its polarity "
                f"{self.polarity!r} would be ignored rather than applied"
            )
        if self.numeric and self.money_kind is not None:
            raise ValueError(
                f"column {self.name!r} declares both money_kind and numeric; "
                "a column holding a bare number is one or the other"
            )
        if self.grouped and not self.numeric:
            raise ValueError(
                f"column {self.name!r} declares grouped without numeric; "
                "thousands grouping refines a bare-number column"
            )
        if self.percent and (not self.numeric or self.grouped):
            raise ValueError(
                f"column {self.name!r} declares percent without numeric, or with "
                "grouped; a percent refines a bare-number column that is not a count"
            )
        if self.uncategorized and self.data_class is not DataClass.CATEGORY:
            raise ValueError(
                f"column {self.name!r} declares uncategorized but its data_class "
                f"{self.data_class.value!r} is not category"
            )
        if self.currency_basis is not None and self.data_class not in MONEY_CLASSES:
            raise ValueError(
                f"column {self.name!r} declares currency_basis "
                f"{self.currency_basis!r} but its data_class "
                f"{self.data_class.value!r} is not one that holds money, so "
                f"nothing would ever price it from that basis"
            )


type DefaultColumns = tuple[str, ...] | Callable[[Mapping[str, Any]], tuple[str, ...]]
"""Which of a report's columns a text reader sees before asking for the rest.

A static tuple where the projection is fixed, and a callable of the report's
own effective parameters where it is not — `cash_flow` selects its columns from
``by``, and any single tuple would either name a field one grouping does not
return or drop a dimension another one does. The callable takes the parameter
*mapping* rather than keyword arguments so a caller that omitted an optional
parameter does not raise on a missing keyword; it reads its own defaults with
``.get``.

``None`` means undeclared, which is a legal state: an extension report keeps
rendering exactly as it did before this field existed and opts in when its
author is ready. See :func:`~moneybin.reports._framework.cli_register.visible_columns`
for what undeclared falls back to.
"""


def validate_default_columns(
    default_columns: DefaultColumns | None,
    columns: Sequence[OutputColumn],
) -> None:
    """Reject a static default set that cannot resolve, at construction.

    A callable is taken on trust — its result depends on parameters nobody has
    yet — and is covered instead by the width contract test, which resolves
    every in-tree report against every legal parameter combination.

    Both failures are silent at render time, which is why they are caught here:
    the resolver drops a name it does not recognise, so a typo narrows the table
    by one column and the framing line reports the narrower count as though it
    were the intent, while an empty set renders an empty table under
    ``0 of 9 columns shown`` — a report that looks like it returned nothing.
    """
    if default_columns is None or callable(default_columns):
        return
    if not default_columns:
        raise ValueError(
            "default_columns must name at least one column; use None to declare none"
        )
    undeclared = [
        name for name in default_columns if name not in {c.name for c in columns}
    ]
    if undeclared:
        raise ValueError(
            f"default_columns names undeclared output columns: {', '.join(undeclared)}"
        )
    reject_repeated_default_columns(default_columns)


def reject_repeated_default_columns(names: Sequence[str]) -> None:
    """Refuse a default set that names one column twice.

    Shared with the callable path, which resolves its names too late for the
    check above but is subject to the same rule. A repeat is worse than the
    doubled column it renders: ``visible_columns`` filters the declaration
    against the result, so both copies survive, and the framing line compares
    how many entries were rendered against how many the result carries. Two
    entries for a two-column result look complete, so the other column is
    dropped and ``--wide`` is never mentioned — the one silent narrowing the
    declaration exists to prevent.
    """
    repeated = sorted(name for name, count in Counter(names).items() if count > 1)
    if repeated:
        raise ValueError(
            f"default_columns names one column more than once: {', '.join(repeated)}"
        )


@dataclass(frozen=True, slots=True)
class ReportSemantics:
    """Financial interpretation metadata for a report's metrics.

    ``kind`` admits ``"unknown"`` and ``unit`` / ``sign`` / ``time_basis`` admit
    ``None`` so a user-created report can state that its financial
    interpretation is unknown. MoneyBin cannot derive these from an arbitrary
    ``SELECT``, and defaulting them would publish a claim about the user's query
    that nobody made — an agent reading ``sign: "natural"`` on a report whose
    author flipped the sign gets a confidently wrong answer, which is worse than
    getting none. Decorated reports still supply all three.
    """

    unit: str | None
    currency: str | None
    sign: str | None
    kind: Literal["position", "flow", "ratio", "count", "unknown"]
    valuation_basis: str | None
    fx_basis: str | None
    time_basis: str | None
    denominator: str | None
    comparison_window: str | None
    exclusions: tuple[str, ...]
    provenance: tuple[str, ...]
    fx_date: str | None = None
    """The column whose value dates each row for display conversion.

    Defaults to ``None`` — no declared date — which segments rather than
    converting. That is the safe direction: a report that has not said which
    column dates its rows cannot be converted at a defensible rate, and picking
    one by guessing (the only ``TXN_DATE`` column, say) would silently price a
    lifetime total at whichever date happened to be named first.
    """


type RecomputeDerived = Callable[[list[dict[str, Any]], str], None]
"""Repair a report's derived columns in place after its money columns converted.

Receives the converted rows and the currency they are now in. Mutates rather
than returns because it repairs a subset of columns on rows the caller already
owns; rebuilding them would invite a partial copy that silently drops one.
"""


@dataclass(frozen=True, slots=True)
class ReportSpec:
    """Introspected metadata for one report, built from its runner.

    Carries everything the dynamic registrars need to build the MCP tool, CLI
    command, and ``TableRef`` wiring without re-reading the source.

    Each column's ``data_class`` is the report's **declared** privacy contract.
    It is declared, not derived: SQLMesh deploys each report view as a
    ``SELECT * FROM <internal physical table>`` pointer, so lineage on the view
    body can't classify it (see ADR-013). ``redaction`` masks output columns by
    ``classes``; any column absent from it fails closed (see ``classify``).
    """

    report_id: str
    name: str
    description: str
    view: TableRef | None
    """The ``reports.*`` view backing this report, or ``None`` when it is not
    graph-backed. A user-created report is evaluated at query time and has no
    SQLMesh view, so it cannot be ``kind FULL`` or join scheduled refresh."""
    runner: Runner
    columns: tuple[OutputColumn, ...]
    semantics: ReportSemantics
    params: tuple[ParamSpec, ...] = ()
    examples: tuple[str, ...] = ()
    default_columns: DefaultColumns | None = None
    """The columns a text reader sees before ``--wide`` (requirement 6)."""
    domain: str | None = None
    class_downgrades: Mapping[str, str] = field(default_factory=dict)
    """Column → why it is declared below its derived class. CI requires a reason
    for every downgrade; derivation over-classifies computed columns, and
    over-masking a BI surface is its own failure mode."""
    on_converted: RecomputeDerived | None = None
    """Repair for columns derived from this report's money columns, or ``None``.

    Only a report holding a value *computed from* an amount needs one — a label
    bucketed against thresholds, or a total that must keep equalling its parts.
    Display conversion prices each money column on its own, so without this the
    derived value keeps describing the original currency."""

    def __post_init__(self) -> None:
        if _REPORT_ID.fullmatch(self.report_id) is None:
            raise ValueError("report_id must use namespace:name")
        counts = Counter(column.name for column in self.columns)
        repeated = sorted(name for name, count in counts.items() if count > 1)
        if repeated:
            raise ValueError(
                f"columns names one output more than once: {', '.join(repeated)}"
            )
        validate_default_columns(self.default_columns, self.columns)

    @property
    def classes(self) -> Mapping[str, DataClass]:
        """Column→DataClass, read off ``columns``."""
        return MappingProxyType({
            column.name: column.data_class for column in self.columns
        })

    @property
    def is_saved(self) -> bool:
        """Whether a user saved this report, rather than a package shipping it.

        A saved report declares no ``columns``: its SQL runs against views that
        already hide account numbers (``sql_query.mask_query``).
        """
        return self.report_id.startswith(f"{USER_NAMESPACE}:")

    @property
    def cli_name(self) -> str:
        """Typer command name, e.g. ``large-transactions``."""
        return self.name.replace("_", "-")

    @property
    def parameters(self) -> tuple[ParamSpec, ...]:
        """Unified catalog name for declared input parameters."""
        return self.params


def report(
    *,
    report_id: str,
    name: str,
    view: TableRef,
    parameter_classes: Mapping[str, DataClass],
    columns: tuple[OutputColumn, ...],
    semantics: ReportSemantics,
    domain: str | None = None,
    class_downgrades: Mapping[str, str] | None = None,
    on_converted: RecomputeDerived | None = None,
    default_columns: DefaultColumns | None = None,
) -> Callable[[Runner], Runner]:
    """Mark a runner as a report and attach its introspected :class:`ReportSpec`.

    The spec is stored on the function as ``_report_spec`` for later discovery;
    the runner itself is returned unchanged so it stays directly callable.

    Args:
        report_id: Stable namespaced report identifier.
        name: Canonical report name (underscore form). The MCP tool is
            ``reports_<name>`` and the CLI command is ``<name>`` with
            underscores rendered as hyphens.
        view: The ``reports.*`` ``TableRef`` the runner reads.
        parameter_classes: Exact runner-parameter→DataClass map used to redact
            effective parameters before they enter result metadata.
        columns: Ordered output columns, each with its description and privacy
            class. Must cover every column the view exposes; an undeclared
            column fails closed at redaction time. Declared (not
            lineage-derived) because the deployed SQLMesh view is a
            ``SELECT *`` pointer lineage can't classify (ADR-013).
        semantics: Financial interpretation metadata for the report metrics.
        domain: Optional MCP namespace tag.
        class_downgrades: Column → reason, for every column whose declared
            class sits below its CI-derived floor (``derive_report_classes``).
            Over-declaring never needs a reason; only a genuine downgrade does.
        on_converted: Repair for columns derived from this report's money
            columns, run after display conversion prices them. Only a report
            holding a value computed from an amount needs one.
        default_columns: The columns a text reader sees before ``--wide``,
            as a tuple or a callable of the report's effective parameters.
            Omitted means undeclared: the renderer then fits the whole
            projection to the terminal, keeping the first and last columns.
    """
    # Imported lazily to avoid a contract<->introspect import cycle.
    from moneybin.reports._framework.introspect import build_spec

    def decorate(fn: Runner) -> Runner:
        fn._report_spec = build_spec(  # type: ignore[attr-defined]
            fn,
            report_id=report_id,
            name=name,
            view=view,
            parameter_classes=parameter_classes,
            columns=columns,
            semantics=semantics,
            domain=domain,
            class_downgrades=class_downgrades,
            on_converted=on_converted,
            default_columns=default_columns,
        )
        return fn

    return decorate
