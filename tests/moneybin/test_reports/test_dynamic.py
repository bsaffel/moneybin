"""The dynamic-report second constructor and its save-time derivation pipeline.

Covers R2 (what a save refuses, and what a run may see) and the stored row →
``ReportSpec`` constructor from ``docs/specs/reports-dynamic.md``.
"""

from __future__ import annotations

import json
import logging
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.sql_lineage import SqlSchemaError
from moneybin.privacy.sql_query import ALLOWED_QUERY_SCHEMAS
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import ParamSpec
from moneybin.reports._framework.derive import (
    check_saved_query,
    saved_columns,
)
from moneybin.reports._framework.dynamic import (
    DEGRADED_UNREADABLE_ROW,
    declared_params,
    spec_from_row,
    stored_params,
    unknown_semantics,
)
from moneybin.reports._framework.execute import run_report


@pytest.fixture
def dynamic_db(reports_db: Database) -> Database:
    """``reports_db`` plus account rows, so a saved report returns real rows.

    Local rather than folded into ``reports_db``: the shared fixture backs the
    classify and catalog tests, which count rows.
    """
    reports_db.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, routing_number, institution_name, account_name)
        VALUES ('acct_11112222', '021000021', 'Test Bank', 'Checking'),
               ('acct_99998888', '026009593', 'Other Bank', 'Savings')
        """
    )
    return reports_db


def _param(
    name: str,
    annotation: type = str,
    *,
    default: Any = None,
    required: bool = True,
) -> ParamSpec:
    """One declared parameter; ``data_class`` is derived, never read from here."""
    return ParamSpec(
        name=name,
        annotation=annotation,
        default=default,
        required=required,
        help="",
        data_class=DataClass.UNRESOLVED,
    )


def _row(**overrides: Any) -> dict[str, Any]:
    """A stored ``app.user_reports`` row, JSON columns already decoded."""
    row: dict[str, Any] = {
        "report_id": "user:rab12cd34ef56",
        "name": "my_accounts",
        "description": "Saved report.",
        "query_sql": "SELECT account_id FROM core.dim_accounts",
        "params": [],
        "semantics": {"kind": "unknown"},
        "is_active": True,
        "created_at": None,
        "updated_at": None,
    }
    row.update(overrides)
    return row


# ---------------------------------------------------------------------------
# R2 — the save pipeline
# ---------------------------------------------------------------------------


def test_derivation_rejects_a_statement_that_returns_no_rows(
    dynamic_db: Database,
) -> None:
    """``validate_read_only_query`` admits DESCRIBE; a durable report must not."""
    with pytest.raises(UserError, match="row-returning"):
        check_saved_query(dynamic_db, query_sql="DESCRIBE core.dim_accounts", params=())


def test_derivation_rejects_a_write(dynamic_db: Database) -> None:
    with pytest.raises(UserError, match="read-only"):
        check_saved_query(
            dynamic_db, query_sql="DELETE FROM core.dim_accounts", params=()
        )


def test_derivation_rejects_a_table_outside_the_classified_schemas(
    dynamic_db: Database,
) -> None:
    """``meta`` stands in for the complement, and the message is derived, not typed.

    Re-aimed from ``raw.plaid_accounts`` when M2O.2 admitted ``raw``/``prep``: the
    fixture has to name a schema the allowlist still refuses, or the test asserts
    nothing about the allowlist. ``meta`` is a real MoneyBin schema that stays
    internal. The expected text comes from the allowlist itself so a future
    widening cannot leave a stale literal passing by coincidence.
    """
    with pytest.raises(UserError, match=", ".join(sorted(ALLOWED_QUERY_SCHEMAS))):
        check_saved_query(
            dynamic_db, query_sql="SELECT * FROM meta.internal_only", params=()
        )


def test_derivation_rejects_duplicate_result_column_names(
    dynamic_db: Database,
) -> None:
    """Rows are name-to-value maps, so two columns named ``x`` would lose one.

    Asserts the code and ``details``, not ``match="'x'"``. Matching the alias in
    the message required the message to carry it, and an output alias is
    author-chosen text this refusal must keep out of the durable log — the same
    way a ``match=`` on a parameter name had pinned that leak two commits ago.
    """
    with pytest.raises(UserError) as raised:
        check_saved_query(
            dynamic_db,
            query_sql="SELECT 0 AS x, routing_number AS x FROM core.dim_accounts",
            params=(),
        )

    assert raised.value.code == error_codes.REPORT_QUERY_COLUMN_DUPLICATE
    assert raised.value.details is not None
    assert raised.value.details["columns"] == ["x"]


def test_derivation_describes_an_overloaded_builtin_over_a_typed_parameter(
    dynamic_db: Database,
) -> None:
    """``date_part`` cannot resolve its overload against an untyped NULL.

    DuckDB 1.5.4 raises ``BinderException`` for ``date_part('year', $d)`` with
    ``$d`` bound to ``None``, so the DESCRIBE binds a typed sentinel of the
    parameter's declared annotation instead. The filter this exercises is as
    ordinary as they come, so a crash here would be a hard failure on a valid
    query rather than one of R2's soft-fail paths.
    """
    derived = saved_columns(
        dynamic_db,
        query_sql=(
            "SELECT COUNT(*) AS n FROM core.fct_transactions "
            "WHERE date_part('year', transaction_date) = date_part('year', $d)"
        ),
        params=(_param("d", date),),
    )

    assert derived == {"n": DataClass.AGGREGATE}


def test_describe_names_match_a_value_bound_run_for_a_bare_placeholder(
    dynamic_db: Database,
) -> None:
    """Step 6's column names must be the names the run actually returns.

    This is why the DESCRIBE binds a typed sentinel *value* rather than
    substituting ``CAST(NULL AS <t>)`` for the placeholder. DuckDB names
    ``SELECT $x`` as ``$x`` but names ``SELECT CAST(NULL AS BIGINT)`` after the
    cast text, so the substitution would key the stored map by a name no run
    ever produces. Leaving the SQL byte-identical
    is what keeps the two in agreement.
    """
    sql = "SELECT $x, account_id FROM core.dim_accounts"

    derived = saved_columns(dynamic_db, query_sql=sql, params=(_param("x", int),))
    executed = dynamic_db.execute(sql, {"x": 7})

    assert [column[0] for column in executed.description or ()] == list(derived)


def test_derivation_rejects_a_placeholder_with_no_consistent_type(
    dynamic_db: Database,
) -> None:
    """One placeholder in two positions demanding incompatible types."""
    with pytest.raises(UserError, match="d"):
        check_saved_query(
            dynamic_db,
            query_sql="SELECT date_part('year', $d) + $d AS y",
            params=(_param("d", date),),
        )


def test_derivation_names_a_declared_parameter_the_query_never_references(
    dynamic_db: Database,
) -> None:
    """DuckDB refuses the excess binding; the author must learn why.

    Every declared parameter is bound on the DESCRIBE, and DuckDB errors outright
    on an excess named binding — so this save cannot succeed either way. It failed
    through ``_describe_result_columns``'s ``duckdb.Error`` handler, whose message
    ("every column must exist, and each parameter's declared type must fit every
    position it is used in") is false for this case and sends the author hunting a
    column and a type that are both fine.
    """
    with pytest.raises(UserError) as raised:
        check_saved_query(
            dynamic_db,
            query_sql="SELECT account_id FROM core.dim_accounts",
            params=(_param("unused", str),),
        )

    # The code, not the prose. Neither message names the parameter any more —
    # both carry it in `details` — so there is no name to match on, and even when
    # there was, both refusals named it and matching on it isolated neither.
    assert raised.value.code == error_codes.REPORT_QUERY_INVALID
    assert "never references" in str(raised.value)


def test_derivation_refuses_two_declarations_of_one_parameter_name(
    dynamic_db: Database,
) -> None:
    """One name, two contracts — the published schema cannot express both.

    The bindings on the DESCRIBE collapse the pair, but ``params`` stores both entries, and
    ``_parameter_schema`` reads that list: it appends ``n`` to ``required`` from
    the first entry, then *overwrites* ``properties["n"]`` from the second. The
    catalog then publishes ``n`` as required **and** carrying a default, under
    ``additionalProperties: false`` — a caller trusting the default is rejected
    for omitting it.

    The name is referenced, so ``_refuse_unused_parameters`` passes, and the
    bindings collapse, so DESCRIBE succeeds. No other guard can claim this refusal.
    """
    with pytest.raises(UserError) as raised:
        check_saved_query(
            dynamic_db,
            query_sql="SELECT account_id FROM core.dim_accounts LIMIT $n",
            params=(_param("n", int), _param("n", int, default=50, required=False)),
        )

    assert raised.value.code == error_codes.REPORT_PARAMETER_DUPLICATE
    assert "declared more than once" in str(raised.value)


def test_the_duplicate_refusal_keeps_the_parameter_name_out_of_the_message(
    dynamic_db: Database,
) -> None:
    """A declaration name is the author's own text, so it stays out of the log.

    In text mode ``handle_cli_errors`` writes ``message`` and ``hint`` through
    ``logger.error``, and a declaration name is the author's own text —
    ``amazon_spend`` is as plausible a merchant name as a filter one.
    """
    with pytest.raises(UserError) as raised:
        check_saved_query(
            dynamic_db,
            query_sql="SELECT account_id FROM core.dim_accounts LIMIT $amazon_spend",
            params=(
                _param("amazon_spend", int),
                _param("amazon_spend", int, default=50, required=False),
            ),
        )

    assert raised.value.code == error_codes.REPORT_PARAMETER_DUPLICATE
    assert "amazon_spend" not in raised.value.message
    assert "amazon_spend" not in (raised.value.hint or "")
    # Withheld from the log, not from the caller.
    assert raised.value.details is not None
    assert raised.value.details["parameters"] == ["amazon_spend"]


def test_derivation_accepts_two_parameters_with_distinct_names(
    dynamic_db: Database,
) -> None:
    """The benign twin: a guard on *repeated* names must not refuse two names."""
    check_saved_query(
        dynamic_db,
        query_sql=(
            "SELECT account_id FROM core.dim_accounts "
            "WHERE routing_number = $acct LIMIT $n"
        ),
        params=(_param("acct", str), _param("n", int, default=50, required=False)),
    )


# A free-text merchant name. A saved query may hold
# one as an inline literal, and DuckDB and sqlglot both quote the statement they
# failed on.
_MERCHANT = "ACME PLUMBING"

#: The same free text in *identifier* position. A parameter name and an output
#: alias are author-chosen, so a merchant name is as plausible there as in a
#: literal. `_MERCHANT`
#: covers what a query can quote; this covers what a query can name.
_MERCHANT_IDENT = "acme_plumbing"


def _assert_log_names_the_failure_without_quoting_it(
    caplog: pytest.LogCaptureFixture, cause: BaseException, prefix: str
) -> None:
    """The log named which save step failed, by type and query digest only."""
    assert prefix in caplog.text
    assert type(cause).__name__ in caplog.text
    assert "sql sha256=" in caplog.text
    assert str(cause) not in caplog.text
    assert _MERCHANT not in caplog.text


@pytest.mark.parametrize(
    ("query_sql", "params", "code", "details_key"),
    [
        pytest.param(
            "SELECT account_id FROM core.dim_accounts",
            (_param(_MERCHANT_IDENT, str),),
            error_codes.REPORT_QUERY_INVALID,
            "parameters",
            id="unused-parameter",
        ),
        pytest.param(
            "SELECT account_id FROM core.dim_accounts "  # noqa: S608  # `_MERCHANT_IDENT` is a test constant interpolated as an identifier
            f"WHERE date_part(${_MERCHANT_IDENT}, CURRENT_DATE) = 1",
            (_param(_MERCHANT_IDENT, int),),
            error_codes.REPORT_QUERY_UNRESOLVABLE,
            "parameters",
            id="unresolvable-describe",
        ),
        pytest.param(
            f"SELECT account_id AS {_MERCHANT_IDENT}, "  # noqa: S608  # same test constant, aliased twice on purpose
            f"routing_number AS {_MERCHANT_IDENT} FROM core.dim_accounts",
            (),
            error_codes.REPORT_QUERY_COLUMN_DUPLICATE,
            "columns",
            id="duplicate-output-alias",
        ),
    ],
)
def test_every_save_refusal_keeps_author_chosen_names_out_of_the_message(
    dynamic_db: Database,
    query_sql: str,
    params: tuple[ParamSpec, ...],
    code: str,
    details_key: str,
) -> None:
    """One rule, every refusal that names something the author chose.

    ``handle_cli_errors`` writes a ``UserError``'s ``message`` and ``hint``
    through ``logger.error`` in text mode, so a refusal naming a parameter or an
    output alias persists that name. Two refusals were fixed one at a time, each found by a reviewer
    walking from the previous fix to the next unfixed site; this asserts the whole
    set at once so a third round of the same finding is not possible.

    Parametrized rather than split because the *rule* is the subject, not any one
    refusal. Each case still isolates its own guard: the unused-parameter case
    declares a name the query never mentions, the DESCRIBE case declares a type
    that cannot bind where it is used, and the duplicate-alias case declares no
    parameters at all — so no case can be claimed by a sibling guard.

    The DESCRIBE case is the sharpest of the three: the ``logger.warning`` four
    lines above that refusal already withholds the failing SQL, logging only its
    type and digest, and then the refusal built every parameter name into a
    message the shared handler logs anyway.
    """
    with pytest.raises(UserError) as raised:
        check_saved_query(dynamic_db, query_sql=query_sql, params=params)

    assert raised.value.code == code
    assert _MERCHANT_IDENT not in raised.value.message
    assert _MERCHANT_IDENT not in (raised.value.hint or "")
    # Withheld from the durable log, not from the caller.
    assert raised.value.details is not None
    assert raised.value.details[details_key] == [_MERCHANT_IDENT]


@pytest.mark.parametrize(
    "query_sql",
    [
        "SELECT a.nope FROM core.dim_accounts a",
        "SELECT t.nope FROM (SELECT account_id FROM core.dim_accounts) t",
        "SELECT a.account_id FROM core.dim_accounts a "
        "JOIN core.dim_accounts b USING (nope)",
    ],
    ids=["qualified", "derived-table", "join-using"],
)
def test_a_missing_column_is_refused_with_the_column_code(
    dynamic_db: Database, query_sql: str
) -> None:
    """A column typo must not send an agent looking for a different table."""
    with pytest.raises(UserError) as raised:
        check_saved_query(dynamic_db, query_sql=query_sql, params=())
    assert raised.value.code == error_codes.SQL_UNKNOWN_COLUMN


def test_a_qualify_failure_that_names_no_column_keeps_the_table_code(
    dynamic_db: Database,
) -> None:
    """Only a column miss gets the column code; a reused alias is not one."""
    with pytest.raises(UserError) as raised:
        check_saved_query(
            dynamic_db,
            query_sql=(
                "SELECT a.account_id FROM core.dim_accounts a "
                "JOIN core.dim_accounts a ON true"
            ),
            params=(),
        )
    assert raised.value.code == error_codes.SQL_UNKNOWN_TABLE


def test_a_failed_qualification_logs_no_query_text(
    dynamic_db: Database,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The qualify step's own handler must not log the query either.

    The user-facing error is already generic. The log record is the other, more
    durable boundary: the statement being saved is user-authored text that may
    carry an inline merchant name or description, and
    ``.claude/rules/security.md`` forbids either in a log file.

    ``expand_star`` is forced to raise rather than provoked into it, because
    the messages sqlglot raises here today quote only a column or alias name.
    A future release could quote the statement, so the forced message does.
    """
    from moneybin.reports._framework import derive as derive_module

    def _raise(*_: object, **__: object) -> None:
        raise SqlSchemaError(f"cannot resolve: SELECT x WHERE note = '{_MERCHANT}'")

    monkeypatch.setattr(derive_module, "expand_star", _raise)

    with caplog.at_level(logging.WARNING, logger="moneybin.reports._framework.derive"):
        with pytest.raises(UserError) as raised:
            check_saved_query(
                dynamic_db,
                query_sql="SELECT account_id FROM core.dim_accounts",
                params=(),
            )
    assert raised.value.code == error_codes.SQL_UNKNOWN_TABLE
    cause = raised.value.__cause__
    assert cause is not None
    _assert_log_names_the_failure_without_quoting_it(
        caplog, cause, "user report save: unknown table/column"
    )


def test_a_failed_describe_logs_no_query_text(
    dynamic_db: Database, caplog: pytest.LogCaptureFixture
) -> None:
    """The DESCRIBE step has its own handler, and DuckDB echoes the statement.

    Reached by a parameter whose declared type does not fit the position it is
    used in — the one failure that survives qualification and lineage and shows
    up only when DuckDB binds the sentinel.
    """
    with caplog.at_level(logging.WARNING, logger="moneybin.reports._framework.derive"):
        with pytest.raises(UserError) as raised:
            check_saved_query(
                dynamic_db,
                query_sql=(
                    "SELECT account_id FROM core.dim_accounts "  # noqa: S608  # `_MERCHANT` is a test constant; the query is meant to fail
                    f"WHERE account_name = '{_MERCHANT}' "
                    "AND date_part($n, CURRENT_DATE) = 1"
                ),
                params=(_param("n", int),),
            )
    assert raised.value.code == error_codes.REPORT_QUERY_UNRESOLVABLE
    cause = raised.value.__cause__
    assert cause is not None
    _assert_log_names_the_failure_without_quoting_it(
        caplog, cause, "user report: could not describe result columns"
    )


# ---------------------------------------------------------------------------
# R4 — the fingerprint
# ---------------------------------------------------------------------------


def test_a_save_names_the_columns_it_will_only_see_hidden(
    dynamic_db: Database,
) -> None:
    """The author learns at save time that a filter on this column cannot match."""
    assert check_saved_query(
        dynamic_db,
        query_sql="SELECT routing_number, account_id FROM core.dim_accounts",
    ) == ("core.dim_accounts.routing_number",)
    assert (
        check_saved_query(
            dynamic_db, query_sql="SELECT account_id FROM core.dim_accounts"
        )
        == ()
    )


def test_a_save_refuses_a_name_that_reaches_past_the_masked_views(
    dynamic_db: Database,
) -> None:
    """A catalog-qualified table is the real one, not the view that hides it."""
    catalog = dynamic_db.execute("SELECT current_catalog()").fetchall()[0][0]
    with pytest.raises(UserError):
        check_saved_query(
            dynamic_db,
            query_sql=(
                f"SELECT routing_number FROM {catalog}.core.dim_accounts"  # noqa: S608  # the fixture's own catalog name
            ),
        )


# ---------------------------------------------------------------------------
# The second constructor
# ---------------------------------------------------------------------------


def test_spec_from_row_builds_a_spec_the_shared_runner_executes(
    dynamic_db: Database,
) -> None:
    """Everything downstream of ``ReportSpec`` must run unchanged."""
    dynamic = spec_from_row(dynamic_db, _row())

    result = run_report(dynamic.spec, dynamic_db, max_rows=10)

    assert dynamic.spec.view is None
    assert dynamic.spec.report_id == "user:rab12cd34ef56"
    assert result.columns == ["account_id"]
    assert {record["account_id"] for record in result.records} == {
        "acct_11112222",
        "acct_99998888",
    }
    assert not dynamic.degraded


def test_spec_from_row_derives_provenance_from_the_tables_the_query_reads(
    dynamic_db: Database,
) -> None:
    """``provenance`` feeds the export receipt's ``lineage``.

    A dynamic report's export manifest writes ``"source": null`` because it has
    no single backing view, so the receipt's lineage is the only place the read
    set appears. Deriving it from the SQL is what keeps it from going stale.
    """
    dynamic = spec_from_row(
        dynamic_db,
        _row(
            query_sql=(
                "SELECT a.account_id FROM core.dim_accounts AS a "
                "JOIN core.fct_transactions AS t USING (account_id)"
            ),
        ),
    )

    assert dynamic.spec.semantics.provenance == (
        "core.dim_accounts",
        "core.fct_transactions",
    )


def test_spec_from_row_states_that_its_financial_semantics_are_unknown(
    dynamic_db: Database,
) -> None:
    semantics = spec_from_row(dynamic_db, _row()).spec.semantics

    assert semantics.kind == "unknown"
    assert semantics.unit is None
    assert semantics.sign is None
    assert semantics.time_basis is None


def test_a_row_reaching_past_the_views_is_refused_on_every_run(
    dynamic_db: Database,
) -> None:
    """The refusal is asked again at run time, for rows no save ever checked."""
    catalog = dynamic_db.execute("SELECT current_catalog()").fetchall()[0][0]
    dynamic = spec_from_row(
        dynamic_db,
        _row(
            query_sql=f"SELECT routing_number FROM {catalog}.core.dim_accounts"  # noqa: S608  # the fixture's own catalog name
        ),
    )

    with pytest.raises(UserError):
        run_report(dynamic.spec, dynamic_db, max_rows=10)


def test_a_saved_run_hides_numbers_and_counts_them_correctly(
    dynamic_db: Database,
) -> None:
    """The query runs on stand-ins, so distinct accounts stay distinct."""
    listed = spec_from_row(
        dynamic_db, _row(query_sql="SELECT routing_number FROM core.dim_accounts")
    )
    counted = spec_from_row(
        dynamic_db,
        _row(
            query_sql=(
                "SELECT COUNT(DISTINCT routing_number) AS n, "
                "MAX(length(last_four)) AS width FROM core.dim_accounts"
            )
        ),
    )
    dynamic_db.execute("UPDATE core.dim_accounts SET last_four = '4021'")

    values = [
        record["routing_number"]
        for record in run_report(listed.spec, dynamic_db, max_rows=10).records
    ]
    assert len(set(values)) == 2
    assert not any("021000021" in value or "026009593" in value for value in values)
    assert run_report(counted.spec, dynamic_db, max_rows=10).records == [
        {"n": 2, "width": 4}
    ]


# ---------------------------------------------------------------------------
# R8 — the synthesized runner binds by name
# ---------------------------------------------------------------------------


def test_synthesized_runner_binds_a_parameter_by_name(dynamic_db: Database) -> None:
    dynamic = spec_from_row(
        dynamic_db,
        _row(
            query_sql=(
                "SELECT account_id FROM core.dim_accounts WHERE account_id = $who"
            ),
            params=[{"name": "who", "annotation": "str"}],
        ),
    )

    result = run_report(dynamic.spec, dynamic_db, max_rows=10, who="acct_99998888")

    assert [record["account_id"] for record in result.records] == ["acct_99998888"]


def test_synthesized_runner_fills_a_declared_default(dynamic_db: Database) -> None:
    dynamic = spec_from_row(
        dynamic_db,
        _row(
            query_sql=(
                "SELECT account_id FROM core.dim_accounts WHERE account_id = $who"
            ),
            params=[{"name": "who", "annotation": "str", "default": "acct_11112222"}],
        ),
    )

    result = run_report(dynamic.spec, dynamic_db, max_rows=10)

    assert [record["account_id"] for record in result.records] == ["acct_11112222"]


def test_synthesized_runner_rejects_an_unknown_parameter_name(
    dynamic_db: Database,
) -> None:
    """R8's deciding property: an unknown name raises rather than mis-binding.

    Asserts the code and ``details`` rather than ``match="nope"``: a supplied
    parameter name is caller text, and matching it in the message required the
    message to carry it into ``logger.error``.
    """
    dynamic = spec_from_row(dynamic_db, _row())

    with pytest.raises(UserError) as raised:
        run_report(dynamic.spec, dynamic_db, max_rows=10, nope="x")

    assert raised.value.code == error_codes.REPORT_PARAMETER_UNKNOWN
    assert raised.value.details is not None
    assert raised.value.details["unknown"] == ["nope"]


def test_synthesized_runner_requires_a_parameter_with_no_default(
    dynamic_db: Database,
) -> None:
    dynamic = spec_from_row(
        dynamic_db,
        _row(
            query_sql=(
                "SELECT account_id FROM core.dim_accounts WHERE account_id = $who"
            ),
            params=[{"name": "who", "annotation": "str"}],
        ),
    )

    with pytest.raises(UserError) as raised:
        run_report(dynamic.spec, dynamic_db, max_rows=10)

    # The code and `details`, not `match="who"` — a declared parameter name is
    # author text, so the refusal names it only where no log can persist it.
    assert raised.value.code == error_codes.REPORT_PARAMETER_MISSING
    assert raised.value.details is not None
    assert raised.value.details["missing"] == ["who"]


def test_unknown_semantics_states_every_field_it_cannot_derive() -> None:
    semantics = unknown_semantics(provenance=("core.dim_accounts",))

    assert semantics.kind == "unknown"
    assert semantics.provenance == ("core.dim_accounts",)
    assert semantics.exclusions == ()


# ---------------------------------------------------------------------------
# What the row hands to the runner, and what an undecodable row costs
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "overrides",
    [
        {"params": [{"name": "x", "annotation": "complex"}]},
        {"params": [{"annotation": "str"}]},
        {"query_sql": "SELECT FROM WHERE"},
    ],
    ids=[
        "unknown-annotation-token",
        "parameter-entry-missing-its-name",
        "unparseable-stored-sql",
    ],
)
def test_a_row_whose_stored_text_no_longer_decodes_stays_listed(
    dynamic_db: Database, overrides: dict[str, Any]
) -> None:
    """One bad row must not take down every tier's catalog.

    Every stored *text* this row is rebuilt from is covered: the parameter
    entries and the SQL that ``read_tables`` parses. Both are written from
    allowlists, so this becomes reachable the moment a release drops a parameter
    type or ships a parser that no longer accepts text an earlier one wrote — and
    then it is every saved row at once. Raising out of ``spec_from_row`` would
    make a *built-in* unreachable.

    The last two cases raise ``KeyError`` and ``SqlParseError`` — neither a
    ``UserError`` nor a ``ValueError``, so each escaped the original guard and
    took ``reports list`` / ``run`` / ``export report`` and the ``reports`` MCP
    tool down with it for every tier.
    """
    dynamic = spec_from_row(dynamic_db, _row(**overrides))

    assert dynamic.spec.params == ()
    assert dynamic.degraded
    assert dynamic.degraded_reason is not None
    assert dynamic.degraded_reason.startswith(DEGRADED_UNREADABLE_ROW)


def test_an_unreadable_row_reports_its_cause_without_quoting_the_statement(
    dynamic_db: Database,
) -> None:
    """A parser error quotes the SQL it choked on, and that reaches every surface.

    ``degraded_reason`` rides the envelope to MCP and JSON callers and prints on
    the CLI, so interpolating the exception republished the offending fragment —
    inline literals included — beside a result whose rows are masked. It is the
    same disclosure the export receipt's withheld ``sql`` exists to prevent, one
    surface over.

    The exception *type* stays: it is what distinguishes a parse failure from a
    decode failure for whoever has to fix it, and it names no content.
    """
    row = _row(
        query_sql=(
            "SELECT routing_number FROM core.dim_accounts "
            "WHERE account_id = '021000021' AND"
        )
    )

    dynamic = spec_from_row(dynamic_db, row)

    assert dynamic.degraded
    reason = dynamic.degraded_reason or ""
    assert reason.startswith(DEGRADED_UNREADABLE_ROW)
    assert "021000021" not in reason
    assert "SELECT" not in reason
    assert "SqlParseError" in reason


def test_spec_from_row_reports_whether_the_stored_row_is_archived(
    dynamic_db: Database,
) -> None:
    """Archived is a fact about the row, so it travels with the spec built from it.

    Without it the catalog cannot both *resolve* an archived report (R5 promises
    it stays runnable) and *hide* it from a listing — the two needs read the same
    ``is_active`` column, and only one of them can win a repo-level filter.
    """
    assert spec_from_row(dynamic_db, _row(is_active=True)).archived is False
    assert spec_from_row(dynamic_db, _row(is_active=False)).archived is True


def test_a_date_or_decimal_default_is_stored_as_a_json_scalar() -> None:
    """``params`` is a JSON column, and two declarable types are not JSON-native.

    ``json.dumps`` raises ``TypeError`` on a ``date`` or ``Decimal``, and
    ``classify_user_error`` does not classify it — so the save reaches the user as
    a bare traceback with no code and no envelope.
    """
    declared = (
        _param("since", date, default=date(2026, 1, 1), required=False),
        _param("floor", Decimal, default=Decimal("10.50"), required=False),
    )
    entries = stored_params(declared)

    assert json.loads(json.dumps(entries)) == entries
    assert [entry["default"] for entry in entries] == ["2026-01-01", "10.50"]


def test_a_stored_json_default_is_read_back_as_its_declared_type() -> None:
    """The other half of the round trip: the runner must bind a real date.

    Storing an ISO string and handing that string back would bind a VARCHAR where
    the report declared a DATE, leaving DuckDB's implicit cast to decide what the
    filter means.
    """
    declared = declared_params([
        {"name": "since", "annotation": "date", "default": "2026-01-01"},
        {"name": "floor", "annotation": "decimal", "default": "10.50"},
    ])

    assert [parameter.default for parameter in declared] == [
        date(2026, 1, 1),
        Decimal("10.50"),
    ]
    assert [parameter.required for parameter in declared] == [False, False]
