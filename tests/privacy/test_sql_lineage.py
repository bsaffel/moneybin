"""Tests for the sqlglot-based SQL column lineage resolver.

TDD order: Task 1 (parse cache), Task 2 (schema snapshot),
Task 3 (star expansion + input columns), Task 4 (output-class resolution),
Task 5 (corpus + parametrized), Task 6 (conservative fallback).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from sqlglot import exp

from moneybin.database import Database
from moneybin.privacy.redaction import MaskStrength, mask_strength
from moneybin.privacy.sql_lineage import (
    _INTERNAL_SCHEMAS,  # pyright: ignore[reportPrivateUsage]
    _MAX_SCOPE_DEPTH,  # pyright: ignore[reportPrivateUsage]
    FAIL_CLOSED_CLASS,
    PLACEHOLDER_NODES,
    ProjectionSource,
    SqlParseError,
    _combined_class,  # pyright: ignore[reportPrivateUsage]
    _scope_source_names,  # pyright: ignore[reportPrivateUsage]
    column_class,
    derive_query_tier,
    expand_star,
    get_current_schema_snapshot,
    is_data_query,
    is_metadata_query,
    is_multi_statement,
    parse_cached,
    placeholder_name,
    reports_class_map,
    resolve_output_classes,
    resolve_projection_sources,
    tables_in_scope,
    tables_outside_schemas,
)
from moneybin.privacy.sql_query import (
    ALLOWED_QUERY_SCHEMAS,
)
from moneybin.privacy.taxonomy import CLASSIFICATION, INTERNAL_CRITICAL, DataClass, Tier

_CORPUS = yaml.safe_load(
    (Path(__file__).parent / "fixtures" / "sql_lineage_corpus.yaml").read_text()
)


def test_parse_cached_returns_expression_and_caches() -> None:
    sql = "SELECT amount FROM core.fct_transactions"
    first = parse_cached(sql)
    second = parse_cached("SELECT amount FROM core.fct_transactions")
    assert first is second


def test_parse_cached_parses_the_text_the_database_executes() -> None:
    """The cache must not rewrite the query on its way to the parser.

    Callers classify ``parse_cached(sql)`` but execute ``sql`` itself, so any
    normalization that changes how the text parses lets the two disagree.
    Collapsing whitespace did exactly that in three ways, all of which let
    unclassified SQL reach the caller (#346).
    """
    # A `--` comment ends at a newline. Collapse it and the smuggled second
    # statement reads as comment text to the parser while DuckDB still runs it.
    smuggled = "SELECT 1 AS a; -- note\nSELECT routing_number AS a FROM t"
    assert is_multi_statement(parse_cached(smuggled))

    # Whitespace inside a quoted identifier or a string literal is data, not
    # formatting: rewriting it resolves a different column than DuckDB reads.
    assert "routing  number" in parse_cached('SELECT "routing  number" FROM t').sql(
        dialect="duckdb"
    )
    assert "a  b" in parse_cached("SELECT 'a  b' AS x").sql(dialect="duckdb")


def test_parse_cached_raises_on_invalid_sql() -> None:
    with pytest.raises(SqlParseError):
        parse_cached("SELECT FROM WHERE )(")


# ---------------------------------------------------------------------------
# Task 2: Schema snapshot
# ---------------------------------------------------------------------------


def test_schema_snapshot_includes_core_columns(populated_db: Database) -> None:
    snap = get_current_schema_snapshot(populated_db)
    assert ("core", "fct_transactions", "amount") in snap.columns
    assert ("core", "dim_accounts", "account_id") in snap.columns


def test_schema_snapshot_cached_until_version_changes(populated_db: Database) -> None:
    a = get_current_schema_snapshot(populated_db)
    b = get_current_schema_snapshot(populated_db)
    assert a is b  # same migration version → cached identity


# Schemas whose exclusion from the gate is a decision rather than an accident.
# The complement is unbounded, so it cannot be derived — these two are named for
# the same reason `test_gate_admits_internal_schemas_and_still_fences_meta_and_seeds`
# names them, and each gets a real table so the negative half tests something.
_FENCED_SCHEMAS = ("meta", "seeds")


def test_the_snapshot_covers_exactly_the_schemas_the_gate_admits(
    populated_db: Database,
) -> None:
    """Set equality against ``ALLOWED_QUERY_SCHEMAS``, derived — never a literal.

    ``get_current_schema_snapshot``'s ``schema_name IN (…)`` list and
    ``sql_query.ALLOWED_QUERY_SCHEMAS`` are two hand-maintained copies of one
    list, and nothing but this test couples them. A schema admitted by the gate
    but missing from the snapshot does NOT fail closed: ``_column_key`` resolves
    against ``snapshot.columns``, so an absent column returns None, the
    projection declines, ``_table_scope_max`` finds no classified table in
    scope, and ``_conservative_floor`` answers AGGREGATE — LOW and passthrough,
    for a column that may be declared CRITICAL. This branch's own red step
    returned a cleartext routing number that way.

    Deriving the expectation from the constant is what makes the guard survive
    the *next* widening. Spelling the schemas out here would pass on the day
    someone adds a sixth to the gate alone, which is exactly the leak.

    A schema with no tables is absent from ``duckdb_columns()`` regardless of
    what this query selects, so every schema on both sides of the equality gets
    a probe table — otherwise the positive half would fail for the wrong reason
    and the negative half would hold vacuously.
    """
    for schema in sorted(ALLOWED_QUERY_SCHEMAS) + list(_FENCED_SCHEMAS):
        populated_db.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
        populated_db.execute(
            f'CREATE TABLE IF NOT EXISTS "{schema}".snapshot_probe (marker VARCHAR)'  # schema names come from a frozenset constant, not user input
        )
    # A prep model is a VIEW, not a table — `duckdb_columns()` covers both, and
    # nothing downstream of the snapshot distinguishes them.
    populated_db.execute(
        "CREATE VIEW prep.stg_ofx__accounts AS "
        "SELECT routing_number FROM raw.ofx_accounts"
    )

    snap = get_current_schema_snapshot(populated_db)

    assert {schema for schema, _table, _col in snap.columns} == set(
        ALLOWED_QUERY_SCHEMAS
    )
    assert ("prep", "stg_ofx__accounts", "routing_number") in snap.columns


def test_every_admitted_schema_has_a_declaration_source() -> None:
    """The gate's schema list partitions into the three ways a class is resolved.

    ``column_class`` answers from exactly three sources — ``CLASSIFICATION``
    (core/app), each report's declared ``@report`` map (reports), and
    ``INTERNAL_CRITICAL`` over the ``_INTERNAL_SCHEMAS`` default (raw/prep).
    ``_INTERNAL_SCHEMAS`` is a fourth hand-maintained copy of part of the same
    list, and this is what couples it.

    Omitting a newly-admitted schema from all three is fail-closed, not a leak:
    ``column_class`` returns None, ``_coverage_gap_class`` answers
    ``FAIL_CLOSED_CLASS``, and every value whole-masks. The failure it prevents
    is the usability one — a schema opened at the gate that returns nothing but
    ``*****`` — plus the reverse, a ``_INTERNAL_SCHEMAS`` entry that outlives its
    place in the gate and silently passes a schema nobody can reach.
    """
    declared = {schema for schema, _table in CLASSIFICATION}
    declared |= {schema for schema, _table in reports_class_map()}

    assert declared | _INTERNAL_SCHEMAS == set(ALLOWED_QUERY_SCHEMAS)
    assert {schema for schema, _table in INTERNAL_CRITICAL} == _INTERNAL_SCHEMAS


# ---------------------------------------------------------------------------
# Task 3: Star expansion + input-column collection
# ---------------------------------------------------------------------------


def test_expand_star_lists_every_column(populated_db: Database) -> None:
    snap = get_current_schema_snapshot(populated_db)
    tree = expand_star(parse_cached("SELECT * FROM core.dim_accounts"), snap)
    # No bare Star node remains.
    assert not list(tree.find_all(exp.Star))
    # account_id is now an explicit projection.
    select = tree.find(exp.Select)
    assert select is not None
    names = {s.alias_or_name for s in select.selects}
    assert "account_id" in names


# ---------------------------------------------------------------------------
# Task 4: Output-class resolution + aggregation tier rules
# ---------------------------------------------------------------------------


def _classes(sql: str, db: Database) -> dict[str, DataClass]:
    snap = get_current_schema_snapshot(db)
    return resolve_output_classes(expand_star(parse_cached(sql), snap), snap)


def _routing_chain_ctes(depth: int) -> list[str]:
    """CTE bodies passing ``routing_number`` through ``depth`` levels of aliasing.

    Each level adds one nested scope the classifier must walk, so a large
    ``depth`` is how a test drives the resolver past ``_MAX_SCOPE_DEPTH``.
    """
    ctes = ["c0 AS (SELECT routing_number AS v FROM core.dim_accounts)"]
    ctes += [f"c{i} AS (SELECT v FROM c{i - 1})" for i in range(1, depth + 1)]  # noqa: S608  # test input string, not executing SQL
    return ctes


def _with_query(ctes: list[str], final_select: str) -> str:
    return "WITH " + ", ".join(ctes) + " " + final_select


def test_direct_column(populated_db: Database) -> None:
    assert _classes("SELECT amount FROM core.fct_transactions", populated_db) == {
        "amount": DataClass.TXN_AMOUNT
    }


def test_count_star_is_aggregate(populated_db: Database) -> None:
    assert _classes(
        "SELECT COUNT(*) AS n FROM core.fct_transactions", populated_db
    ) == {"n": DataClass.AGGREGATE}


def test_sum_preserves_source_class(populated_db: Database) -> None:
    assert _classes(
        "SELECT SUM(amount) AS spend FROM core.fct_transactions", populated_db
    ) == {"spend": DataClass.TXN_AMOUNT}


def test_count_distinct_account_id_is_aggregate(populated_db: Database) -> None:
    out = _classes(
        "SELECT COUNT(DISTINCT account_id) AS n FROM core.dim_accounts", populated_db
    )
    assert out == {"n": DataClass.AGGREGATE}


def test_min_routing_number_stays_critical(populated_db: Database) -> None:
    out = _classes(
        "SELECT MIN(routing_number) AS m FROM core.dim_accounts", populated_db
    )
    assert out == {"m": DataClass.ROUTING_NUMBER}


def test_multi_column_expression_takes_max_tier(populated_db: Database) -> None:
    out = _classes(
        "SELECT CONCAT(merchant_name, ' - ', description) AS d FROM core.fct_transactions",
        populated_db,
    )
    # Both merchant_name and description are MEDIUM; either may win the tie.
    assert out == {"d": DataClass.MERCHANT_NAME} or out == {"d": DataClass.DESCRIPTION}
    assert next(iter(out.values())).tier is Tier.MEDIUM


def test_derive_query_tier_takes_max(populated_db: Database) -> None:
    out = _classes(
        "SELECT routing_number, account_type FROM core.dim_accounts", populated_db
    )
    assert derive_query_tier(out) is Tier.CRITICAL


def test_union_reused_alias_does_not_leak_critical(populated_db: Database) -> None:
    """A UNION reusing one alias for two tables must not under-redact.

    Both branches bind alias ``a`` to a different table. A single tree-wide
    alias map (last-write-wins) resolves ``a`` to the *last* branch's table, so
    branch 0's ``a.routing_number`` misses, falls back to that branch's tier,
    and the CRITICAL routing number classifies as DESCRIPTION (MEDIUM) —
    unmasked. Per-branch alias scoping keeps the output position CRITICAL.
    """
    out = _classes(
        "SELECT a.routing_number FROM core.dim_accounts a "
        "UNION ALL "
        "SELECT a.description FROM core.fct_transactions a",
        populated_db,
    )
    assert out == {"routing_number": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


# ---------------------------------------------------------------------------
# Task 5: Parametrized corpus (≥50 entries)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("case", _CORPUS, ids=[c["description"] for c in _CORPUS])
def test_corpus_resolves_expected_classes(
    case: dict[str, object], populated_db: Database
) -> None:
    sql = str(case["sql"])
    snap = get_current_schema_snapshot(populated_db)
    tree = expand_star(parse_cached(sql), snap)
    got = {k: v.value for k, v in resolve_output_classes(tree, snap, sql).items()}
    assert got == case["expected_output_classes"]
    tier = derive_query_tier(resolve_output_classes(tree, snap, sql))
    assert tier.name.lower() == case["expected_query_tier"]


# ---------------------------------------------------------------------------
# Task 6: Conservative fallback verification
# ---------------------------------------------------------------------------


def test_unresolvable_projection_falls_back_to_max_input_tier(
    populated_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Monkeypatch _column_key to fail for 'credit_limit'; assert fallback = CRITICAL.

    The query touches routing_number (CRITICAL) in its input columns, so when
    the 'credit_limit' projection cannot be resolved, the conservative fallback
    raises the floor to the max input tier: CRITICAL. This ensures we
    over-redact rather than under-redact.
    """
    import moneybin.privacy.sql_lineage as lin

    sql = "SELECT routing_number, credit_limit FROM core.dim_accounts"
    snap = get_current_schema_snapshot(populated_db)
    tree = lin.expand_star(lin.parse_cached(sql), snap)

    real = lin._catalog_key  # pyright: ignore[reportPrivateUsage]

    def flaky(
        col: object,
        scope: object,
        alias_map: object,
        snapshot: object,
        shadowed: object,
    ) -> object:
        # The projection path's catalog lookup — fail only for 'credit_limit'.
        from sqlglot import exp as _exp

        if isinstance(col, _exp.Column) and col.name == "credit_limit":
            return None
        return real(col, scope, alias_map, snapshot, shadowed)  # type: ignore[arg-type]

    monkeypatch.setattr(lin, "_catalog_key", flaky)  # pyright: ignore[reportPrivateUsage]

    out = lin.resolve_output_classes(tree, snap, sql)
    # routing_number still resolves to CRITICAL; credit_limit falls back to max
    # input tier (CRITICAL, because routing_number is among the input columns).
    assert out["credit_limit"].tier is Tier.CRITICAL


def test_unqualified_cte_column_resolves_to_base_table_class(
    populated_db: Database,
) -> None:
    """An UNQUALIFIED CTE column resolves precisely, and keeps CRITICAL.

    Renamed from ``test_cte_outer_column_falls_back_to_max_inner_tier``: the
    CTE-aware classifier resolves this shape rather than falling back, so the
    old name described a path this query no longer takes. It still earns its
    place — the outer ``routing_number`` carries no table prefix, so it exercises
    the single-``selected_sources`` branch of ``_class_via_source_scope`` rather
    than the aliased branch ``test_cte_column_resolves_to_base_table_class``
    covers. Asserting the CLASS, not just the tier, is what makes the
    distinction visible: the old tier-only assertion passed identically whether
    the answer came from precise resolution or from a CRITICAL fallback.
    """
    out = _classes(
        "WITH acct AS (SELECT routing_number, credit_limit FROM core.dim_accounts) "
        "SELECT routing_number FROM acct",
        populated_db,
    )
    assert out == {"routing_number": DataClass.ROUTING_NUMBER}


@pytest.mark.parametrize("depth", [17, 30, 60, 200])
def test_deep_cte_chain_beyond_depth_limit_stays_critical(
    depth: int, populated_db: Database
) -> None:
    """A CTE chain deeper than ``_MAX_SCOPE_DEPTH`` must not under-classify to LOW.

    Regression for the depth-exhaustion leak: once recursion ran out of depth,
    the column became unresolvable and the floor was computed over the LOCAL CTE
    body (``SELECT v FROM c15``) — which references no catalog column, so the
    floor was AGGREGATE (LOW). That LOW propagated outward as a real answer and
    ``routing_number`` came back in the clear from a ~17-line generated query.
    The floor must instead be computed over a scope that actually contains
    catalog columns, which for this query means CRITICAL.

    ``depth=200`` additionally pins that user-supplied SQL cannot exhaust the
    Python stack: this runs on untrusted input, so a RecursionError is a DoS,
    not a test failure.
    """
    ctes = _routing_chain_ctes(depth)
    sql = _with_query(ctes, f"SELECT c{depth}.v FROM c{depth}")  # noqa: S608  # test input string, not executing SQL

    out = _classes(sql, populated_db)

    assert out["v"].tier is Tier.CRITICAL
    assert derive_query_tier(out) is Tier.CRITICAL


def test_union_in_cte_with_one_unresolvable_branch_is_not_low(
    populated_db: Database,
) -> None:
    """A set operation must decline entirely when ANY branch fails to resolve.

    Regression for the partial-union leak: ``_class_at_index`` built its answer
    from the branches that happened to resolve and dropped the ``None`` ones, so
    a CTE unioning ``category`` (LOW) with a depth-exhausted chain ending in
    ``routing_number`` returned CATEGORY — LOW and unmasked. The unresolved
    branch is precisely the one that might be carrying the CRITICAL value, so
    the whole position must fall to the conservative floor.
    """
    ctes = _routing_chain_ctes(30)
    ctes.append(
        "u AS (SELECT category AS v FROM core.fct_transactions "
        "UNION ALL SELECT c30.v FROM c30)"
    )
    sql = _with_query(ctes, "SELECT u.v FROM u")

    out = _classes(sql, populated_db)

    assert out["v"].tier is not Tier.LOW
    assert out["v"].tier is Tier.CRITICAL


def test_column_in_scalar_subquery_resolves_in_its_own_scope(
    populated_db: Database,
) -> None:
    """A column inside an IN-subquery resolves against the subquery's scope.

    ``reports.large_transactions.is_top_100`` has this shape. Resolving the
    inner column against the OUTER scope (three selected sources → ambiguous)
    made the whole projection unresolvable and pushed it to a fallback; the
    inner scope names exactly one source and resolves it exactly.
    """
    out = _classes(
        "WITH base AS (SELECT transaction_id, amount FROM core.fct_transactions), "
        "top_n AS (SELECT transaction_id FROM base ORDER BY amount DESC LIMIT 10) "
        "SELECT b.transaction_id IN (SELECT transaction_id FROM top_n) AS flag "
        "FROM base b",
        populated_db,
    )
    assert out == {"flag": DataClass.RECORD_ID}


def test_cte_column_resolves_to_base_table_class(populated_db: Database) -> None:
    """A CTE-alias column classifies as its underlying base column, not by scope max."""
    out = _classes(
        "WITH c AS (SELECT account_id, amount FROM core.fct_transactions) "
        "SELECT c.account_id FROM c",
        populated_db,
    )
    # RECORD_ID (LOW), NOT TXN_AMOUNT (HIGH) inherited from `amount` in the CTE.
    assert out == {"account_id": DataClass.RECORD_ID}


def test_cte_does_not_leak_tier_across_unrelated_projections(
    populated_db: Database,
) -> None:
    """A projection must not inherit tier from a CTE column it does not depend on."""
    out = _classes(
        "WITH c AS (SELECT account_id, amount FROM core.fct_transactions) "
        "SELECT COUNT(*) AS n FROM c",
        populated_db,
    )
    assert out == {"n": DataClass.AGGREGATE}


def test_nested_cte_chain_resolves(populated_db: Database) -> None:
    """Three CTE levels (the recurring_subscriptions shape) still resolve."""
    out = _classes(
        "WITH a AS (SELECT account_id, amount FROM core.fct_transactions), "
        "b AS (SELECT account_id, amount FROM a), "
        "c AS (SELECT account_id FROM b) "
        "SELECT c.account_id FROM c",
        populated_db,
    )
    assert out == {"account_id": DataClass.RECORD_ID}


def test_cte_preserves_critical_class_through_alias_rename(
    populated_db: Database,
) -> None:
    """Precision must not under-redact: a renamed CRITICAL column stays CRITICAL.

    The CTE aliases ``routing_number`` to ``r``; resolving the outer ``r`` to
    the CTE's projection must carry ROUTING_NUMBER (CRITICAL) through, not the
    ``account_type`` (LOW) sitting beside it.
    """
    out = _classes(
        "WITH c AS (SELECT routing_number AS r, account_type FROM core.dim_accounts) "
        "SELECT c.r, c.account_type FROM c",
        populated_db,
    )
    assert out["r"] is DataClass.ROUTING_NUMBER
    assert out["account_type"].tier is Tier.LOW
    assert derive_query_tier(out) is Tier.CRITICAL


def test_cte_over_union_takes_max_tier_across_branches(populated_db: Database) -> None:
    """A CTE whose body is a UNION classifies the position across ALL branches."""
    out = _classes(
        "WITH c AS ("
        "SELECT description AS v FROM core.fct_transactions "
        "UNION ALL "
        "SELECT routing_number AS v FROM core.dim_accounts"
        ") SELECT c.v FROM c",
        populated_db,
    )
    assert out["v"] is DataClass.ROUTING_NUMBER


def test_recursive_cte_is_cycle_safe(populated_db: Database) -> None:
    """A self-referencing CTE terminates, and still masks the CRITICAL position.

    The seen-scope guard is what stops the self-reference from recursing
    forever. Both projections are asserted because termination alone is not the
    property that matters: position 1 must still resolve CRITICAL, proving the
    cycle guard bails conservatively instead of losing the routing number.
    """
    sql = (
        "WITH RECURSIVE r AS ("
        "SELECT account_id, routing_number FROM core.dim_accounts "
        "UNION ALL "
        "SELECT account_id, routing_number FROM r"
        ") SELECT r.account_id, r.routing_number FROM r"
    )
    out = _classes(sql, populated_db)
    # Position 0 is account_id in every branch — RECORD_ID is exact, not a leak.
    assert out["account_id"] is DataClass.RECORD_ID
    assert out["routing_number"] is DataClass.ROUTING_NUMBER
    assert derive_query_tier(out) is Tier.CRITICAL


def test_union_classifies_every_branch_by_position(populated_db: Database) -> None:
    """A CRITICAL column in a later UNION branch masks the output position.

    Output names come from the first branch (``description``, MEDIUM), but the
    second branch supplies ``routing_number`` (CRITICAL) by position. Classifying
    only the first branch would leak routing numbers in the ``description``
    column; the per-position max-tier rule must yield CRITICAL.
    """
    out = _classes(
        "SELECT description FROM core.fct_transactions "
        "UNION ALL "
        "SELECT routing_number FROM core.dim_accounts",
        populated_db,
    )
    assert list(out.keys()) == ["description"]
    assert out["description"] is DataClass.ROUTING_NUMBER
    assert derive_query_tier(out) is Tier.CRITICAL


def test_tables_outside_schemas_flags_raw_and_reports(populated_db: Database) -> None:
    """raw.*/reports.* are flagged; core/app and CTE names are not."""
    snap = get_current_schema_snapshot(populated_db)

    def bad(sql: str) -> list[str]:
        return tables_outside_schemas(
            expand_star(parse_cached(sql), snap), snap, frozenset({"core", "app"})
        )

    assert bad("SELECT source_account_key FROM raw.ofx_transactions") == [
        "raw.ofx_transactions"
    ]
    assert bad("SELECT x FROM reports.spending") == ["reports.spending"]
    assert bad("SELECT amount FROM core.fct_transactions") == []
    # Unqualified core table resolves via the snapshot — not flagged.
    assert bad("SELECT amount FROM fct_transactions") == []
    # CTE name is not a real table — not flagged.
    assert (
        bad("WITH s AS (SELECT amount FROM core.fct_transactions) SELECT * FROM s")
        == []
    )


def test_is_data_query_separates_data_from_metadata() -> None:
    """SELECT/UNION are data queries; DESCRIBE/SHOW/PRAGMA/EXPLAIN are not.

    Answering False here is not the same as being supported: DESCRIBE and SHOW
    go on to the metadata path, while PRAGMA and EXPLAIN answer False to
    ``is_metadata_query`` too and are refused outright.
    """
    assert is_data_query(parse_cached("SELECT 1"))
    assert is_data_query(parse_cached("SELECT a FROM t UNION ALL SELECT b FROM u"))
    assert not is_data_query(parse_cached("DESCRIBE core.fct_transactions"))
    assert not is_data_query(parse_cached("SHOW TABLES"))
    assert not is_data_query(parse_cached("PRAGMA database_list"))
    assert not is_data_query(parse_cached("EXPLAIN SELECT 1"))


def test_is_metadata_query_is_an_allowlist_not_a_fallback() -> None:
    """Only DESCRIBE and SHOW are metadata — nothing else.

    ``not is_data_query(...)`` is not a safe stand-in for "this is metadata":
    the metadata path executes its string unclassified at LOW, so every
    expression kind sqlglot invents that isn't a SELECT would land there and
    return unredacted rows. That default-open reading is what let a top-level
    ``EXCEPT`` (see ``is_data_query``) and a ``;``-separated ``Block`` through.
    A tree that is neither data nor one of these two must answer False so
    callers fail closed.
    """
    assert is_metadata_query(parse_cached("DESCRIBE core.fct_transactions"))
    assert is_metadata_query(parse_cached("SHOW TABLES"))
    assert not is_metadata_query(parse_cached("SELECT 1"))
    assert not is_metadata_query(parse_cached("SELECT 1; SELECT 2"))


@pytest.mark.parametrize(
    "sql",
    [
        "PRAGMA database_list",
        "PRAGMA storage_info('core.dim_accounts')",
        "PRAGMA table_info('core.dim_accounts')",
        "EXPLAIN SELECT 1",
        "EXPLAIN SELECT a FROM raw.t",
        "EXPLAIN ANALYZE SELECT count(*) FROM raw.t",
    ],
)
def test_ungateable_kinds_are_neither_data_nor_metadata(sql: str) -> None:
    """PRAGMA and EXPLAIN answer False to BOTH tests — that is what fails closed.

    ``execute_sql_query`` refuses anything that is neither, so both answers have
    to stay False for the refusal to hold. Asserting only
    ``not is_metadata_query`` would keep passing if one were later misclassified
    as DATA — where it would reach the lineage path and be classified against a
    projection it does not have.

    Both kinds hide their target from the schema gate: a pragma's is a string
    literal inside ``exp.Anonymous``, and an EXPLAIN's payload stays unparsed
    inside ``exp.Command``. Neither exposes an ``exp.Table``, so neither can be
    gated by name, and no allowlist of verbs would change that.
    """
    tree = parse_cached(sql)
    assert not is_data_query(tree)
    assert not is_metadata_query(tree)


@pytest.mark.parametrize("op", ["EXCEPT", "INTERSECT"])
def test_set_operations_are_data_queries(op: str) -> None:
    """EXCEPT / INTERSECT return rows, so they must NOT route as metadata.

    Regression for a schema-gate + masking bypass. On sqlglot 30.8.0
    ``exp.Except`` and ``exp.Intersect`` are siblings of ``exp.Union`` under
    ``exp.SetOperation`` — they do NOT subclass ``exp.Union``. The old
    ``isinstance(tree, (exp.Select, exp.Union))`` therefore answered False for a
    top-level ``EXCEPT``, and ``execute_sql_query`` sent it down the
    DESCRIBE/SHOW branch: no table allowlist, no lineage, no masking, tier LOW.
    """
    sql = f"SELECT a FROM t {op} SELECT b FROM u"  # noqa: S608  # test input string, not executing SQL
    assert is_data_query(parse_cached(sql))


def test_nested_set_operation_classifies_the_value_bearing_branches(
    populated_db: Database,
) -> None:
    """``A UNION B EXCEPT C`` takes its classes from A and B, not from C.

    ``_union_select_branches`` fell through to ``tree.find(exp.Select)`` for a
    set operation that wasn't an ``exp.Union``. ``find`` walks breadth-first, so
    for ``Except(left=Union(A, B), right=C)`` it returned **C** — the operand
    that contributes no output values — and A and B were never classified. Here
    C is the LOW branch, so misreading it as the source returned TXN_TYPE/LOW
    for a column carrying routing numbers.
    """
    out = _classes(
        "SELECT routing_number AS v FROM core.dim_accounts "
        "UNION SELECT routing_number AS v FROM core.dim_accounts "
        "EXCEPT SELECT account_type AS v FROM core.dim_accounts",
        populated_db,
    )
    assert out == {"v": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


def test_except_takes_classes_from_the_left_branch_only(
    populated_db: Database,
) -> None:
    """``EXCEPT`` emits LEFT-branch values; the right operand only filters.

    The counterpart to ``test_union_classifies_every_branch_by_position``: a
    UNION must take the max across branches because both supply values, but
    widening that rule to EXCEPT would over-redact every difference query. Pins
    that the asymmetry is deliberate, so a future "just treat all SetOperations
    like UNION" simplification has to argue with a test.

    ``INTERSECT`` is **not** in this bucket — see
    ``test_intersect_classifies_both_branches``.
    """
    out = _classes(
        "SELECT account_type AS v FROM core.dim_accounts "
        "EXCEPT SELECT routing_number AS v FROM core.dim_accounts",
        populated_db,
    )
    assert out == {"v": DataClass.TXN_TYPE}
    assert derive_query_tier(out) is Tier.LOW


def test_intersect_classifies_both_branches(populated_db: Database) -> None:
    """``INTERSECT`` draws values from BOTH operands, unlike ``EXCEPT``.

    A row survives an INTERSECT only when the value is present on both sides, so
    the value it returns *is* the right operand's value. Classifying from the
    left branch alone made the query an oracle: the LOW/MEDIUM left column named
    the class while every returned row was a real ``routing_number``.
    """
    out = _classes(
        "SELECT account_type AS v FROM core.dim_accounts "
        "INTERSECT SELECT routing_number AS v FROM core.dim_accounts",
        populated_db,
    )
    assert out == {"v": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


# ---------------------------------------------------------------------------
# A CTE / derived table named after a catalog table must never resolve to it
# ---------------------------------------------------------------------------


def _shadow_chain(depth: int) -> list[str]:
    """A ``routing_number`` chain ``depth`` levels deep, aliased to ``account_type``.

    The alias matters: ``account_type`` is a real ``core.dim_accounts`` column
    classified TXN_TYPE (LOW), so a classifier that resolves the shadowing name
    against the catalog produces a plausible LOW answer instead of declining.
    """
    ctes = ["c0 AS (SELECT routing_number AS account_type FROM core.dim_accounts)"]
    ctes += [
        f"c{i} AS (SELECT account_type FROM c{i - 1})"  # noqa: S608  # test input string, not executing SQL
        for i in range(1, depth + 1)
    ]
    return ctes


# 5 resolves inside the scope; 16/30/60 exhaust _MAX_SCOPE_DEPTH and must reach
# the conservative floor instead of the catalog.
_SHADOW_DEPTHS = [5, 16, 30, 60]


@pytest.mark.parametrize("depth", _SHADOW_DEPTHS)
def test_cte_named_after_catalog_table_never_resolves_to_it(
    depth: int, populated_db: Database
) -> None:
    """A CTE named ``dim_accounts`` must not borrow ``core.dim_accounts``'s classes.

    Regression for a depth-independent under-classification leak. Once the chain
    exhausted ``_MAX_SCOPE_DEPTH``, ``_class_via_source_scope`` correctly
    DECLINED — but control fell through to ``_column_key``, which resolved the
    CTE name ``dim_accounts`` to the catalog table by two independent paths
    (``_build_alias_map`` walks Table nodes inside CTE bodies, so
    ``core.dim_accounts`` self-registers under the bare key; and the bare-name
    catalog scan matches any CTE named like a real table). The decline became a
    confident TXN_TYPE/LOW and the routing number came back in the clear.

    The expected class splits by depth, as in the FROM-alias twin below: a
    chain shallower than ``_MAX_SCOPE_DEPTH`` resolves through the CTEs to the
    true source class, while a deeper one is answered by
    ``_conservative_floor``, which reports a BOUND (UNRESOLVED) and so never
    names a specific CRITICAL class. Either way TXN_TYPE/LOW remains the
    failure mode, and the value is masked whole end-to-end.
    """
    ctes = _shadow_chain(depth)
    ctes.append(f"dim_accounts AS (SELECT account_type FROM c{depth})")  # noqa: S608  # test input string, not executing SQL
    sql = _with_query(ctes, "SELECT dim_accounts.account_type FROM dim_accounts")

    out = _classes(sql, populated_db)

    expected = (
        DataClass.ROUTING_NUMBER if depth < _MAX_SCOPE_DEPTH else DataClass.UNRESOLVED
    )
    assert out["account_type"] is expected
    assert derive_query_tier(out) is Tier.CRITICAL


@pytest.mark.parametrize("depth", _SHADOW_DEPTHS)
def test_cte_aliased_to_a_catalog_table_name_never_resolves_to_it(
    depth: int, populated_db: Database
) -> None:
    """``FROM c{n} AS dim_accounts`` shadows just as a ``WITH`` name does.

    The same leak without the WITH-naming trick: the shadowing name arrives as a
    FROM-clause alias instead. Pins that the fix keys on "this reference names a
    Scope source", not on the syntax that bound the name.

    The expected class differs by depth, and that split is the point: a chain
    shallower than ``_MAX_SCOPE_DEPTH`` genuinely RESOLVES through the CTEs to
    the true source class, while a deeper one exhausts the depth guard and is
    answered by ``_conservative_floor`` — which reports a BOUND and so never
    names a specific CRITICAL class. Asserting one class for both depths (as
    this test did before the equal-CRITICAL tie-break fix) blurred exactly the
    distinction ``_SHADOW_DEPTHS`` exists to draw. Either way the tier is
    CRITICAL and the value masks whole; the guarded leak is TXN_TYPE/LOW.
    """
    sql = _with_query(
        _shadow_chain(depth),
        f"SELECT dim_accounts.account_type FROM c{depth} AS dim_accounts",  # noqa: S608  # test input string, not executing SQL
    )

    out = _classes(sql, populated_db)

    expected = (
        DataClass.ROUTING_NUMBER if depth < _MAX_SCOPE_DEPTH else DataClass.UNRESOLVED
    )
    assert out["account_type"] is expected
    assert derive_query_tier(out) is Tier.CRITICAL


def test_shadowing_cte_resolves_by_semantics_not_by_the_depth_guard(
    populated_db: Database,
) -> None:
    """A shadowing CTE with NO depth exhaustion resolves THROUGH the CTE.

    The column's class is the CTE's own projection, ROUTING_NUMBER — never the
    same-named catalog table's TXN_TYPE (LOW), which is the failure mode.

    This asserted UNRESOLVED for a while, and its docstring said resolution
    never answered it: the whole-query shadowed set refused ``dim_accounts``
    everywhere, including the CTE body's own ``core.dim_accounts`` reference, so
    nothing ever resolved. Resolution now asks the scope that
    binds the name (``_binds_a_catalog_table``), so the body resolves against
    the real table and the outer reference against the CTE.
    """
    out = _classes(
        "WITH dim_accounts AS "
        "(SELECT routing_number AS account_type FROM core.dim_accounts) "
        "SELECT account_type FROM dim_accounts",
        populated_db,
    )
    assert out == {"account_type": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


def test_derived_table_named_after_catalog_table_never_resolves_to_it(
    populated_db: Database,
) -> None:
    """The non-CTE shadowing form: a derived table aliased to a catalog name.

    Resolves through the derived table to ROUTING_NUMBER, never the catalog's
    TXN_TYPE — same reasoning as the test above; see its docstring.
    """
    out = _classes(
        "SELECT dim_accounts.account_type FROM "
        "(SELECT routing_number AS account_type FROM core.dim_accounts) AS dim_accounts",
        populated_db,
    )
    assert out == {"account_type": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


def test_shadowing_does_not_over_redact_the_unshadowed_table(
    populated_db: Database,
) -> None:
    """The fix must not blanket-raise every query touching a shadowed name.

    Guards the other direction: ``core.dim_accounts.account_type`` read directly,
    with no CTE in sight, still classifies TXN_TYPE (LOW). A fix that declined on
    the bare NAME rather than on "names a Scope source in this query" would push
    this to CRITICAL and quietly mask ordinary queries.
    """
    out = _classes("SELECT account_type FROM core.dim_accounts", populated_db)
    assert out == {"account_type": DataClass.TXN_TYPE}


def test_count_plus_critical_column_not_downgraded(populated_db: Database) -> None:
    """A top-level COUNT alongside a surfaced CRITICAL column must not collapse to LOW.

    `COUNT(*) + routing_number GROUP BY routing_number` surfaces routing_number's
    value directly; the count does not suppress it. Classifying the projection as
    AGGREGATE would leak routing numbers unmasked at sensitivity=low.
    """
    out = _classes(
        "SELECT COUNT(*) + routing_number AS x FROM core.dim_accounts "
        "GROUP BY routing_number",
        populated_db,
    )
    assert out == {"x": DataClass.ROUTING_NUMBER}
    assert derive_query_tier(out) is Tier.CRITICAL


def test_count_of_critical_column_stays_aggregate(populated_db: Database) -> None:
    """COUNT(account_id) — value confined inside the count — stays AGGREGATE.

    Guards the boundary of the COUNT+sibling fix: a column whose only
    appearance is inside a counting aggregate is collapsed (the fix must not
    over-redact it to CRITICAL).
    """
    out = _classes("SELECT COUNT(account_id) AS n FROM core.dim_accounts", populated_db)
    assert out == {"n": DataClass.AGGREGATE}


def test_two_unaliased_projections_get_distinct_keys(populated_db: Database) -> None:
    """Two unnamed projections must not collide on one output key.

    `MIN(last_four)` and `MAX(routing_number)` both yield `""` from
    alias_or_name; a positional suffix keeps each a distinct key so neither
    class is dropped (a dropped class weakens sql_query's position-aligned
    fallback).
    """
    out = _classes(
        "SELECT MIN(last_four), MAX(routing_number) FROM core.dim_accounts",
        populated_db,
    )
    assert len(out) == 2
    assert all(c.tier is Tier.CRITICAL for c in out.values())


def test_scalar_subquery_count_does_not_downgrade(populated_db: Database) -> None:
    """A COUNT inside a scalar subquery must not downgrade a co-referenced column.

    `(SELECT COUNT(*) ...) + amount` references `amount` (HIGH) at the top
    level; the nested COUNT must not collapse the projection to LOW aggregate.
    """
    out = _classes(
        "SELECT (SELECT COUNT(*) FROM core.fct_transactions) + amount AS total "
        "FROM core.fct_transactions",
        populated_db,
    )
    assert out == {"total": DataClass.TXN_AMOUNT}


def test_a_count_filter_is_collapsed_with_its_count(populated_db: Database) -> None:
    """A FILTER decides which rows are counted; its columns are never returned."""
    out = _classes(
        "SELECT COUNT(*) FILTER (WHERE last_four IS NULL) AS n FROM core.dim_accounts",
        populated_db,
    )
    assert out == {"n": DataClass.AGGREGATE}


# ---------------------------------------------------------------------------
# The counting aggregate must not outrank the opaque-node veto
#
# The counting-aggregate collapse governs a projection only when EVERY column
# reference sits inside a count. Its guard tests exactly that —
# ``not any(not _within_counting_agg(c, inner) for c in inner.find_all(Column))``
# — and an opaque node (``COLUMNS(...)``, an unexpanded ``Star``) carries NO
# ``exp.Column`` child at all. ``find_all`` yields nothing, ``any`` over nothing
# is False, ``not False`` is True: the guard passes VACUOUSLY and the projection
# collapsed to AGGREGATE (LOW) — the same "absence of evidence read as proof"
# shape as the other leaks on this branch.
#
# The fix orders the opaque veto FIRST. The one node it still lets through is a
# ``Star`` inside the count — the ``COUNT(*)`` / ``COUNT(t.*)`` idiom, which
# names no columns and is genuinely bounded by the count. That exception is
# load-bearing (``net_worth.account_count``), so the preservation tests below
# are as much a part of this guard as the leak tests.
# ---------------------------------------------------------------------------

_OPAQUE_COUNTING_AGG_QUERIES = {
    # COLUMNS() as the count's own argument. Unlike `*`, COLUMNS DISTRIBUTES:
    # COUNT(COLUMNS('a|b')) becomes the sibling projections COUNT(a), COUNT(b),
    # so one projection yields N runtime columns lineage never named.
    "count-of-columns": "SELECT COUNT(COLUMNS('routing.*')) AS x FROM core.dim_accounts",
    "count-of-columns-all": "SELECT COUNT(COLUMNS('.*')) AS x FROM core.dim_accounts",
    # A counting aggregate co-projected with COLUMNS() in ONE projection. The
    # count does not bound the COLUMNS half, which surfaces its value verbatim.
    "count-concat-columns": (
        "SELECT COUNT(*) || first(COLUMNS('routing.*')) AS x FROM core.dim_accounts"
    ),
    "columns-concat-count": (
        "SELECT MIN(COLUMNS('routing.*')) || COUNT(*) AS x FROM core.dim_accounts"
    ),
    "count-concat-columns-grouped": (
        "SELECT COUNT(*) || COLUMNS('routing.*') AS x FROM core.dim_accounts "
        "GROUP BY routing_number"
    ),
    # A Star that survived expansion, OUTSIDE the count — i.e. a `qualify()`
    # failure, not the COUNT(*) idiom. The count bounds only its own argument.
    "count-concat-unexpanded-star": (
        "SELECT COUNT(*) || * AS x FROM core.dim_accounts"
    ),
    # A resolvable column alongside the opaque node: answering from `account_id`
    # (RECORD_ID, LOW) would publish a confident class over the columns
    # COLUMNS(...) expands to.
    "count-of-column-concat-columns": (
        "SELECT COUNT(account_id) || first(COLUMNS('routing.*')) AS x "
        "FROM core.dim_accounts"
    ),
}


@pytest.mark.parametrize(
    "sql",
    list(_OPAQUE_COUNTING_AGG_QUERIES.values()),
    ids=list(_OPAQUE_COUNTING_AGG_QUERIES),
)
def test_counting_aggregate_never_collapses_an_opaque_projection(
    sql: str, populated_db: Database
) -> None:
    """No projection holding an unbounded opaque node classifies AGGREGATE.

    Asserted as "not AGGREGATE / not LOW" rather than as one exact class: the
    point is that lineage declines to certify a projection it could not
    decompose, and the conservative floor — not this rule — chooses what the
    decline becomes.
    """
    out = _classes(sql, populated_db)
    assert out, "expected at least one output class"
    assert DataClass.AGGREGATE not in out.values()
    assert derive_query_tier(out) is not Tier.LOW


_PRESERVED_COUNTING_AGG_QUERIES = {
    # The load-bearing case: COUNT(*)'s Star is not a failed expansion, and the
    # count really does destroy whatever it covered. net_worth.account_count
    # derives AGGREGATE through this path instead of inheriting account_id.
    "count-star": "SELECT COUNT(*) AS n FROM core.dim_accounts",
    "count-distinct-critical": (
        "SELECT COUNT(DISTINCT routing_number) AS n FROM core.dim_accounts"
    ),
    "count-of-column": "SELECT COUNT(account_id) AS n FROM core.dim_accounts",
    # COUNT(*) over a source whose star qualify() cannot expand. The star here is
    # still the count's own argument, so it stays bounded — the veto must not
    # widen to "any Star anywhere".
    "count-star-over-unexpandable-source": (
        "SELECT COUNT(*) AS n FROM (SUMMARIZE core.dim_accounts)"
    ),
    "count-star-table-qualified": "SELECT COUNT(a.*) AS n FROM core.dim_accounts a",
}


@pytest.mark.parametrize(
    "sql",
    list(_PRESERVED_COUNTING_AGG_QUERIES.values()),
    ids=list(_PRESERVED_COUNTING_AGG_QUERIES),
)
def test_ordinary_counting_aggregate_still_collapses_to_aggregate(
    sql: str, populated_db: Database
) -> None:
    """A genuine counting aggregate keeps returning AGGREGATE (LOW).

    The opaque veto is a narrowing of the collapse rule, not a repeal of it. If
    a fix to the vacuous-guard leak makes any of these fail closed, it has
    over-corrected.
    """
    out = _classes(sql, populated_db)
    assert set(out.values()) == {DataClass.AGGREGATE}
    assert derive_query_tier(out) is Tier.LOW


# ---------------------------------------------------------------------------
# Task 1: Reports declared-class lookup
# ---------------------------------------------------------------------------


def test_reports_class_map_is_keyed_by_reports_schema() -> None:
    m = reports_class_map()
    assert m, "expected at least one @report in ALL_REPORTS"
    assert all(schema == "reports" for (schema, _table) in m)


def test_reports_class_map_skips_a_spec_with_no_graph_backed_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A dynamic report has no ``reports.*`` view, so it has nothing to key on.

    The map keys on ``(spec.view.schema, spec.view.name)``; without the skip a
    synthesized spec raises ``AttributeError`` on ``None.schema`` and takes down
    classification for every report, not just the dynamic one.
    """
    from moneybin.reports._framework.contract import (
        OutputColumn,
        ReportQuery,
        ReportSemantics,
        ReportSpec,
    )

    def _runner(db: object) -> ReportQuery:
        return ReportQuery(sql="SELECT 1 AS n")

    _runner._report_spec = ReportSpec(  # type: ignore[attr-defined]
        report_id="user:r0123456789ab",
        name="saved_report",
        description="A saved report",
        view=None,
        runner=_runner,
        columns=(
            OutputColumn(name="n", description="n", data_class=DataClass.AGGREGATE),
        ),
        semantics=ReportSemantics(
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
            provenance=(),
        ),
    )
    from moneybin.reports import definitions

    monkeypatch.setattr(definitions, "ALL_REPORTS", (*definitions.ALL_REPORTS, _runner))

    m = reports_class_map()

    assert all(schema == "reports" for (schema, _table) in m)
    assert (None, "saved_report") not in m


# A prior version of this module asserted every report's account_id column
# must declare ACCOUNT_IDENTIFIER (CRITICAL). That premise is wrong:
# account_id is a deliberately opaque minted surrogate classified RECORD_ID
# (LOW) everywhere in CLASSIFICATION (spec D6, commit c465f181) — see
# test_account_id_passes_through_unmasked in test_sql_query.py. Some runners
# (cash_flow, balance_drift, large_transactions) over-declare it
# ACCOUNT_IDENTIFIER anyway. That is safe here because it over-declares ACROSS
# tiers (RECORD_ID is LOW, ACCOUNT_IDENTIFIER CRITICAL) — NOT because
# over-declaring is safe in general: at equal CRITICAL tier a partial-masking
# class standing in for a whole-masking one leaks (see _declaration_is_safe in
# test_report_class_derivation.py). It is not required either, so no universal
# per-class assertion belongs here.
# Equivalent regression coverage now lives in
# test_account_id_derives_from_classification_not_the_gap_fallback
# (test_report_class_derivation.py) and test_generated_classes_are_current
# (test_sql_query.py).


# ---------------------------------------------------------------------------
# Task 2: Resolve reports.* columns in column_class
# ---------------------------------------------------------------------------


def test_class_of_key_resolves_reports_via_declared_map() -> None:
    # Pick a real declared (schema, table, column) and assert it resolves.
    (schema, table), cols = next(iter(reports_class_map().items()))
    col, expected = next(iter(cols.items()))
    assert column_class((schema, table, col)) is expected


def test_class_of_key_unknown_reports_column_is_none() -> None:
    # Real declared report table, but a column it does not declare -> None.
    # (Completeness guarantees real columns ARE declared; this probes the
    # known-table / unknown-column path specifically.)
    (schema, table), _cols = next(iter(reports_class_map().items()))
    assert column_class((schema, table, "no_such_column_xyz")) is None


# ---------------------------------------------------------------------------
# Task 5: raw/prep — a short CRITICAL declaration, everything else INTERNAL
# ---------------------------------------------------------------------------


def test_declared_raw_critical_column_resolves_critical() -> None:
    assert column_class(("raw", "ofx_accounts", "routing_number")) is (
        DataClass.ROUTING_NUMBER
    )


def test_undeclared_raw_column_is_internal() -> None:
    assert column_class(("raw", "ofx_transactions", "memo")) is DataClass.INTERNAL


def test_plaid_persistent_account_id_is_readable() -> None:
    """A deliberate INTERNAL, recorded so a later reader can argue with it.

    ``persistent_account_id`` is Plaid's opaque cross-connection surrogate —
    the same kind of provider-minted token as the ``account_id`` beside it,
    which this table leaves readable on purpose so an agent can correlate a
    Plaid import while debugging. The account-number material rides ``mask``,
    which stays CRITICAL.

    The tempting objection is that ``app.account_links.ref_value`` holds this
    identical string and IS CRITICAL, so reading it here defeats that mask by
    a join. It does — and that is the intended end state, not a leak:
    ``ref_value`` is masked only because it is polymorphic and may also hold a
    full account number, and ``taxonomy.py`` already names per-ref_kind
    un-masking of opaque persistent_tokens as wanted work. A monomorphic column
    that provably holds only the token gets there early.

    Anchored on the table definition first: an undeclared raw column is INTERNAL
    whether or not it exists, so asserting the class alone would pass just as
    happily against a typo.
    """
    from importlib.resources import files

    ddl = files("moneybin.extractors.plaid") / "schema" / "raw_plaid_accounts.sql"
    columns = {line.split()[0] for line in ddl.read_text().splitlines() if line.strip()}
    assert "persistent_account_id" in columns
    assert (
        column_class(("raw", "plaid_accounts", "persistent_account_id"))
        is DataClass.INTERNAL
    )
    assert "mask" in columns
    assert column_class(("raw", "plaid_accounts", "mask")) is (
        DataClass.INSTITUTION_ACCOUNT_NUMBER
    )


def test_undeclared_core_column_stays_unresolved() -> None:
    """core/app keep their fail-closed default — the INTERNAL default is raw/prep only."""
    assert column_class(("core", "fct_transactions", "no_such_column")) is None


def test_source_account_key_is_classified_per_source_not_uniformly() -> None:
    """``raw.*.source_account_key`` differs per source; one class is wrong.

    OFX's is the institution's account number (the ``<ACCTID>`` element), so it
    is CRITICAL. Plaid's is the provider's own surrogate — the account-number
    material rides the separate ``mask`` column — and manual entry stores the
    canonical minted id under ``account_id``, so both are
    readable. Collapsing these to one declaration either masks two readable
    debugging keys or publishes an account number.
    """
    assert column_class(("raw", "ofx_accounts", "source_account_key")) is (
        DataClass.INSTITUTION_ACCOUNT_NUMBER
    )
    assert column_class(("raw", "plaid_accounts", "source_account_key")) is (
        DataClass.INTERNAL
    )
    assert column_class(("raw", "plaid_accounts", "mask")) is (
        DataClass.INSTITUTION_ACCOUNT_NUMBER
    )
    assert column_class(("raw", "manual_transactions", "account_id")) is (
        DataClass.INTERNAL
    )


def test_staging_source_account_key_carries_the_native_account_number() -> None:
    """``source_account_key`` is ``AS``-aliased from the source's ``account_id``.

    Every ``stg_*`` model re-projects the source-native key under this second
    name, so an enumeration that greps for account-shaped column NAMES misses
    it entirely while it holds exactly the same value.
    """
    assert column_class(("prep", "stg_ofx__accounts", "source_account_key")) is (
        DataClass.INSTITUTION_ACCOUNT_NUMBER
    )


def test_staged_source_bytes_are_declared() -> None:
    """An undeclared column is returned as stored, so this one must be declared.

    ``raw.import_preview_snapshots.source_bytes`` holds a bank file verbatim
    (OFX carries ``<ACCTID>`` and ``<BANKID>`` in the clear).
    """
    assert column_class(("raw", "import_preview_snapshots", "source_bytes")) is (
        FAIL_CLOSED_CLASS
    )


def test_tabular_account_name_is_declared_like_its_slug() -> None:
    """``account_id`` is ``slugify()`` of ``account_name`` — one value, one class.

    A multi-account file's account column becomes ``raw_names``, and the import
    keeps BOTH: the slug lands in ``account_id`` and the unslugified original in
    ``account_name``. Declaring only the slug masks the derivative and publishes
    the source.
    """
    for schema, table in (
        ("raw", "tabular_accounts"),
        ("prep", "stg_tabular__accounts"),
    ):
        assert column_class((schema, table, "account_name")) is (
            DataClass.ACCOUNT_IDENTIFIER
        ), f"{schema}.{table}.account_name must match its account_id twin"


def test_import_log_account_names_masks_whole_not_partial() -> None:
    """The OFX importer writes ``<ACCTID>`` values into this column verbatim.

    Whole, not partial: a DuckDB ``JSON`` column arrives as ``str``, so
    ACCOUNT_IDENTIFIER's ``"****" + value[-4:]`` would publish the TAIL of the
    serialized array — which for a one-element array of a bare number is the
    tail of an account number. ``app.import_log`` (MB-255 moved it out of
    ``raw``, whose default is INTERNAL) declares this explicitly as
    ``COMPOSITE_IDENTIFIER`` rather than relying on the fail-closed class —
    see the enum's own guidance against writing ``UNRESOLVED`` into
    ``CLASSIFICATION``.
    """
    assert (
        column_class(("app", "import_log", "account_names"))
        is DataClass.COMPOSITE_IDENTIFIER
    )
    assert mask_strength(DataClass.COMPOSITE_IDENTIFIER) is MaskStrength.WHOLE


# ---------------------------------------------------------------------------
# Parameter classing — both `$name` parse shapes
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Case-insensitive table scoping, row-count placeholders, UNION provenance
# ---------------------------------------------------------------------------


_NON_CATALOG_DIM_ACCOUNTS_SOURCES = {
    "values": "(VALUES ('x')) AS dim_accounts(account_type)",
    "unnest": "UNNEST(['x']) AS dim_accounts(account_type)",
    "lateral": "LATERAL (SELECT 'x' AS account_type) AS dim_accounts",
    "cte-alias": "c AS dim_accounts",
    "unpivot-over-base-table": (
        "core.dim_accounts UNPIVOT (account_type FOR n IN "
        "(routing_number, account_type)) AS dim_accounts"
    ),
    "renamed-catalog-table": (
        "core.dim_accounts AS dim_accounts(routing_number_alias, account_type)"
    ),
}


def test_an_alias_reused_in_another_scope_resolves_to_its_own_table(
    populated_db: Database,
) -> None:
    """The class comes from the binder, not the last-write-wins alias map.

    ``t`` is ``app.account_links`` where ``t.ref_value`` is read; the map ended
    on the inner ``app.merchant_links`` and answered RECORD_ID (LOW) for an
    ACCOUNT_IDENTIFIER.
    """
    out = _classes(
        "SELECT t.ref_value FROM app.account_links t "
        "WHERE EXISTS (SELECT 1 FROM app.merchant_links t)",
        populated_db,
    )

    assert out == {"ref_value": DataClass.ACCOUNT_IDENTIFIER}


def test_a_pivot_beside_a_catalog_table_leaves_that_table_resolvable(
    populated_db: Database,
) -> None:
    """The benign twin of the pivot rule: only the pivoted source declines."""
    out = _classes(
        "SELECT d.account_type FROM core.dim_accounts d, "
        "core.dim_accounts UNPIVOT (x FOR n IN (routing_number)) u",
        populated_db,
    )

    assert out == {"account_type": DataClass.TXN_TYPE}


def test_a_cte_reference_is_recognized_whatever_its_case() -> None:
    """DuckDB matches identifiers without regard to case; the shadowed set must too."""
    tree = parse_cached(
        "WITH C AS (SELECT routing_number AS account_id FROM core.dim_accounts) "
        "SELECT dim_accounts.account_id FROM c AS dim_accounts"
    )

    assert "dim_accounts" in _scope_source_names(tree)


def test_projection_sources_name_no_upstream_for_an_aliased_cte(
    populated_db: Database,
) -> None:
    """``FROM c AS dim_accounts`` is the CTE, not ``core.dim_accounts``."""
    snapshot = get_current_schema_snapshot(populated_db)
    tree = parse_cached(
        "WITH c AS (SELECT routing_number AS account_id FROM core.dim_accounts) "
        "SELECT dim_accounts.account_id FROM c AS dim_accounts"
    )

    sources = resolve_projection_sources(tree, snapshot)

    assert sources["account_id"] == ProjectionSource(passthrough=True, upstream=None)


def test_projection_sources_withhold_an_upstream_two_tables_bind(
    populated_db: Database,
) -> None:
    """The provenance half of the same gap: no upstream beats a wrong one.

    ``resolve_output_classes`` gets this right by building its alias map per
    branch; ``resolve_projection_sources`` merges positionally and so needs one
    tree-wide map. It stays a passthrough — that is a fact about the projection
    text — but names no upstream, rather than pointing ``reports explain`` at a
    table the value never came from.
    """
    snapshot = get_current_schema_snapshot(populated_db)
    tree = parse_cached(
        "SELECT a.labels AS v FROM app.imports a "
        "UNION ALL SELECT a.labels AS v FROM app.metrics a"
    )

    assert resolve_projection_sources(tree, snapshot) == {
        "v": ProjectionSource(passthrough=True, upstream=None)
    }


def test_union_projection_sources_merge_by_position_not_by_alias(
    populated_db: Database,
) -> None:
    """One output position fed by two branches has one entry, keyed like classes.

    ``resolve_output_classes`` takes output names from the first branch and
    combines each *position* across branches. Merging sources by alias instead
    invents an output column per branch alias and reports the first branch's
    table as the sole upstream of a column every branch feeds.
    """
    snapshot = get_current_schema_snapshot(populated_db)
    tree = parse_cached(
        "SELECT account_id AS a FROM core.dim_accounts "
        "UNION ALL SELECT account_name AS b FROM core.dim_accounts"
    )

    sources = resolve_projection_sources(tree, snapshot)

    assert set(sources) == set(resolve_output_classes(tree, snapshot))
    assert sources["a"].passthrough is True
    assert sources["a"].upstream is None


def test_union_projection_sources_keep_an_agreed_upstream(
    populated_db: Database,
) -> None:
    """The benign twin: branches that agree still name their shared upstream.

    A positional merge that collapsed every set operation to ``upstream=None``
    would pass the test above while telling the user nothing.
    """
    snapshot = get_current_schema_snapshot(populated_db)
    tree = parse_cached(
        "SELECT account_id AS a FROM core.dim_accounts "
        "UNION ALL SELECT account_id AS b FROM core.dim_accounts"
    )

    sources = resolve_projection_sources(tree, snapshot)

    assert sources["a"].upstream == "core.dim_accounts.account_id"


@pytest.mark.parametrize(
    ("classes", "expected"),
    [
        ([DataClass.INTERNAL, DataClass.DESCRIPTION], DataClass.DESCRIPTION),
        ([DataClass.DESCRIPTION, DataClass.INTERNAL], DataClass.DESCRIPTION),
        (
            [DataClass.INTERNAL, DataClass.ACCOUNT_IDENTIFIER],
            DataClass.ACCOUNT_IDENTIFIER,
        ),
        (
            [DataClass.INTERNAL, DataClass.ROUTING_NUMBER, DataClass.ROUTING_NUMBER],
            DataClass.ROUTING_NUMBER,
        ),
        (
            [
                DataClass.INTERNAL,
                DataClass.ROUTING_NUMBER,
                DataClass.ACCOUNT_IDENTIFIER,
            ],
            FAIL_CLOSED_CLASS,
        ),
    ],
    ids=[
        "medium",
        "medium-reversed",
        "critical-partial",
        "critical-unanimous",
        "critical-split",
    ],
)
def test_a_merged_position_keeps_the_strongest_mask(
    classes: list[DataClass], expected: DataClass
) -> None:
    """Strength decides first; tier breaks a strength tie; split CRITICAL collapses."""
    assert _combined_class(classes) is expected


@pytest.mark.parametrize("second", list(DataClass), ids=lambda dc: dc.name.lower())
@pytest.mark.parametrize("first", list(DataClass), ids=lambda dc: dc.name.lower())
def test_a_merge_never_masks_more_weakly_than_its_inputs(
    first: DataClass, second: DataClass
) -> None:
    """The rule over every ordered pair, so a class nobody has written yet is covered."""
    merged = _combined_class([first, second])

    assert mask_strength(merged) >= max(mask_strength(first), mask_strength(second))


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (a, b)
        for a in DataClass
        for b in DataClass
        if a.tier is Tier.CRITICAL and b.tier is Tier.CRITICAL and a is not b
    ],
    ids=lambda dc: dc.name.lower(),
)
def test_two_disagreeing_critical_classes_still_collapse(
    first: DataClass, second: DataClass
) -> None:
    """The pre-existing fail-closed collapse, pinned against the new merge key.

    Ranking by strength before tier means ``best`` is no longer guaranteed to be
    the highest-tier input: a future non-CRITICAL class that masks WHOLE would
    outrank a PARTIAL CRITICAL one and route past the ``best.tier is
    Tier.CRITICAL`` branch, silently retiring this collapse. Deriving the pairs
    from the registry makes that change red instead of quiet.
    """
    assert _combined_class([first, second]) is FAIL_CLOSED_CLASS


@pytest.mark.parametrize(
    "node",
    [exp.Placeholder(this="acct"), exp.Parameter(this=exp.Var(this="acct"))],
    ids=["bare-sqlglot", "sqlmesh-imported"],
)
def test_a_named_parameter_is_read_from_both_parse_shapes(node: exp.Expr) -> None:
    """Importing SQLMesh changes what ``$name`` parses to, process-wide."""
    assert isinstance(node, PLACEHOLDER_NODES)
    assert placeholder_name(node) == "acct"


def test_tables_in_scope_matches_a_name_in_any_case(populated_db: Database) -> None:
    """DuckDB ignores case, so a table every gate admits must also be found here."""
    snapshot = get_current_schema_snapshot(populated_db)
    assert tables_in_scope(
        parse_cached("SELECT account_id FROM CORE.DIM_ACCOUNTS"), snapshot
    ) == {("core", "dim_accounts")}
