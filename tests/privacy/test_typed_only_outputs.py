"""Which output columns hold nothing but text the author or caller typed."""

from __future__ import annotations

import pytest

from moneybin.privacy.sql_lineage import (
    expand_star,
    parse_cached,
    snapshot_from_columns,
    typed_only_outputs,
)

_SNAPSHOT = snapshot_from_columns((
    ("core", "dim_accounts", "account_id"),
    ("core", "dim_accounts", "routing_number"),
    ("core", "fct_transactions", "amount"),
))


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        # Typed and nothing else.
        ("SELECT $acct AS x", [True]),
        ("SELECT '021000021' AS x", [True]),
        ("SELECT 123456789012 AS x", [True]),
        ("SELECT CAST($acct AS VARCHAR) AS x", [True]),
        ("SELECT s.x FROM (SELECT $acct AS x) AS s", [True]),
        ("WITH t AS (SELECT 'abc' AS x) SELECT x FROM t", [True]),
        ("SELECT v.x FROM (VALUES ('abc')) AS v(x)", [True]),
        ("SELECT v.x FROM (VALUES ($acct)) AS v(x)", [True]),
        ("SELECT MAX($acct) AS x", [True]),
        ("SELECT (SELECT $acct) AS x", [True]),
        ("SELECT MAX(123456789012) AS x", [True]),
        ("SELECT (SELECT 123456789012) AS x", [True]),
        ("SELECT v.col0 FROM (VALUES ($acct)) AS v", [True]),
        ("SELECT v.x FROM (VALUES ((SELECT $acct))) AS v(x)", [True]),
        ("SELECT v.x FROM (VALUES ((SELECT '021000021'))) AS v(x)", [True]),
        ("SELECT COALESCE(NULL, 123456789012) AS x", [True]),
        ("SELECT CASE WHEN TRUE THEN 123456789012 END AS x", [True]),
        ("SELECT GREATEST(123456789012, 0) AS x", [True]),
        ("SELECT MAX(123456789012) OVER () AS x", [True]),
        (
            "SELECT (SELECT $acct FROM core.dim_accounts AS a "
            "WHERE a.account_id = 'x') AS x",
            [True],
        ),
        # One row of typed text reaches the column, as one branch does.
        (
            "SELECT v.x FROM (VALUES "
            "((SELECT MAX(routing_number) FROM core.dim_accounts)), ($acct)) AS v(x)",
            [True],
        ),
        # One branch of typed text reaches the column.
        (
            "SELECT account_id AS x FROM core.dim_accounts UNION ALL SELECT 'abc'",
            [True],
        ),
        # A VALUES branch fills the column as a SELECT branch does.
        (
            "SELECT account_id AS x FROM core.dim_accounts "
            "UNION ALL VALUES ('private')",
            [True],
        ),
        (
            "SELECT s.x FROM (SELECT account_id AS x FROM core.dim_accounts "
            "UNION ALL VALUES ('private')) AS s",
            [True],
        ),
        # BY NAME aligns branches by name, whatever order each writes them in.
        (
            "SELECT account_id AS a, routing_number AS b FROM core.dim_accounts "
            "UNION ALL BY NAME "
            "SELECT 'label' AS b, account_id AS a FROM core.dim_accounts",
            [False, True],
        ),
        (
            "SELECT s.a, s.b FROM ("
            "SELECT account_id AS a, routing_number AS b FROM core.dim_accounts "
            "UNION ALL BY NAME "
            "SELECT 'label' AS b, account_id AS a FROM core.dim_accounts) AS s",
            [False, True],
        ),
        # A name only a later branch carries is still an output.
        (
            "SELECT account_id AS a FROM core.dim_accounts "
            "UNION ALL BY NAME SELECT 'label' AS b",
            [False, True],
        ),
        (
            "SELECT s.b FROM (SELECT account_id AS a FROM core.dim_accounts "
            "UNION ALL BY NAME SELECT 'label' AS b) AS s",
            [True],
        ),
        # A positional union over a BY NAME one still merges by position.
        (
            "SELECT account_id AS a FROM core.dim_accounts "
            "UNION ALL BY NAME SELECT account_id AS a FROM core.dim_accounts "
            "UNION ALL SELECT 'private' AS b",
            [True],
        ),
        # A scalar subquery's column is followed to its own source.
        ("WITH t AS (SELECT 'private' AS x) SELECT (SELECT x FROM t) AS x", [True]),
        (
            "SELECT (SELECT v.x FROM (VALUES ($acct)) AS v(x)) AS x",
            [True],
        ),
        # A right-only BY NAME column, read through a positional union in a CTE.
        (
            "WITH t AS ((SELECT account_id AS a FROM core.dim_accounts "
            "UNION ALL BY NAME SELECT 'private' AS b) "
            "UNION ALL SELECT account_id, account_id FROM core.dim_accounts) "
            "SELECT b FROM t",
            [True],
        ),
        # EXCEPT and INTERSECT are followed through a derived table too.
        (
            "SELECT t.x FROM (SELECT 'private' AS x EXCEPT SELECT 'other') AS t",
            [True],
        ),
        (
            "SELECT t.x FROM (SELECT 'private' AS x INTERSECT "
            "SELECT account_id FROM core.dim_accounts) AS t",
            [True],
        ),
        # A scalar subquery over a set operation merges branch by branch.
        (
            "SELECT (SELECT account_id FROM core.dim_accounts "
            "UNION ALL SELECT 'private' LIMIT 1) AS x",
            [True],
        ),
        # An aliased scalar subquery keeps its name for the query reading it.
        (
            "SELECT s.x FROM (SELECT (SELECT $acct) AS x) AS s",
            [True],
        ),
        # A set operation in a VALUES cell is not followed, so it is withheld.
        (
            "SELECT v.x FROM (VALUES "
            "((SELECT $acct UNION ALL SELECT $acct LIMIT 1))) AS v(x)",
            [True],
        ),
        (
            "SELECT v.x FROM (VALUES ((SELECT account_id FROM core.dim_accounts "
            "UNION ALL SELECT $acct LIMIT 1))) AS v(x)",
            [True],
        ),
        # Branches of small constants store nothing for typed text to hide behind.
        (
            "SELECT n || $acct AS x FROM (SELECT 1 AS n UNION ALL SELECT 2 AS n) AS t",
            [True],
        ),
        # A VALUES cell's scalar subquery is followed to its source.
        (
            "WITH t AS (SELECT 'private' AS x) "
            "SELECT v.x FROM (VALUES ((SELECT x FROM t))) AS v(x)",
            [True],
        ),
        # A test's answer joined to typed text still returns the text.
        ("SELECT ($acct IS NOT NULL) || $acct AS x", [True]),
        ("SELECT CASE WHEN $acct = 'a' THEN $acct END AS x", [True]),
        ("SELECT $acct + 0 AS x", [True]),
        # A VALUES list of small constants stores nothing either.
        ("SELECT v.n || $acct AS x FROM (VALUES (1), (2)) AS v(n)", [True]),
        # A subquery in a VALUES branch of a union, at the top and nested.
        (
            "WITH t AS (SELECT 'private' AS x) "
            "SELECT account_id AS x FROM core.dim_accounts "
            "UNION ALL VALUES ((SELECT x FROM t))",
            [True],
        ),
        (
            "WITH t AS (SELECT 'private' AS x) SELECT s.x FROM ("
            "SELECT account_id AS x FROM core.dim_accounts "
            "UNION ALL VALUES ((SELECT x FROM t))) AS s",
            [True],
        ),
        ("SELECT v.x || $acct AS x FROM (VALUES (1)) AS v(x)", [True]),
        # One row of constants is a row where the typed text stands alone.
        (
            "SELECT v.x || $acct AS x FROM (VALUES (1), "
            "((SELECT MAX(routing_number) FROM core.dim_accounts))) AS v(x)",
            [True],
        ),
        # A list written in the query, spread over rows.
        ("SELECT u.x FROM UNNEST(['private']) AS u(x)", [True]),
        ("SELECT u.x FROM UNNEST([$acct]) AS u(x)", [True]),
        (
            "SELECT u.x FROM UNNEST([$acct, "
            "(SELECT MAX(routing_number) FROM core.dim_accounts)]) AS u(x)",
            [True],
        ),
        (
            "SELECT FIRST($acct ORDER BY account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        ("SELECT t.x FROM LATERAL (VALUES ($acct)) AS t(x)", [True]),
        (
            "SELECT MODE() WITHIN GROUP (ORDER BY $acct) AS x FROM core.dim_accounts",
            [True],
        ),
        ("SELECT ARG_MAX($acct, account_id) AS x FROM core.dim_accounts", [True]),
        ("SELECT MIN_BY($acct, account_id) AS x FROM core.dim_accounts", [True]),
        ("SELECT NULLIF($acct, account_id) AS x FROM core.dim_accounts", [True]),
        ("SELECT TRANSLATE($acct, account_id, '') AS x FROM core.dim_accounts", [True]),
        (
            "SELECT OVERLAY($acct PLACING '' FROM LENGTH(account_id) * 0 + 8) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "WITH t AS (SELECT $acct AS p, account_id AS a FROM core.dim_accounts) "
            "SELECT FORMAT('{1}', a, p) AS x FROM t",
            [True],
        ),
        ("SELECT FORMAT('private', account_id) AS x FROM core.dim_accounts", [True]),
        # A field that prints none of its argument leaves the string alone.
        (
            "SELECT PRINTF('private%.0s', account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT FORMAT('private{:.0}', account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT ARRAY_INTERSECT([$acct, account_id], [$acct]) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT STRFTIME(CAST(amount AS DATE), 'private') AS x "
            "FROM core.fct_transactions",
            [True],
        ),
        (
            "SELECT JSON_KEYS(JSON_OBJECT('private', account_id)) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT STRFTIME(CAST(amount AS DATE), 'private%Z') AS x "
            "FROM core.fct_transactions",
            [True],
        ),
        (
            "SELECT MAP_KEYS(MAP(['private'], [account_id])) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        # A count beneath a constant does not make the constant an answer.
        (
            "SELECT FORMAT('{}', CASE WHEN COUNT(*) > 0 THEN 6789 END) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT FORMAT('{}', COUNT(*) * 0 + 123456789) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT FORMAT('private {0}', COUNT(*), MAX(account_id)) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        # Words beside the field are still typed text.
        ("SELECT FORMAT('private {}', COUNT(*)) AS n FROM core.dim_accounts", [True]),
        # Each function has its own field grammar.
        (
            "SELECT FORMAT('private 5% x', account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT PRINTF('private {x}', account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        # An argument that stores nothing leaves the format string on its own.
        (
            "SELECT FORMAT('private{0}', 1, account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT REGEXP_EXTRACT_ALL($acct, account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT FORMAT('{1}', account_id, t.p) AS x FROM core.dim_accounts "
            "CROSS JOIN (SELECT 'private' AS p) AS t",
            [True],
        ),
        (
            "SELECT STRING_SPLIT_REGEX('private', account_id) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT LIST_SELECT(['private'], [LENGTH(account_id) * 0 + 1]) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT STRING_SPLIT('private', account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT JSON_EXTRACT(JSON_OBJECT('a', 'private', 'b', account_id), '$.a') "
            "AS x FROM core.dim_accounts",
            [True],
        ),
        ("SELECT FORMAT('{1}', account_id, $acct) AS x FROM core.dim_accounts", [True]),
        (
            "SELECT PRINTF('%2$s', account_id, $acct) AS x FROM core.dim_accounts",
            [True],
        ),
        ("SELECT CONCAT_WS(account_id, $acct) AS x FROM core.dim_accounts", [True]),
        (
            "SELECT ARRAY_TO_STRING([$acct], account_id) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT CONCAT_WS($acct, (*COLUMNS('account_id|routing_number'))) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT CONCAT_WS(account_id, COALESCE(NULL, $acct)) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT CONCAT_WS($acct, *COLUMNS('account_id|routing_number')) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT LPAD($acct, CAST(LENGTH(account_id) AS INTEGER), '') AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT LIST_TRANSFORM([account_id], lambda ignored: $acct) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        ("SELECT REPLACE($acct, account_id, '') AS x FROM core.dim_accounts", [True]),
        (
            "SELECT REGEXP_REPLACE($acct, account_id, '') AS x FROM core.dim_accounts",
            [True],
        ),
        ("SELECT SPLIT_PART($acct, account_id, 1) AS x FROM core.dim_accounts", [True]),
        ("SELECT TRIM($acct, account_id) AS x FROM core.dim_accounts", [True]),
        (
            "SELECT SUBSTRING($acct, LENGTH(account_id) * 0 + 1) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        ("SELECT LEFT($acct, LENGTH(account_id)) AS x FROM core.dim_accounts", [True]),
        (
            "SELECT LEAD($acct, LENGTH(account_id)) OVER () AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT LAG($acct, LENGTH(account_id), $acct) OVER () AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT NTH_VALUE($acct, LENGTH(account_id)) OVER () AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        # A label an unpivot writes is typed text, even over a table.
        (
            "SELECT label FROM core.dim_accounts "
            "UNPIVOT (v FOR label IN (account_id AS 'private'))",
            [True],
        ),
        # One field picked out of a written struct can be the typed one.
        (
            "SELECT STRUCT_EXTRACT({'a': $acct, 'b': account_id}, 'a') AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        ("SELECT [$acct, account_id][1] AS x FROM core.dim_accounts", [True]),
        # A condition chooses a branch; it is not what the branch returns.
        (
            "SELECT CASE WHEN account_id IS NOT NULL THEN $acct ELSE $acct END AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT IF(account_id IS NOT NULL, $acct, $acct) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        # So a label a CASE picks is typed text too.
        (
            "SELECT CASE WHEN amount < 0 THEN 'debit' ELSE 'credit' END AS direction "
            "FROM core.fct_transactions",
            [True],
        ),
        # A list spread in the projection: one row can be the typed element.
        (
            "SELECT UNNEST([$acct, routing_number]) AS x FROM core.dim_accounts",
            [True],
        ),
        (
            "WITH t AS (SELECT $acct AS p, routing_number AS r "
            "FROM core.dim_accounts) SELECT UNNEST([p, r]) AS x FROM t",
            [True],
        ),
        # An empty list stores nothing for typed text to hide behind.
        (
            "SELECT concat((SELECT u.x FROM UNNEST([]) AS u(x)), $acct) AS x",
            [True],
        ),
        # Typed text beside a projection this cannot read is not cleared.
        (
            "SELECT COUNT(COLUMNS('account_id')) || $acct AS x FROM core.dim_accounts",
            [True],
        ),
        # A REPLACE inside COLUMNS supplies the value it returns.
        (
            "SELECT COLUMNS(* REPLACE ('private' AS account_id)) "
            "FROM core.dim_accounts",
            [True],
        ),
        # COLUMNS over a source that is not a table could match typed text.
        ("WITH t AS (SELECT $acct AS p) SELECT COLUMNS('p') FROM t", [True]),
        (
            "WITH t AS (SELECT $acct AS p) SELECT COUNT(COLUMNS('p')) || p AS x FROM t",
            [True],
        ),
        # A pivot over a derived table makes columns from nobody knows what.
        (
            "SELECT p.label FROM (SELECT 'private' AS v, 'label' AS k) AS s "
            "PIVOT (MAX(v) FOR k IN ('label')) AS p",
            [True],
        ),
        # A window or filter chooses rows; it is not what the function returns.
        (
            "SELECT MAX($acct) OVER (PARTITION BY account_id) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        (
            "SELECT MAX($acct) FILTER (WHERE account_id IS NOT NULL) AS x "
            "FROM core.dim_accounts",
            [True],
        ),
        # A parenthesised left operand is still the first branch.
        (
            "(SELECT account_id AS x FROM core.dim_accounts "
            "UNION ALL SELECT 'a') UNION ALL SELECT 'b'",
            [True],
        ),
        (
            "(SELECT 'a' AS a, account_id AS b FROM core.dim_accounts "
            "UNION ALL BY NAME SELECT account_id AS b, 'c' AS a "
            "FROM core.dim_accounts) UNION ALL BY NAME SELECT 'd' AS a",
            [True, False],
        ),
        # A whole number is one by value, however it is written.
        ("SELECT 123456789012.0 AS x", [True]),
        ("SELECT 1e12 AS x", [True]),
        # A count's result joined to typed text still returns the text.
        ("SELECT COUNT(*) OVER () || $acct AS x FROM core.dim_accounts", [True]),
        # Stored, counted, or computed: left alone.
        (
            "SELECT COUNT(*) OVER (PARTITION BY $acct) AS n FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT COUNT(*) FILTER (WHERE routing_number = $r) AS n "
            "FROM core.dim_accounts",
            [False],
        ),
        (
            "WITH t AS (SELECT COUNT(*) AS n, 1000 AS scale FROM core.dim_accounts) "
            "SELECT scale * n AS x FROM t",
            [False],
        ),
        ("SELECT 1000.5 AS rate", [False]),
        ("SELECT FORMAT('{}', COUNT(*)) AS n FROM core.dim_accounts", [False]),
        ("SELECT PRINTF('%d', COUNT(*)) AS n FROM core.dim_accounts", [False]),
        (
            "SELECT TRANSLATE($acct, 'a', routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT STRFTIME(CAST(amount AS DATE), '%Y-%m') AS x "
            "FROM core.fct_transactions",
            [False],
        ),
        (
            "SELECT FORMAT('{:.2f}', routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT PRINTF('%s / %s', account_id, routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT FORMAT('{} / {}', account_id, routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        ("SELECT account_id ->> 'a' AS x FROM core.dim_accounts", [False]),
        (
            "SELECT CONCAT_WS($acct, routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        ("SELECT LPAD(routing_number, 12, '0') AS x FROM core.dim_accounts", [False]),
        (
            "SELECT REPLACE($acct, 'a', routing_number) AS x FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT SPLIT_PART(routing_number, '-', 1) AS x FROM core.dim_accounts",
            [False],
        ),
        ("SELECT SUBSTRING(routing_number, 1, 4) AS x FROM core.dim_accounts", [False]),
        (
            "SELECT LAG(routing_number, 1, $acct) OVER () AS x FROM core.dim_accounts",
            [False],
        ),
        ("SELECT NULLIF(routing_number, $acct) AS x FROM core.dim_accounts", [False]),
        ("SELECT ARG_MAX(routing_number, $acct) AS x FROM core.dim_accounts", [False]),
        (
            "SELECT FIRST(routing_number ORDER BY $acct) AS x FROM core.dim_accounts",
            [False],
        ),
        ("WITH t AS (SELECT $acct AS x) SELECT x IS NOT NULL AS y FROM t", [False]),
        (
            "SELECT v.x IS NOT NULL AS y FROM (VALUES ($acct)) AS v(x)",
            [False],
        ),
        ("SELECT COLUMNS('account_id') FROM core.dim_accounts", [False]),
        ("SELECT UNNEST([routing_number]) AS x FROM core.dim_accounts", [False]),
        (
            "SELECT CASE WHEN $acct = 'x' THEN account_id END AS x "
            "FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT u.x FROM UNNEST(["
            "(SELECT MAX(routing_number) FROM core.dim_accounts)]) AS u(x)",
            [False],
        ),
        (
            "SELECT MAX(routing_number) OVER (PARTITION BY $acct) AS x "
            "FROM core.dim_accounts",
            [False],
        ),
        ("SELECT $acct IS NOT NULL AS has_account", [False]),
        (
            "SELECT COUNT(*) > CAST('1000' AS INTEGER) AS over FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT COUNT(*) >= 1000 AS reached_minimum FROM core.dim_accounts",
            [False],
        ),
        (
            "SELECT (SELECT account_id FROM core.dim_accounts "
            "UNION ALL SELECT routing_number FROM core.dim_accounts LIMIT 1) AS x",
            [False],
        ),
        (
            "SELECT (SELECT MAX(routing_number) FROM core.dim_accounts) AS x",
            [False],
        ),
        (
            "WITH t AS (SELECT routing_number AS x FROM core.dim_accounts) "
            "SELECT (SELECT MAX(x) FROM t) AS x",
            [False],
        ),
        ("SELECT 100.0 AS scale", [False]),
        (
            "SELECT account_id AS x FROM core.dim_accounts EXCEPT SELECT 'private'",
            [False],
        ),
        ("SELECT account_id FROM core.dim_accounts", [False]),
        ("SELECT COUNT(*) AS n FROM core.dim_accounts", [False]),
        ("SELECT amount * 2 AS x FROM core.fct_transactions", [False]),
        ("SELECT 100.0 * 2 AS x", [False]),
        ("SELECT 1 AS one", [False]),
        ("SELECT 123456789012 * 1 AS x", [False]),
        (
            "SELECT ROUND(100.0 * COUNT(*) / 3, 1) AS pct FROM core.dim_accounts",
            [False],
        ),
        ("SELECT DATE '2026-01-01' AS as_of", [False]),
        ("SELECT SUM(amount) AS x FROM core.fct_transactions", [False]),
        ("SELECT COUNT($acct) AS n FROM core.dim_accounts", [False]),
        ("SELECT MAX(amount) AS x FROM core.fct_transactions", [False]),
        ("SELECT v.x FROM (VALUES (1 + 2)) AS v(x)", [False]),
        (
            "SELECT (SELECT COUNT(*) FROM core.dim_accounts "
            "WHERE routing_number = $r) AS n",
            [False],
        ),
        (
            "SELECT v.x FROM (VALUES "
            "((SELECT MAX(routing_number) FROM core.dim_accounts))) AS v(x)",
            [False],
        ),
        # Typed text joined to a stored value is not typed-only.
        ("SELECT account_id || $acct AS x FROM core.dim_accounts", [False]),
        # A filter is not an output.
        (
            "SELECT account_id FROM core.dim_accounts WHERE routing_number = $r",
            [False],
        ),
        # Each position answers for itself.
        (
            "SELECT account_id, $acct AS echoed FROM core.dim_accounts",
            [False, True],
        ),
    ],
)
def test_typed_only_outputs(sql: str, expected: list[bool]) -> None:
    outputs = typed_only_outputs(parse_cached(sql), _SNAPSHOT)

    assert [typed for _, typed in outputs] == expected


def test_by_name_over_an_unnamed_projection_cannot_be_read() -> None:
    """DuckDB derives the name BY NAME aligns on, so no column can be cleared."""
    sql = (
        "SELECT account_id AS a FROM core.dim_accounts "
        "UNION ALL BY NAME SELECT CAST($acct AS VARCHAR)"
    )
    tree = parse_cached(sql)

    assert typed_only_outputs(tree, _SNAPSHOT, written=tree) == []


def test_a_chain_too_deep_to_follow_is_withheld() -> None:
    """Running out of depth is no evidence the value was stored."""
    sql = (
        "WITH t0 AS (SELECT $acct AS x), t1 AS (SELECT x FROM t0), t2 AS (SELECT x FROM t1), t3 AS (SELECT x FROM t2), t4 AS (SELECT x FROM t3), t5 AS (SELECT x FROM t4), t6 AS (SELECT x FROM t5), t7 AS (SELECT x FROM t6), t8 AS (SELECT x FROM t7), t9 AS (SELECT x FROM t8), t10 AS (SELECT x FROM t9), t11 AS (SELECT x FROM t10), t12 AS (SELECT x FROM t11), t13 AS (SELECT x FROM t12), t14 AS (SELECT x FROM t13), t15 AS (SELECT x FROM t14), t16 AS (SELECT x FROM t15), t17 AS (SELECT x FROM t16), t18 AS (SELECT x FROM t17), t19 AS (SELECT x FROM t18) "
        "SELECT x FROM t19"
    )

    assert typed_only_outputs(parse_cached(sql), _SNAPSHOT) == [("x", True)]


def test_by_name_over_a_star_is_read_by_its_expanded_names() -> None:
    """A star is named by expansion, unlike an expression the author left bare."""
    sql = (
        "SELECT * FROM core.dim_accounts "
        "UNION ALL BY NAME SELECT * FROM core.dim_accounts"
    )
    tree = parse_cached(sql)

    outputs = typed_only_outputs(expand_star(tree, _SNAPSHOT), _SNAPSHOT, written=tree)

    assert outputs == [("account_id", False), ("routing_number", False)]


@pytest.mark.parametrize(
    "sql",
    [
        # A positional union under BY NAME takes its names from its first branch.
        "(SELECT 'a' || 'b' UNION ALL SELECT account_id FROM core.dim_accounts) "
        "UNION ALL BY NAME SELECT account_id FROM core.dim_accounts",
        # A star over a derived table carries whatever names that table derives.
        "SELECT * FROM (SELECT 'a' || 'b') AS d "
        "UNION ALL BY NAME SELECT account_id FROM core.dim_accounts",
    ],
)
def test_by_name_over_names_it_cannot_predict_is_unreadable(sql: str) -> None:
    """An empty answer tells the caller to withhold every column."""
    tree = parse_cached(sql)

    assert typed_only_outputs(tree, _SNAPSHOT, written=tree) == []


def test_a_column_read_many_times_resolves_once() -> None:
    """Twelve levels of four reads each is 4**12 walks without the memo."""
    sql = (
        "WITH t0 AS (SELECT 'private' AS x), t1 AS (SELECT COALESCE(x, x, x, x) AS x FROM t0), t2 AS (SELECT COALESCE(x, x, x, x) AS x FROM t1), t3 AS (SELECT COALESCE(x, x, x, x) AS x FROM t2), t4 AS (SELECT COALESCE(x, x, x, x) AS x FROM t3), t5 AS (SELECT COALESCE(x, x, x, x) AS x FROM t4), t6 AS (SELECT COALESCE(x, x, x, x) AS x FROM t5), t7 AS (SELECT COALESCE(x, x, x, x) AS x FROM t6), t8 AS (SELECT COALESCE(x, x, x, x) AS x FROM t7), t9 AS (SELECT COALESCE(x, x, x, x) AS x FROM t8), t10 AS (SELECT COALESCE(x, x, x, x) AS x FROM t9), t11 AS (SELECT COALESCE(x, x, x, x) AS x FROM t10), t12 AS (SELECT COALESCE(x, x, x, x) AS x FROM t11) "
        "SELECT x FROM t12"
    )

    assert typed_only_outputs(parse_cached(sql), _SNAPSHOT) == [("x", True)]
