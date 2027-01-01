"""Two rules for SQL written in Python, checked by reading every string literal.

1. Only a repository writes a protected ``app.*`` table (Invariant 10).
2. SQL takes table names from ``moneybin.tables``, never a typed-out name.

The scan reads strings, not data flow. When it cannot tell which table a write
targets, the write fails until someone reviews it and lists it in
``REVIEWED_WRITES``. Code written to dodge the scan is out of scope: do not grow
it into an analyser.
"""

from __future__ import annotations

import ast
import re
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import NamedTuple

import pytest

import moneybin.tables as tables_module

ROOT = Path(__file__).parents[3]
TABLES = {
    name: ref.full_name
    for name, ref in vars(tables_module).items()
    if isinstance(ref, tables_module.TableRef)
}
UNPROTECTED_APP_TABLES = {
    "app.audit_log",
    "app.metrics",
    "app.schema_migrations",
    "app.seed_source_priority",
    "app.versions",
}
# How many writes in each function have a target the scan cannot read. Before you
# add one, check that it can never be a protected app.* table.
REVIEWED_WRITES = {
    # Writes whatever its caller names; the scan checks that name at each call.
    ("src/moneybin/database.py", "ingest_dataframe"): 4,
    # Their tables come from fixed lists of raw.*, seeds.* or synthetic.* tables.
    ("src/moneybin/extractors/ofx/extractor.py", "load"): 1,
    ("src/moneybin/extractors/plaid/extractor.py", "_upsert"): 1,
    ("src/moneybin/extractors/simplefin/extractor.py", "_write"): 1,
    ("src/moneybin/seeds.py", "_drop_seed_placeholders"): 1,
    ("src/moneybin/services/import_service.py", "_import_pdf_transactions"): 1,
    ("src/moneybin/services/import_service.py", "revert_confirmed"): 1,
    ("src/moneybin/services/sync_service.py", "_purge_local"): 1,
    ("src/moneybin/synthetic/reset.py", "reset_synthetic_rows"): 1,
}
# Migrations keep the names of their day, SQLMesh SQL names its own models, and
# the schema catalog holds example queries for agents.
MAY_TYPE_NAMES = (
    "src/moneybin/sql/migrations/",
    "src/moneybin/sqlmesh/",
    "src/moneybin/services/schema_catalog.py",
)

UNREADABLE = "a table this scan cannot read"
_NAME = (
    r'(?:"?\bmoneybin"?\s*\.\s*)?"?\b(?:raw|prep|core|app|reports|meta|seeds|synthetic)"?'
    r'\s*\.\s*"?[a-z_][a-z0-9_]*"?'
)
# Each f-string `{...}` is rendered as \x00<index>\x00.
_TARGET = rf'(?:({_NAME})|"?\x00(\d+)\x00"?)(?!\w)'
# A name that is cut off (`"DELETE FROM " + table`) or half variable (`app.{table}`).
_CUT_OFF = r'(?:\Z|"?\bapp"?\s*\.\s*"?\x00)'
_WRITES = [
    re.compile(rf"{verb}(?:{_TARGET}{after}|{_CUT_OFF})", re.IGNORECASE)
    for verb, after in (
        (
            r"\b(?:INSERT\s+(?:OR\s+\w+\s+)?INTO|MERGE\s+INTO|DELETE\s+FROM"
            r"|TRUNCATE(?:\s+TABLE)?|CREATE\s+OR\s+REPLACE\s+TABLE"
            r"|(?:DROP|ALTER)\s+TABLE(?:\s+IF\s+EXISTS)?(?:\s+ONLY)?)\s+",
            "",
        ),
        # "update" is also an English word, so what follows must look like SQL.
        (r"\bUPDATE\s+", r"(?=\s+(?:AS\s+)?(?:\w+\s+)?SET\b|\s*\x00|\s*$)"),
        (r"\bCOPY\s+", r"(?:\s*\([^)]*\))?\s+FROM\b"),
    )
]
_MENTIONS = re.compile(
    r"\b(?:FROM|JOIN|INTO|UPDATE|TABLE|VIEW|EXISTS|COPY|DESCRIBE|SHOW|SUMMARIZE)\s+"
    + _TARGET,
    re.IGNORECASE,
)
_QUOTED_MENTIONS = re.compile(
    rf"\b(?:table_info|storage_info|query_table)\s*\(\s*'({_NAME})'", re.IGNORECASE
)
_SQL_START = re.compile(
    r"(?:\s|\(|\x00\d+\x00)*(?:SELECT|WITH|FROM|(?:\w+\s+)?JOIN|WHERE|AND|UNION|INSERT"
    r"|MERGE|UPDATE|DELETE|TRUNCATE|CREATE|DROP|ALTER|COPY|DESCRIBE|SHOW|EXPLAIN"
    r"|PRAGMA|SUMMARIZE|CALL)\b",
    re.IGNORECASE,
)
# Calls that write to the table named by an argument.
_TABLE_METHODS = {"ingest_dataframe", "insert_into", "append"}
_TABLE_ARGUMENTS = {"table", "table_name"}
_CONNECTION = re.compile(r"(?:conn|connection|db|database)(?:\(\))?$")
_COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.DOTALL)
_STRINGS = re.compile(r"'(?:[^']|'')*'|\$(\w*)\$.*?\$\1\$", re.DOTALL)


class _Finding(NamedTuple):
    line: int
    function: str
    table: str


class _Value(NamedTuple):
    """One table an expression may hold, and whether its name was typed out."""

    table: str
    typed: bool


def _clean(name: str) -> str:
    return re.sub(r'[\s"]', "", name).lower().removeprefix("moneybin.")


def _is_protected(table: str) -> bool:
    return table == UNREADABLE or (
        table.startswith("app.") and table not in UNPROTECTED_APP_TABLES
    )


class _Module:
    """One source file: its SQL-looking strings and what its names may hold."""

    def __init__(self, source: str) -> None:
        self.tree = ast.parse(source)
        # Every value a name is given anywhere in the file; None is "unknown".
        self.values: dict[str, list[ast.expr | None]] = {}
        self.imported: dict[str, str] = {}
        self.functions: list[tuple[int, int, str]] = []
        self.skipped: set[int] = set()
        for node in ast.walk(self.tree):
            self._record(node)

    def _record(self, node: ast.AST) -> None:
        if isinstance(node, ast.ImportFrom) and node.module == "moneybin.tables":
            for item in node.names:
                self.imported[item.asname or item.name] = item.name
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                self._bind(target, node.value)
        elif isinstance(node, (ast.AnnAssign, ast.NamedExpr)):
            self._bind(node.target, node.value)
        elif isinstance(node, (ast.For, ast.AsyncFor, ast.comprehension)):
            self._bind(node.target, None)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            self.functions.append((node.lineno, node.end_lineno or 0, node.name))
        elif isinstance(node, ast.arg):
            self.values.setdefault(node.arg, []).append(None)
        elif isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant):
            self.skipped.add(id(node.value))  # a docstring
        elif isinstance(node, ast.JoinedStr):
            self.skipped.update(id(part) for part in node.values)

    def _bind(self, target: ast.expr, value: ast.expr | None) -> None:
        if isinstance(target, ast.Name):
            self.values.setdefault(target.id, []).append(value)
        elif isinstance(target, (ast.Tuple, ast.List)):
            for item in target.elts:
                self._bind(item, None)

    def function_at(self, line: int) -> str:
        around = [f for f in self.functions if f[0] <= line <= f[1]]
        return max(around)[2] if around else "<module>"

    def tables(self, node: ast.expr | None, depth: int = 0) -> set[_Value]:
        """Every table the expression may name."""
        if isinstance(node, ast.IfExp):
            return self.tables(node.body, depth) | self.tables(node.orelse, depth)
        if isinstance(node, ast.NamedExpr):
            return self.tables(node.value, depth)
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return {_Value(_clean(node.value), typed=True)}
        if isinstance(node, ast.JoinedStr) and len(node.values) == 1:
            [part] = node.values
            if isinstance(part, ast.FormattedValue):
                return self.tables(part.value, depth)
        if isinstance(node, ast.Attribute):
            if node.attr == "full_name":
                return self.tables(node.value, depth)
            if node.attr in TABLES:
                return {_Value(TABLES[node.attr], typed=False)}
        if isinstance(node, ast.Name) and depth < 5:
            found: set[_Value] = set()
            for value in self.values.get(node.id, []):
                found |= self.tables(value, depth + 1)
            if self.imported.get(node.id) in TABLES:
                found.add(_Value(TABLES[self.imported[node.id]], typed=False))
            if found:
                return found
        return {_Value(UNREADABLE, typed=False)}

    def _render(self, node: ast.expr, holes: list[ast.expr]) -> str:
        if isinstance(node, ast.JoinedStr):
            return "".join(self._render(part, holes) for part in node.values)
        if isinstance(node, ast.FormattedValue):
            holes.append(node.value)
            return f"\x00{len(holes) - 1}\x00"
        value = node.value if isinstance(node, ast.Constant) else None
        return value if isinstance(value, str) else ""

    def _found(
        self, node: ast.expr, pattern: re.Pattern[str], text: str, holes: list[ast.expr]
    ) -> Iterator[tuple[int, _Value]]:
        for match in pattern.finditer(text):
            if match[1] is not None:
                yield node.lineno, _Value(_clean(match[1]), typed=True)
            elif match.lastindex == 2:
                for value in self.tables(holes[int(match[2])]):
                    yield node.lineno, value
            else:
                yield node.lineno, _Value(UNREADABLE, typed=False)

    def scan(self) -> tuple[list[_Finding], list[_Finding]]:
        """Protected writes, and SQL that types out a table name."""
        writes: set[tuple[int, _Value]] = set()
        mentions: set[tuple[int, _Value]] = set()
        for node in ast.walk(self.tree):
            if isinstance(node, (ast.Constant, ast.JoinedStr)):
                if id(node) in self.skipped:
                    continue
                holes: list[ast.expr] = []
                sql = _COMMENTS.sub(" ", self._render(node, holes))
                bare = _STRINGS.sub("''", sql)
                for pattern in _WRITES:
                    writes.update(self._found(node, pattern, bare, holes))
                if _SQL_START.match(sql):
                    mentions.update(self._found(node, _MENTIONS, bare, holes))
                    mentions.update(self._found(node, _QUOTED_MENTIONS, sql, holes))
            elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                method = node.func.attr
                named = [k.value for k in node.keywords if k.arg in _TABLE_ARGUMENTS]
                if method not in _TABLE_METHODS or not (node.args or named):
                    continue
                # Lists have append() too; only a connection's writes a table.
                if method == "append" and not _CONNECTION.search(
                    ast.unparse(node.func.value)
                ):
                    continue
                for value in self.tables((node.args or named)[0]):
                    writes.add((node.lineno, value))
                    mentions.add((node.lineno, value))
        return (
            self._findings(writes, lambda value: _is_protected(value.table)),
            self._findings(
                mentions,
                lambda value: value.typed and bool(re.fullmatch(_NAME, value.table)),
            ),
        )

    def _findings(
        self, found: set[tuple[int, _Value]], keep: Callable[[_Value], bool]
    ) -> list[_Finding]:
        return sorted({
            _Finding(line, self.function_at(line), value.table)
            for line, value in found
            if keep(value)
        })


def _may_write(path: str) -> bool:
    """Repositories, the audit service and migrations write protected tables."""
    return bool(
        re.fullmatch(
            r"src/moneybin/(repositories/(base|\w+_repo)|services/audit_service"
            r"|sql/migrations/V\w+)\.py",
            path,
        )
    )


@pytest.fixture(scope="module")
def scanned() -> dict[str, tuple[list[_Finding], list[_Finding]]]:
    """Findings for every Python file MoneyBin runs."""
    paths = [
        path
        for folder in ("src/moneybin", "scripts")
        for path in ROOT.glob(f"{folder}/**/*.py")
    ]
    assert len(paths) > 300, "the scan is not finding the source tree"
    return {
        path.relative_to(ROOT).as_posix(): _Module(path.read_text("utf-8")).scan()
        for path in paths
    }


def test_only_repositories_write_protected_app_tables(
    scanned: dict[str, tuple[list[_Finding], list[_Finding]]],
) -> None:
    writes = [
        (path, finding)
        for path, (found, _) in scanned.items()
        if not _may_write(path)
        for finding in found
    ]
    unreadable = Counter(
        (path, finding.function)
        for path, finding in writes
        if finding.table == UNREADABLE
    )
    problems = [
        f"{path}:{finding.line} {finding.function}() writes {finding.table}"
        for path, finding in writes
        if finding.table != UNREADABLE
        or unreadable[path, finding.function]
        > REVIEWED_WRITES.get((path, finding.function), 0)
    ]
    assert not problems, (
        "Only a repository may write a protected app.* table, so that the change "
        "can be undone (docs/specs/app-integrity-invariant.md):\n" + "\n".join(problems)
    )
    assert unreadable == REVIEWED_WRITES, "REVIEWED_WRITES lists writes that are gone"


def test_sql_takes_table_names_from_moneybin_tables(
    scanned: dict[str, tuple[list[_Finding], list[_Finding]]],
) -> None:
    problems = [
        f"{path}:{finding.line} {finding.function}() names {finding.table}"
        for path, (_, found) in scanned.items()
        if not path.startswith(MAY_TYPE_NAMES)
        for finding in found
    ]
    assert not problems, "Use the constant from moneybin.tables:\n" + "\n".join(
        problems
    )


_IMPORTS = "from moneybin.tables import DIM_ACCOUNTS, USER_CATEGORIES\n"


def _scan(code: str) -> tuple[set[str], set[str]]:
    writes, names = _Module(_IMPORTS + code).scan()
    return {found.table for found in writes}, {found.table for found in names}


@pytest.mark.parametrize(
    "code",
    [
        *(
            f'db.execute(f"{sql}")'.replace("T", "{USER_CATEGORIES.full_name}", 1)
            for sql in (
                "insert into T VALUES (1)",
                "insert or ignore into T VALUES (1)",
                "merge into T USING x ON TRUE",
                "update T SET active = FALSE",
                "delete from T",
                "truncate T",
                "copy T FROM 'x.csv'",
                "create or replace table T AS SELECT 1",
                "drop table if exists T",
                "alter table T DROP active",
            )
        ),
        """db.sql('DELETE FROM "app"."user_categories"')""",
        "db.execute(\"SELECT 'x'; DELETE FROM moneybin.app.user_categories\")",
        "db.ingest_dataframe(USER_CATEGORIES.full_name, frame)",
        "db.conn.append(table_name=USER_CATEGORIES.full_name, df=frame)",
        'name = USER_CATEGORIES\ndb.execute(f"DELETE FROM {name.full_name}")',
        "t = USER_CATEGORIES if x else DIM_ACCOUNTS\n"
        'db.execute(f"DELETE FROM {t.full_name}")',
        "from moneybin import tables as t\n"
        'db.execute(f"DELETE FROM {t.USER_CATEGORIES.full_name}")',
        'SQL = "DELETE FROM app.user_categories"\ndef f(db):\n    db.execute(SQL)',
    ],
)
def test_finds_a_protected_write(code: str) -> None:
    assert "app.user_categories" in _scan(code)[0]


@pytest.mark.parametrize(
    "code",
    [
        'def f(db, table):\n    db.execute(f"DELETE FROM {table}")',
        'for t in [USER_CATEGORIES]:\n    db.execute(f"DELETE FROM {t.full_name}")',
        '[db.execute(f"DROP TABLE {t.full_name}") for t in [USER_CATEGORIES]]',
        'db.execute("DELETE FROM " + USER_CATEGORIES.full_name)',
        'db.execute(f"DELETE FROM app.{name}")',
        'db.execute(f"UPDATE {self.table} SET x = 1")',
    ],
)
def test_a_write_it_cannot_read_needs_review(code: str) -> None:
    assert _scan(code)[0] == {UNREADABLE}


@pytest.mark.parametrize(
    "code",
    [
        'db.execute(f"SELECT * FROM {USER_CATEGORIES.full_name}")',
        "db.execute(f\"COPY {USER_CATEGORIES.full_name} TO 'x.csv'\")",
        'db.execute(f"DELETE FROM {DIM_ACCOUNTS.full_name}")',
        'db.execute("DELETE FROM app.metrics")',
        "db.execute(\"SELECT 'DELETE FROM app.user_categories'\")",
        'db.execute("-- DELETE FROM app.user_categories\\nSELECT 1")',
        'def f():\n    """DELETE FROM app.user_categories"""',
        'raise ValueError(f"could not apply the update {name}. Try again.")',
        "changed.append(USER_CATEGORIES)",
    ],
)
def test_allows_what_is_not_a_protected_write(code: str) -> None:
    assert _scan(code)[0] == set()


@pytest.mark.parametrize(
    "code",
    [
        'db.execute("SELECT * FROM core.dim_accounts")',
        'db.execute(f"SELECT 1 FROM {x} JOIN core.dim_accounts USING (id)")',
        "db.execute(\"PRAGMA table_info('core.dim_accounts')\")",
        'T = "core.dim_accounts"\ndb.execute(f"SELECT * FROM {T}")',
        'db.ingest_dataframe("core.dim_accounts", frame)',
    ],
)
def test_finds_a_typed_out_table_name(code: str) -> None:
    assert _scan(code)[1] == {"core.dim_accounts"}


@pytest.mark.parametrize(
    "code",
    [
        'db.execute(f"SELECT * FROM {DIM_ACCOUNTS.full_name}")',
        "db.execute(\"SELECT 'from core.dim_accounts'\")",
        'message = "This id is absent from core.dim_accounts"',
    ],
)
def test_allows_other_mentions_of_a_table(code: str) -> None:
    assert _scan(code)[1] == set()


@pytest.mark.parametrize(
    ("path", "allowed"),
    [
        ("src/moneybin/repositories/budgets_repo.py", True),
        ("src/moneybin/repositories/base.py", True),
        ("src/moneybin/services/audit_service.py", True),
        ("src/moneybin/sql/migrations/V082__baseline.py", True),
        ("src/moneybin/migrations.py", False),
        ("src/moneybin/services/repositories/budgets_repo.py", False),
        ("src/moneybin/extractors/audit_service.py", False),
    ],
)
def test_only_these_files_may_write_protected_tables(path: str, allowed: bool) -> None:
    assert _may_write(path) is allowed
