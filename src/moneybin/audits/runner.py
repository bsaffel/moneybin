"""Execute SQLMesh standalone audits — the one place an audit's SQL is run.

Every data-quality check on a `core.*` relation is defined once, in
`src/moneybin/sqlmesh/audits/*.sql`. This module reads those files and executes
their queries so each consumer reports the same verdict: `DoctorService` folds
the outcomes into its report, and the scenario runner asserts on them from
`assert_transform_audit`.

Standalone audits are non-blocking in SQLMesh (a violation routes to
`console.log_warning`), so nothing fails a transform on their account — the
outcome has to be read deliberately, which is what this module exists for.

The files are read here rather than through a SQLMesh Context because loading
the project takes seconds and needs a write connection, while each query is
plain DuckDB SQL. The reader accepts only that plain form and raises
:class:`AuditDefinitionError` for anything SQLMesh would have to render.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Collection
from dataclasses import dataclass, field

import duckdb

from moneybin.database import SQLMESH_ROOT, Database
from moneybin.errors import exception_origin

logger = logging.getLogger(__name__)

_AUDITS_DIR = SQLMESH_ROOT / "audits"
_DEFINITION = re.compile(
    r"\s*AUDIT\s*\((?P<header>[^()]*)\)\s*;(?P<query>.*)", re.IGNORECASE | re.DOTALL
)
_COMMENT = re.compile(r"/\*.*?\*/|--[^\n]*", re.DOTALL)
_SELECT = re.compile(r"\s*(SELECT|WITH)\b", re.IGNORECASE)
#: A second statement, or a macro or template only SQLMesh can expand.
_NEEDS_SQLMESH = (";", "@", "{{", "{%", "{#")


class AuditDefinitionError(RuntimeError):
    """An audit file this module cannot run as plain SQL."""


@dataclass(frozen=True, slots=True)
class AuditOutcome:
    """One standalone audit's verdict against the live database.

    ``violation_ids`` holds column 0 of the audit's result set — every audit
    projects the offending entity's ID there, by convention.
    """

    name: str
    violation_ids: list[str] = field(default_factory=list)
    error: str | None = None
    #: The audit reads a table or view that is not built yet; ``error`` names it.
    missing_relation: bool = False

    @property
    def passed(self) -> bool:
        """True when the audit ran and found nothing."""
        return self.error is None and not self.violation_ids


def _parse_audit(filename: str, text: str) -> tuple[str, str]:
    """Return one audit file's ``(name, query)``, or refuse the file."""
    definition = _DEFINITION.fullmatch(text)
    if definition is None:
        raise AuditDefinitionError(f"{filename}: no AUDIT (...) header found")
    header: dict[str, str] = {}
    for entry in definition["header"].split(","):
        key, _, value = entry.strip().partition(" ")
        if key:
            header[key.lower()] = value.strip()
    if header.get("standalone", "").upper() != "TRUE":
        raise AuditDefinitionError(f"{filename}: audit must declare standalone TRUE")
    if header.keys() != {"name", "standalone"} or not header["name"]:
        raise AuditDefinitionError(
            f"{filename}: audit must declare exactly name and standalone"
        )
    query = definition["query"].strip().removesuffix(";")
    code = _COMMENT.sub(" ", query)
    if not _SELECT.match(code) or any(mark in code for mark in _NEEDS_SQLMESH):
        raise AuditDefinitionError(
            f"{filename}: audit must be one plain SELECT with no macros"
        )
    return header["name"], query


def load_audit_queries() -> dict[str, str]:
    """Read every audit file and return its query by audit name.

    Raises :class:`AuditDefinitionError` for a file that is not a plain
    standalone audit, or a name declared twice. SQLMesh drops a file without
    ``standalone TRUE`` in silence, so the check would never run.
    """
    queries: dict[str, str] = {}
    for path in sorted(_AUDITS_DIR.rglob("*.sql")):
        name, query = _parse_audit(path.name, path.read_text(encoding="utf-8"))
        if name in queries:
            raise AuditDefinitionError(f"{path.name}: duplicate audit name {name!r}")
        queries[name] = query
    if not queries:
        raise AuditDefinitionError("no audit files found")
    return queries


def run_standalone_audits(
    db: Database, *, names: Collection[str] | None = None
) -> list[AuditOutcome]:
    """Run every standalone audit, or just the ones ``names`` lists.

    Reads only, so a read-only connection is enough. Raises
    :class:`AuditDefinitionError` when any audit file cannot be run as plain
    SQL, and ``KeyError`` when ``names`` asks for an audit no file declares —
    either must fail loudly rather than report a clean run.
    """
    queries = load_audit_queries()
    if names is not None:
        missing = sorted(set(names) - queries.keys())
        if missing:
            raise KeyError(f"unknown standalone audit(s): {missing}")
        queries = {name: queries[name] for name in sorted(set(names))}
    outcomes: list[AuditOutcome] = []
    for name, query in queries.items():
        try:
            rows = db.execute(query).fetchall()  # from trusted packaged audit files
        except (
            Exception
        ) as e:  # per-audit isolation; one broken audit must not hide the rest
            missing_relation = isinstance(e, duckdb.CatalogException)
            # A table not built yet is a normal first run, and the outcome says so.
            logger.log(
                logging.DEBUG if missing_relation else logging.WARNING,
                f"Transform audit {name!r} failed to run: {type(e).__name__} at "
                f"{exception_origin(e.__cause__ or e)}",
            )
            outcomes.append(
                AuditOutcome(
                    name=name,
                    error=f"audit failed: {e}",
                    missing_relation=missing_relation,
                )
            )
            continue
        outcomes.append(
            AuditOutcome(name=name, violation_ids=[str(r[0]) for r in rows])
        )
    return outcomes
