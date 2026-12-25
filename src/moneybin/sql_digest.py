"""A log-safe handle for one SQL statement."""

import hashlib


def sql_digest(sql: str) -> str:
    """A stable, non-reversible handle for one SQL statement, safe to log.

    DuckDB and sqlglot quote the statement they failed on — a binder error
    carries a whole ``LINE 1: SELECT ...`` echo — so interpolating one of their
    messages into a log record writes any inline literal it holds to a log file,
    which ``.claude/rules/security.md`` forbids. Nothing downstream removes it.

    Log this beside the exception's *type* instead. Two records about the same
    statement still correlate, which is what a reader of the log actually needs.
    """
    return hashlib.sha256(sql.encode()).hexdigest()[:12]
