"""Registry <-> DuckDB catalog completeness checks.

These tests are the forcing function: a column added to ``core.*`` or
``app.*`` without a ``CLASSIFICATION`` entry fails CI here, not in a
privacy incident.
"""

from __future__ import annotations

import pytest

from moneybin.database import Database
from moneybin.privacy.redaction import MaskStrength, mask_strength
from moneybin.privacy.sql_lineage import reports_class_map
from moneybin.privacy.taxonomy import CLASSIFICATION, DataClass


def _live_columns(db: Database) -> set[tuple[str, str, str]]:
    rows = db.execute(
        """
        SELECT schema_name, table_name, column_name
        FROM duckdb_columns()
        WHERE schema_name IN ('core', 'app')
        """
    ).fetchall()
    return {(str(s), str(t), str(c)) for s, t, c in rows}


def _live_json_columns(db: Database) -> set[tuple[str, str, str]]:
    rows = db.execute(
        """
        SELECT schema_name, table_name, column_name
        FROM duckdb_columns()
        WHERE schema_name IN ('core', 'app') AND data_type = 'JSON'
        """
    ).fetchall()
    return {(str(s), str(t), str(c)) for s, t, c in rows}


def _registered_columns() -> set[tuple[str, str, str]]:
    out: set[tuple[str, str, str]] = set()
    for (schema, table), cols in CLASSIFICATION.items():
        for col in cols:
            out.add((schema, table, col))
    return out


def test_every_live_column_is_classified(populated_db: Database) -> None:
    missing = _live_columns(populated_db) - _registered_columns()
    if missing:
        pretty = "\n".join(
            f"  {schema}.{table}.{col}" for schema, table, col in sorted(missing)
        )
        pytest.fail(
            "Columns in core.* / app.* without a CLASSIFICATION entry:\n"
            f"{pretty}\n"
            "Add each column to src/moneybin/privacy/taxonomy.py "
            "CLASSIFICATION dict with the appropriate DataClass."
        )


def test_no_stale_registry_entries(populated_db: Database) -> None:
    stale = _registered_columns() - _live_columns(populated_db)
    if stale:
        pretty = "\n".join(
            f"  {schema}.{table}.{col}" for schema, table, col in sorted(stale)
        )
        pytest.fail(
            "CLASSIFICATION entries that no longer exist in the live "
            f"schema:\n{pretty}\n"
            "Remove each from src/moneybin/privacy/taxonomy.py."
        )


def test_unresolved_is_never_declared_as_a_column_class() -> None:
    """``UNRESOLVED`` is the ABSENCE of a classification — never a declaration.

    Writing it into ``CLASSIFICATION`` or a ``@report(classes=…)`` map would
    make a column that nobody classified look classified, and both completeness
    checks — the two above, and the reports-side derivation verification —
    would then pass over the very gap they exist to surface. The class's
    docstring in ``taxonomy.py`` asserts this; this test is what makes the
    assertion true rather than aspirational.
    """
    declared = [
        f"{schema}.{table}.{col}"
        for (schema, table), cols in CLASSIFICATION.items()
        for col, dc in cols.items()
        if dc is DataClass.UNRESOLVED
    ]
    declared += [
        f"{schema}.{table}.{col}"
        for (schema, table), cols in reports_class_map().items()
        for col, dc in cols.items()
        if dc is DataClass.UNRESOLVED
    ]
    assert not declared, (
        "DataClass.UNRESOLVED declared as a column class:\n"
        + "\n".join(f"  {d}" for d in sorted(declared))
        + "\nIt is the fail-closed marker for columns lineage could not "
        "resolve. Classify these columns properly instead."
    )


def test_no_json_column_takes_a_partial_mask(populated_db: Database) -> None:
    """Regression guard: a JSON column must never take a PARTIAL-masking class.

    A JSON column reaches the redaction transform as ``str`` (DuckDB casts
    it), so a PARTIAL mask keeps the tail of the *serialized text* — whichever
    key happens to sort last, not any value inside it. See issue #451.
    """
    offenders = [
        f"{schema}.{table}.{col} -> {dc.value}"
        for schema, table, col in sorted(_live_json_columns(populated_db))
        for dc in [CLASSIFICATION.get((schema, table), {}).get(col)]
        if dc is not None and mask_strength(dc) is MaskStrength.PARTIAL
    ]
    assert not offenders, (
        "JSON columns classified with a PARTIAL-masking DataClass — this "
        "publishes the tail of the serialized JSON text, not a real value's "
        "tail:\n"
        + "\n".join(f"  {o}" for o in offenders)
        + "\nUse a WHOLE-masking class instead (see DataClass.COMPOSITE_IDENTIFIER)."
    )


# VARCHAR columns that hold serialized JSON, so the catalog type misses them.
_JSON_IN_VARCHAR = {("app", "merchant_link_decisions", "match_signals")}

# JSON columns readable through sql_query. Each reason names the writer and what
# it stores, at its most sensitive. A writer that starts storing an account key
# or raw source text needs a whole-masking class, not a reworded reason.
_REVIEWED_READABLE_JSON = {
    ("app", "audit_log", "context_json"): (
        "Audited repos and services. exports/service.py: destination id, name and "
        "kind, format, redaction mode, report id, artifact file names, sheets "
        "identity, row counts, checksums. import_service.py: PDF disclosure "
        "decision reason, confidence, file hash, consent metadata. "
        "auto_rule_service.py: static reason, count, sample transaction ids. "
        "investment_matching_service.py: membership, decision and resolution ids. "
        "account_service.py: boolean marker. user_reports_service.py: "
        "confirmation channel. categorization/conflicts.py, "
        "rule_conflicts_repo.py, pdf_formats_repo.py: change reason."
    ),
    ("app", "gsheet_connections", "skip_trailing_patterns"): (
        "connectors/gsheet/adapters/transactions.py passes an empty list; the "
        "column holds regexes for trailing junk rows."
    ),
    ("app", "match_decisions", "match_signals"): (
        "matching/engine.py: date distance, similarity and keyword scores, and "
        "whether descriptions agree."
    ),
    ("app", "merchant_link_decisions", "match_signals"): (
        "services/merchant_resolver.py: match reason and the provider's merchant name."
    ),
    ("app", "metrics", "labels"): (
        "metrics/persistence.py flush_to_duckdb: Prometheus label sets holding "
        "enum values, model, tool and format names, record ids, and PDF aliases derived "
        "from file names. File names may appear under privacy-data-protection.md "
        "'What CAN appear'."
    ),
    ("app", "security_link_decisions", "match_signals"): (
        "services/security_resolver.py: signal name and provider security name. "
        "services/price_service.py: review reason and catalog exchange."
    ),
    ("app", "tabular_formats", "skip_trailing_patterns"): (
        "services/import_service.py saves detected formats without them; the "
        "column holds regexes for trailing junk rows."
    ),
    ("app", "user_reports", "class_downgrades"): (
        "services/user_reports_service.py: from and to class names per output "
        "column, plus the reason the user typed."
    ),
    ("app", "user_reports", "classes"): (
        "services/user_reports_service.py: output column name to class name."
    ),
    ("app", "user_reports", "params"): (
        "reports/_framework/dynamic.py stored_params: parameter name, type token, "
        "class, author-written help, and default. derive.py "
        "_refuse_sensitive_defaults refuses a default unless its class may be "
        "published verbatim."
    ),
    ("app", "user_reports", "semantics"): (
        "services/user_reports_service.py _stored_semantics: fixed unknown tokens."
    ),
    ("app", "utc_upgrade_provenance", "rules"): (
        "repositories/utc_upgrade_provenance_repo.py initialize_fresh: always an "
        "empty list."
    ),
}


def test_every_json_column_is_masked_whole_or_reviewed(populated_db: Database) -> None:
    """``sql_query`` sees JSON as text, so a readable class returns all of it."""
    live = _live_json_columns(populated_db) | (
        _JSON_IN_VARCHAR & _live_columns(populated_db)
    )
    # test_every_live_column_is_classified reports an unclassified column.
    readable = {
        (schema, table, col)
        for schema, table, col in live
        for dc in [CLASSIFICATION.get((schema, table), {}).get(col)]
        if dc is not None and mask_strength(dc) is not MaskStrength.WHOLE
    }
    reviewed = set(_REVIEWED_READABLE_JSON)
    unreviewed = sorted(".".join(c) for c in readable - reviewed)
    stale = sorted(".".join(c) for c in reviewed - readable)
    assert not unreviewed, (
        f"Readable JSON columns with no reviewed reason: {unreviewed}. Use "
        "DataClass.COMPOSITE_IDENTIFIER, or trace every writer and add the "
        "column to _REVIEWED_READABLE_JSON with what they store."
    )
    assert not stale, (
        f"Reviewed JSON columns that are gone or now masked: {stale}. "
        "Remove each from _REVIEWED_READABLE_JSON."
    )
