"""Every log call that attaches a traceback is classified as unable to quote rows.

A traceback carries ``str(exc)``, and engine errors quote the offending values.
"""

import ast
from collections import Counter
from pathlib import Path

_SRC = Path(__file__).resolve().parents[3] / "src" / "moneybin"

_Site = tuple[str, str]  # (file relative to src/moneybin, enclosing qualname)

# site -> (number of traceback-logging calls, why the error cannot quote row data)
_ALLOWED: dict[_Site, tuple[int, str]] = {
    ("cli/commands/db.py", "db_unlock"): (1, "Keychain key removal."),
    ("cli/commands/stats.py", "_label"): (1, "Parses metric label JSON."),
    ("cli/commands/stats.py", "stats_command"): (1, "Reads app.metrics only."),
    ("connectors/gsheet/oauth_client.py", "GoogleOAuthClient.authorize"): (
        1,
        "Network: OAuth flow, before any sheet is read.",
    ),
    (
        "connectors/gsheet/oauth_client.py",
        "GoogleOAuthClient._refresh_access_token",
    ): (1, "Network: OAuth token refresh."),
    ("connectors/gsheet/pull_service.py", "GSheetPullService.pull_connection"): (
        4,
        "Network: sheet fetch; no cell is parsed inside the guarded call.",
    ),
    ("connectors/gsheet/sheets_api.py", "_map_error"): (
        3,
        # Unverified: a rejected values write may echo a cell in the response body.
        "Network: Google API and transport errors, logged at debug.",
    ),
    ("database.py", "Database.migrate_sqlmesh_state"): (1, "SQLMesh state migration."),
    ("database.py", "sqlmesh_context"): (1, "Column comment DDL."),
    ("extractors/tabular/format_detector.py", "_read_sample_lines"): (
        1,
        "Filesystem: decoding replaces bad bytes, so errors carry no content.",
    ),
    ("extractors/tabular/formats.py", "load_builtin_formats"): (
        1,
        "Filesystem: format YAML shipped with the package.",
    ),
    ("extractors/tabular/formats.py", "load_formats_from_db"): (
        1,
        "Format bookkeeping: column-layout definitions.",
    ),
    ("mcp/first_run.py", "FirstRunSetupMiddleware.on_call_tool"): (
        1,
        "Profile bootstrap: database DDL, keychain and filesystem.",
    ),
    ("mcp/middleware.py", "_accepted_params"): (1, "Tool schema lookup."),
    ("metrics/persistence.py", "flush_to_duckdb"): (1, "Metrics persistence."),
    ("metrics/persistence.py", "load_from_duckdb"): (1, "Metrics persistence."),
    ("observability.py", "flush_metrics"): (1, "Metrics persistence."),
    ("services/import_service.py", "ImportService._persist_replayed_sign_override"): (
        1,
        "Format bookkeeping: recipe version bump.",
    ),
    ("services/import_service.py", "ImportService._persist_self_healed_recipe"): (
        1,
        "Format bookkeeping: recipe version bump.",
    ),
    ("services/import_service.py", "ImportService._import_pdf_transactions"): (
        4,
        "Import bookkeeping: import_log and format recipe writes.",
    ),
    ("services/import_service.py", "ImportService.revert_confirmed"): (
        1,
        "Database DDL: drops a raw view.",
    ),
    ("services/transform_service.py", "TransformService.status"): (1, "SQLMesh state."),
    ("services/transform_service.py", "TransformService._oldest_model_execution_at"): (
        1,
        "SQLMesh state: model execution timestamps only.",
    ),
    ("utils/db_processes.py", "find_blocking_processes"): (1, "Runs lsof."),
}


def _attaches_traceback(call: ast.Call) -> bool:
    for keyword in call.keywords:
        if keyword.arg == "exc_info":
            value = keyword.value
            return not (isinstance(value, ast.Constant) and not value.value)
    func = call.func
    if not (isinstance(func, ast.Attribute) and func.attr == "exception"):
        return False
    receiver = func.value.func if isinstance(func.value, ast.Call) else func.value
    return "log" in ast.unparse(receiver).lower()


def _collect(node: ast.AST, file: str, scope: str, found: Counter[_Site]) -> None:
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        scope = f"{scope}.{node.name}" if scope else node.name
    elif isinstance(node, ast.Call) and _attaches_traceback(node):
        found[file, scope or "<module>"] += 1
    for child in ast.iter_child_nodes(node):
        _collect(child, file, scope, found)


def _traceback_sites() -> Counter[_Site]:
    found: Counter[_Site] = Counter()
    for path in sorted(_SRC.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        _collect(tree, path.relative_to(_SRC).as_posix(), "", found)
    return found


def test_every_traceback_log_site_is_classified() -> None:
    found = dict(_traceback_sites())
    allowed = {site: count for site, (count, _) in _ALLOWED.items()}

    assert found == allowed, (
        "Traceback-logging sites differ from the allowlist. A traceback includes "
        "the exception message, which can quote row data. If the guarded code can "
        "read financial rows, log the exception type and origin instead; otherwise "
        "update _ALLOWED with the reason. See "
        "docs/specs/privacy-data-protection.md, 'PII Sanitization in Logs and "
        "Errors'.\n"
        f"Unclassified: { {s: n for s, n in found.items() if allowed.get(s) != n} }\n"
        f"Stale: { {s: n for s, n in allowed.items() if found.get(s) != n} }"
    )
