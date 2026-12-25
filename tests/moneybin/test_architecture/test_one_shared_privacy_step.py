"""The ``@mcp_tool`` decorator is the one place an MCP payload is masked.

A tool that masks or classifies its own payload is a second copy of a
security-relevant step, free to drift from the first. These scans fail when one
reappears, or when a tool starts naming its own data classes instead of letting
the decorator read them off the payload. The behaviour itself is proved in
`tests/moneybin/test_mcp/test_decorator_dynamic.py`.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
SCANNED_ROOTS = (
    REPO_ROOT / "src" / "moneybin" / "mcp",
    REPO_ROOT / "src" / "moneybin" / "cli",
)

# A surface module calling one of these is repeating a step the decorator owns.
GUARDED_CALLS = frozenset({
    "extract_data_classes",
    "derive_tier",
    "redact_typed",
})

# Each exemption is a call the decorator cannot make, with the reason it stays.
EXEMPT: dict[tuple[str, str], str] = {
    ("mcp/decorator.py", "derive_tier"): (
        "Folds a `discloses=` floor into a static tool's tier at registration."
    ),
    ("mcp/decorator.py", "redact_typed"): "This is the shared step.",
    ("mcp/tools/import_tools.py", "redact_typed"): (
        "Masks the preview stored in `import_previews`, which is persisted "
        "rather than returned."
    ),
    ("mcp/tools/reviews.py", "redact_typed"): (
        "Masks evidence shown in a confirmation prompt, which is not a payload."
    ),
    ("cli/commands/system/__init__.py", "redact_typed"): (
        "Keeps `system status --output json` equal to the MCP payload; the CLI "
        "has no decorator."
    ),
}

# Tools whose payload type cannot say what one call returned. Everything else is
# classified by the decorator.
NAMES_ITS_OWN_CLASSES: dict[tuple[str, str], str] = {
    ("reports.py", "reports"): "Report columns vary by report.",
    ("sql.py", "sql_query"): "Columns vary by query.",
    ("sql.py", "sql_schema"): "Catalog metadata as plain dicts, no user rows.",
    ("sql.py", "_live_schema_listing"): "Catalog metadata, for sql_schema.",
    ("system.py", "system_status_coarse"): "Holds only the requested sections.",
    ("import_tools.py", "import_status_coarse"): "Holds only the requested sections.",
}


def _surface_modules() -> list[Path]:
    return sorted(path for root in SCANNED_ROOTS for path in root.rglob("*.py"))


def _guarded_calls(path: Path) -> set[str]:
    """Return the guarded primitives ``path`` calls directly."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    found: set[str] = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = (
            func.id
            if isinstance(func, ast.Name)
            else func.attr
            if isinstance(func, ast.Attribute)
            else None
        )
        if name in GUARDED_CALLS:
            found.add(name)
    return found


def test_surfaces_do_not_re_roll_the_classification_pipeline() -> None:
    unexpected: list[str] = []
    for path in _surface_modules():
        relative = path.relative_to(REPO_ROOT / "src" / "moneybin").as_posix()
        for call in sorted(_guarded_calls(path)):
            if (relative, call) not in EXEMPT:
                unexpected.append(f"{relative} calls {call}()")
    assert not unexpected, (
        "These surface modules call a privacy primitive directly. The MCP "
        "decorator already classifies and masks every payload; drop the call, "
        "or add an EXEMPT entry stating why the decorator cannot make it: "
        f"{unexpected}"
    )


@pytest.mark.parametrize(("module", "call"), sorted(EXEMPT))
def test_every_exemption_still_describes_a_real_call(module: str, call: str) -> None:
    """A stale exemption is a hole that reopens silently when code moves."""
    path = REPO_ROOT / "src" / "moneybin" / module
    assert path.exists(), f"EXEMPT names a module that no longer exists: {module}"
    assert call in _guarded_calls(path), (
        f"EXEMPT claims {module} calls {call}(), but it no longer does. Drop the entry."
    )


def _functions_naming_classes(path: Path) -> set[str]:
    """Return the top-level functions in ``path`` that pass ``classes_returned=``."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        function.name
        for function in tree.body
        if isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef))
        for node in ast.walk(function)
        if isinstance(node, ast.keyword) and node.arg == "classes_returned"
    }


def test_only_the_listed_tools_name_their_own_classes() -> None:
    tools = REPO_ROOT / "src" / "moneybin" / "mcp" / "tools"
    found = {
        (path.name, name)
        for path in sorted(tools.glob("*.py"))
        for name in _functions_naming_classes(path)
    }
    assert found == set(NAMES_ITS_OWN_CLASSES)
