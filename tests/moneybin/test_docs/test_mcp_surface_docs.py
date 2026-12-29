"""Docs that describe the MCP surface agree with the running registry.

Expected values come from code or the pinned snapshot, never from a sentence
typed here: rewording a document must not fail a test.
"""

from __future__ import annotations

import json
import re
from dataclasses import fields
from inspect import getclosurevars, getdoc
from pathlib import Path
from typing import Any

import pytest
from fastmcp.tools import FunctionTool

from moneybin.mcp.surface import (
    STANDARD_TOOL_COUNT,
    STANDARD_TOOL_NAMES,
    WINDSURF_ACTIVE_TOOL_CAP,
)
from moneybin.reports._framework.catalog import get_report_catalog
from moneybin.tables import INTERFACE_TABLES

ROOT = Path(__file__).parents[3]
SPECS = ROOT / "docs/specs"
MCP_SPEC = SPECS / "moneybin-mcp.md"
SCALING_SPEC = SPECS / "mcp-tool-surface-scaling.md"
AGENT_TEXT = (
    ROOT / "src/moneybin/mcp/prompts.py",
    ROOT / "src/moneybin/mcp/resources.py",
)
MCP_SURFACE = ROOT / "tests/fixtures/mcp_surface"
TOOL_SCHEMAS: dict[str, dict[str, Any]] = {
    tool["name"]: tool["definition"]["inputSchema"]
    for tool in json.loads((MCP_SURFACE / "standard.json").read_text())["tools"]
}
# Without an underscore a retired name ("categories") is also an ordinary word.
RETIRED_TOOL_NAMES = {
    tool["name"]
    for tool in json.loads((MCP_SURFACE / "baseline-2026-07-17.json").read_text())[
        "tools"
    ]
    if "_" in tool["name"]
} - STANDARD_TOOL_NAMES

TOOL_COUNT_CLAIMS = (
    r"\b(\d+)[- ]tools?\s+(?:[a-z-]+\s+){0,3}(?:MCP\s+)?(?:server|registry)\b",
    r"\b(\d+)\s+MoneyBin\s+tools?\b",
    r"\bregistr(?:y|ies)\s+of\s+(\d+)(?:\s+[a-z-]+){0,3}\s+tools?\b",
)


def _current_docs() -> list[Path]:
    """Every published doc except the ones that record history."""
    found = {
        *ROOT.glob("*.md"),
        *ROOT.glob(".github/**/*.md"),
        *ROOT.glob(".claude/rules/*.md"),
        *ROOT.glob("design-system/**/*.md"),
        *ROOT.glob("docs/**/*.md"),
    }
    return sorted(
        path
        for path in found
        if path.name != "CHANGELOG.md"
        and "archived" not in path.parts
        and "decisions" not in path.parts
    )


def _section(path: Path, start: str, end: str) -> str:
    text = path.read_text()
    assert start in text and end in text, f"{path.name} lost {start!r} or {end!r}"
    return text.partition(start)[2].partition(end)[0]


def _flat(path: Path) -> str:
    return " ".join(path.read_text().split())


def _tool_count_claims(text: str) -> set[int]:
    return {
        int(count)
        for pattern in TOOL_COUNT_CLAIMS
        for count in re.findall(pattern, text, re.IGNORECASE)
    }


def _retired_names(text: str) -> list[str]:
    return [name for name in re.findall(r"\w+", text) if name in RETIRED_TOOL_NAMES]


def _allowed_literals(schema: dict[str, Any]) -> set[Any] | None:
    """The fixed values a parameter accepts, or None when it takes others too."""
    if "enum" in schema:
        return set(schema["enum"])
    if "const" in schema:
        return {schema["const"]}
    if "anyOf" not in schema:
        return None
    allowed: set[Any] = set()
    for option in schema["anyOf"]:
        if option.get("type") != "null":
            literals = _allowed_literals(option)
            if literals is None:
                return None
            allowed |= literals
    return allowed


def _bad_calls(text: str) -> list[str]:
    """Documented `tool(argument="value")` calls the live schema would refuse."""
    bad: list[str] = []
    for call in re.finditer(r"\b([a-z_]+)\(([^()]*)\)", text):
        if call[1] not in TOOL_SCHEMAS:
            continue
        parameters = TOOL_SCHEMAS[call[1]].get("properties", {})
        for name, value in re.findall(
            r"""(?:^|,)\s*([a-z_]+)=(?:["']([^"']*)["'])?""", call[2]
        ):
            allowed = _allowed_literals(parameters.get(name, {}))
            if name not in parameters or (value and allowed and value not in allowed):
                bad.append(call[0])
    return bad


def test_the_doc_checks_recognize_what_they_look_for() -> None:
    assert _tool_count_claims("A 44-tool MCP server, 45 MoneyBin tools") == {44, 45}
    assert _tool_count_claims("a registry of 43 intent-shaped tools") == {43}
    assert _retired_names("Call `transactions_get(limit=5)`.") == ["transactions_get"]
    assert _retired_names("Call `transactions(limit=5)`.") == []
    assert _bad_calls('`reviews(kind="matches", status="pending")`') == []
    assert _bad_calls('`reviews(kind="everything")`') == ['reviews(kind="everything")']
    assert _bad_calls("`reviews(colour=1)`") == ["reviews(colour=1)"]


@pytest.mark.parametrize(
    ("spec", "end"),
    [
        (SCALING_SPEC, "### Review decision persistence"),
        (MCP_SPEC, "## Contract matrix"),
    ],
)
def test_specs_list_exactly_the_registered_tools(spec: Path, end: str) -> None:
    registry = _section(spec, "## Standard registry", end)

    assert set(re.findall(r"`([a-z][a-z0-9_]+)`", registry)) == STANDARD_TOOL_NAMES


def test_docs_state_the_live_tool_count() -> None:
    claims = {
        path.relative_to(ROOT).as_posix(): _tool_count_claims(path.read_text())
        for path in [*_current_docs(), *AGENT_TEXT]
    }

    assert claims["README.md"] == claims["docs/features.md"] == {STANDARD_TOOL_COUNT}
    assert {
        path: counts
        for path, counts in claims.items()
        if counts - {STANDARD_TOOL_COUNT}
    } == {}


def test_docs_do_not_name_retired_tools() -> None:
    """Feature specs may tell their history; everything a reader acts on may not."""
    violations = {
        path.relative_to(ROOT).as_posix(): names
        for path in [*_current_docs(), *AGENT_TEXT]
        if (path.parent != SPECS or path == MCP_SPEC)
        and (names := _retired_names(path.read_text()))
    }

    assert violations == {}


def test_documented_tool_calls_fit_the_live_schemas() -> None:
    violations = {
        path.relative_to(ROOT).as_posix(): calls
        for path in [*_current_docs(), *AGENT_TEXT]
        if (calls := _bad_calls(path.read_text()))
    }

    assert violations == {}


def test_client_compatibility_spec_states_the_windsurf_headroom() -> None:
    text = _flat(SPECS / "ai-client-compatibility.md")

    assert f"{WINDSURF_ACTIVE_TOOL_CAP}-active-tool" in text
    assert f"{WINDSURF_ACTIVE_TOOL_CAP - STANDARD_TOOL_COUNT} tool slots" in text


async def test_mcp_spec_lists_the_registered_prompts_and_resources() -> None:
    from moneybin.mcp import resources as resources_module
    from moneybin.mcp.server import init_db, mcp

    assert resources_module.resource_schema is not None  # importing registers it
    init_db()
    section = _section(MCP_SPEC, "### Registered prompts", "### Resources")
    prompts = await mcp.list_prompts(run_middleware=False)
    resources = await mcp.list_resources(run_middleware=False)

    assert set(re.findall(r"`([a-z][a-z0-9_]+)`", section)) == {
        prompt.name for prompt in prompts
    }
    assert resources
    for resource in resources:
        assert f"`{resource.uri}`" in MCP_SPEC.read_text()


async def test_mcp_spec_contract_matrix_matches_the_live_tools() -> None:
    from moneybin.mcp.server import init_db, mcp

    init_db()
    matrix = _section(MCP_SPEC, "## Contract matrix", "## Response contract")
    rows = {
        name: (inputs, safety.lower())
        for name, inputs, safety in re.findall(
            r"^\| `([^`]+)` \| (.*?) \| .*? \| (.*?) \|$", matrix, re.MULTILINE
        )
    }

    assert set(rows) == STANDARD_TOOL_NAMES
    for name, (inputs, safety) in rows.items():
        parameters = sorted(TOOL_SCHEMAS[name]["properties"])
        assert inputs == ", ".join(f"`{parameter}`" for parameter in parameters), name

        tool = await mcp.get_tool(name)
        assert isinstance(tool, FunctionTool)
        callback = getclosurevars(tool.fn).nonlocals["fn"]
        sensitivity = callback._mcp_declared_sensitivity.value  # type: ignore[attr-defined]
        # A dynamic tool declares a ceiling, a static one a floor its envelope may
        # raise. Blurring them once advertised a maximum nothing enforces (MB-157).
        if callback._mcp_dynamic_classification:  # type: ignore[attr-defined]
            assert "dynamic" in safety, name
            assert f"up to {sensitivity}" in safety, name
        else:
            assert f"at least {sensitivity}" in safety, name


def test_features_states_the_manual_batch_size() -> None:
    from moneybin.mcp.tools.curation import transactions_create

    limits = re.search(
        r"Create (\d+)\.\.(\d+) manual transactions", getdoc(transactions_create) or ""
    )

    assert limits is not None
    assert (
        f"batch of {limits[1]}–{limits[2]} transactions"
        in (ROOT / "docs/features.md").read_text()
    )


def test_specs_state_the_live_report_counts() -> None:
    words = "zero one two three four five six seven eight nine ten eleven twelve"
    count = dict(enumerate(words.split()))
    views = [table for table in INTERFACE_TABLES if table.schema == "reports"]
    routes = get_report_catalog().list()
    summary = (
        f"{count[len(views)]} sqlmesh report views back "
        f"{count[len(routes)]} report routes"
    )

    for name in ("queryable-internal-schemas.md", "reports-recipe-library.md"):
        assert summary in _flat(SPECS / name).lower(), name


def test_pipeline_guide_describes_the_live_refresh() -> None:
    from moneybin.cli.commands.refresh import RefreshStepChoice
    from moneybin.orchestration.refresh import CANONICAL_STEPS
    from moneybin.privacy.payloads.system import RefreshRunPayload

    pipeline = _flat(ROOT / "docs/guides/data-pipeline.md")
    selectable = {choice.value for choice in RefreshStepChoice}
    cli_steps = [step for step in CANONICAL_STEPS if step in selectable]
    cited = set(re.findall(r"`data\.(\w+)`", pipeline))

    assert f"MCP default: `{' → '.join(CANONICAL_STEPS)}`" in pipeline
    assert f"CLI selectable steps: `{' → '.join(cli_steps)}`" in pipeline
    assert cited, "the guide stopped naming any refresh_run payload field"
    assert cited <= {field.name for field in fields(RefreshRunPayload)}
