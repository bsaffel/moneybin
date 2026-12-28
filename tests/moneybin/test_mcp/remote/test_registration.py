"""Each transport owns a complete independent standard registry."""

from fastmcp import FastMCP

from moneybin.mcp import server
from moneybin.mcp.resources import register_resources
from moneybin.mcp.surface import STANDARD_TOOL_NAMES


async def test_independent_registries_are_complete_and_idempotent() -> None:
    first, second = FastMCP("first"), FastMCP("second")
    server.register_core_tools(first)
    server.register_core_tools(second)
    server.register_core_tools(first)
    first_tools, second_tools = await first.list_tools(), await second.list_tools()
    assert len(first_tools) == 50
    assert {tool.name for tool in first_tools} == STANDARD_TOOL_NAMES
    assert {tool.name: tool.parameters for tool in first_tools} == {
        tool.name: tool.parameters for tool in second_tools
    }
    assert len(await first.list_prompts()) == len(await second.list_prompts()) > 0
    register_resources(first)
    register_resources(second)
    assert [str(resource.uri) for resource in await first.list_resources()] == [
        "moneybin://schema"
    ]
    assert [str(resource.uri) for resource in await second.list_resources()] == [
        "moneybin://schema"
    ]
