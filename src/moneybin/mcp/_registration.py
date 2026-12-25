"""Shared helpers for registering MCP tools with the FastMCP server.

The ``mcp_tool`` decorator (see ``decorator.py``) sets ``_mcp_*`` attributes
on each wrapped function. ``register`` translates those attributes into the
arguments expected by ``mcp.tool()`` — ``tags`` for progressive disclosure
and ``annotations`` for protocol-standard tool hints (readOnlyHint,
destructiveHint, idempotentHint, openWorldHint).
"""

from __future__ import annotations

import functools
import inspect
import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from fastmcp.tools import FunctionTool, InputRequiredToolResult, ToolResult
from mcp.types import ToolAnnotations
from pydantic import JsonValue, TypeAdapter

from moneybin.errors import UserError
from moneybin.mcp.decorator import privacy_actor_scope
from moneybin.mcp.direct_input import (
    DirectInputRequiredError,
    direct_input_scope,
    require_no_pending_input,
)
from moneybin.protocol.envelope import ResponseEnvelope, build_error_envelope

if TYPE_CHECKING:
    from fastmcp import FastMCP


_JSON_OBJECT_ADAPTER = TypeAdapter(dict[str, JsonValue])


def _wire_result_adapter(
    fn: Callable[..., Any],
    *,
    privacy_actor: str | None = None,
) -> Callable[..., Any]:
    """Return a FastMCP adapter that emits the canonical envelope wire shape."""
    signature = inspect.signature(fn)

    @functools.wraps(fn)
    async def wire_result(*args: Any, **kwargs: Any) -> ToolResult:
        from moneybin.mcp.remote.context import current_remote_context
        from moneybin.mcp.remote.egress import (
            authorize_envelope,
            authorize_known_floor,
            mark_authorized_output,
            refusal_envelope,
        )

        async def invoke() -> ResponseEnvelope[Any]:
            with privacy_actor_scope(privacy_actor), direct_input_scope():
                result = cast(ResponseEnvelope[Any], await fn(*args, **kwargs))
                if result.error is None:
                    require_no_pending_input()
                return result

        disclosure_classes = None
        if current_remote_context() is None:
            try:
                envelope = await invoke()
            except DirectInputRequiredError as ask:
                return InputRequiredToolResult(ask.result)
            except UserError as exc:
                envelope = build_error_envelope(error=exc, sensitivity="low")
        else:
            try:
                classes = authorize_known_floor(fn)
                envelope = await invoke()
                envelope = authorize_envelope(envelope, static_classes=classes)
                from moneybin.privacy.taxonomy import DataClass

                disclosure_classes = (
                    classes
                    if classes is not None
                    else frozenset(
                        DataClass(item) for item in envelope.classes_returned or []
                    )
                )
            except Exception:
                envelope = refusal_envelope()
        content_json = envelope.to_json()
        if current_remote_context() is not None:
            mark_authorized_output(content_json, classes=disclosure_classes)
        return ToolResult(
            content=content_json,
            structured_content=json.loads(content_json),
        )

    wire_result.__annotations__ = {  # pyright: ignore[reportFunctionMemberAccess]
        **getattr(fn, "__annotations__", {}),
        "return": ToolResult,
    }
    wire_result.__signature__ = signature.replace(  # type: ignore[attr-defined]
        return_annotation=ToolResult
    )
    return wire_result


def _validate_input_schema_extra(
    base_schema: dict[str, Any],
    extra: dict[str, JsonValue],
) -> dict[str, JsonValue]:
    """Validate an overlay that relates generated top-level parameters."""
    validated = _JSON_OBJECT_ADAPTER.validate_python(extra)
    collisions = set(base_schema).intersection(validated)
    if collisions:
        names = ", ".join(sorted(collisions))
        raise ValueError(f"input_schema_extra cannot replace generated keys: {names}")

    parameter_names = set(base_schema.get("properties", {}))

    def validate_parameter_references(value: JsonValue) -> None:
        if isinstance(value, dict):
            properties = value.get("properties")
            if isinstance(properties, dict):
                unknown = set(properties).difference(parameter_names)
                if unknown:
                    names = ", ".join(sorted(unknown))
                    raise ValueError(
                        f"input_schema_extra references unknown parameter: {names}"
                    )
            required = value.get("required")
            if isinstance(required, list):
                unknown = {
                    name
                    for name in required
                    if isinstance(name, str) and name not in parameter_names
                }
                if unknown:
                    names = ", ".join(sorted(unknown))
                    raise ValueError(
                        f"input_schema_extra references unknown parameter: {names}"
                    )
            for nested in value.values():
                validate_parameter_references(nested)
        elif isinstance(value, list):
            for nested in value:
                validate_parameter_references(nested)

    validate_parameter_references(validated)
    return validated


def register(
    mcp: FastMCP,
    fn: Callable[..., Any],
    name: str,
    description: str,
    *,
    privacy_actor: str | None = None,
    input_schema_extra: dict[str, JsonValue] | None = None,
) -> None:
    """Register an mcp_tool-decorated function with FastMCP.

    Reads ``_mcp_domain`` for tag-based visibility and the four annotation
    attrs (``_mcp_read_only``, ``_mcp_destructive``, ``_mcp_idempotent``,
    ``_mcp_open_world``) for the protocol-standard ``ToolAnnotations``.
    ``privacy_actor`` explicitly attributes a replacement callback to its
    public tool identity without changing existing registrations by default.
    """
    domain = getattr(fn, "_mcp_domain", None)
    tags = {domain} if domain else None
    annotations = ToolAnnotations(
        read_only_hint=getattr(fn, "_mcp_read_only", True),
        destructive_hint=getattr(fn, "_mcp_destructive", False),
        idempotent_hint=getattr(fn, "_mcp_idempotent", True),
        open_world_hint=getattr(fn, "_mcp_open_world", False),
    )
    adapter = _wire_result_adapter(fn, privacy_actor=privacy_actor)
    if input_schema_extra is None:
        mcp.tool(
            name=name,
            description=description,
            tags=tags,
            annotations=annotations,
        )(adapter)
        return

    tool = FunctionTool.from_function(
        adapter,
        name=name,
        description=description,
        tags=tags,
        annotations=annotations,
    )
    validated_extra = _validate_input_schema_extra(
        tool.parameters,
        input_schema_extra,
    )
    mcp.add_tool(
        tool.model_copy(update={"parameters": tool.parameters | validated_extra})
    )
