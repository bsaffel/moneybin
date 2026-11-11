"""Explicit remote admission after framework argument validation.

Admission checks permissions, not live authority, disclosure or confirmation.
Those gates remain required before dispatch and at commit and transport send.
"""

from collections.abc import Mapping

from pydantic import JsonValue, TypeAdapter, ValidationError

from moneybin.mcp.remote.authority import RemoteAccessDeniedError, RemoteRequest
from moneybin.protocol.write_contracts import CategoryStateRequest, TaxonomyStateRequest

_READ_OPERATIONS: Mapping[str, str] = {
    "reports": "reports.read",
    "accounts": "accounts.read",
    "investments": "investments.read",
    "transactions": "transactions.read",
    "taxonomy": "taxonomy.read",
    "sql_query": "sql_query.read",
    "sql_schema": "sql_schema.read",
    "moneybin://schema": "schema.read",
}
_READ_VIEWS: Mapping[str, tuple[str, frozenset[str]]] = {
    "accounts": ("list", frozenset({"list", "detail", "summary", "resolve"})),
    "investments": (
        "holdings",
        frozenset({"events", "holdings", "lots", "gains", "securities"}),
    ),
    "taxonomy": ("categories", frozenset({"categories", "merchants"})),
}
_CATEGORY_OPERATIONS: Mapping[str, str] = {
    "present": "taxonomy.category.present",
    "inactive": "taxonomy.category.inactive",
    "absent": "taxonomy.category.absent",
}
_TAXONOMY_ITEMS = TypeAdapter(list[TaxonomyStateRequest])


def supported_operations() -> frozenset[str]:
    """Return the closed permission catalog used by remote admission."""
    return frozenset(_READ_OPERATIONS.values()) | frozenset(
        _CATEGORY_OPERATIONS.values()
    )


def _deny() -> RemoteAccessDeniedError:
    return RemoteAccessDeniedError("Remote operation is not permitted.")


def resolve_operations(
    tool_name: str, arguments: Mapping[str, JsonValue]
) -> frozenset[str]:
    """Resolve every required permission without running any tool or service."""
    if tool_name in _READ_OPERATIONS:
        if tool_name == "moneybin://schema" and arguments:
            raise _deny()
        if tool_name in _READ_VIEWS:
            default, views = _READ_VIEWS[tool_name]
            view = arguments.get("view", default)
            if not isinstance(view, str) or view not in views:
                raise _deny()
        elif "view" in arguments:
            raise _deny()
        return frozenset({_READ_OPERATIONS[tool_name]})

    if tool_name != "taxonomy_set" or set(arguments) - {"items", "confirmation_token"}:
        raise _deny()
    token = arguments.get("confirmation_token")
    if token is not None and not isinstance(token, str):
        raise _deny()
    try:
        items = _TAXONOMY_ITEMS.validate_python(arguments.get("items"), strict=True)
    except ValidationError:
        raise _deny() from None
    if not items:
        raise _deny()
    operations: set[str] = set()
    for item in items:
        if not isinstance(item, CategoryStateRequest) or item.force is not False:
            raise _deny()
        operation = _CATEGORY_OPERATIONS.get(item.state)
        if operation is None:
            raise _deny()
        operations.add(operation)
    return frozenset(operations)


def resolve_operation(tool_name: str, arguments: Mapping[str, JsonValue]) -> str:
    """Return the deterministic primary operation; batches require the full set."""
    return min(resolve_operations(tool_name, arguments))


def authorize_operation(
    tool_name: str, arguments: Mapping[str, JsonValue], request: RemoteRequest
) -> str:
    """Preflight all batch permissions against the original request grant."""
    operations = resolve_operations(tool_name, arguments)
    primary = min(operations)
    if (
        request.operation != primary
        or request.grant.revoked
        or not operations <= request.grant.approval.operations
    ):
        raise _deny()
    return primary
