"""Fail-closed disclosure at the canonical envelope and final network boundaries."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast, get_args, get_type_hints

from starlette.types import Message, Send

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig
from moneybin.mcp.remote.authority import RemoteAuthority, RemoteRequest
from moneybin.mcp.remote.context import current_remote_context
from moneybin.mcp.sharing_consent import SharingGate
from moneybin.privacy.authorization import authorize_disclosure
from moneybin.privacy.classification import classify
from moneybin.privacy.disclosure import AIHost
from moneybin.privacy.metadata import ClassifiedValue
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ErrorDetail, ResponseEnvelope, SummaryMeta
from moneybin.protocol.pagination import NEXT_PAGE_ACTION, peek_keyset_position
from moneybin.services.remote_access.control import (
    _unique_object,  # pyright: ignore[reportPrivateUsage]  # same strict local JSON rules
)
from moneybin.services.request_lifetime import publication_authority_scope


class RemoteEgressDeniedError(RuntimeError):
    """The complete output has no reviewed disclosure contract."""


def refusal_envelope() -> ResponseEnvelope[Any]:
    """Return fixed text with no original result, error, path or argument."""
    return ResponseEnvelope(
        summary=SummaryMeta(total_count=0, returned_count=0),
        data=[],
        error=ErrorDetail(
            message="Remote output is unavailable. The operation may have completed; inspect it locally.",
            code=error_codes.REMOTE_OUTPUT_DENIED,
        ),
    )


def authorize_known_floor(fn: Callable[..., Any]) -> frozenset[DataClass] | None:
    """Authorize declared static classes before executing the tool body."""
    context = current_remote_context()
    if context is None:
        return None
    # Runtime aliases and source headers lack a reviewed disclosure contract.
    if context.request.operation in {"sql_schema.read", "schema.read"}:
        raise RemoteEgressDeniedError(
            "Remote schema output requires reviewed source classification."
        )
    if getattr(fn, "_mcp_dynamic_classification", False):
        return None
    annotation = get_type_hints(fn).get("return")
    args = get_args(annotation)
    if not args:
        raise RemoteEgressDeniedError("Remote output has no classified contract.")
    classes = classify(args[0]).classes
    context.authorize_disclosure(classes)
    return classes


def _require_reviewed_classes(classes: frozenset[object]) -> None:
    if any(
        not isinstance(item, DataClass)
        or item in {DataClass.UNRESOLVED, DataClass.INTERNAL}
        for item in classes
    ):
        raise RemoteEgressDeniedError("Remote output is not fully classified.")


def authorize_envelope(
    envelope: ResponseEnvelope[Any], *, static_classes: frozenset[DataClass] | None
) -> ResponseEnvelope[Any]:
    """Authorize actual classes and reject every unclassified extra exit."""
    context = current_remote_context()
    if context is None:
        return envelope
    if static_classes is None:
        try:
            classes = frozenset(
                DataClass(item) for item in envelope.classes_returned or []
            )
        except ValueError:
            raise RemoteEgressDeniedError(
                "Remote output has unknown classes."
            ) from None
    else:
        classes = static_classes
    summary = envelope.summary
    if (
        type(summary.total_count) is not int
        or type(summary.returned_count) is not int
        or type(summary.has_more) is not bool
        or type(summary.degraded) is not bool
        or summary.sensitivity not in {"low", "medium", "high", "critical"}
        or (
            summary.display_currency is not None
            and re.fullmatch(r"[A-Z]{3}", summary.display_currency) is None
        )
    ):
        raise RemoteEgressDeniedError("Remote envelope metadata is not classified.")
    metadata_classes, facts = _authorize_metadata(
        envelope.to_dict(), envelope.metadata_disclosures
    )
    classes = classes | metadata_classes
    _require_reviewed_classes(classes)
    context.authorize_disclosure(classes)
    holder = _http_holder()
    if holder is not None:
        if holder.request is not context.request:
            raise RemoteEgressDeniedError("Remote metadata belongs to another request.")
        holder.metadata_facts = facts
    return envelope


_METADATA_PATHS = frozenset({
    "actions",
    "error",
    "recovery_actions",
    "summary.period",
    "summary.degraded_reason",
    "summary.applied_rates",
    "summary.home_currency",
    "summary.sync_completeness",
    "summary.withheld_total",
})
_WIRE_FIELDS = frozenset({
    "status",
    "summary",
    "data",
    "actions",
    "error",
    "recovery_actions",
    "next_cursor",
})
_SUMMARY_FIELDS = frozenset({
    "total_count",
    "returned_count",
    "has_more",
    "sensitivity",
    "display_currency",
    "period",
    "degraded",
    "degraded_reason",
    "applied_rates",
    "home_currency",
    "sync_completeness",
    "withheld_total",
})


def _scalars(value: object) -> Iterator[object]:
    """Yield every leaf of a decoded JSON value."""
    if isinstance(value, dict):
        for item in cast(dict[str, object], value).values():
            yield from _scalars(item)
    elif isinstance(value, list):
        for item in cast(list[object], value):
            yield from _scalars(item)
    else:
        yield value


def _authorize_page_marker(cursor: object, data: object) -> None:
    """Approve a page marker that says nothing the caller cannot already see.

    A marker holds a tool name, a fingerprint of the filters this caller sent, a
    count, and two row keys of the same columns: ``after`` names this page's
    last row, so its values must stand unmasked in the answer. That shows no
    masked column feeds the other key, ``snapshot``, which can name a row not on
    this page; on a later page it is the caller's own marker coming back.
    """
    try:
        position = peek_keyset_position(cast(str, cursor))
    except (AttributeError, ValueError):
        raise RemoteEgressDeniedError("Remote page marker is not valid.") from None
    shown = set(_scalars(data))
    if not all(key in shown for key in position.after):
        raise RemoteEgressDeniedError("Remote page marker names an unseen value.")


def _authorize_metadata(
    document: dict[str, Any],
    disclosures: Mapping[str, object] | None,
) -> tuple[frozenset[DataClass], dict[str, ClassifiedValue]]:
    """Require exact immutable evidence for every populated reviewed extra path."""
    summary = document.get("summary")
    if (
        set(document) - _WIRE_FIELDS
        or not isinstance(summary, dict)
        or document.get("status") != ("error" if "error" in document else "ok")
    ):
        raise RemoteEgressDeniedError("Remote wire output has unknown fields.")
    summary = cast(dict[str, Any], summary)
    if set(summary) - _SUMMARY_FIELDS:
        raise RemoteEgressDeniedError("Remote summary has unknown fields.")
    data = document.get("data")
    if isinstance(data, dict) and "next_cursor" in data:
        if data["next_cursor"] != document.get("next_cursor"):
            raise RemoteEgressDeniedError(
                "Remote nested cursor has no matching witness."
            )
    if document.get("next_cursor") is not None:
        _authorize_page_marker(document["next_cursor"], document.get("data"))
        actions: list[str] = document["actions"]
        if actions[-1:] == [NEXT_PAGE_ACTION]:
            # Fixed text; the tool's own hints before it still need evidence.
            document = {**document, "actions": actions[:-1]}
    if disclosures is not None and not isinstance(cast(object, disclosures), Mapping):
        raise RemoteEgressDeniedError("Remote metadata facts are not valid.")
    raw_facts = dict(disclosures or {})
    if set(raw_facts) - _METADATA_PATHS - {"data"}:
        raise RemoteEgressDeniedError("Remote metadata fact path is unknown.")
    values: dict[str, object] = {
        **{key: value for key, value in document.items() if key in _METADATA_PATHS},
        **{
            f"summary.{key}": value
            for key, value in summary.items()
            if f"summary.{key}" in _METADATA_PATHS
        },
    }
    # A gate-authored substitute can additionally pin its entire payload.
    # This never replaces the tool's static or dynamic authorization.
    if "data" in raw_facts and "data" in document:
        values["data"] = document["data"]
    facts: dict[str, ClassifiedValue] = {}
    for path, raw in raw_facts.items():
        if (
            not isinstance(raw, ClassifiedValue)
            or path not in values
            or not raw.matches(values[path])
        ):
            raise RemoteEgressDeniedError("Remote metadata evidence does not match.")
        facts[path] = raw
    for path, value in values.items():
        if path == "actions" and value == []:
            continue
        if path not in facts:
            raise RemoteEgressDeniedError("Remote metadata has no disclosure evidence.")
    return frozenset[DataClass]().union(
        *(fact.classes for fact in facts.values())
    ), facts


def _http_holder() -> RequestHolder | None:
    from fastmcp.server.dependencies import get_http_request

    from moneybin.mcp.remote.app import HOLDER_SCOPE_KEY

    try:
        holder = get_http_request().scope.get(HOLDER_SCOPE_KEY)
    except RuntimeError:
        return None
    return holder if isinstance(holder, RequestHolder) else None


@dataclass
class RequestHolder:
    """Mutable reference shared through the original ASGI HTTP request scope."""

    request: RemoteRequest | None = None
    authorized_json: str | None = None
    disclosure_classes: frozenset[DataClass] | None = None
    public_result: dict[str, Any] | None = None
    unlock_revision: int | None = None
    metadata_facts: dict[str, ClassifiedValue] | None = None
    release_limit: Callable[[], None] | None = None
    sharing_grant: tuple[AIHost, str] | None = None


def pin_sharing_grant(gate: SharingGate) -> None:
    """Carry the exact ledger decision across the end of the tool context."""
    context = current_remote_context()
    if context is None or gate.decision != "allowed":
        return
    holder = _http_holder()
    if holder is None:
        return  # Direct in-process invocation has no HTTP send.
    if (
        holder.request is not context.request
        or gate.host is None
        or gate.host.name != context.verified_host
        or not gate.grant_id
    ):
        raise RemoteEgressDeniedError("Sharing decision does not match this request.")
    holder.sharing_grant = (gate.host, gate.grant_id)


class GuardedSend:
    """Buffer one bounded JSON response and recheck authority for every send."""

    def __init__(
        self,
        send: Send,
        *,
        authority: RemoteAuthority,
        holder: RequestHolder,
        config: RemoteMCPConfig,
        protocol_method: str | None = None,
    ) -> None:
        """Bind bounded buffering to the original transport and request holder."""
        self._send = send
        self._authority = authority
        self._holder = holder
        self._config = config
        self._protocol_method = protocol_method
        self._start: Message | None = None
        self._body = bytearray()
        self._overflow = False
        self._finished = False

    async def __call__(self, message: Message) -> None:
        """Release no start or body until a complete bounded result exists."""
        if message["type"] == "http.response.start":
            self._start = message
            return
        if message["type"] != "http.response.body" or self._finished:
            raise RemoteEgressDeniedError("Remote transport message is not supported.")
        chunk = message.get("body", b"")
        if len(self._body) + len(chunk) > self._config.max_result_bytes:
            self._overflow = True
            self._body.clear()
        elif not self._overflow:
            self._body.extend(chunk)
        if message.get("more_body", False):
            return
        self._finished = True
        start = self._start or {
            "type": "http.response.start",
            "status": 500,
            "headers": [],
        }
        body = bytes(self._body)
        request = self._holder.request
        if self._overflow or not self._allowed_json(body, request):
            original = start
            start, body = self._refusal()
            if request is None and original.get("status", 500) >= 400:
                start["status"] = original["status"]
                start["headers"].extend(
                    (name, value)
                    for name, value in original.get("headers", [])
                    if name.lower() in {b"www-authenticate", b"allow"}
                )
        if request is not None:
            start = {
                "type": "http.response.start",
                "status": start["status"],
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"cache-control", b"no-store"),
                ],
            }
        response_started = False
        try:
            if request is None:
                response_started = True
                await self._bounded_send(start)
                await self._bounded_send({"type": "http.response.body", "body": body})
            else:
                async with self._authority.send_publication(request):
                    await self._check_disclosure(request)
                    response_started = True
                    await self._bounded_send(start)
                async with self._authority.send_publication(request):
                    await self._check_disclosure(request)
                    await self._bounded_send({
                        "type": "http.response.body",
                        "body": body,
                    })
        except (RuntimeError, TimeoutError):
            # Once a protected start entered send, closing is safer than publishing
            # a replacement response whose authority could already be gone.
            if not response_started:
                safe_start, safe_body = self._refusal()
                await self._bounded_send(safe_start)
                await self._bounded_send({
                    "type": "http.response.body",
                    "body": safe_body,
                })

    async def _check_disclosure(self, request: RemoteRequest) -> None:
        """Re-evaluate the shared current policy inside every publication barrier."""
        if self._holder.sharing_grant is not None:
            host, grant_id = self._holder.sharing_grant
            gate = SharingGate(host)
            # Network publication runs after middleware has left the remote
            # scope. Keep ledger reads under remote database restrictions.
            with publication_authority_scope(
                lambda: self._authority.publication(request)
            ):
                if (
                    not await asyncio.to_thread(gate.granted)
                    or gate.grant_id != grant_id
                ):
                    raise RemoteEgressDeniedError(
                        "Sharing consent is no longer current."
                    )
            self._authority.check(request)
        classes = self._holder.disclosure_classes
        if classes is not None:
            approval = request.grant.approval
            authorize_disclosure(
                approval.connection,
                classes,
                approval.purpose,
                datetime.now(UTC),
                approval=approval,
            )

    async def _bounded_send(self, message: Message) -> None:
        async with asyncio.timeout(self._config.send_timeout_seconds):
            await self._send(message)

    def _allowed_json(self, body: bytes, request: RemoteRequest | None) -> bool:
        if not body:
            return request is None
        try:
            value = json.loads(body, object_pairs_hook=_unique_object)
        except (ValueError, UnicodeError):
            return False
        if not isinstance(value, dict):
            return False
        value = cast(dict[str, Any], value)
        if set(value) - {"jsonrpc", "id", "result"} or value.get("jsonrpc") != "2.0":
            return False
        result = value.get("result")
        if not isinstance(result, dict):
            return False
        result = cast(dict[str, Any], result)
        if request is None:
            return (
                self._protocol_method is not None
                and self._holder.public_result is not None
                and result == self._holder.public_result
            )
        if (
            set(result) - {"content", "structuredContent", "isError"}
            or type(result.get("isError", False)) is not bool
        ):
            return False
        structured = result.get("structuredContent")
        content = result.get("content")
        if not isinstance(structured, dict) or not isinstance(content, list):
            return False
        content = cast(list[Any], content)
        if len(content) != 1:
            return False
        item = content[0]
        if not isinstance(item, dict):
            return False
        item = cast(dict[str, Any], item)
        if set(item) != {"type", "text"} or item.get("type") != "text":
            return False
        try:
            return (
                self._holder.authorized_json is not None
                and json.loads(
                    self._holder.authorized_json, object_pairs_hook=_unique_object
                )
                == structured
                and json.loads(item.get("text", ""), object_pairs_hook=_unique_object)
                == structured
            )
        except (ValueError, TypeError):
            return False

    @staticmethod
    def _refusal() -> tuple[Message, bytes]:
        body = json.dumps({
            "error": "remote_output_unavailable",
            "message": "Output was withheld. The operation may have completed; inspect locally.",
        }).encode()
        return (
            {
                "type": "http.response.start",
                "status": 403,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"cache-control", b"no-store"),
                ],
            },
            body,
        )


def mark_authorized_output(
    content_json: str, *, classes: frozenset[DataClass] | None
) -> None:
    """Pin the exact canonical value so framework error paths cannot impersonate it."""
    holder = _http_holder()
    if holder is None:
        return
    if classes is not None:
        document = json.loads(content_json)
        if not isinstance(document, dict):
            raise RemoteEgressDeniedError("Remote output is not a canonical envelope.")
        metadata_classes, _ = _authorize_metadata(
            cast(dict[str, Any], document), holder.metadata_facts
        )
        classes = classes | metadata_classes
        _require_reviewed_classes(classes)
        context = current_remote_context()
        if context is None or holder.request is not context.request:
            raise RemoteEgressDeniedError("Remote output belongs to another request.")
        context.authorize_disclosure(classes)
    elif content_json != refusal_envelope().to_json():
        raise RemoteEgressDeniedError("Remote refusal is not the fixed safe value.")
    holder.authorized_json = content_json
    holder.disclosure_classes = classes
