"""MCP tool decorator: sensitivity logging, timeout guard, error classification, envelope guard.

Every decorated tool is exposed as an async coroutine — FastMCP awaits it,
and sync tool bodies run via ``asyncio.to_thread``. On timeout the decorator
interrupts and drops *this call's* DuckDB connection — connections are
per-call, registered in a ContextVar by ``get_database`` — releasing any held
write lock. Every failure becomes an error envelope here: classified domain
exceptions carry their own code, and anything else becomes
``infra_unclassified_error`` carrying the exception type only. Nothing is left
to reach the server's ``mask_error_details`` boundary, which would reduce it to
a bare string with no code for an agent to branch on.

Sync tool bodies still run in their OS thread after ``asyncio.timeout()``
cancels the await. The decorator therefore binds a shared request lifetime:
publication-aware adapters refuse to cross their final side-effect boundary
after timeout or client cancellation. Existing non-publication mutations retain
the timeout contract documented in ``docs/specs/mcp-tool-timeouts.md``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import inspect
import logging
import time
import typing
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, cast

from moneybin import error_codes
from moneybin.database import (  # private import for per-call tracking
    _call_conn_holder,  # pyright: ignore[reportPrivateUsage]
    interrupt_and_reset_database,
)
from moneybin.errors import (
    UserError,
    classify_user_error,
    exception_origin,
)
from moneybin.mcp.direct_input import DirectInputRequiredError
from moneybin.mcp.sharing_consent import (
    SharingGate,
    open_sharing_gate,
    sharing_gate_scope,
)
from moneybin.privacy.classified_envelope import classify
from moneybin.privacy.introspection import PrivacyContractError, derive_tier
from moneybin.privacy.log import build_tool_call_event, write_privacy_event
from moneybin.privacy.redaction import has_active_transform, redact_typed
from moneybin.privacy.revocation import RemoteWithdrawalPartialError
from moneybin.privacy.sensitivity import (
    Sensitivity,
    log_tool_call,
    sensitivity_to_tier,
    tier_to_sensitivity,
)
from moneybin.privacy.taxonomy import Tier
from moneybin.protocol.envelope import ResponseEnvelope, build_error_envelope
from moneybin.services.mutation_context import operation
from moneybin.services.request_lifetime import RequestLifetime, request_lifetime_scope

logger = logging.getLogger(__name__)

_public_privacy_actor: ContextVar[str | None] = ContextVar(
    "mcp_public_privacy_actor",
    default=None,
)


@contextmanager
def privacy_actor_scope(actor: str | None) -> Generator[None]:
    """Attribute one registered invocation to an explicit public tool name."""
    token = _public_privacy_actor.set(actor)
    try:
        yield
    finally:
        _public_privacy_actor.reset(token)


class _UnsetType:
    """Sentinel for distinguishing 'inherit settings default' from 'explicit None'."""

    _singleton: _UnsetType | None = None

    def __new__(cls) -> _UnsetType:
        if cls._singleton is None:
            cls._singleton = super().__new__(cls)
        return cls._singleton

    def __repr__(self) -> str:
        return "_UNSET"


_UNSET = _UnsetType()


def _get_timeout_seconds() -> float:
    """Read the configured timeout. Indirected for test monkeypatching."""
    from moneybin.config import get_settings

    return get_settings().mcp.tool_timeout_seconds


_active_tool_timeout: ContextVar[asyncio.Timeout | None] = ContextVar(
    "_active_tool_timeout", default=None
)


@contextmanager
def excluded_from_tool_deadline() -> Generator[None]:
    """Stop the tool's wall-clock cap while the call waits on a human.

    The cap bounds machine work — a DuckDB statement that will not finish, an
    HTTP call that hangs — so that a timed-out tool's connection can be reset.
    A human reading a confirmation prompt is not machine work, and no
    confirm-gated tool holds a connection across its prompt, so charging their
    deliberation to that budget only produces a dead end at the cap. The
    deadline resumes with its remaining machine budget intact.
    """
    cm = _active_tool_timeout.get()
    deadline = cm.when() if cm is not None else None
    if cm is None or deadline is None:
        yield
        return
    loop = asyncio.get_running_loop()
    started = loop.time()
    try:
        cm.reschedule(None)
    except RuntimeError:
        # The cap fired in the instant between reading its deadline and pausing
        # it; asyncio refuses to reschedule an expiring Timeout. The task is
        # already being cancelled, so let the timed_out envelope stand rather
        # than replacing it with an unclassified RuntimeError.
        yield
        return
    try:
        yield
    finally:
        cm.reschedule(deadline + (loop.time() - started))


def _get_max_items() -> int | None:
    """Read the configured collection cap. Indirected for test monkeypatching."""
    from moneybin.config import get_settings

    return get_settings().mcp.max_items


def _check_collection_caps(
    fn_name: str,
    list_params: list[str],
    bound_args: dict[str, Any],
    cap: int | None,
) -> ResponseEnvelope[Any] | None:
    """Return an error envelope if any list param exceeds ``cap``, else None."""
    if cap is None:
        return None
    for param_name in list_params:
        value = bound_args.get(param_name)
        if value is None:
            continue
        try:
            length = len(value)
        except TypeError:
            continue
        if length > cap:
            err = UserError(
                f"{fn_name}: parameter '{param_name}' has {length} items; max is {cap}",
                code=error_codes.INFRA_TOO_MANY_ITEMS,
                details={
                    "limit": cap,
                    "received": length,
                    "parameter": param_name,
                },
            )
            return build_error_envelope(error=err, sensitivity="low")
    return None


def _find_list_params(fn: Callable[..., Any]) -> list[str]:
    """Return parameter names whose annotation is a list/tuple/Sequence.

    Restricted to ``Sequence`` so that ``dict``/``set``/``frozenset`` —
    which are ``Collection`` but not ``Sequence`` — are not treated as
    list-capped. ``len()`` on a dict counts keys, not items, which would
    surface confusing ``too_many_items`` errors. ``str``/``bytes`` are
    also excluded (technically ``Sequence`` but list-cap semantics don't
    apply). ``X | None`` (Optional) annotations are unwrapped first.
    """
    import typing
    from collections.abc import Sequence
    from types import UnionType

    sig = inspect.signature(fn)
    try:
        type_hints = typing.get_type_hints(fn)
    except Exception:  # eval failure shouldn't block decoration
        return []
    list_params: list[str] = []

    for param_name in sig.parameters:
        annotation: Any = type_hints.get(param_name)
        if annotation is None:
            continue
        # Unwrap Optional[X] / X | None.
        origin = typing.get_origin(annotation)
        if origin is typing.Union or origin is UnionType:
            args = [a for a in typing.get_args(annotation) if a is not type(None)]
            if len(args) == 1:
                annotation = args[0]
                origin = typing.get_origin(annotation)
        # str/bytes are explicitly excluded.
        if annotation is str or annotation is bytes:
            continue
        # Direct origin match (covers list[X], Sequence[X], tuple[X, ...]).
        if origin in (list, tuple, Sequence):
            list_params.append(param_name)
            continue
        # Bare list/tuple type without subscript.
        if (
            isinstance(annotation, type)
            and annotation
            not in (
                str,
                bytes,
            )
            and issubclass(annotation, (list, tuple))
        ):
            list_params.append(param_name)
            continue
        # Generic alias with a non-builtin origin (e.g. custom Sequence subclass).
        if origin is not None and isinstance(origin, type):
            origin_type = cast(type, origin)
            try:
                if origin_type not in (str, bytes) and issubclass(
                    origin_type, Sequence
                ):
                    list_params.append(param_name)
            except TypeError:
                pass

    return list_params


def _check_envelope(fn_name: str, result: Any) -> ResponseEnvelope[Any]:
    if not isinstance(result, ResponseEnvelope):
        # mask_error_details=True at the server boundary swallows the TypeError
        # into a generic ToolError, so log the contract violation first.
        msg = f"{fn_name} returned {type(result).__name__}, expected ResponseEnvelope"
        logger.error(msg)
        raise TypeError(msg)
    return result


def _classify_or_raise(fn_name: str, exc: Exception) -> ResponseEnvelope[Any]:
    """Convert a classified domain exception to an error envelope, else re-raise.

    Retained for helpers composed *beneath* the public tool boundary
    (``internal_envelope_adapter``), where the outer ``mcp_tool`` wrapper is
    still there to catch and classify. The public boundary itself uses
    ``_classify_or_envelope``, which must never re-raise.
    """
    classified = classify_user_error(exc)
    if classified is None:
        raise exc
    logger.error(f"Tool {fn_name} raised {type(exc).__name__}: {classified.code}")
    return build_error_envelope(error=classified, sensitivity="low")


def _classify_or_envelope(fn_name: str, exc: Exception) -> ResponseEnvelope[Any]:
    """Convert any exception to an error envelope, classified where possible.

    Never raises. An exception that escapes the public boundary reaches
    fastmcp's ``mask_error_details``, which keeps only ``str(exc)`` — a bare
    string with no ``code`` and no ``hint`` for an agent to branch on. Every
    public tool failure must arrive as a structured envelope instead.
    """
    classified = classify_user_error(exc)
    if classified is None:
        # Frame chain, not the traceback: `logger.exception` would append
        # `<Type>: <str(exc)>`, and an exception message can carry an amount or
        # a SQL fragment. The log gets where it broke; nobody gets what it said.
        logger.error(
            f"Tool {fn_name} raised unclassified {type(exc).__name__} "
            f"at {exception_origin(exc)}"
        )
        return _build_unclassified_failure_envelope(fn_name, exc)
    logger.error(f"Tool {fn_name} raised {type(exc).__name__}: {classified.code}")
    return build_error_envelope(error=classified, sensitivity="low")


def _build_unclassified_failure_envelope(
    fn_name: str, exc: BaseException | None = None
) -> ResponseEnvelope[Any]:
    """Structured envelope for an exception ``classify_user_error`` rejects.

    Returned to the caller so the wire always carries a branchable ``code``.
    Also used as the row_count source for the audit emit on the cancellation
    path, where the ``CancelledError`` still propagates.

    Carries ``type(exc).__name__`` and never ``str(exc)``: exception messages
    embed file paths, SQL fragments, and user financial data (the same reason
    ``TransformService`` logs the type rather than the message).

    The hint names the exception type and origin because that is exactly what
    ``_classify_or_envelope`` logged. Promising a traceback would send an
    operator looking for something deliberately never written — and the only
    place to find it is the message this envelope exists to withhold.
    """
    exception_type = type(exc).__name__ if exc is not None else "unknown"
    err = UserError(
        f"Tool {fn_name} failed with an unhandled {exception_type}",
        code=error_codes.INFRA_UNCLASSIFIED_ERROR,
        hint=(
            "💡 This is a MoneyBin bug — the server log records the exception "
            "type and where it was raised (the message itself is withheld)"
        ),
        details={"tool": fn_name, "exception_type": exception_type},
    )
    return build_error_envelope(error=err, sensitivity="low")


def _build_timeout_envelope(
    fn_name: str, elapsed_s: float, timeout_s: float, *, remote_withdrawn: bool = False
) -> ResponseEnvelope[Any]:
    prefix = (
        "Remote access withdrawn; consent ledger outcome unverified. "
        if remote_withdrawn
        else ""
    )
    err = UserError(
        f"{prefix}Tool {fn_name} exceeded {timeout_s:.1f}s cap",
        code=error_codes.INFRA_TIMED_OUT,
        details={
            "tool": fn_name,
            "elapsed_s": round(elapsed_s, 3),
            "timeout_s": timeout_s,
            **({"remote_access_withdrawn": True} if remote_withdrawn else {}),
        },
    )
    return build_error_envelope(error=err, sensitivity="low")


def _envelope_row_count(envelope: ResponseEnvelope[Any]) -> int:
    """Best-effort row count for the privacy log."""
    return envelope.summary.returned_count


def _stamp_envelope_sensitivity(
    envelope: ResponseEnvelope[Any], sensitivity: Sensitivity
) -> ResponseEnvelope[Any]:
    """Return an envelope floored at the operation's static sensitivity.

    ``sensitivity`` is a floor, not an answer: it may only ever raise the
    envelope's already-derived tier, never lower it. Overriding unconditionally
    would let a payload that actually derived a higher tier (e.g. a helper that
    computed its own per-call sensitivity from the data it returned) get
    stamped back down to whatever the decorator declared — silently
    understating both the response and the privacy audit row. Comparison goes
    through ``sensitivity_to_tier`` (Tier is the one canonical severity
    ordering; see its docstring), the same mechanism the ``discloses=`` floor
    uses at registration time.
    """
    derived = Sensitivity(envelope.summary.sensitivity)
    floored = max(derived, sensitivity, key=sensitivity_to_tier)
    if floored.value == envelope.summary.sensitivity:
        return envelope
    updated = dataclasses.replace(
        envelope.summary,
        sensitivity=floored.value,  # pyright: ignore[reportArgumentType]
    )
    return dataclasses.replace(envelope, summary=updated)  # pyright: ignore[reportUnknownArgumentType]


def internal_envelope_adapter(
    *, sensitivity: Sensitivity
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Normalize an internal helper without publishing MCP tool metadata.

    Coarse registered tools own timeout, privacy, redaction, and audit behavior.
    This adapter only preserves the awaitable/error-envelope contract of helpers
    composed beneath that public boundary.
    """

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        is_coro = inspect.iscoroutinefunction(fn)
        if inspect.isasyncgenfunction(fn) or inspect.isgeneratorfunction(fn):
            raise TypeError(
                f"{fn.__name__} is a generator — envelope helpers must return directly"
            )

        @functools.wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> ResponseEnvelope[Any]:
            try:
                if is_coro:
                    result = await fn(*args, **kwargs)
                else:
                    result = await asyncio.to_thread(fn, *args, **kwargs)
            except Exception as exc:
                envelope = _classify_or_raise(fn.__name__, exc)
            else:
                envelope = _check_envelope(fn.__name__, result)
            if envelope.error is None:
                return _stamp_envelope_sensitivity(envelope, sensitivity)
            return envelope

        return wrapper

    return decorator


def mcp_tool(
    *,
    domain: str | None = None,
    read_only: bool = True,
    destructive: bool = False,
    idempotent: bool = True,
    open_world: bool = False,
    max_items: int | None | _UnsetType = _UNSET,
    dynamic_classification: bool = False,
    maximum_sensitivity: Sensitivity | None = None,
    discloses: Tier | None = None,
    timeout_seconds: float | _UnsetType = _UNSET,
) -> Callable[..., Any]:
    """Mark a function as an MCP tool. Sensitivity is derived from the return type.

    The return type must be ``ResponseEnvelope[T]`` where ``T`` is a
    typed dataclass / Pydantic model / TypedDict whose fields carry
    ``Annotated[..., DataClass.X]`` metadata. Registration fails with
    ``PrivacyContractError`` if the return type lacks classified
    metadata.

    Args:
        domain: Optional namespace tag stored as FastMCP grouping metadata.
        read_only: MCP readOnlyHint — default True (most MoneyBin tools are queries).
        destructive: MCP destructiveHint — irreversible state change.
        idempotent: MCP idempotentHint — safe to retry without side effects.
        open_world: MCP openWorldHint — defaults to False (closed-world).
        max_items: Per-tool override for ``MCPConfig.max_items``. ``None``
            disables the cap. Sentinel ``_UNSET`` inherits from settings.
        dynamic_classification: Per-call classification mode for tools whose
            return shape is determined at call time (e.g. dynamic SQL). When
            True, the tool is responsible for setting ``summary.sensitivity``
            and ``classes_returned`` via ``build_envelope``; the decorator
            skips static sensitivity stamping and ``redact_typed``, and logs
            the per-call values from the envelope instead of static closure
            constants.

            TRUST CONTRACT — a ``dynamic_classification=True`` tool MUST call
            ``redact_records`` (from ``moneybin.privacy.redaction``), or run an
            equivalent masking pass, on EVERY data path before returning. The
            decorator does NOT redact on its behalf: skipping ``redact_typed``
            means a tool that forgets ``redact_records`` (or only masks on the
            success path) returns unmasked CRITICAL data with no safety net.
            Prefer routing through ``moneybin.privacy.sql_query.execute_sql_query``,
            which redacts before returning. Static tools must NOT use this flag.
        maximum_sensitivity: Required ceiling for a dynamic-classification tool.
            This is a declared contract for documentation and admission review;
            it does not replace the tool's per-call classification. Static tools
            derive a floor from their typed response and must not set this.
        discloses: Tier this tool shows the caller *outside* its typed response —
            in practice, the text of a confirmation elicitation. The derived tier
            walks the payload, so a prompt rendering transaction dates or a
            user's own account label discloses MEDIUM through a tool whose
            response carries only record ids. Declared here, that tier is folded
            in as a floor: it can raise the tool's sensitivity, never lower it,
            so it cannot be used to talk a CRITICAL payload out of being masked.
            Omit it unless the tool renders classified content in a prompt.
        timeout_seconds: Per-tool floor over ``MCPConfig.tool_timeout_seconds``;
            a higher configured limit still wins. Sentinel ``_UNSET`` inherits
            from settings. Use this for tools whose natural runtime exceeds the
            default cap: any that can rebuild tables, or an interactive OAuth
            flow that waits for a user browser click.

    Every tool is wrapped with:
    1. Wall-clock timeout guard (unchanged from prior behavior)
    2. Privacy redaction via ``redact_typed`` (PR 2: CRITICAL masks, unless dynamic_classification)
    3. ``privacy.log.jsonl`` event write per call
    """
    if dynamic_classification and maximum_sensitivity is None:
        raise ValueError("dynamic_classification=True requires maximum_sensitivity=")
    if not dynamic_classification and maximum_sensitivity is not None:
        raise ValueError(
            "maximum_sensitivity is only valid with dynamic_classification=True"
        )
    if dynamic_classification and discloses is not None:
        raise ValueError(
            "discloses is only valid for a static tool; a dynamic tool already "
            "sets its own per-call sensitivity"
        )

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        try:
            return_hint = typing.get_type_hints(fn).get("return")
        except (NameError, TypeError) as exc:
            raise PrivacyContractError(
                f"{fn.__name__}: could not resolve return annotation ({exc}); "
                "ensure the payload type is imported at decoration time"
            ) from exc
        if return_hint is None:
            raise PrivacyContractError(
                f"{fn.__name__} has no return annotation; "
                "every @mcp_tool must declare -> ResponseEnvelope[T]"
            )
        if typing.get_origin(return_hint) is not ResponseEnvelope:
            raise PrivacyContractError(
                f"{fn.__name__} return type must be ResponseEnvelope[T], "
                f"got {return_hint!r}"
            )
        payload_type_args = typing.get_args(return_hint)
        if not payload_type_args:
            raise PrivacyContractError(
                f"{fn.__name__} return type ResponseEnvelope must be parameterized "
                "(e.g. ResponseEnvelope[AccountListPayload])"
            )
        payload_type_arg = payload_type_args[0]

        # Derive sensitivity at registration time from the return type annotation.
        # Raises PrivacyContractError if the return type isn't ResponseEnvelope[T]
        # with classified T — unless dynamic_classification=True is set.
        if dynamic_classification:
            # The exact per-call sensitivity is set by the tool itself and
            # preserved by the decorator (not stamped over). The explicit
            # ceiling is metadata for admission and documentation only.
            sensitivity = typing.cast(Sensitivity, maximum_sensitivity)
            classes_for_log: list[str] = ["unclassified"]
            has_critical = False
        else:
            # derive_tier raises PrivacyContractError naming the *payload type*;
            # re-raise naming the tool too, so a registration-time failure points
            # at which @mcp_tool needs the fix, not just the orphaned payload.
            try:
                tier = derive_tier(payload_type_arg)
            except PrivacyContractError as exc:
                raise PrivacyContractError(f"{fn.__name__}: {exc}") from exc
            # A floor, never an answer: max() keeps a CRITICAL payload CRITICAL
            # even when the prompt is declared MEDIUM. Tier is an IntEnum for
            # exactly this.
            if discloses is not None:
                tier = max(tier, discloses)
            sensitivity = tier_to_sensitivity(tier)
            classes_for_log = classify(payload_type_arg).classes_returned
            # Skip the redact_typed walk for payloads that would pass through
            # unchanged. Derived from _TRANSFORMS (not `tier == CRITICAL`) so
            # the gate stays correct automatically when PR3 wires real
            # HIGH/MEDIUM transforms: the moment a DataClass stops being
            # _passthrough, every payload carrying it starts being walked. No
            # CRITICAL-only trap. Today this is exactly the CRITICAL set.
            has_critical = has_active_transform(payload_type_arg)

        is_coro = inspect.iscoroutinefunction(fn)
        if inspect.isasyncgenfunction(fn):
            raise TypeError(
                f"{fn.__name__} is an async generator — MCP tools must be regular coroutines or sync functions"
            )
        if inspect.isgeneratorfunction(fn):
            raise TypeError(
                f"{fn.__name__} is a sync generator — MCP tools must return ResponseEnvelope directly"
            )

        list_params = _find_list_params(fn)
        # Cache the signature at decoration time. inspect.signature is not cheap,
        # and tools with list_params would otherwise rebuild it on every call.
        cached_sig = inspect.signature(fn) if list_params else None

        # A write is decided before it commits, and a static tier is already the
        # answer; only a per-call read has to run before it can be judged.
        needs_prior_consent = sensitivity_to_tier(sensitivity) >= Tier.MEDIUM and (
            not dynamic_classification or not read_only
        )

        async def _emit_privacy_event(
            env: ResponseEnvelope[Any], gate: SharingGate | None
        ) -> None:
            """Write the per-call privacy.log event off the event loop.

            Called on every return path (success, cap violation, timeout,
            classified error) so the audit trail covers blocked / failed
            invocations, not just successes. The write (lock + file I/O) runs
            via asyncio.to_thread so a slow/NFS log mount can't stall the event
            loop and serialize concurrent tool calls.

            For dynamic_classification tools, reads sensitivity and classes from
            the envelope itself (set by the tool per call). For static tools,
            sensitivity is also read off the envelope — every call site below
            goes through ``_finish`` (stamp, then emit), so this always sees
            the floored (derived vs. declared) value, never a stale closure
            read — while classes still use the registration-time closure value
            (`classes_for_log`), which is a fixed function of the return type
            with no per-call analogue to floor against (MB-157).
            """
            # Both kinds read sensitivity off the envelope now: a dynamic tool
            # set it per call, and a static tool's has been floored by
            # _stamp_sensitivity on every path that reaches here. Only the data
            # classes still branch.
            ev_sensitivity = env.summary.sensitivity
            if dynamic_classification:
                # Only an absent (None) field falls back; an explicit empty list
                # is a real "no data classes" signal and is preserved as-is.
                ev_classes = (
                    env.classes_returned
                    if env.classes_returned is not None
                    else ["unclassified"]
                )
            else:
                ev_classes = classes_for_log
            event = build_tool_call_event(
                actor=f"mcp.{_public_privacy_actor.get() or fn.__name__}",
                sensitivity=ev_sensitivity,
                classes_returned=ev_classes,
                # Generic envelope type erased; _envelope_row_count handles Any.
                row_count=_envelope_row_count(env),  # pyright: ignore[reportUnknownArgumentType]
                sharing=gate.audit_fields() if gate is not None else None,
            )
            await asyncio.to_thread(write_privacy_event, event)

        def _stamp_sensitivity(env: ResponseEnvelope[Any]) -> ResponseEnvelope[Any]:
            """Floor summary.sensitivity at the decorator-derived tier.

            Error envelopes from build_error_envelope hardcode "low"; without
            this a CRITICAL-tier tool (e.g. accounts_get) that raises would
            report summary.sensitivity="low" in its error response and audit
            row, understating the tier. It raises and never lowers, so a call
            that already derived a higher tier keeps it. Applied on every
            exit path, via ``_finish`` — including the crash/cancellation paths that
            build their envelope inline (MB-157: _emit_privacy_event's static
            branch reads sensitivity off the envelope, so a path that skipped
            this stamp would under-report its audit row).

            No-op for dynamic_classification tools: their sensitivity is decided
            per call (the static ``sensitivity`` here is only a HIGH placeholder),
            so stamping it would inflate every cap/timeout/error envelope —
            which carry no row data and should stay low — to HIGH.
            """
            if dynamic_classification:
                return env
            return _stamp_envelope_sensitivity(env, sensitivity)

        async def _finish(
            env: ResponseEnvelope[Any], gate: SharingGate | None
        ) -> ResponseEnvelope[Any]:
            """Stamp, decide consent, then audit: the only way an envelope leaves (MB-157)."""
            env = _stamp_sensitivity(env)
            if gate is not None:
                env = _stamp_sensitivity(await asyncio.to_thread(gate.release, env))
                if gate.decision == "allowed":
                    from moneybin.mcp.remote.egress import pin_sharing_grant

                    pin_sharing_grant(gate)
                gate.count()
            await _emit_privacy_event(env, gate)
            return env

        @functools.wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> ResponseEnvelope[Any]:
            log_tool_call(_public_privacy_actor.get() or fn.__name__, sensitivity)
            gate = open_sharing_gate()
            if (
                gate is not None
                and needs_prior_consent
                and not await asyncio.to_thread(gate.granted)
            ):
                return await _finish(gate.refusal(), gate)
            # Resolve cap: explicit per-tool override wins; otherwise inherit settings.
            cap_attr = cast(
                "int | None | _UnsetType",
                wrapper._mcp_max_items,  # type: ignore[attr-defined]
            )
            if isinstance(cap_attr, _UnsetType):
                cap: int | None = _get_max_items()
            else:
                cap = cap_attr
            if list_params and cached_sig is not None:
                bound: dict[str, Any]
                try:
                    bound = dict(cached_sig.bind_partial(*args, **kwargs).arguments)
                except TypeError:
                    bound = {}
                cap_error = _check_collection_caps(fn.__name__, list_params, bound, cap)
                if cap_error is not None:
                    return await _finish(cap_error, gate)
            timeout_attr = cast(
                "float | _UnsetType",
                wrapper._mcp_timeout_seconds,  # type: ignore[attr-defined]
            )
            timeout_s = _get_timeout_seconds()
            if not isinstance(timeout_attr, _UnsetType):
                timeout_s = max(timeout_s, timeout_attr)
            started = time.monotonic()
            request_lifetime = RequestLifetime()
            # Per-call holder: get_database stores this call's connection
            # (read or write) here via _call_conn_holder so the timeout handler can
            # interrupt *this* call's connection specifically rather than
            # whatever is in the process-global slot (which might belong to a
            # different concurrent tool call if this tool closed its connection
            # mid-function before timing out).
            _conn_for_this_call: list[Any] = [None]
            # asyncio.timeout()'s .expired() lets us distinguish a cap-fired
            # TimeoutError from one the tool body raised itself (e.g., a
            # downstream HTTP timeout). Without this, both surface as
            # TimeoutError and would be misclassified as cap-fired, causing
            # spurious DB resets and misleading "timed_out" envelopes.
            cm = asyncio.timeout(timeout_s)
            try:
                # Bind one operation() for this tool call so every audit row it
                # writes shares one operation_id (REC-PR1). Set before
                # asyncio.to_thread so the copied context carries the id into
                # the sync tool body's worker thread; async bodies inherit it
                # via the task context. Scoped to fn execution only — audit rows
                # are written there; the except handlers below emit privacy-log
                # events (not audit rows), so they need no operation context.
                # Registered on the context, not the thread, and around BOTH
                # branches: an async tool body opens its write connection on a
                # worker thread it spawns itself (asyncio.to_thread), which
                # inherits this context but would never see a thread-local set
                # here. Without it the connection goes unregistered and the
                # timeout handler has nothing to interrupt, so the write commits
                # after the caller already received a timed_out envelope.
                holder_token = _call_conn_holder.set(_conn_for_this_call)
                try:
                    with (
                        operation(surface="mcp") as operation_id,
                        request_lifetime_scope(request_lifetime),
                        sharing_gate_scope(gate),
                    ):
                        if gate is not None:
                            gate.operation_id = operation_id
                            gate.wrote = not read_only
                        async with cm:
                            # Published so a confirmation prompt can stop the
                            # cap while it waits on a human; set inside the
                            # `async with` because reschedule() requires an
                            # entered Timeout.
                            timeout_token = _active_tool_timeout.set(cm)
                            try:
                                if is_coro:
                                    result = await fn(*args, **kwargs)
                                else:
                                    result = await asyncio.to_thread(
                                        fn, *args, **kwargs
                                    )
                            finally:
                                _active_tool_timeout.reset(timeout_token)
                finally:
                    _call_conn_holder.reset(holder_token)
            except TimeoutError as exc:
                if not cm.expired():
                    return await _finish(_classify_or_envelope(fn.__name__, exc), gate)
                elapsed = time.monotonic() - started
                request_lifetime.cancel()
                await asyncio.to_thread(request_lifetime.wait_for_publication)
                # Only reset THIS call's own connection. If the call timed out
                # before acquiring one (e.g. queued behind another writer when
                # tool_timeout < the write-lock wait), _conn_for_this_call[0] is
                # None and there is nothing of ours to reset — and we must NOT
                # fall back to interrupt_and_reset_database()'s process-global
                # slot, which would interrupt a *different* call's healthy active
                # writer.
                #
                # This relies on get_database registering the acquired conn in
                # the per-call holder. The holder is a ContextVar set around both
                # branches, so it reaches a sync body's worker thread AND the
                # thread an async body spawns for its own write (the link-set
                # tools do exactly that) — either way the conn registers and this
                # handler can interrupt it.
                #
                # A sync tool body runs in a thread-pool worker we cannot cancel.
                # The one way that worker could commit after the caller gave up
                # is to still be queued at the write lock when the tool times
                # out, then acquire and commit afterward — which requires the
                # tool timeout to be shorter than the write-lock wait. MCPConfig
                # forbids that (tool_timeout_seconds >= the write-lock wait), so
                # the worker has always stopped queuing (acquired or errored) by
                # the time the caller times out. The guard here still only resets
                # this call's own connection, never a different call's.
                if _conn_for_this_call[0] is not None:
                    logger.warning(
                        f"Tool {fn.__name__} timed out after {elapsed:.2f}s "
                        f"(cap {timeout_s:.1f}s); interrupting DB and resetting connection"
                    )
                    try:
                        interrupt_and_reset_database(_conn_for_this_call[0])
                    except Exception as cleanup_exc:  # cleanup must not raise
                        logger.error(
                            f"interrupt_and_reset_database failed during {fn.__name__} "
                            f"timeout cleanup: {type(cleanup_exc).__name__}"
                        )
                else:
                    # Timed out before acquiring a connection — nothing of ours to
                    # reset. Log accurately so a post-mortem doesn't chase a reset
                    # that never happened.
                    logger.warning(
                        f"Tool {fn.__name__} timed out after {elapsed:.2f}s "
                        f"(cap {timeout_s:.1f}s); no connection acquired, nothing to reset"
                    )
                # Brief grace period: the surviving sync-tool thread needs a
                # tick to see the closed DuckDB connection, raise, and unwind
                # any per-tool resources (e.g. InboxService.acquire_lock's
                # flock). Without this, an immediate retry hits inbox_busy
                # while the previous thread is still in its finally block.
                try:
                    await asyncio.sleep(0.5)
                except BaseException:
                    # CancelledError (a BaseException, not Exception) raised here
                    # would escape both the TimeoutError and Exception handlers
                    # with no audit row. Emit the crash event, then propagate.
                    await _finish(
                        _build_unclassified_failure_envelope(fn.__name__), gate
                    )
                    raise
                return await _finish(
                    _build_timeout_envelope(
                        fn.__name__,
                        elapsed,
                        timeout_s,
                        remote_withdrawn=isinstance(
                            exc.__cause__.__cause__
                            if exc.__cause__ is not None
                            else None,
                            RemoteWithdrawalPartialError,
                        ),
                    ),
                    gate,
                )
            except DirectInputRequiredError:
                # The prompt itself can show what this tool reads.
                if (
                    gate is not None
                    and needs_prior_consent
                    and not await asyncio.to_thread(gate.granted)
                ):
                    return await _finish(gate.refusal(), gate)
                await _finish(
                    build_error_envelope(
                        error=UserError(
                            "Human input required.",
                            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                        ),
                        sensitivity="low",
                    ),
                    gate,
                )
                raise
            except Exception as exc:
                # Unclassified exceptions return a structured envelope rather
                # than propagating to mask_error_details, which would reduce
                # the failure to an opaque str(exc) with no code to branch on.
                return await _finish(_classify_or_envelope(fn.__name__, exc), gate)
            except asyncio.CancelledError:
                # External cancellation (client disconnect / server shutdown)
                # raises CancelledError — a BaseException that bypasses the
                # TimeoutError and Exception handlers above. Without this branch
                # the aborted invocation never reaches _finish and is
                # missing from privacy.log.jsonl, leaving a hole in the tool-call
                # audit surface. shield() so the audit write completes even under
                # multiple concurrent cancel() calls (rapid reconnect / shutdown),
                # where a bare await inside the handler would be re-cancelled
                # before the write lands. Then re-raise — cancellation must never
                # be swallowed.
                request_lifetime.cancel()
                await asyncio.to_thread(request_lifetime.wait_for_publication)
                try:
                    await asyncio.shield(
                        _finish(_build_unclassified_failure_envelope(fn.__name__), gate)
                    )
                except asyncio.CancelledError:
                    # The shielded emit keeps running in the background; this
                    # re-cancel only interrupts our wait, not the write.
                    pass
                raise
            # _check_envelope raises TypeError when a tool returns a non-
            # ResponseEnvelope. That's an envelope-contract violation — a
            # MoneyBin bug — but the caller still gets a structured code
            # rather than the bare string mask_error_details would produce.
            # _check_envelope has already logged the violation.
            try:
                envelope = _check_envelope(fn.__name__, result)
            except TypeError as exc:
                return await _finish(
                    _build_unclassified_failure_envelope(fn.__name__, exc), gate
                )
            # Redact CRITICAL fields before returning. Skip the walk entirely
            # for tools whose return type has no CRITICAL field — the result
            # would be value-identical and the dataclass-tree rebuild is the
            # most expensive thing on the hot path. Dynamic-classification tools
            # also skip: they already applied redact_records per call.
            #
            # Deliberately NOT gated on `envelope.error is None`. That gate was
            # only safe while every error envelope came from
            # build_error_envelope, which forces data=[]. A tool may now attach
            # `error` to a payload-carrying envelope when the payload explains
            # the failure (import_files' all-failed batch keeps its files[]),
            # so skipping on `error` would leave real payload data unwalked.
            # Walking a data=[] error envelope is nearly free.
            if (
                has_critical
                and not dynamic_classification
                # ResponseEnvelope.data type param is erased after the
                # dataclasses.replace above; pyright can't see it's narrowable.
                and envelope.data is not None  # pyright: ignore[reportUnknownMemberType]
            ):
                # Same reason: envelope.data is `Unknown` after the generic erase.
                redacted_data = redact_typed(envelope.data, consent=None)  # pyright: ignore[reportUnknownMemberType,reportUnknownArgumentType]
                envelope = dataclasses.replace(envelope, data=redacted_data)  # pyright: ignore[reportUnknownArgumentType]
            # _finish stamps (a no-op for dynamic tools) after redaction; redaction
            # only rewrites `data`, so stamping last is equivalent to stamping
            # first and the audit event sees the redacted envelope.
            return await _finish(envelope, gate)

        wrapper._mcp_sensitivity = sensitivity  # type: ignore[attr-defined]
        # One attribute, two meanings, and the docs must not blur them: for a
        # dynamic tool this is the declared ceiling (`maximum_sensitivity=`),
        # which nothing enforces at runtime; for a static tool it is the tier
        # derived from the return type, which `_stamp_envelope_sensitivity`
        # treats as a floor the envelope may only raise. It was named
        # `_mcp_maximum_sensitivity` until MB-157, when publishing the static
        # half as a "maximum" became a promise the floor can break.
        wrapper._mcp_declared_sensitivity = sensitivity  # type: ignore[attr-defined]
        wrapper._mcp_dynamic_classification = dynamic_classification  # type: ignore[attr-defined]
        wrapper._mcp_domain = domain  # type: ignore[attr-defined]
        wrapper._mcp_read_only = read_only  # type: ignore[attr-defined]
        wrapper._mcp_destructive = destructive  # type: ignore[attr-defined]
        wrapper._mcp_idempotent = idempotent  # type: ignore[attr-defined]
        wrapper._mcp_open_world = open_world  # type: ignore[attr-defined]
        wrapper._mcp_max_items = max_items  # type: ignore[attr-defined]
        wrapper._mcp_timeout_seconds = timeout_seconds  # type: ignore[attr-defined]
        wrapper._mcp_list_params = list_params  # type: ignore[attr-defined]
        return wrapper

    return decorator
