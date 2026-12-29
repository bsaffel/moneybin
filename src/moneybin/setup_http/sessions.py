"""One launch's conditional requests and bounded POST replay history."""

import asyncio
import json
import re
from dataclasses import asdict
from typing import get_args

from pydantic import TypeAdapter
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response

from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    ConnectionCheck,
    ConnectionEvidence,
    ConnectionSession,
)
from moneybin.services.assistant_setup.models import LaunchContext
from moneybin.services.assistant_setup.session import SetupSession
from moneybin.setup_http.errors import check_in_progress, error
from moneybin.setup_http.schemas import (
    CONNECTIONS,
    ETAG_PATTERN,
    KEY_PATTERN,
    ROOT,
    STATUS,
    ConnectionPage,
    ConnectionSessionStatus,
    CreateConnectionSession,
    CreateSession,
    PageRequest,
    RuntimeStatus,
    SessionStatus,
)
from moneybin.setup_http.security import LaunchOutcome, SetupLaunch
from moneybin.utils.user_config import normalize_profile_name

_MAX_POSTS = 128
_MAX_BODY = 1024
_CHECK_SECONDS = 5
Selection = CreateSession | CreateConnectionSession
_INJECTED_SELECTION: TypeAdapter[Selection] = TypeAdapter(Selection)


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError
    return fields


async def _selection(request: Request, allow_live: bool) -> Selection | None:
    path = request.scope["path"]
    if request.scope["query_string"] and path != CONNECTIONS:
        raise ValueError
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > _MAX_BODY:
            raise ValueError
        body.extend(chunk)
    if path != ROOT:
        if body:
            raise ValueError
        return None
    types = request.headers.getlist("content-type")
    if (
        len(types) != 1
        or types[0].partition(";")[0].strip().lower() != "application/json"
    ):
        raise ValueError
    data = json.loads(body.decode(), object_pairs_hook=_unique_fields)
    if allow_live:
        return _INJECTED_SELECTION.validate_python(data)
    return CreateSession.model_validate(data)


def _status(
    session: SetupSession | ConnectionSession, *, created: bool = False
) -> Response:
    headers = {"ETag": f'"{session.revision}"'}
    if created:
        headers["Location"] = f"{ROOT}/{session.id}"
    if isinstance(session, ConnectionSession):
        model = ConnectionSessionStatus(
            id=session.id,
            mode="live",
            profile=session.binding.profile,
            launch_context=session.binding.launch_context,
            assistant=session.binding.assistant,
            phase=session.phase,
            revision=session.revision,
            next_action="restart_setup"
            if session.phase == "ambiguous"
            else "run_checks",
        )
    else:
        action = {"ready": "review_handoff", "completed": "close"}.get(
            session.phase, "run_checks"
        )
        model = SessionStatus.model_validate({**asdict(session), "next_action": action})
    return JSONResponse(
        model.model_dump(mode="json"),
        status_code=201 if created else 200,
        headers=headers,
    )


def _projection(request: Request, session: ConnectionSession) -> Response:
    if session.phase == "pending":
        return error("not_found")
    if request.scope["path"] == STATUS:
        model = RuntimeStatus(
            revision=session.revision,
            available=session.available,
            locked=session.locked,
        )
    else:
        params = request.query_params
        if len(params) != len(params.multi_items()):
            return error("invalid_request")
        try:
            page = PageRequest.model_validate(dict(params))
        except ValueError:
            return error("invalid_request")
        rows = session.connections
        start = 0
        if page.after is not None:
            for index, row in enumerate(rows, 1):
                if row.id == page.after:
                    start = index
                    break
            else:
                return error("not_found")
        items = rows[start : start + page.limit]
        model = ConnectionPage(
            revision=session.revision,
            items=items,
            next_cursor=items[-1].id if start + len(items) < len(rows) else None,
        )
    return JSONResponse(
        model.model_dump(mode="json"), headers={"ETag": f'"{session.revision}"'}
    )


class Sessions:
    """Bind one workflow and its receipts to the launch that created it."""

    def __init__(
        self,
        profile: str,
        launch_context: LaunchContext,
        connection_check: ConnectionCheck | None = None,
    ) -> None:
        """Resolve the trusted profile before accepting browser input."""
        if (
            "/" in profile
            or "\\" in profile
            or launch_context not in get_args(LaunchContext)
        ):
            raise ValueError("Select a profile by name and a known launch context.")
        self.profile = normalize_profile_name(profile)
        self.context: LaunchContext = launch_context
        self.owner: SetupLaunch | None = None
        self.session: SetupSession | ConnectionSession | None = None
        self.connection_check = connection_check
        self.pending: asyncio.Task[ConnectionEvidence] | None = None
        self.receipts: dict[
            str, tuple[tuple[str, str | None, Selection | None], Response | None]
        ] = {}

    def _close(self, outcome: LaunchOutcome) -> None:
        self.receipts.clear()
        self.session = None
        if self.pending is not None:
            self.pending.cancel()

    async def handle(self, request: Request) -> Response:
        """Serialize admission, revision check and update on the launch event loop."""
        launch: SetupLaunch = request.state.launch
        resource = request.path_params.get("id")
        try:
            selection = await _selection(request, self.connection_check is not None)
        except (ValueError, ClientDisconnect):
            return error("invalid_request")

        # No await between admission and reserving the key and its receipt slot.
        if launch.outcome is not None:
            return error("expired")
        if self.owner is not None and launch is not self.owner:
            return error("not_found")
        if request.scope["path"] in (STATUS, CONNECTIONS):
            if not isinstance(self.session, ConnectionSession):
                return error("not_found")
            return _projection(request, self.session)
        if resource is not None:
            if self.session is None or resource != self.session.id:
                return error("not_found")
            if request.method in ("GET", "HEAD"):
                return _status(self.session)

        tags = request.headers.getlist("if-match")
        if (resource is None and tags) or (
            resource is not None
            and (len(tags) != 1 or not re.fullmatch(ETAG_PATTERN, tags[0]))
        ):
            return error("invalid_request")
        tag = tags[0] if tags else None
        key = None
        fingerprint = (request.scope["path"], tag, selection)
        if request.method == "POST":
            keys = request.headers.getlist("idempotency-key")
            if len(keys) != 1 or not re.fullmatch(KEY_PATTERN, keys[0]):
                return error("invalid_request")
            key = keys[0]
            if key in self.receipts:
                previous, response = self.receipts[key]
                if previous != fingerprint:
                    return error("key_conflict")
                if response is None:
                    return check_in_progress()
                request.state.replayed = True
                return response
            if len(self.receipts) >= _MAX_POSTS:
                return error("retry_limit")
            self.receipts[key] = fingerprint, None

        try:
            response = await self._apply(launch, request, tag, selection)
        except asyncio.CancelledError:
            if key is not None:
                self.receipts.pop(key, None)
            raise
        if key is not None and launch.outcome is None:
            self.receipts[key] = fingerprint, response
        return response

    async def _apply(
        self,
        launch: SetupLaunch,
        request: Request,
        tag: str | None,
        selection: Selection | None,
    ) -> Response:
        if selection is not None:
            if self.session:
                return error("session_exists")
            self.owner = launch
            launch.on_close = self._close
            if isinstance(selection, CreateConnectionSession):
                self.session = ConnectionSession(
                    ConnectionAttempt(self.profile, selection.assistant, self.context)
                )
            else:
                self.session = SetupSession(
                    self.profile, self.context, selection.assistant, selection.mode
                )
            return _status(self.session, created=True)

        session = self.session
        if session is None:
            return error("not_found")
        if tag != f'"{session.revision}"':
            return error("stale_revision")
        if request.method == "DELETE":
            launch.close("cancelled")
            return Response(status_code=204)
        if isinstance(session, ConnectionSession):
            if self.pending is not None:
                return check_in_progress()
            if (
                request.scope["path"].endswith("/finish")
                or self.connection_check is None
            ):
                return error("denied")
            return await self._check(launch, session, self.connection_check)
        if request.scope["path"].endswith("/finish"):
            finished = session.finish()
            if finished is None:
                return error("checks_required")
            launch.close("completed")
            return _status(finished)
        try:
            checked = session.checked()
        except (OSError, RuntimeError):
            # Path.expanduser raises RuntimeError when the profile home is unavailable.
            return error("unavailable")
        if launch.outcome is not None:
            return error("expired")
        self.session = checked
        return _status(checked)

    async def _check(
        self, launch: SetupLaunch, session: ConnectionSession, check: ConnectionCheck
    ) -> Response:
        # A checker may catch cancellation. Stop waiting at the deadline, but
        # keep its slot occupied until it actually stops.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _CHECK_SECONDS
        task = self.pending = asyncio.create_task(check(session.binding))
        try:
            done, _ = await asyncio.wait({task}, timeout=_CHECK_SECONDS)
            if launch.outcome is not None or self.session is not session:
                return error("expired")
            if not done or loop.time() >= deadline or task.cancelled():
                return error("unavailable")
            try:
                checked = session.checked(task.result())
            except (OSError, RuntimeError, ValueError):
                return error("unavailable")
            if launch.outcome is not None:
                return error("expired")
            self.session = checked
            return _status(checked)
        finally:
            if task.done():
                self._release(task)
            else:
                task.cancel()
                task.add_done_callback(self._release)

    def _release(self, task: asyncio.Task[ConnectionEvidence]) -> None:
        if not task.cancelled():
            task.exception()  # Consume failures even after expiry or cancellation.
        self.pending = None
