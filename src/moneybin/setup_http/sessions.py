"""One launch's conditional requests and bounded POST replay history."""

import json
import re
import time
from dataclasses import asdict
from typing import get_args

from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response

from moneybin.metrics.registry import SETUP_PHASE_SECONDS, SETUP_SESSIONS_TOTAL
from moneybin.services.assistant_setup.models import LaunchContext
from moneybin.services.assistant_setup.session import SetupSession
from moneybin.setup_http.errors import error
from moneybin.setup_http.schemas import (
    ETAG_PATTERN,
    KEY_PATTERN,
    ROOT,
    CreateSession,
    SessionStatus,
)
from moneybin.setup_http.security import LaunchOutcome, SetupLaunch
from moneybin.utils.user_config import normalize_profile_name

_MAX_POSTS = 128
_MAX_BODY = 1024


def _unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError
    return fields


async def _selection(request: Request, create: bool) -> CreateSession | None:
    if request.scope["query_string"]:
        raise ValueError
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > _MAX_BODY:
            raise ValueError
        body.extend(chunk)
    if not create:
        if body:
            raise ValueError
        return None
    types = request.headers.getlist("content-type")
    if (
        len(types) != 1
        or types[0].partition(";")[0].strip().lower() != "application/json"
    ):
        raise ValueError
    return CreateSession.model_validate(
        json.loads(body.decode(), object_pairs_hook=_unique_fields)
    )


def _status(session: SetupSession, *, created: bool = False) -> Response:
    headers = {"ETag": f'"{session.revision}"'}
    if created:
        headers["Location"] = f"{ROOT}/{session.id}"
    action = {"ready": "review_handoff", "completed": "close"}.get(
        session.phase, "run_checks"
    )
    model = SessionStatus.model_validate({**asdict(session), "next_action": action})
    return JSONResponse(
        model.model_dump(mode="json"),
        status_code=201 if created else 200,
        headers=headers,
    )


class Sessions:
    """Bind one workflow and its receipts to the launch that created it."""

    def __init__(self, profile: str, launch_context: LaunchContext) -> None:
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
        self.session: SetupSession | None = None
        self.receipts: dict[
            str, tuple[tuple[str, str | None, CreateSession | None], Response]
        ] = {}
        self.phase_start = 0.0

    def _observe(self) -> None:
        now = time.monotonic()
        if self.session:
            SETUP_PHASE_SECONDS.labels(phase=self.session.phase).observe(
                now - self.phase_start
            )
        self.phase_start = now

    def _close(self, outcome: LaunchOutcome) -> None:
        self._observe()
        SETUP_SESSIONS_TOTAL.labels(outcome=outcome).inc()
        self.receipts.clear()

    async def handle(self, request: Request) -> Response:
        """Serialize admission, revision check and update on the launch event loop."""
        launch: SetupLaunch = request.state.launch
        resource = request.path_params.get("id")
        try:
            selection = await _selection(request, resource is None)
        except (ValueError, ClientDisconnect):
            return error("invalid_request")

        # No await from this expiry check through recording the result.
        if launch.outcome is not None:
            return error("expired")
        if self.owner is not None and launch is not self.owner:
            return error("not_found")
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
                request.state.replayed = True
                return response
            if len(self.receipts) >= _MAX_POSTS:
                return error("retry_limit")

        response = self._apply(launch, request, tag, selection)
        if key is not None and launch.outcome is None:
            self.receipts[key] = fingerprint, response
        return response

    def _apply(
        self,
        launch: SetupLaunch,
        request: Request,
        tag: str | None,
        selection: CreateSession | None,
    ) -> Response:
        if selection is not None:
            if self.session:
                return error("session_exists")
            self.owner = launch
            launch.on_close = self._close
            self._observe()
            self.session = SetupSession(
                self.profile, self.context, selection.assistant, selection.mode
            )
            SETUP_SESSIONS_TOTAL.labels(outcome="started").inc()
            return _status(self.session, created=True)

        session = self.session
        if session is None:
            return error("not_found")
        if tag != f'"{session.revision}"':
            return error("stale_revision")
        if request.method == "DELETE":
            launch.close("cancelled")
            return Response(status_code=204)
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
        if checked.phase != session.phase:
            self._observe()
            if checked.phase == "blocked":
                SETUP_SESSIONS_TOTAL.labels(outcome="blocked").inc()
        self.session = checked
        return _status(checked)
