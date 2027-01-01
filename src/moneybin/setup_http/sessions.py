"""One launch's conditional requests and bounded POST replay history."""

import asyncio
import json
import re
from dataclasses import asdict, replace
from typing import get_args

from pydantic import TypeAdapter
from starlette.requests import ClientDisconnect, Request
from starlette.responses import JSONResponse, Response

from moneybin.services.assistant_setup.connection import (
    AmbiguousPairingError,
    ConnectionAttempt,
    ConnectionCheck,
    ConnectionPhase,
    ConnectionSession,
    GuidedSetup,
    GuidedStepError,
    StalePreflightError,
)
from moneybin.services.assistant_setup.models import LaunchContext
from moneybin.services.assistant_setup.session import SetupSession
from moneybin.services.remote_access.control import valid_pairing_value
from moneybin.services.remote_access.review import ReviewUnavailableError
from moneybin.setup_http.errors import check_in_progress, error
from moneybin.setup_http.schemas import (
    CONNECTIONS,
    ETAG_PATTERN,
    KEY_PATTERN,
    ROOT,
    STATUS,
    ConnectionAction,
    ConnectionPage,
    ConnectionSessionStatus,
    CreateConnectionSession,
    CreateSession,
    Decision,
    PageRequest,
    PairingProof,
    Publication,
    Resume,
    RuntimeStatus,
    SessionStatus,
    Unlock,
)
from moneybin.setup_http.security import LaunchOutcome, SetupLaunch
from moneybin.utils.user_config import normalize_profile_name

_MAX_POSTS = 128
_MAX_BODY = 1024
_CHECK_SECONDS = 5
Creation = CreateSession | CreateConnectionSession
Intent = Publication | Decision | Unlock
Selection = Creation | Intent
_BODIES = {
    "publication-requests": Publication,
    "decisions": Decision,
    "unlocks": Unlock,
}
_INJECTED_SELECTION: TypeAdapter[Creation] = TypeAdapter(Creation)
_NEXT_ACTION: dict[ConnectionPhase, ConnectionAction] = {
    "ambiguous": "restart_setup",
    "review_publication": "confirm_publication",
    "prepare_identity": "prepare_identity",
    "ready_to_pair": "pair_browser",
    "review_access": "decide",
    "decision_unconfirmed": "inspect_decision",
    "review_unlock": "unlock",
    "unlock_confirmed": "verify",
    "verification_pending": "verify",
    "verified": "finish",
    "unlock_expired": "restart_setup",
    "approval_expired": "restart_setup",
    "completed": "close",
}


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
    intent = _BODIES.get(path.rsplit("/", 1)[-1])
    if path != ROOT and not intent:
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
    if intent:
        return intent.model_validate(data)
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
            preflight=session.preflight.readiness if session.preflight else None,
            terms=session.terms if session.phase == "review_access" else None,
            decision_status=session.decision_status,
            choice=session.choice,
            unlock_lease_seconds=(
                session.preflight.unlock_lease_seconds
                if session.phase == "review_unlock" and session.preflight
                else None
            ),
            unlock_expires_at=session.unlock_expires_at,
            session_bound=session.session_bound,
            approval_expires_at=session.approval_expires_at,
            verified_at=session.verified_at,
            next_action=_NEXT_ACTION.get(session.phase, "run_checks"),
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
        guided_setup: GuidedSetup | None = None,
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
        self.connection_check = (
            guided_setup.runtime if guided_setup else connection_check
        )
        self.guided = guided_setup
        self.pending: asyncio.Task[tuple[ConnectionSession, str | None]] | None = None
        self.pairing: tuple[str, str] | None = None
        self.receipts: dict[
            str, tuple[tuple[str, str | None, Selection | None], Response | None]
        ] = {}

    def _close(self, outcome: LaunchOutcome) -> None:
        self.receipts.clear()
        if isinstance(self.session, ConnectionSession) and self.session.review:
            self.session.review.close()
        self.session = None
        if self.pending is not None:
            self.pending.cancel()
        self._abandon_pairing()

    def _abandon_pairing(self) -> None:
        if self.owner and self.guided and self.pairing:
            self.owner.cleanup = asyncio.create_task(
                self._cancel(self.guided, *self.pairing)
            )
            self.pairing = None

    async def _cancel(self, setup: GuidedSetup, attempt: str, generation: str) -> None:
        try:
            async with asyncio.timeout(_CHECK_SECONDS):
                await setup.cancel_pairing(attempt=attempt, generation=generation)
        except (OSError, RuntimeError, ValueError):
            # The worker also expires its proof independently of this launch.
            pass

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
        if isinstance(self.session, ConnectionSession) and request.method != "DELETE":
            self.session = self.session.current()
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
            # A past verification cannot establish current permission.
            once = (
                request.scope["path"].endswith((
                    "/pairings",
                    "/decisions",
                    "/unlocks",
                    "/verifications",
                ))
                and response.status_code == 200
            )
            self.receipts[key] = (
                fingerprint,
                error("key_conflict") if once else response,
            )
        return response

    async def _apply(
        self,
        launch: SetupLaunch,
        request: Request,
        tag: str | None,
        selection: Selection | None,
    ) -> Response:
        if isinstance(selection, CreateSession | CreateConnectionSession):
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
        action = request.scope["path"].rsplit("/", 1)[-1]
        if isinstance(session, ConnectionSession):
            if self.pending is not None:
                return check_in_progress()
            if (
                action == "finish" and not self.guided
            ) or self.connection_check is None:
                return error("denied")
            return await self._check(
                launch, session, self.connection_check, action, selection
            )
        if action == "finish":
            finished = session.finish()
            if finished is None:
                return error("checks_required")
            launch.close("completed")
            return _status(finished)
        if action != "checks":
            return error("denied")
        try:
            checked = session.checked()
        except (OSError, RuntimeError):
            # Path.expanduser raises RuntimeError when the profile home is unavailable.
            return error("unavailable")
        if launch.outcome is not None:
            return error("expired")
        self.session = checked
        return _status(checked)

    async def _advance(
        self,
        launch: SetupLaunch,
        session: ConnectionSession,
        check: ConnectionCheck,
        action: str,
        intent: Intent | None,
        deadline: float,
    ) -> tuple[ConnectionSession, str | None]:
        def check_active() -> None:
            # A dependency may swallow cancellation while revalidating.
            if (
                launch.outcome is not None
                or asyncio.get_running_loop().time() >= deadline
                or self.pending is None
                or self.pending.cancelling()
            ):
                raise TimeoutError

        if self.guided is None:
            return session.checked(await check(session.binding)), None
        if session.phase == "ambiguous":
            raise GuidedStepError
        if action in ("verifications", "finish"):
            return await session.verify(self.guided, finish=action == "finish"), None
        if isinstance(intent, Decision):
            return await session.decide(
                self.guided, intent.revision, intent.choice, check_active
            ), None
        if isinstance(intent, Unlock):
            if isinstance(intent.root, Resume):
                return await session.unlock(self.guided, "session", check_active), None
            return await session.unlock(
                self.guided, intent.root.duration_seconds, check_active
            ), None
        if action == "checks":
            if session.phase == "decision_unconfirmed" and session.review:
                status = await session.review.inspect_decision()
                return replace(
                    session.with_approval(status.connection_approved),
                    revision=session.revision + 1,
                    decision_status=status,
                ), None
            if session.terms:
                raise GuidedStepError
            checked = await session.inspect(self.guided)
            if checked.phase == "pairing_pending":
                checked = await checked.receive_review(
                    self.guided, launch.review_deadline, check_active
                )
            return checked, None
        if action == "pairings":
            if self.pairing:
                raise GuidedStepError
            attempt, generation = await session.pairing_target(self.guided)
            check_active()
            self.pairing = attempt, generation
            proof = await self.guided.begin_pairing(
                attempt=attempt, generation=generation, origin=launch.origin
            )
            if not valid_pairing_value(proof):
                raise ValueError("Invalid pairing response.")
            return replace(
                session, revision=session.revision + 1, phase="pairing_pending"
            ), proof
        publication = (intent.profile, intent.address) if intent else None
        prepared = await session.prepare(
            self.guided, publication=publication, check_active=check_active
        )
        return prepared, None

    async def _check(
        self,
        launch: SetupLaunch,
        session: ConnectionSession,
        check: ConnectionCheck,
        action: str,
        intent: Intent | None,
    ) -> Response:
        def unavailable() -> Response:
            if (
                (action == "pairings" and self.pairing)
                or session.phase == "pairing_pending"
                or isinstance(intent, Decision | Unlock)
                or action in ("verifications", "finish")
            ):
                # The worker may have consumed the receipt or applied the change.
                launch.close("blocked")
                return error("denied")
            return error("unavailable")

        # A checker may catch cancellation. Stop waiting at the deadline, but
        # keep its slot occupied until it actually stops.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _CHECK_SECONDS
        task = self.pending = asyncio.create_task(
            self._advance(launch, session, check, action, intent, deadline)
        )
        try:
            done, _ = await asyncio.wait({task}, timeout=_CHECK_SECONDS)
            if launch.outcome is not None or self.session is not session:
                return error("expired")
            if not done or loop.time() >= deadline or task.cancelled():
                return unavailable()
            try:
                checked, proof = task.result()
            except StalePreflightError:
                return error("stale_revision")
            except (AmbiguousPairingError, ReviewUnavailableError):
                launch.close("blocked")
                return error("denied")
            except GuidedStepError:
                return error("denied")
            except (OSError, RuntimeError, ValueError):
                return unavailable()
            if launch.outcome is not None:
                return error("expired")
            self.session = checked
            if checked.phase == "ambiguous":
                self._abandon_pairing()
            launch.handoff_target = (
                checked.preflight.readiness.address.removesuffix("/mcp") + "/setup/pair"
                if checked.phase == "ready_to_pair" and checked.preflight
                else None
            )
            if proof is not None:
                return JSONResponse(
                    PairingProof(proof=proof).model_dump(),
                    headers={"ETag": f'"{checked.revision}"'},
                )
            response = _status(checked)
            if checked.phase == "completed":
                launch.close("completed")
            if action in ("preparations", "publication-requests"):
                response.status_code = 202
                response.headers["Location"] = f"{ROOT}/{checked.id}"
            return response
        except asyncio.CancelledError:
            unavailable()
            raise
        finally:
            if task.done():
                self._release(task)
            else:
                task.cancel()
                task.add_done_callback(self._release)

    def _release(
        self, task: asyncio.Task[tuple[ConnectionSession, str | None]]
    ) -> None:
        if not task.cancelled() and task.exception() is None:
            checked, _ = task.result()
            # Discard a newly issued review if cancellation beat its response.
            if (
                checked.phase == "review_access"
                and checked is not self.session
                and checked.review
            ):
                checked.review.close()
        self.pending = None
