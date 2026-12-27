"""Timeout guard tests for the @mcp_tool decorator."""

from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.mcp.decorator import mcp_tool
from moneybin.privacy.sensitivity import Sensitivity
from moneybin.protocol.envelope import ResponseEnvelope, SummaryMeta


def _ok_envelope() -> ResponseEnvelope[Any]:
    return ResponseEnvelope(
        summary=SummaryMeta(total_count=0, returned_count=0),
        data=[],
        classes_returned=["aggregate"],
    )


# A rebuild loads the whole SQLMesh project before it touches a table, so any
# tool that can start one needs longer than the default limit.
_REBUILDS_TABLES = frozenset({
    "accounts_balance_assert",
    "accounts_set",
    "gsheet_disconnect",
    "identity_links_decide",
    "import_confirm",
    "import_files",
    "import_inbox_sync",
    "import_revert",
    "investments_lots_select",
    "investments_record",
    "investments_securities_set",
    "profile_set",
    "refresh_run",
    "reviews_decide",
    "sync_disconnect",
    "sync_pull",
    "system_audit_undo",
    "transactions_create",
})
_NEVER_REBUILDS = frozenset({
    "accounts_links_run",
    "export_run",
    "exports_set",
    "gsheet_connect",
    "gsheet_pull",
    "import_labels_set",
    "import_preview",
    "privacy_consent_set",
    "sync_link",
    "sync_status",
    "system_status",
    "taxonomy_set",
    "transactions_annotate",
    "transactions_categorize_commit",
    "transactions_categorize_rules_set",
    "transactions_categorize_run",
})


@pytest.mark.unit
async def test_every_tool_that_can_rebuild_tables_has_time_to_finish() -> None:
    """A new write tool must say here whether it can start a rebuild."""
    from moneybin.mcp import server

    server.register_core_tools()
    tools = {tool.name: tool for tool in await server.mcp._list_tools()}  # pyright: ignore[reportPrivateUsage]
    writers = {
        name
        for name, tool in tools.items()
        if tool.annotations is None or not tool.annotations.read_only_hint
    }

    assert writers == _REBUILDS_TABLES | _NEVER_REBUILDS
    limits = {name: tools[name].fn._mcp_timeout_seconds for name in _REBUILDS_TABLES}  # type: ignore[attr-defined]  # decorator metadata
    assert limits == dict.fromkeys(_REBUILDS_TABLES, 180.0)


@pytest.mark.unit
async def test_a_higher_configured_limit_beats_a_tool_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 5.0)

    @mcp_tool(
        dynamic_classification=True,
        maximum_sensitivity=Sensitivity.HIGH,
        timeout_seconds=0.05,
    )
    def slower_than_its_own_limit() -> ResponseEnvelope[Any]:
        time.sleep(0.2)
        return _ok_envelope()

    result = await slower_than_its_own_limit()
    assert result.error is None


@pytest.mark.unit
@pytest.mark.parametrize("tool_name", ["accounts_set", "system_audit_undo"])
async def test_account_processing_uses_the_bounded_long_workflow_deadline(
    monkeypatch: pytest.MonkeyPatch, tool_name: str
) -> None:
    from contextlib import nullcontext

    from moneybin.database import Database
    from moneybin.mcp.tools.accounts import accounts_set
    from moneybin.mcp.tools.system import system_audit_undo
    from moneybin.privacy.payloads.system import SystemAuditUndoPayload
    from moneybin.services.account_service import AccountSettings
    from moneybin.services.undo_service import OperationDetail

    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def database_context(*, read_only: bool) -> nullcontext[Database]:
        return nullcontext(MagicMock(spec=Database))

    def finish_workflow(
        *_args: object, **_kwargs: object
    ) -> tuple[AccountSettings, list[dict[str, str]]] | SystemAuditUndoPayload:
        started.set()
        try:
            assert release.wait(timeout=5.0)
            if tool_name == "accounts_set":
                return AccountSettings(account_id="account", account_type="credit"), []
            return SystemAuditUndoPayload(
                "op_undo", "op_original", 1, ["account_settings"]
            )
        finally:
            finished.set()

    monkeypatch.setattr("moneybin.database.get_database", database_context)
    monkeypatch.setattr("moneybin.mcp.tools.accounts.get_database", database_context)
    inspect_operation = MagicMock(
        return_value=OperationDetail(
            operation_id="op_undo",
            events=[],
            can_undo=True,
            undo_blocked_by=None,
            unresolvable=None,
            reversible_source_event_count=1,
            source_tables=["app.account_settings"],
            undo_refusal_code=None,
            undo_refusal_message=None,
            undo_recovery_actions=None,
        )
    )
    call: asyncio.Task[ResponseEnvelope[Any]]
    if tool_name == "accounts_set":
        monkeypatch.setattr(
            "moneybin.mcp.tools.accounts.update_account_settings", finish_workflow
        )
        monkeypatch.setattr("moneybin.mcp.tools.accounts._resolve_account_id", str)
        call = asyncio.create_task(
            accounts_set(account="account", account_type="credit")
        )
    else:
        monkeypatch.setattr(
            "moneybin.orchestration.account_mutations.undo_operation", finish_workflow
        )
        monkeypatch.setattr(
            "moneybin.services.undo_service.UndoService.get", inspect_operation
        )
        call = asyncio.create_task(system_audit_undo("op_original"))
    try:
        assert await asyncio.to_thread(started.wait, 5.0)
        # Hold the workflow past the ordinary cap without waiting 30 seconds.
        await asyncio.sleep(0.1)
    finally:
        release.set()
    result = await call
    assert await asyncio.to_thread(finished.wait, 5.0)
    assert result.error is None
    data = result.to_dict()["data"]
    if tool_name == "accounts_set":
        assert data["account_type"] == "credit"
    else:
        assert data["undo_operation_id"] == "op_undo"
        inspect_operation.assert_called_once_with("op_undo")


@pytest.mark.unit
async def test_sync_tool_under_cap_passes_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 5.0)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def fast_tool() -> ResponseEnvelope[Any]:
        return _ok_envelope()

    result = await fast_tool()
    assert isinstance(result, ResponseEnvelope)
    assert result.error is None


@pytest.mark.unit
async def test_sync_tool_over_cap_returns_timeout_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    reset_mock = MagicMock()
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", reset_mock
    )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def slow_tool() -> ResponseEnvelope[Any]:
        time.sleep(0.5)
        return _ok_envelope()

    async def _run() -> tuple[ResponseEnvelope[Any], float]:
        started = time.monotonic()
        r = await slow_tool()
        return r, time.monotonic() - started

    result, elapsed = await _run()

    # Cap=0.05 + 0.5s grace sleep (decorator awaits cleanup unwind before
    # returning) + scheduling slop. Ceiling stays well under the 0.5s sleep
    # the tool body would otherwise consume.
    assert elapsed < 0.9, "timeout did not fire within reasonable bound"
    assert isinstance(result, ResponseEnvelope)
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TIMED_OUT
    assert result.error.details is not None
    assert result.error.details["tool"] == "slow_tool"
    assert result.error.details["timeout_s"] == 0.05
    assert result.error.details["elapsed_s"] >= 0.05
    # Collateral-kill regression guard: slow_tool never opened a DB connection,
    # so the timeout cleanup must call NOTHING. Asserting interrupt_and_reset
    # is not called proves it can't reach the process-global slot to interrupt a
    # *concurrent* call's healthy writer (the original bug) — a weakened guard
    # would call it with None and fail here. (Stronger than a live two-writer
    # test, which would add real-DB thread timing without catching more.)
    reset_mock.assert_not_called()


@pytest.mark.unit
async def test_timed_out_local_export_cannot_publish_after_response(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A surviving worker cannot cross the final publication boundary."""
    from moneybin.exports.local import LocalExportPublisher
    from tests.moneybin.test_exports.test_renderers import make_snapshot

    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", MagicMock()
    )
    render_started = threading.Event()
    release_render = threading.Event()
    worker_finished = threading.Event()
    publisher = LocalExportPublisher(tmp_path / "exports")
    render = publisher._render  # pyright: ignore[reportPrivateUsage]

    def blocked_render(*args: Any, **kwargs: Any) -> Path:
        render_started.set()
        assert release_render.wait(timeout=5.0)
        return render(*args, **kwargs)

    monkeypatch.setattr(publisher, "_render", blocked_render)

    def publish_worker() -> None:
        try:
            publisher.publish(
                make_snapshot(),
                format="csv",
                compress_zip=False,
            )
        finally:
            worker_finished.set()

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def export_tool() -> ResponseEnvelope[Any]:
        await asyncio.to_thread(publish_worker)
        return _ok_envelope()

    result = await export_tool()

    assert render_started.is_set()
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TIMED_OUT
    assert not list((tmp_path / "exports").glob("export-*"))

    release_render.set()
    assert await asyncio.to_thread(worker_finished.wait, 5.0)
    assert not list((tmp_path / "exports").glob("export-*"))


@pytest.mark.unit
async def test_read_only_open_registers_connection_for_timeout_cleanup(
    mcp_db: object,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read-only tool's real connection registers, so a timeout can reset it.

    sql_query opens read_only=True. That path never populated the per-call
    holder, so the decorator's timeout handler took the "no connection
    acquired, nothing to reset" arm and skipped interrupt_and_reset_database
    entirely — leaving the abandoned query and its connection behind, which
    wedged the doctor path until the server restarted.

    Deliberately drives the real get_database() rather than assigning the
    holder by hand the way the sibling tests do: hand-wiring the holder is
    what made this defect invisible.

    The cap is 0.5s, not the 0.05s its hand-wired siblings use, because this
    test races a real encrypted-DuckDB open against the timer. Opening the
    fixture DB normally takes tens of milliseconds, but on a loaded machine it
    can exceed 50ms — and if the cap fires first, nothing has registered yet
    and the assertion fails for a reason that has nothing to do with the bug.
    Keep the sleep an order of magnitude above the cap.
    """
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.5)
    reset_mock = MagicMock()
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", reset_mock
    )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def slow_read_tool() -> ResponseEnvelope[Any]:
        from moneybin.database import get_database

        with get_database(read_only=True):
            time.sleep(5.0)
        return _ok_envelope()

    await slow_read_tool()

    reset_mock.assert_called_once()
    assert reset_mock.call_args.args[0] is not None


async def test_timed_out_tool_resets_only_its_own_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A timed-out tool that acquired a write conn resets THAT conn, not the global slot."""
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    reset_mock = MagicMock()
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", reset_mock
    )
    sentinel = object()  # stands in for this call's acquired Database

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def slow_tool() -> ResponseEnvelope[Any]:
        from moneybin.database import (
            _call_conn_holder,  # type: ignore[reportPrivateUsage]  # test-only: simulate get_database registering its conn
        )

        # The decorator points the holder at this call's per-call list before
        # running the sync body; mirror get_database registering its connection.
        holder = _call_conn_holder.get()
        assert holder is not None
        holder[0] = sentinel
        time.sleep(0.5)
        return _ok_envelope()

    await slow_tool()
    reset_mock.assert_called_once_with(sentinel)


@pytest.mark.unit
async def test_timed_out_async_tool_resets_the_conn_its_worker_thread_opened(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An async tool's write runs on a thread it spawns — that conn must still reset.

    The link-set tools are `async def` (they await an elicitation) and dispatch
    the write through their OWN asyncio.to_thread. That worker is a fresh OS
    thread, so a thread-local registration set by the decorator never reaches it:
    the connection went unregistered, the timeout handler found nothing to
    interrupt, and the merge was free to commit AFTER the caller had already
    been told the call timed out — a write the user believes did not happen.
    """
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    reset_mock = MagicMock()
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", reset_mock
    )
    sentinel = object()

    def _blocking_write() -> None:
        from moneybin.database import (
            _call_conn_holder,  # type: ignore[reportPrivateUsage]  # test-only: simulate get_database registering its conn
        )

        # Runs on the worker thread the TOOL spawned, not the one the decorator
        # dispatched — the registration has to survive that hop.
        holder = _call_conn_holder.get()
        assert holder is not None, "async body's worker thread never saw the holder"
        holder[0] = sentinel
        time.sleep(0.5)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def slow_async_write() -> ResponseEnvelope[Any]:
        await asyncio.to_thread(_blocking_write)
        return _ok_envelope()

    result = await slow_async_write()

    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TIMED_OUT
    reset_mock.assert_called_once_with(sentinel)


@pytest.mark.unit
async def test_async_tool_over_cap_returns_timeout_envelope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.05)
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", MagicMock()
    )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def slow_tool() -> ResponseEnvelope[Any]:
        await asyncio.sleep(0.5)
        return _ok_envelope()

    result = await slow_tool()
    assert result.error is not None
    assert result.error.code == error_codes.INFRA_TIMED_OUT


@pytest.mark.unit
async def test_timeout_marks_request_cancelled_before_waiting_in_executor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Executor saturation cannot delay the cancellation signal itself."""
    import moneybin.mcp.decorator as decorator

    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.01)
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", MagicMock()
    )

    class TrackingLifetime:
        instance: TrackingLifetime | None = None

        def __init__(self) -> None:
            self.cancelled = False
            type(self).instance = self

        def cancel(self) -> None:
            self.cancelled = True

        def wait_for_publication(self) -> None:
            assert self.cancelled

    monkeypatch.setattr(decorator, "RequestLifetime", TrackingLifetime)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def slow_tool() -> ResponseEnvelope[Any]:
        await asyncio.sleep(0.5)
        return _ok_envelope()

    result = await slow_tool()

    assert result.error is not None
    assert TrackingLifetime.instance is not None
    assert TrackingLifetime.instance.cancelled


@pytest.mark.unit
async def test_timeout_logs_low_cardinality_line(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 0.02)
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", MagicMock()
    )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    async def slow_tool(account_number: str = "secret-123") -> ResponseEnvelope[Any]:
        await asyncio.sleep(0.5)
        return _ok_envelope()

    with caplog.at_level("WARNING"):
        await slow_tool(account_number="acct-redacted-do-not-log")

    relevant = [r for r in caplog.records if "timed out" in r.getMessage().lower()]
    assert len(relevant) == 1
    assert "slow_tool" in relevant[0].getMessage()
    assert "acct-redacted-do-not-log" not in relevant[0].getMessage()


@pytest.mark.unit
async def test_classified_user_error_still_returned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 5.0)
    from moneybin.errors import UserError

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def bad_tool() -> ResponseEnvelope[Any]:
        raise UserError("nope", code=error_codes.MUTATION_NOT_FOUND)

    result = await bad_tool()
    assert result.error is not None
    assert result.error.code == error_codes.MUTATION_NOT_FOUND


@pytest.mark.unit
async def test_tool_raised_timeout_error_not_classified_as_cap_fired(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TimeoutError raised by the tool body must not be reported as a cap-fired timeout.

    Without the asyncio.timeout()/.expired() distinction, an unrelated
    TimeoutError (e.g., a downstream HTTP call) would be miscaught as the
    wall-clock cap firing, producing a misleading ``timed_out`` envelope
    AND tearing down the DuckDB connection unnecessarily.
    """
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 5.0)
    reset_mock = MagicMock()
    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", reset_mock
    )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def inner_timeout_tool() -> ResponseEnvelope[Any]:
        raise TimeoutError("downstream HTTP timeout")

    # TimeoutError is not a classified UserError, so it comes back as the
    # unclassified envelope — critically NOT infra_timed_out, which is what a
    # cap-fired timeout returns. The side effects are the rest of the contract:
    # no DB reset, no cap-fired log.
    result = await inner_timeout_tool()

    assert result.error is not None
    assert result.error.code == error_codes.INFRA_UNCLASSIFIED_ERROR
    assert result.error.code != error_codes.INFRA_TIMED_OUT
    reset_mock.assert_not_called()


@pytest.mark.unit
def test_async_generator_tool_rejected_at_decoration() -> None:
    with pytest.raises(TypeError, match="async generator"):

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        async def gen_tool() -> ResponseEnvelope[Any]:  # type: ignore[misc]
            yield  # type: ignore[misc]


@pytest.mark.unit
def test_sync_generator_tool_rejected_at_decoration() -> None:
    with pytest.raises(TypeError, match="sync generator"):

        @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
        def gen_tool() -> ResponseEnvelope[Any]:  # type: ignore[misc]
            yield  # type: ignore[misc]


@pytest.mark.integration
async def test_back_to_back_call_after_timeout_succeeds(
    tmp_path: Path,
    mock_secret_store: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A call that times out must release the DB lock so the next call works."""
    import moneybin.database as db_module
    import moneybin.mcp.decorator as dec_module
    from moneybin.database import Database

    # Create the test DB once — quick_tool will open fresh connections to it.
    db_path = tmp_path / "t.duckdb"
    Database(
        db_path, secret_store=mock_secret_store, no_auto_upgrade=True, read_only=False
    ).close()

    from contextlib import contextmanager

    @contextmanager
    def _fake_get_database(read_only: bool = False, **_: object):  # type: ignore[misc]
        conn = Database(
            db_path,
            secret_store=mock_secret_store,
            no_auto_upgrade=True,
            read_only=False,
        )
        if not read_only:
            with db_module._active_write_lock:  # pyright: ignore[reportPrivateUsage]
                db_module._active_write_conn = conn  # pyright: ignore[reportPrivateUsage]
            # Mirror real get_database: register the per-call holder so the
            # decorator's timeout cleanup resets THIS connection (rather than
            # finding [0]=None and skipping, which the guarded cleanup now does).
            holder = db_module._call_conn_holder.get()  # pyright: ignore[reportPrivateUsage]
            if holder is not None:
                holder[0] = conn
        try:
            yield conn
        finally:
            conn.close()
            if not read_only:
                with db_module._active_write_lock:  # pyright: ignore[reportPrivateUsage]
                    if db_module._active_write_conn is conn:  # pyright: ignore[reportPrivateUsage]
                        db_module._active_write_conn = None  # pyright: ignore[reportPrivateUsage]

    monkeypatch.setattr(db_module, "get_database", _fake_get_database)

    # Events for deterministic connection handoff.
    # DuckDB connections are not thread-safe: closing from a different thread
    # than the creator is unreliable under high scheduler load (n=6+ xdist
    # workers). Instead, we signal hang_tool's background thread to exit its
    # with-block so it closes the connection on the owning thread, then gate
    # quick_tool on that release.
    _stop = threading.Event()
    _conn_released = threading.Event()

    _real_irdb = dec_module.interrupt_and_reset_database

    def _interrupt_and_signal(conn: Any = None) -> None:
        _real_irdb(conn)  # run the real cleanup (clears _active_write_conn, etc.)
        _stop.set()  # unblock hang_tool so it closes its own connection

    monkeypatch.setattr(
        "moneybin.mcp.decorator.interrupt_and_reset_database", _interrupt_and_signal
    )
    # Cap must exceed the fake's real-Database open time. The decorator's
    # timeout-reset guard reads the per-call holder, which get_database (and this
    # fake) registers only AFTER the connection opens. Too short a cap lets the
    # timeout fire mid-open — before the holder is set — so the reset is skipped
    # and hang_tool never releases. Production caps (30 s) dwarf the open, so
    # this only bites the test. A 1 s cap lost that race on a loaded CI shard
    # (observed: "timed out after 1.16s (cap 1.0s); no connection acquired"),
    # so the cap carries a 3x margin over that and stays well under hang_tool's
    # 10 s stop-wait, which is what makes a skipped reset observable.
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 3.0)

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def hang_tool() -> ResponseEnvelope[Any]:
        with _fake_get_database() as _db:
            _stop.wait(timeout=10.0)  # blocks until interrupt_and_reset fires
        _conn_released.set()  # connection is now closed by this (owning) thread
        return ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0), data=[]
        )

    @mcp_tool(dynamic_classification=True, maximum_sensitivity=Sensitivity.HIGH)
    def quick_tool() -> ResponseEnvelope[Any]:
        # Wait until hang_tool's background thread has closed its connection
        # before opening a new one to the same file. Assert the wait so a
        # missed release is reported as such, not as a downstream lock error.
        assert _conn_released.wait(timeout=5.0), (
            "hang_tool never released its connection"
        )
        with _fake_get_database() as db:
            rows = db.execute("SELECT 42 AS x").fetchall()
        return ResponseEnvelope(
            summary=SummaryMeta(total_count=len(rows), returned_count=len(rows)),
            data=[{"x": rows[0][0]}],
            classes_returned=["aggregate"],
        )

    first = await hang_tool()
    assert first.error is not None and first.error.code == error_codes.INFRA_TIMED_OUT

    # Must comfortably exceed quick_tool's own 5 s wait on _conn_released.
    # An equal cap makes the two deadlines race: a background thread scheduled
    # late under loaded CI lets the wait consume the whole budget, and the cap
    # fires first (observed: elapsed_s 5.001 vs timeout_s 5.0), masking the
    # inner assertion's diagnostic. The cap is not what this test asserts, so
    # use the production value.
    monkeypatch.setattr("moneybin.mcp.decorator._get_timeout_seconds", lambda: 30.0)
    second = await quick_tool()
    assert second.error is None
    assert second.data == [{"x": 42}]
