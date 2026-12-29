"""E2E MCP server tests — verify the server boots and responds to protocol requests.

Uses the MCP SDK client to connect to `moneybin mcp serve` via stdio transport,
exercising the full startup path: encrypted DB connection, schema init, tool
registration, and JSON-RPC protocol handling.
"""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from tests.e2e.conftest import (
    _MONEYBIN_BIN,  # pyright: ignore[reportPrivateUsage]  # resolved E2E entrypoint
    FAST_ARGON2_ENV,
    base_env,
    make_workflow_env,
    run_cli,
    seed_pending_match,
)

pytestmark = [pytest.mark.e2e, pytest.mark.asyncio]


@pytest.fixture(scope="module")
def mcp_env(tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
    """Create an isolated profile for MCP server tests."""
    home = tmp_path_factory.mktemp("e2e_mcp")
    return make_workflow_env(home, "mcp-test")


def _server_env(mcp_env: dict[str, str]) -> dict[str, str]:
    """Build the full environment for the MCP server subprocess."""
    return {**os.environ, **FAST_ARGON2_ENV, **mcp_env}


def _server_params(env: dict[str, str]) -> Any:
    """Use the active test venv's entrypoint, without per-server uv resolution."""
    from mcp.client.stdio import StdioServerParameters

    if not _MONEYBIN_BIN.exists():
        pytest.fail(
            f"moneybin entrypoint not found at {_MONEYBIN_BIN}. "
            "Run `uv sync` to populate the venv before running E2E tests."
        )
    return StdioServerParameters(
        command=str(_MONEYBIN_BIN),
        args=["mcp", "serve"],
        env=env,
    )


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def mcp_server_tools(
    mcp_env: dict[str, str],
) -> AsyncIterator[tuple[str, set[str]]]:
    """Boot the immutable standard registry once for registration-only assertions."""
    from mcp import ClientSession
    from mcp.client.stdio import stdio_client

    async with stdio_client(_server_params(_server_env(mcp_env))) as (read, write):
        async with ClientSession(read, write) as session:
            initialized = await session.initialize()
            tools = await session.list_tools()
            server_tools = (
                initialized.server_info.name,
                {tool.name for tool in tools.tools},
            )
    yield server_tools


class TestMCPServerBoot:
    """Verify the MCP server starts, registers tools, and responds to protocol requests."""

    async def test_server_initializes_and_lists_tools(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """MCP server boots on an encrypted DB and reports registered tools."""
        server_name, tool_names = mcp_server_tools
        assert server_name == "MoneyBin"

        from moneybin.mcp.surface import STANDARD_TOOL_NAMES

        assert tool_names == STANDARD_TOOL_NAMES

    async def test_server_invokes_tool(self, mcp_env: dict[str, str]) -> None:
        """MCP server can invoke a tool and return a valid response envelope."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        server_params = _server_params(_server_env(mcp_env))

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()

                # Call system_status — read-only, no inputs, exercises the
                # envelope contract end-to-end.
                result = await session.call_tool("system_status", {})

                assert not result.is_error, f"Tool returned error: {result.content}"
                assert len(result.content) > 0
                content = result.content[0]
                assert isinstance(content, TextContent)
                envelope = json.loads(content.text)

                assert "summary" in envelope
                assert "data" in envelope
                assert "actions" in envelope
                assert envelope["summary"]["sensitivity"] == "critical"

    async def test_accounts_v2_tools_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """All v2 accounts namespace tools are registered on the server.

        The narrow write tools (rename/include/archive/unarchive) were folded
        into ``accounts_set``; confirm both that ``accounts_set`` is present
        and that the removed names are gone.
        """
        _, tool_names = mcp_server_tools

        standard_accounts_tools = {
            "accounts",
            "accounts_set",
            "accounts_balances",
            "accounts_balance_assert",
        }
        assert standard_accounts_tools <= tool_names

        # Legacy narrow boundaries are folded into the standard tools.
        for removed in (
            "accounts_get",
            "accounts_summary",
            "accounts_balance_history",
            "accounts_balance_reconcile",
            "accounts_balance_assertions",
            "accounts_balance_assertion_delete",
            "accounts_rename",
            "accounts_include",
            "accounts_archive",
            "accounts_unarchive",
        ):
            assert removed not in tool_names, (
                f"{removed} should be folded into accounts_set"
            )

    async def test_accounts_balance_assertions_view_invocable(
        self, mcp_env: dict[str, str]
    ) -> None:
        """accounts_balances assertions view returns a high-sensitivity envelope.

        ``account_id`` is RECORD_ID (Tier.LOW — opaque surrogate, not PII);
        the highest-tier field is ``balance`` (BALANCE → HIGH). Uses
        app.balance_assertions (created at DB init, not SQLMesh) so this works
        on a fresh DB and returns an empty assertions list.
        """
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        server_params = _server_params(_server_env(mcp_env))

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()

                result = await session.call_tool(
                    "accounts_balances", {"view": "assertions"}
                )
                assert not result.is_error, (
                    f"accounts_balances returned error: {result.content}"
                )
                content = result.content[0]
                assert isinstance(content, TextContent)
                envelope = json.loads(content.text)
                assert envelope["summary"]["sensitivity"] == "high"
                # Fresh DB has no assertions — payload shape is {"assertions": []}
                assert isinstance(envelope["data"], dict)
                assert isinstance(envelope["data"]["assertions"], list)


class TestProfileBinding:
    """A running server stays on the profile it started with, and says so."""

    async def test_cli_switch_leaves_a_running_server_visibly_pinned(
        self, tmp_path: Path
    ) -> None:
        """After `profile switch`, the CLI and a live client name different profiles."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        # Each subprocess has a fresh keyring, so the env carries both keys.
        env = {
            **base_env(tmp_path, "second"),
            **make_workflow_env(tmp_path, "first"),
        }
        created = run_cli("profile", "create", "second", env=env)
        assert created.exit_code == 0, created.stderr
        # Both sides follow the saved default, as an unpinned client would.
        del env["MONEYBIN_PROFILE"]
        switched = run_cli("profile", "switch", "first", env=env)
        assert switched.exit_code == 0, switched.stderr
        server_env = _server_env(env)
        server_env.pop("MONEYBIN_PROFILE", None)

        async with stdio_client(_server_params(server_env)) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()

                async def bound_profile() -> str:
                    result = await session.call_tool(
                        "system_status", {"sections": ["overview"]}
                    )
                    content = result.content[0]
                    assert isinstance(content, TextContent)
                    overview = json.loads(content.text)["data"]["sections"][0]
                    return overview["overview"]["profile"]["name"]

                assert await bound_profile() == "first"
                switched = run_cli("profile", "switch", "second", env=env)
                assert switched.exit_code == 0, switched.stderr
                assert await bound_profile() == "first"

                status = run_cli("system", "status", "--output", "json", env=env)
                assert status.exit_code == 0, status.stderr
                cli_overview = json.loads(status.stdout)["data"]["sections"][0]
                assert cli_overview["overview"]["profile"]["name"] == "second"


class TestReportsTool:
    """Generic report catalog/runner smoke tests."""

    async def test_generic_reports_tool_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """The generic reports boundary replaces every per-report tool."""
        _, tool_names = mcp_server_tools

        assert "reports" in tool_names
        assert "reports_net_worth" not in tool_names

    async def test_per_report_tools_are_not_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """Report additions do not consume MCP tool slots."""
        _, tool_names = mcp_server_tools

        removed = {
            # Pre-rename spellings: the per-report tools were retired outright
            # before this rename, so these are the names a legacy re-registration
            # would actually use — the post-rename spellings below never existed
            # as tools.
            "reports_spending",
            "reports_cashflow",
            "reports_recurring",
            "reports_merchants",
            "reports_spending_trend",
            "reports_cash_flow",
            "reports_recurring_subscriptions",
            "reports_merchant_activity",
            "reports_large_transactions",
            "reports_balance_drift",
            # The retired service-backed net-worth reports and their rename:
            # per-report tools never existed for any of these spellings.
            "reports_networth",
            "reports_networth_history",
            "reports_net_worth_currencies",
            "reports_net_worth_accounts",
        }
        assert not removed & tool_names

        # reports_uncategorized removed — use transactions_categorize_pending instead
        assert "reports_uncategorized" not in tool_names
        # v1 tools removed
        assert "reports_spending_summary" not in tool_names
        assert "reports_spending_by_category" not in tool_names


class TestCurationTools:
    """Consolidated curation boundaries are registered."""

    async def test_curation_tools_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        _, tool_names = mcp_server_tools

        expected = {
            "transactions_create",
            "transactions_annotate",
            "import_labels_set",
            "system_audit",
        }
        missing = expected - tool_names
        assert not missing, f"Missing curation tools: {missing}"
        removed = {
            "transactions_notes_add",
            "transactions_notes_edit",
            "transactions_notes_delete",
            "transactions_tags_set",
            "transactions_tags_rename",
            "transactions_splits_set",
        }
        assert not removed & tool_names


class TestNamespaceResources:
    """MCP resource registration smoke tests.

    Only moneybin://schema remains after PR #185 removed seven duplicate resources
    (status, accounts, privacy, tools, accounts://summary, recent-curation,
    net-worth://summary) whose data is reachable via tools.
    """

    async def test_schema_resource_registered(self, mcp_env: dict[str, str]) -> None:
        """moneybin://schema resource is registered on the server."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client

        server_params = _server_params(_server_env(mcp_env))

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                resources_result = await session.list_resources()
                resource_uris = {str(r.uri) for r in resources_result.resources}
                assert "moneybin://schema" in resource_uris
                # Removed resources must not appear.
                assert "accounts://summary" not in resource_uris
                assert "moneybin://recent-curation" not in resource_uris
                assert "net-worth://summary" not in resource_uris
                assert "moneybin://status" not in resource_uris
                assert "moneybin://accounts" not in resource_uris
                assert "moneybin://privacy" not in resource_uris
                assert "moneybin://tools" not in resource_uris


class TestMatchesTools:
    """Normalized match review smoke tests."""

    @pytest.fixture(scope="class")
    def matches_env(self, tmp_path_factory: pytest.TempPathFactory) -> dict[str, str]:
        """Isolated profile for matches tool tests."""
        home = tmp_path_factory.mktemp("e2e_matches")
        return make_workflow_env(home, "matches-test")

    async def test_matches_tools_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """Match review uses the standard normalized review boundaries."""
        _, tool_names = mcp_server_tools
        assert {"reviews", "reviews_decide"} <= tool_names
        assert "transactions_matches_pending" not in tool_names
        assert "transactions_matches_set" not in tool_names

    async def test_reviews_returns_seeded_match(
        self, matches_env: dict[str, str]
    ) -> None:
        """Reviews returns a seeded pending match."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        seeded_match_id = "e2e_pending_match_001"
        seed_pending_match(matches_env, seeded_match_id)

        server_params = _server_params(_server_env(matches_env))

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                result = await session.call_tool(
                    "reviews", {"kind": "matches", "status": "pending"}
                )

                assert not result.is_error, f"Tool returned error: {result.content}"
                content = result.content[0]
                assert isinstance(content, TextContent)
                envelope = json.loads(content.text)

                assert "data" in envelope
                matches = envelope["data"]["rows"]
                assert isinstance(matches, list)
                match_ids = [m["decision_id"] for m in matches]
                assert seeded_match_id in match_ids

    async def test_reviews_decide_accepts_pending_match(
        self, matches_env: dict[str, str]
    ) -> None:
        """reviews_decide accepts a pending match and returns accepted status."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        seeded_match_id = "e2e_set_match_001"
        seed_pending_match(matches_env, seeded_match_id)

        server_params = _server_params(_server_env(matches_env))

        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                result = await session.call_tool(
                    "reviews_decide",
                    {
                        "decisions": [
                            {
                                "kind": "match",
                                "decision_id": seeded_match_id,
                                "decision": "accept",
                            }
                        ]
                    },
                )

                assert not result.is_error, f"Tool returned error: {result.content}"
                content = result.content[0]
                assert isinstance(content, TextContent)
                envelope = json.loads(content.text)

                assert "data" in envelope
                decision = envelope["data"]["results"][0]
                assert decision["decision_id"] == seeded_match_id
                assert decision["status"] == "accepted"

    async def test_reviews_history_returns_envelope(
        self, matches_env: dict[str, str]
    ) -> None:
        """Reviews history returns decisions with decided_at timestamps."""
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        # History excludes pending — accept the match first so it's a decision.
        seed_pending_match(matches_env, "e2e_hist_001")
        # A second match left pending must NOT surface in history (pins the
        # get_match_log pending-exclusion at the MCP layer).
        seed_pending_match(matches_env, "e2e_hist_pending_002")
        server_params = _server_params(_server_env(matches_env))
        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                set_result = await session.call_tool(
                    "reviews_decide",
                    {
                        "decisions": [
                            {
                                "kind": "match",
                                "decision_id": "e2e_hist_001",
                                "decision": "accept",
                            }
                        ]
                    },
                )
                assert not set_result.is_error, f"set failed: {set_result.content}"
                result = await session.call_tool(
                    "reviews",
                    {"kind": "matches", "status": "history", "limit": 50},
                )
                assert not result.is_error, f"Tool returned error: {result.content}"
                content = result.content[0]
                assert isinstance(content, TextContent)
                envelope = json.loads(content.text)
                matches = envelope["data"]["rows"]
                ids = [m["decision_id"] for m in matches]
                assert "e2e_hist_001" in ids, "accepted decision must appear in history"
                assert "e2e_hist_pending_002" not in ids, (
                    "pending proposals must be excluded from history"
                )
                entry = next(m for m in matches if m["decision_id"] == "e2e_hist_001")
                # A time-series view must carry the decision timestamp.
                assert entry["created_at"]

    async def test_tool_raised_error_carries_code_and_status_on_the_wire(
        self, matches_env: dict[str, str]
    ) -> None:
        """A tool-body error reaches the agent with its full envelope intact.

        Distinct from the ValidationErrorMiddleware assertion in
        TestMCPFirstRunSetup: that path calls `to_dict()` explicitly, so it
        stayed green while the *tool return* path silently dropped `status`,
        `error.code`, and `error.hint`. This exercises the path that broke.
        """
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        server_params = _server_params(_server_env(matches_env))
        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                result = await session.call_tool(
                    "investments_securities_set",
                    {"security_id": "e2e_no_such_security", "name": "irrelevant"},
                )

        content = result.content[0]
        assert isinstance(content, TextContent)
        envelope = json.loads(content.text)
        assert envelope["status"] == "error", (
            f"status must survive envelope serialization, got: {envelope}"
        )
        assert envelope["error"]["code"] == "mutation_not_found", (
            f"error.code must survive envelope serialization, got: {envelope}"
        )
        assert envelope["error"]["hint"], (
            f"error.hint must survive envelope serialization, got: {envelope}"
        )

    async def test_legacy_match_boundaries_are_not_registered(
        self, mcp_server_tools: tuple[str, set[str]]
    ) -> None:
        """Legacy match boundaries do not consume standard-registry slots."""
        _, tool_names = mcp_server_tools
        assert {"reviews", "reviews_decide"} <= tool_names
        assert "transactions_matches_run" not in tool_names
        assert "transactions_matches_history" not in tool_names


class TestMCPServeTransportGate:
    """The unauthenticated network transport refuses to start without --insecure.

    Exercises the real subprocess so we verify what CliRunner + caplog can't:
    that `main_callback` has configured logging by the time the gate fires, so
    the refusal message actually reaches stderr and the process exits non-zero.
    The gate runs before any profile/DB work, so no MONEYBIN_HOME is needed.
    """

    async def test_streamable_http_without_insecure_refuses(self) -> None:
        """`mcp serve --transport streamable-http` exits 2 and names the auth risk."""
        import asyncio

        proc = await asyncio.create_subprocess_exec(
            str(_MONEYBIN_BIN),
            "mcp",
            "serve",
            "--transport",
            "streamable-http",
            env={**os.environ, **FAST_ARGON2_ENV},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)
        combined = (stdout + stderr).decode()

        assert proc.returncode == 2, (
            f"expected exit 2, got {proc.returncode}: {combined}"
        )
        assert "authentication" in combined.lower()
        assert "--insecure" in combined


class TestMCPFirstRunSetup:
    """First-run setup over real stdio with no pre-existing profile.

    These tests drive `moneybin mcp serve` with an empty MONEYBIN_HOME and no
    MONEYBIN_PROFILE. The regression being locked: interactive wizard output
    on stdout corrupted the JSON-RPC stream, making initialize() fail.
    Completing the JSON-RPC handshake (initialize + call_tool) is the
    assertion — a corrupted stream would blow up the SDK transport layer.
    """

    @pytest.fixture
    def unconfigured_env(
        self, tmp_path_factory: pytest.TempPathFactory
    ) -> dict[str, str]:
        """Server env pointing at an empty MONEYBIN_HOME, no profile set."""
        home = tmp_path_factory.mktemp("e2e_first_run")
        env = {**os.environ, **FAST_ARGON2_ENV, "MONEYBIN_HOME": str(home)}
        env.pop("MONEYBIN_PROFILE", None)
        # Remove any inherited encryption key — ProfileService generates one
        # in-process and stores it in the MemoryKeyring. A conflicting env-var
        # key would shadow the generated key and open a different database.
        for name in list(env):
            if name == "MONEYBIN_DATABASE__ENCRYPTION_KEY" or (
                name.startswith("MONEYBIN_PROFILE__")
                and name.endswith("__DATABASE__ENCRYPTION_KEY")
            ):
                env.pop(name)
        return env

    async def test_tools_only_client_gets_setup_envelope(
        self, unconfigured_env: dict[str, str]
    ) -> None:
        """No elicitation capability → structured setup_required, stream intact.

        The client does not pass elicitation_callback, so initialize() omits
        the elicitation capability. FirstRunSetupMiddleware sees no capability
        and returns the setup_required envelope instead of eliciting. The key
        assertion is that the JSON-RPC handshake completes at all — a corrupted
        stdout stream would blow up the SDK transport before call_tool() returns.
        """
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        server_params = _server_params(unconfigured_env)
        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                # system_status is used (not accounts_summary) because it
                # gracefully handles a fresh DB without SQLMesh transforms.
                result = await session.call_tool("system_status", {})

        # Assert after the session closes: a clean shutdown is itself evidence the
        # JSON-RPC stream stayed intact end to end (the original-bug regression).
        # Middleware returned a ToolResult (not raised), so isError is False.
        assert not result.is_error, f"Unexpected MCP-level error: {result.content}"
        content = result.content[0]
        assert isinstance(content, TextContent)
        payload = json.loads(content.text)
        assert payload["error"]["code"] == "infra_setup_required", (
            f"Expected infra_setup_required error envelope, got: {payload}"
        )

    async def test_elicitation_client_creates_profile_and_proceeds(
        self, unconfigured_env: dict[str, str]
    ) -> None:
        """Elicitation-capable client supplies a name → profile created, call works.

        ClientSession passes elicitation_callback so initialize() declares the
        elicitation capability. FirstRunSetupMiddleware elicits the profile name,
        creates the encrypted DB (via ProfileService.create), activates the profile
        in-process, and re-executes the original tool call. The second call proves
        the middleware is no longer active (self._configured is True).
        """
        from mcp import ClientSession, types
        from mcp.client.session import ClientRequestContext
        from mcp.client.stdio import stdio_client
        from mcp.types import TextContent

        # FastMCP wraps response_type=str as ScalarElicitationType[str], sending a
        # schema with a single "value" property. The accept content must match:
        # {"value": "<profile_name>"}. "e2e-first-run" normalizes to itself.
        async def elicit_cb(
            context: ClientRequestContext,
            params: types.ElicitRequestParams,
        ) -> types.ElicitResult:
            return types.ElicitResult(
                action="accept", content={"value": "e2e-first-run"}
            )

        server_params = _server_params(unconfigured_env)
        async with stdio_client(server_params) as (read, write):
            async with ClientSession(
                read, write, elicitation_callback=elicit_cb
            ) as session:
                await session.initialize()
                # system_status is used (not accounts_summary): it works on a fresh
                # DB without SQLMesh transforms; accounts_summary queries
                # core.dim_accounts which doesn't exist until transforms run.
                first = await session.call_tool("system_status", {})
                second = await session.call_tool("system_status", {})

        # Assert after the session closes (clean shutdown = stream stayed intact).
        # Wire format is pydantic_core serialization of ResponseEnvelope — the
        # "status" field only appears in to_dict(), not in the Pydantic model
        # itself. Success is indicated by error: null + data present.
        first_content = first.content[0]
        assert isinstance(first_content, TextContent)
        first_payload = json.loads(first_content.text)
        assert first_payload.get("error") is None, (
            f"First call after elicitation returned error: {first_payload}"
        )
        assert "data" in first_payload, (
            f"First call missing data key — expected real tool response: {first_payload}"
        )

        second_content = second.content[0]
        assert isinstance(second_content, TextContent)
        second_payload = json.loads(second_content.text)
        assert second_payload.get("error") is None, (
            f"Second call (already configured) returned error: {second_payload}"
        )
        assert "data" in second_payload, (
            f"Second call missing data key — expected real tool response: {second_payload}"
        )

    async def test_resource_read_unconfigured_does_not_invoke_wizard(
        self, unconfigured_env: dict[str, str]
    ) -> None:
        """Reading moneybin://schema with no profile fails cleanly, not via the wizard.

        The schema resource reaches get_database() directly, bypassing
        FirstRunSetupMiddleware (which only guards tool calls). Clearing the
        profile resolver on the unconfigured boot path makes get_settings()
        raise a clean MCP error instead of running the stdout-writing wizard.
        Regression signal: read_resource raises a normal McpError AND the
        session stays responsive afterward — a corrupted stdio stream would
        hang or kill the transport, not return an error.
        """
        from mcp import ClientSession
        from mcp.client.stdio import stdio_client
        from mcp.shared.exceptions import MCPError

        server_params = _server_params(unconfigured_env)
        async with stdio_client(server_params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                with pytest.raises(MCPError):
                    await session.read_resource("moneybin://schema")
                # Stream survived the failed read: the session still answers.
                # A wizard write would have corrupted the JSON-RPC channel.
                tools = await session.list_tools()
                assert any(t.name == "system_status" for t in tools.tools)
