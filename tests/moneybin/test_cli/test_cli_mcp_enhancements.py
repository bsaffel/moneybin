"""Tests for MCP CLI enhancements."""

import json
import logging
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import typer
from typer.testing import CliRunner

from moneybin.cli import pager
from moneybin.cli.commands.mcp import (
    _gate_network_transport,  # pyright: ignore[reportPrivateUsage]
    app,
)
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.mcp.surface import VISIBLE_TOOL_COUNT

runner = CliRunner()


def _paging_policy(*, no_pager: bool = False) -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=not no_pager,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=True,
        ascii=True,
        width=24,
        height=2,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )


def _noninteractive_policy(*, no_pager: bool = False) -> TerminalPolicy:
    policy = _paging_policy(no_pager=no_pager)
    return TerminalPolicy(
        output=policy.output,
        interactive=False,
        page=False,
        color=policy.color,
        style=policy.style,
        animate_progress=False,
        stage_chatter=policy.stage_chatter,
        ascii=policy.ascii,
        width=policy.width,
        height=policy.height,
        symbols=policy.symbols,
        minus=policy.minus,
    )


def _fake_installed_moneybin(
    monkeypatch: pytest.MonkeyPatch, executable: str | None
) -> None:
    """Run install as an installed package whose `moneybin` resolves to `executable`."""
    import shutil

    real_which = shutil.which

    def fake_which(cmd: str) -> str | None:
        return executable if cmd == "moneybin" else real_which(cmd)

    monkeypatch.setattr("moneybin.cli.commands.mcp.running_checkout_root", lambda: None)
    monkeypatch.setattr("moneybin.cli.commands.mcp.shutil.which", fake_which)


def _catalog_entry(name: str, description: str) -> MagicMock:
    entry = MagicMock()
    entry.name = name
    entry.description = description
    return entry


class TestMCPListTools:
    """Tests for the list-tools command."""

    def test_list_tools(self) -> None:
        """list-tools enumerates registered MCP tools."""

        async def fake_get_tools() -> list[MagicMock]:
            tool = MagicMock()
            tool.name = "test.tool"
            tool.description = "A test tool"
            return [tool]

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            result = runner.invoke(app, ["list-tools"])
        assert result.exit_code == 0
        assert "test.tool" in result.output

    def test_list_tools_shows_tool_names(self) -> None:
        """list-tools shows tool names and descriptions."""

        async def fake_get_tools() -> list[MagicMock]:
            tool = MagicMock()
            tool.name = "spending_summary"
            tool.description = "Monthly spending"
            return [tool]

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            result = runner.invoke(app, ["list-tools"])

        assert result.exit_code == 0
        assert "spending_summary" in result.output
        assert "Monthly spending" in result.output

    def test_list_tools_empty(self) -> None:
        """list-tools handles empty tool registry gracefully."""

        async def fake_get_tools() -> list[MagicMock]:
            return []

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            result = runner.invoke(app, ["list-tools"])

        assert result.exit_code == 0

    def test_list_tools_pages_complete_catalog_and_no_pager_keeps_the_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The catalog is one finite answer, whether paged or printed directly."""

        async def fake_get_tools() -> list[MagicMock]:
            return [
                _catalog_entry(f"tool-{index}", "full description")
                for index in range(4)
            ]

        pages: list[str] = []

        def capture_page(text: str, *, color: bool, wide: bool) -> bool:
            pages.append(text)
            return True

        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )
        monkeypatch.setattr(pager, "page_text", capture_page)
        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            paged = runner.invoke(app, ["list-tools"])
            direct = runner.invoke(app, ["list-tools", "--no-pager"])

        assert paged.exit_code == 0, paged.output
        assert direct.exit_code == 0, direct.output
        assert len(pages) == 1
        assert "tool-3" in pages[0]
        assert (
            pages[0].replace("\n\nq return to shell\n", "").rstrip()
            == direct.stdout.rstrip()
        )

    def test_list_tools_empty_is_an_answer_even_when_quiet(self) -> None:
        """Quiet suppresses chatter, never the requested empty catalog answer."""

        async def fake_get_tools() -> list[MagicMock]:
            return []

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            result = runner.invoke(app, ["list-tools", "--quiet"])

        assert result.exit_code == 0, result.output
        assert result.stdout == "No tools registered.\n"

    def test_list_tools_json_keeps_the_existing_low_sensitivity_envelope(self) -> None:
        """Shared text paging must leave the machine-readable envelope unchanged."""

        async def fake_get_tools() -> list[MagicMock]:
            return [_catalog_entry("zeta", "Z"), _catalog_entry("alpha", "A")]

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp._list_tools", new=fake_get_tools),
        ):
            result = runner.invoke(app, ["list-tools", "--output", "json"])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["sensitivity"] == "low"
        assert payload["data"] == [
            {"name": "alpha", "description": "A"},
            {"name": "zeta", "description": "Z"},
        ]


class TestMCPListPrompts:
    """Tests for the list-prompts command."""

    @patch("moneybin.cli.commands.mcp.importlib")
    def test_list_prompts(self, mock_importlib: MagicMock) -> None:
        """list-prompts enumerates registered MCP prompts."""
        result = runner.invoke(app, ["list-prompts"])
        assert result.exit_code == 0

    @patch("moneybin.cli.commands.mcp.importlib")
    def test_list_prompts_shows_prompt_names(self, mock_importlib: MagicMock) -> None:
        """list-prompts shows prompt names and descriptions from mcp server."""

        async def fake_list_prompts(*, run_middleware: bool = True) -> list[object]:
            mock_prompt = MagicMock()
            mock_prompt.name = "test_prompt"
            mock_prompt.description = "A test prompt"
            return [mock_prompt]

        with patch("moneybin.mcp.server.mcp.list_prompts", new=fake_list_prompts):
            result = runner.invoke(app, ["list-prompts"])

        assert result.exit_code == 0
        assert "test_prompt" in result.output

    @patch("moneybin.cli.commands.mcp.importlib")
    def test_list_prompts_empty(self, mock_importlib: MagicMock) -> None:
        """list-prompts handles empty prompt registry gracefully."""

        async def fake_list_prompts(*, run_middleware: bool = True) -> list[object]:
            return []

        with patch("moneybin.mcp.server.mcp.list_prompts", new=fake_list_prompts):
            result = runner.invoke(app, ["list-prompts"])

        assert result.exit_code == 0

    def test_list_prompts_pages_complete_catalog_and_no_pager_keeps_the_answer(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Prompt catalogs use the same finite-result paging boundary as tools."""

        async def fake_list_prompts(*, run_middleware: bool = True) -> list[MagicMock]:
            return [
                _catalog_entry(f"prompt-{index}", "full description")
                for index in range(4)
            ]

        pages: list[str] = []

        def capture_page(text: str, *, color: bool, wide: bool) -> bool:
            pages.append(text)
            return True

        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )
        monkeypatch.setattr(pager, "page_text", capture_page)
        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp.list_prompts", new=fake_list_prompts),
        ):
            paged = runner.invoke(app, ["list-prompts"])
            direct = runner.invoke(app, ["list-prompts", "--no-pager"])

        assert paged.exit_code == 0, paged.output
        assert direct.exit_code == 0, direct.output
        assert len(pages) == 1
        assert "prompt-3" in pages[0]
        assert (
            pages[0].replace("\n\nq return to shell\n", "").rstrip()
            == direct.stdout.rstrip()
        )

    @pytest.mark.parametrize(
        ("count", "header"),
        [(1, "1 registered prompt:"), (4, "4 registered prompts:")],
    )
    def test_list_prompts_header_counts_the_catalog_and_pluralizes(
        self, count: int, header: str
    ) -> None:
        """The header states how many prompts follow, singular for one."""

        async def fake_list_prompts(*, run_middleware: bool = True) -> list[MagicMock]:
            return [
                _catalog_entry(f"prompt-{index}", "description")
                for index in range(count)
            ]

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp.list_prompts", new=fake_list_prompts),
        ):
            result = runner.invoke(app, ["list-prompts", "--no-pager"])

        assert result.exit_code == 0, result.output
        assert result.stdout.startswith(header)
        assert "registered prompts:" not in result.stdout or count != 1

    def test_list_prompts_json_keeps_the_existing_low_sensitivity_envelope(
        self,
    ) -> None:
        """JSON remains sorted, complete, and independent of terminal paging."""

        async def fake_list_prompts(*, run_middleware: bool = True) -> list[MagicMock]:
            return [_catalog_entry("zeta", "Z"), _catalog_entry("alpha", "A")]

        with (
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.mcp.list_prompts", new=fake_list_prompts),
        ):
            result = runner.invoke(app, ["list-prompts", "--output", "json"])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["sensitivity"] == "low"
        assert payload["data"] == [
            {"name": "alpha", "description": "A"},
            {"name": "zeta", "description": "Z"},
        ]


class TestMCPConfig:
    """Tests for the mcp config command."""

    def test_config_show(self) -> None:
        """Mcp config shows current MCP server config."""
        result = runner.invoke(app, ["config"])
        assert result.exit_code == 0

    def test_config_show_includes_profile(self) -> None:
        """Mcp config output includes profile name."""
        result = runner.invoke(app, ["config"])
        assert result.exit_code == 0
        # Should display profile or config info
        assert result.output.strip() != ""

    def test_config_show_includes_max_rows(self) -> None:
        """Mcp config output includes max_rows setting."""
        result = runner.invoke(app, ["config"])
        assert result.exit_code == 0
        assert "max_rows" in result.output or "rows" in result.output.lower()

    def test_config_show_marks_legacy_limits_inert(self) -> None:
        """Mcp config does not present deprecated compatibility settings as limits."""
        result = runner.invoke(app, ["config"])

        assert result.exit_code == 0
        assert "max_chars:" not in result.output
        deprecated_notice = (
            "Deprecated compatibility settings: max_chars, allowed_tables (inert)."
        )
        assert deprecated_notice in result.output

    def test_config_path_is_a_raw_single_line_without_callback_output(self) -> None:
        """The pipeable path leaf never renders the config callback's settings answer."""
        result = runner.invoke(app, ["config", "path", "--client", "cursor"])

        assert result.exit_code == 0, result.output
        assert result.stdout.count("\n") == 1
        assert result.stdout.endswith(".cursor/mcp.json\n")
        assert "Profile:" not in result.stdout


class TestMCPInstall:
    """Tests for the mcp install command."""

    def test_install_print_claude_desktop(self, tmp_path: Path) -> None:
        """--print emits a valid snippet for claude-desktop without writing."""
        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )
        assert result.exit_code == 0
        assert "moneybin" in result.output.lower() or "MoneyBin" in result.output

    def test_install_print_default_client(self, tmp_path: Path) -> None:
        """--print works with the default client when none specified."""
        result = runner.invoke(app, ["install", "--print"])
        assert result.exit_code == 0

    def test_install_default_writes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Install (no --print) writes config to client config file after confirm."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )
        result = runner.invoke(
            app,
            ["install", "--client", "claude-desktop"],
            input="y\n",
        )
        assert result.exit_code == 0

    @pytest.mark.parametrize("scenario", ["piped-input", "redirected-stdout"])
    def test_install_refuses_noninteractive_confirmation_without_yes(
        self,
        scenario: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A pipe or redirected result stream cannot become write authorization."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda _client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _noninteractive_policy
        )

        result = runner.invoke(
            app,
            ["install", "--client", "claude-desktop"],
            input="y\n" if scenario == "piped-input" else None,
        )

        assert result.exit_code == 1, result.output
        assert not config_file.exists()
        assert "--yes" in result.stderr

    def test_install_yes_keeps_noninteractive_write_authority(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The explicit flag remains the sole noninteractive write authorization."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda _client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _noninteractive_policy
        )

        result = runner.invoke(app, ["install", "--client", "claude-desktop", "--yes"])

        assert result.exit_code == 0, result.output
        assert config_file.exists()

    def test_install_yes_skips_prompt(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """--yes writes config without prompting."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        result = runner.invoke(
            app,
            ["install", "--client", "claude-desktop", "--yes"],
        )
        assert result.exit_code == 0

    def test_install_creates_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Install actually writes the config file by default."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        runner.invoke(
            app,
            ["install", "--client", "claude-desktop", "--yes"],
        )
        assert config_file.exists()

    def test_install_print_does_not_write(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """--print emits the snippet but never touches the config file."""
        config_file = tmp_path / "claude_desktop_config.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: config_file,  # type: ignore[reportUnknownLambdaType]
        )
        result = runner.invoke(
            app,
            ["install", "--client", "claude-desktop", "--print"],
        )
        assert result.exit_code == 0
        assert not config_file.exists()

    def test_install_with_profile(self, tmp_path: Path) -> None:
        """--profile flag is accepted for the install command."""
        result = runner.invoke(
            app,
            ["install", "--client", "claude-desktop", "--profile", "work", "--print"],
        )
        assert result.exit_code == 0

    def test_install_unknown_client_errors(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Unknown client → usage error (exit 2), matching `mcp config path`."""
        result = runner.invoke(app, ["install", "--client", "bogus", "--print"])
        assert result.exit_code == 2
        assert "Unknown client" in caplog.text

    def test_install_refusal_strips_controls_and_keeps_markup_literal(self) -> None:
        """User-supplied diagnostics cannot style a terminal or consume markup."""
        client = "bad\x1b[31m[bold]literal[/bold]\x1b[0m"

        result = runner.invoke(app, ["install", "--client", client, "--print"])

        assert result.exit_code == 2
        assert "\x1b" not in result.stderr
        assert "[bold]literal[/bold]" in result.stderr

    def test_install_claude_code_print_emits_launch_hint(self, tmp_path: Path) -> None:
        """claude-code --print emits the snippet plus the `claude --mcp-config` launch line."""
        result = runner.invoke(app, ["install", "--client", "claude-code", "--print"])
        assert result.exit_code == 0
        assert "mcpServers" in result.output
        assert "--mcp-config" in result.output
        assert "claude-code-mcp.json" in result.output

    def test_install_from_a_worktree_anchors_at_the_main_checkout(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A generated config must not point `uv --directory` at a worktree.

        The install destination resolves through ``get_base_dir()``, which maps
        a linked worktree to the main checkout — so installing from a worktree
        writes the *shared* per-profile config. If the anchor stayed the
        worktree, pruning that worktree would leave the main checkout's
        `make claude-mcp` launching `uv run --directory <deleted>`, with nothing
        pointing at where the bad path came from.
        """
        main = tmp_path / "main"
        (main / ".git" / "worktrees" / "wt").mkdir(parents=True)
        (main / "pyproject.toml").write_text('[project]\nname = "moneybin"\n')
        worktree = tmp_path / "wt"
        worktree.mkdir()
        (worktree / ".git").write_text(
            f"gitdir: {main / '.git' / 'worktrees' / 'wt'}\n"
        )
        (worktree / "pyproject.toml").write_text('[project]\nname = "moneybin"\n')
        monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path / "home"))
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.running_checkout_root", lambda: worktree
        )

        result = runner.invoke(
            app, ["install", "--client", "claude-code", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0
        assert str(main) in result.output
        assert str(worktree) not in result.output
        # The advisory about the anchor is a diagnostic: `--print > file` must
        # still produce a config.
        assert "linked worktree" in result.stderr
        assert "mcpServers" in json.loads(result.stdout)

    def test_install_claude_code_launch_hint_keeps_other_mcp_servers(self) -> None:
        """The hint must not pass --strict-mcp-config.

        That flag suppresses every other configured MCP server (Linear,
        Playwright, a project `.mcp.json`) for the whole session. Opting in to
        MoneyBin comes from keeping its config out of Claude Code's own config
        sources, not from silencing the others.
        """
        result = runner.invoke(app, ["install", "--client", "claude-code", "--print"])
        assert result.exit_code == 0
        assert "--strict-mcp-config" not in result.output

    def test_launcher_script_flags_match_printed_launch_hint(self) -> None:
        """The launcher script and the printed hint carry the same `claude` flags.

        They are two hand-maintained copies of one command line, so neither can
        drift without the other.
        """
        repo_root = Path(__file__).resolve().parents[3]
        script = (repo_root / "scripts" / "claude-mcp.sh").read_text()
        exec_line = next(
            line for line in script.splitlines() if line.startswith("exec claude ")
        )
        script_flags = {tok for tok in exec_line.split() if tok.startswith("--")}

        result = runner.invoke(app, ["install", "--client", "claude-code", "--print"])
        assert result.exit_code == 0
        hint_line = next(
            line
            for line in result.output.splitlines()
            if line.strip().startswith("claude --")
        )
        hint_flags = {tok for tok in hint_line.split() if tok.startswith("--")}

        assert script_flags == hint_flags

    def test_install_claude_code_writes_to_profile_dir(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """claude-code install writes to <base>/profiles/<profile>/claude-code-mcp.json."""
        monkeypatch.setattr("moneybin.cli.commands.mcp.get_base_dir", lambda: tmp_path)
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "claude-code",
                "--profile",
                "work",
                "--yes",
            ],
        )
        assert result.exit_code == 0
        expected = tmp_path / "profiles" / "work" / "claude-code-mcp.json"
        assert expected.exists()
        import json as _json

        payload = _json.loads(expected.read_text())
        assert "mcpServers" in payload

    def test_install_chatgpt_desktop_writes_the_shared_codex_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ChatGPT Desktop hosts Codex, and Codex reads ~/.codex/config.toml.

        Per OpenAI's docs: "The ChatGPT desktop app, Codex CLI, and IDE extension
        support MCP servers and share MCP configuration for the same Codex host",
        and the desktop app's Settings → MCP servers → Add server offers STDIO. So
        this client takes a real local install — the same TOML `--client codex`
        writes — and must not be refused.
        """
        target = tmp_path / "config.toml"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: target,  # type: ignore[reportUnknownLambdaType]
        )
        result = runner.invoke(
            app, ["install", "--client", "chatgpt-desktop", "--profile", "alice", "-y"]
        )
        assert result.exit_code == 0
        assert target.exists()

        import tomllib

        entry = tomllib.loads(target.read_text())["mcp_servers"]["MoneyBin (alice)"]
        assert Path(entry["command"]).name == "uv"
        assert entry["startup_timeout_sec"] == 30

    def test_chatgpt_desktop_config_path_is_the_codex_one(self) -> None:
        """Same Codex host, same file — installing for one covers the other."""
        from moneybin.cli.commands.mcp import (
            _CLIENT_CONFIG_PATHS,  # pyright: ignore[reportPrivateUsage]
        )

        assert _CLIENT_CONFIG_PATHS["chatgpt-desktop"] == _CLIENT_CONFIG_PATHS["codex"]

    def test_install_chatgpt_desktop_emits_toml_not_json(self) -> None:
        """It's a Codex-shaped config, so it must not print the mcpServers JSON."""
        result = runner.invoke(
            app, ["install", "--client", "chatgpt-desktop", "--print"]
        )
        assert result.exit_code == 0
        assert "[mcp_servers." in result.stdout
        assert "mcpServers" not in result.stdout

    def test_install_chatgpt_desktop_says_web_cannot_reach_a_local_server(self) -> None:
        """The desktop app can; ChatGPT web cannot. Don't let the user conflate them.

        "ChatGPT web doesn't read local Codex configuration files" — so a user who
        installs this and then asks chatgpt.com about their finances will find
        nothing there, and needs to know that up front rather than debug it.
        """
        result = runner.invoke(
            app, ["install", "--client", "chatgpt-desktop", "--print"]
        )
        assert "web" in result.stderr.lower()

    def test_install_chatgpt_desktop_note_uses_ascii_action_symbol(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """ASCII policy applies to the advisory as well as status diagnostics."""
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )

        result = runner.invoke(
            app, ["install", "--client", "chatgpt-desktop", "--print"]
        )

        assert result.exit_code == 0, result.output
        assert "Settings > MCP servers" in result.stderr
        assert "→" not in result.stderr
        assert "restart" in result.stderr.lower()

    def test_installed_package_launches_the_installed_executable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An installed package's config runs that executable, never a PyPI pin.

        The `moneybin` PyPI name belongs to an unrelated party, so a
        `--from moneybin==X` config would run whatever they upload.
        """
        _fake_installed_moneybin(monkeypatch, "/opt/homebrew/bin/moneybin")
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_base_dir",
            lambda: (Path.home() / ".moneybin").resolve(),
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        entry = json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]
        assert entry == {
            "command": "/opt/homebrew/bin/moneybin",
            "args": ["--profile", "p", "mcp", "serve"],
        }
        assert "/opt/homebrew/bin/moneybin" in result.stderr

    def test_installed_package_without_an_executable_refuses(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With nothing on PATH to launch, refuse rather than fall back to PyPI."""
        _fake_installed_moneybin(monkeypatch, None)

        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )

        assert result.exit_code == 1
        assert result.stdout == ""
        assert "No installed `moneybin` executable" in result.stderr

    def test_install_keeps_the_repo_dev_path_from_a_checkout(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Code loaded from a checkout keeps `uv run --directory <repo>`."""
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.running_checkout_root", lambda: tmp_path
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)

        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )

        assert result.exit_code == 0
        assert "--directory" in result.stdout
        assert str(tmp_path) in result.stdout
        assert "--from" not in result.stdout

    def test_install_args_follow_the_package_not_the_cwd(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Running a checkout's code from another directory keeps the dev path.

        The cwd used to decide: `uv run --directory src moneybin mcp install`
        printed the published-package config, which cannot resolve before the
        first release. The home is pinned because the server, started inside
        the checkout, would otherwise read the checkout's data home rather than
        the one this install resolved its profile from.
        """
        checkout = tmp_path / "checkout"
        elsewhere = tmp_path / "elsewhere"
        checkout.mkdir()
        elsewhere.mkdir()
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.running_checkout_root", lambda: checkout
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_base_dir", lambda: elsewhere / ".moneybin"
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)
        monkeypatch.chdir(elsewhere)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        entry = json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]
        assert entry["args"][:3] == ["run", "--directory", str(checkout)]
        assert entry["env"] == {"MONEYBIN_HOME": str(elsewhere / ".moneybin")}

    def test_install_from_the_checkout_root_pins_no_home(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The dev path's server lands on the same home, so nothing is pinned."""
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.running_checkout_root", lambda: tmp_path
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_base_dir",
            lambda: (tmp_path / ".moneybin").resolve(),
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        assert "env" not in json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]

    def test_installed_package_pins_a_home_other_than_the_default(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A published-tool server opens ~/.moneybin; any other home is pinned."""
        home = tmp_path / "checkout" / ".moneybin"
        _fake_installed_moneybin(monkeypatch, "/usr/local/bin/moneybin")
        monkeypatch.setattr("moneybin.cli.commands.mcp.get_base_dir", lambda: home)
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        entry = json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]
        assert entry["command"] == "/usr/local/bin/moneybin"
        assert entry["env"] == {"MONEYBIN_HOME": str(home)}

    def test_installed_package_at_the_default_home_pins_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The default home is what the launched server opens on its own."""
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        _fake_installed_moneybin(monkeypatch, "/usr/local/bin/moneybin")
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_base_dir",
            lambda: (tmp_path / ".moneybin").resolve(),
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        assert "env" not in json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]

    def test_worktree_install_pins_nothing(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A worktree resolves to the main checkout's home, as the server does."""
        main = tmp_path / "main"
        (main / ".git" / "worktrees" / "wt").mkdir(parents=True)
        (main / "pyproject.toml").write_text('[project]\nname = "moneybin"\n')
        worktree = tmp_path / "wt"
        worktree.mkdir()
        (worktree / ".git").write_text(
            f"gitdir: {main / '.git' / 'worktrees' / 'wt'}\n"
        )
        (worktree / "pyproject.toml").write_text('[project]\nname = "moneybin"\n')
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.running_checkout_root", lambda: worktree
        )
        monkeypatch.delenv("MONEYBIN_HOME", raising=False)
        monkeypatch.delenv("MONEYBIN_ENVIRONMENT", raising=False)
        monkeypatch.chdir(worktree)

        result = runner.invoke(
            app, ["install", "--client", "cursor", "--profile", "p", "--print"]
        )

        assert result.exit_code == 0, result.output
        entry = json.loads(result.stdout)["mcpServers"]["MoneyBin (p)"]
        assert entry["args"][:3] == ["run", "--directory", str(main)]
        assert "env" not in entry

    def test_install_pins_moneybin_home_in_the_published_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """MONEYBIN_HOME pinning is orthogonal to package location.

        The published (non-repo) branch changed how args are built; this guards
        that MONEYBIN_HOME still lands in the emitted env there, so a future
        refactor cannot silently re-couple home-pinning to the repo branch.
        """
        _fake_installed_moneybin(monkeypatch, "/usr/local/bin/moneybin")
        monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))

        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )

        assert result.exit_code == 0
        # Still the installed-executable path...
        assert "/usr/local/bin/moneybin" in result.stdout
        # ...and the home is pinned into the config's env block.
        assert str(tmp_path.resolve()) in result.stdout


class TestMCPInstallSnippetHardening:
    """The generated snippet must survive the launch context clients actually use."""

    def test_snippet_uses_the_absolute_uv_path(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """GUI-launched macOS clients don't inherit the shell PATH, so `uv` must be absolute."""

        def fake_which(_cmd: str) -> str | None:
            return "/opt/homebrew/bin/uv"

        monkeypatch.setattr("shutil.which", fake_which)
        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )
        assert result.exit_code == 0
        assert "/opt/homebrew/bin/uv" in result.output

    def test_snippet_falls_back_to_bare_uv_when_not_resolvable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """If `uv` isn't on our own PATH there's nothing to resolve — emit it bare."""

        def fake_which(_cmd: str) -> str | None:
            return None

        monkeypatch.setattr("shutil.which", fake_which)
        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )
        assert result.exit_code == 0
        assert '"command": "uv"' in result.output

    def test_codex_snippet_sets_a_startup_timeout(self) -> None:
        """Uvx cold start runs 3-15s; Codex's default startup timeout is 10s."""
        result = runner.invoke(app, ["install", "--client", "codex", "--print"])
        assert result.exit_code == 0
        assert "startup_timeout_sec" in result.output

    def test_gemini_cli_snippet_never_enables_trust(self) -> None:
        """`trust: true` bypasses ALL tool-call confirmations — never for a finance server."""
        result = runner.invoke(app, ["install", "--client", "gemini-cli", "--print"])
        assert result.exit_code == 0
        assert '"trust"' not in result.output

    def test_gemini_cli_install_explains_the_trust_setting(self) -> None:
        """Explain the setting we deliberately left off, so it isn't cargo-culted on."""
        result = runner.invoke(app, ["install", "--client", "gemini-cli", "--print"])
        assert "trust" in result.stderr.lower()
        assert "confirmation" in result.stderr.lower()

    def test_windsurf_install_warns_that_moneybin_exceeds_the_tool_cap(self) -> None:
        """Cascade holds 100 tools; MoneyBin ships more than that and hides none.

        Windsurf gives no signal when it drops the overflow — it just behaves as
        though MoneyBin can't do things it can. The guide says so, but the person
        running the install never reads the guide, so the install has to say it too.

        Asserted against the live count, not a literal: the deliberate-bump gate
        lives in the pinned surface-budget test, and a second copy of the number
        here only breaks every time the surface legitimately grows.
        """
        result = runner.invoke(app, ["install", "--client", "windsurf", "--print"])
        assert result.exit_code == 0
        assert "100" in result.stderr
        assert str(VISIBLE_TOOL_COUNT) in result.stderr
        assert "disable" in result.stderr.lower()

    def test_non_windsurf_installs_do_not_carry_the_tool_cap_warning(self) -> None:
        """The cap is Cascade's alone — don't alarm every other client's user."""
        result = runner.invoke(
            app, ["install", "--client", "claude-desktop", "--print"]
        )
        assert str(VISIBLE_TOOL_COUNT) not in result.stderr

    @pytest.mark.parametrize(
        "client", ["claude-desktop", "cursor", "windsurf", "gemini-cli", "claude-code"]
    )
    def test_print_emits_only_the_config_bytes_on_stdout(self, client: str) -> None:
        """`--print` promises "the exact bytes the command would write".

        Advisory text (the Gemini trust note, the Claude Code launch hint, the
        auto-load warning) belongs on stderr. Mixed into stdout it breaks the
        documented contract and anything the user pipes it through — this test parses
        stdout as JSON, which is exactly what `mcp install --print | jq` does.
        """
        import json as _json

        result = runner.invoke(app, ["install", "--client", client, "--print"])
        assert result.exit_code == 0
        parsed = _json.loads(result.stdout)  # raises if a note leaked onto stdout
        assert "mcpServers" in parsed

    @pytest.mark.parametrize("client", ["codex", "chatgpt-desktop"])
    def test_print_emits_parseable_toml_config_bytes_on_stdout(
        self, client: str
    ) -> None:
        """Codex-hosted clients retain their TOML artifact when notes use stderr."""
        import tomllib

        result = runner.invoke(app, ["install", "--client", client, "--print"])

        assert result.exit_code == 0, result.output
        parsed = tomllib.loads(result.stdout)
        assert "mcp_servers" in parsed

    @pytest.mark.parametrize("client", ["claude-desktop", "codex"])
    def test_accepted_install_keeps_stdout_parseable_and_reports_success_on_stderr(
        self, client: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Write confirmation and success must not contaminate the config artifact."""
        target = tmp_path / ("config.toml" if client == "codex" else "mcp.json")

        def config_path(_client: str) -> Path:
            return target

        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            config_path,
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )

        result = runner.invoke(
            app,
            ["install", "--client", client, "--profile", "alice", "--yes"],
        )

        assert result.exit_code == 0, result.output
        if client == "codex":
            import tomllib

            assert "mcp_servers" in tomllib.loads(result.stdout)
        else:
            assert "mcpServers" in json.loads(result.stdout)
        assert "Config written" in result.stderr

    @pytest.mark.parametrize("client", ["claude-desktop", "codex"])
    def test_declined_install_does_not_write_or_put_cancellation_on_stdout(
        self,
        client: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Both native config formats survive a declined write as parseable stdout."""
        target = tmp_path / ("config.toml" if client == "codex" else "mcp.json")

        def config_path(_client: str) -> Path:
            return target

        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            config_path,
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )

        result = runner.invoke(
            app,
            ["install", "--client", client, "--profile", "alice"],
            input="n\n",
        )

        assert result.exit_code == 0, result.output
        assert not target.exists()
        if client == "codex":
            import tomllib

            assert "mcp_servers" in tomllib.loads(result.stdout)
        else:
            assert "mcpServers" in json.loads(result.stdout)
        assert "Install into" in result.stderr
        assert "cancelled" in result.stderr.lower()
        diagnostic = " ".join(result.stderr.split())
        assert "OK Installation cancelled" not in diagnostic
        assert "✓ Installation cancelled" not in diagnostic

    def test_old_config_generate_command_removed(self) -> None:
        """The old `mcp config generate` command no longer exists."""
        result = runner.invoke(app, ["config", "generate", "--help"])
        assert result.exit_code != 0


class TestMCPConfigPath:
    """Tests for the `mcp config path` command."""

    def test_path_claude_code_under_profile(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """claude-code path is <base>/profiles/<profile>/claude-code-mcp.json."""
        monkeypatch.setattr("moneybin.cli.commands.mcp.get_base_dir", lambda: tmp_path)
        result = runner.invoke(
            app, ["config", "path", "--client", "claude-code", "--profile", "alice"]
        )
        assert result.exit_code == 0
        assert (
            str(tmp_path / "profiles" / "alice" / "claude-code-mcp.json")
            in result.output
        )

    def test_path_claude_code_falls_back_to_persisted_active_profile(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """No `--profile` must resolve the profile recorded in <base>/config.yaml.

        `make claude-mcp` (no PROFILE=) is documented as launching with the active
        profile, and the launcher captures this command's stdout. Reading only the
        in-process profile — which nothing sets on this path — made the documented
        no-arg launch fail every time with "No active profile".
        """
        (tmp_path / "config.yaml").write_text("active_profile: brandon\n")
        monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
        monkeypatch.setattr("moneybin.config._current_profile", None)

        result = runner.invoke(app, ["config", "path", "--client", "claude-code"])

        assert result.exit_code == 0
        assert (
            str(tmp_path / "profiles" / "brandon" / "claude-code-mcp.json")
            in result.output
        )

    def test_path_claude_code_errors_when_no_profile_is_active(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """With nothing active anywhere, still exit non-zero instead of hanging.

        The launcher captures stdout under `$(...)`, so the first-run wizard's
        stdin prompts must never be reachable from here.
        """
        monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
        monkeypatch.setattr("moneybin.config._current_profile", None)

        result = runner.invoke(app, ["config", "path", "--client", "claude-code"])

        assert result.exit_code == 1
        assert result.stdout.strip() == ""

    def test_path_chatgpt_desktop_is_the_codex_config(self) -> None:
        """chatgpt-desktop shares the Codex host's config file, so it resolves a path."""
        result = runner.invoke(app, ["config", "path", "--client", "chatgpt-desktop"])
        assert result.exit_code == 0
        assert result.stdout.strip().endswith(".codex/config.toml")

    def test_path_unknown_client_exits_two(self) -> None:
        """Unknown client → usage error (exit 2)."""
        result = runner.invoke(app, ["config", "path", "--client", "bogus"])
        assert result.exit_code == 2

    def test_path_fixed_path_client_returns_canonical_location(self) -> None:
        """Fixed-path clients (e.g. cursor) resolve to their `_CLIENT_CONFIG_PATHS` entry."""
        result = runner.invoke(
            app, ["config", "path", "--client", "cursor", "--profile", "alice"]
        )
        assert result.exit_code == 0
        # Cursor's canonical install path is ~/.cursor/mcp.json — independent of profile.
        assert ".cursor" in result.output
        assert "mcp.json" in result.output

    def test_path_fixed_path_client_no_profile_required(self) -> None:
        """Fixed-path clients work without --profile and without an active profile."""
        result = runner.invoke(app, ["config", "path", "--client", "cursor"])
        assert result.exit_code == 0
        assert "mcp.json" in result.output

    def test_path_vscode_outside_repo_exits_one(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Vscode config path errors with a diagnostic when no repo root is found."""
        monkeypatch.setattr("moneybin.cli.commands.mcp.find_repo_root", lambda: None)
        result = runner.invoke(
            app, ["config", "path", "--client", "vscode", "--profile", "alice"]
        )
        assert result.exit_code == 1


class TestMCPInstallCodex:
    """Codex emits a TOML [mcp_servers] block and installs via tomlkit round-trip."""

    def test_install_codex_print_emits_toml_block(self) -> None:
        result = runner.invoke(
            app,
            ["install", "--client", "codex", "--profile", "alice", "--print"],
        )
        assert result.exit_code == 0
        assert "[mcp_servers." in result.output
        # `uv` is emitted as the absolute path we resolved (bare `uv` only when it
        # isn't on PATH) — GUI-launched clients don't inherit the shell PATH.
        assert 'command = "' in result.output
        assert "uv" in result.output
        assert "args = [" in result.output
        # No mcpServers JSON header — codex output is TOML, not JSON.
        assert "mcpServers" not in result.output

    def test_install_codex_writes_toml(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = tmp_path / "config.toml"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: target,  # type: ignore[reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "codex",
                "--profile",
                "alice",
                "--yes",
            ],
        )
        assert result.exit_code == 0
        assert target.exists()

        import tomllib

        parsed = tomllib.loads(target.read_text())
        assert "mcp_servers" in parsed
        assert "MoneyBin (alice)" in parsed["mcp_servers"]
        entry = parsed["mcp_servers"]["MoneyBin (alice)"]
        assert Path(entry["command"]).name == "uv"
        assert "moneybin" in entry["args"]
        # Cold `uv run` outruns Codex's 10s default on first launch.
        assert entry["startup_timeout_sec"] == 30
        # Concurrency guardrail must fire on per-invocation client installs.
        assert "auto-loads" in result.output

    def test_install_codex_cancelled_skips_warning(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Declining the install prompt suppresses the auto-load warning."""
        target = tmp_path / "config.toml"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: target,  # type: ignore[reportUnknownLambdaType]
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "codex",
                "--profile",
                "alice",
            ],
            input="n\n",
        )
        assert result.exit_code == 0
        # User declined → file not written, warning suppressed.
        assert not target.exists()
        assert "auto-loads" not in result.output

    def test_install_codex_preserves_existing_keys_and_comments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Round-trip merge keeps unrelated settings and inline comments intact."""
        target = tmp_path / "config.toml"
        target.write_text(
            "# user preference\n"
            'model = "gpt-5"  # default model\n'
            "\n"
            "[mcp_servers.other]\n"
            'command = "node"\n'
            'args = ["server.js"]\n'
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: target,  # type: ignore[reportUnknownLambdaType]
        )
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "codex",
                "--profile",
                "alice",
                "--yes",
            ],
        )
        assert result.exit_code == 0
        text = target.read_text()
        # Pre-existing comments and the unrelated server entry survive.
        assert "# user preference" in text
        assert "# default model" in text
        assert "[mcp_servers.other]" in text
        # New entry is present.
        assert "MoneyBin (alice)" in text or '"MoneyBin (alice)"' in text


class TestMCPInstallVSCode:
    """VS Code uses workspace-local .vscode/mcp.json with `servers` key."""

    def test_install_vscode_print_uses_servers_key(self) -> None:
        result = runner.invoke(
            app,
            ["install", "--client", "vscode", "--profile", "alice", "--print"],
        )
        assert result.exit_code == 0
        assert '"servers"' in result.output
        assert '"type": "stdio"' in result.output
        # Standard `mcpServers` key must NOT be present in vscode output.
        assert "mcpServers" not in result.output

    def test_install_vscode_writes_workspace_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.find_repo_root", lambda: tmp_path
        )
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "vscode",
                "--profile",
                "alice",
                "--yes",
            ],
        )
        assert result.exit_code == 0
        target = tmp_path / ".vscode" / "mcp.json"
        assert target.exists()
        import json as _json

        payload = _json.loads(target.read_text())
        assert "servers" in payload
        entry = next(iter(payload["servers"].values()))
        assert entry["type"] == "stdio"
        assert Path(entry["command"]).name == "uv"

    def test_install_vscode_outside_repo_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr("moneybin.cli.commands.mcp.find_repo_root", lambda: None)
        result = runner.invoke(
            app,
            ["install", "--client", "vscode", "--yes"],
        )
        assert result.exit_code == 1


class TestMCPInstallGeminiCLI:
    """gemini-cli installs to a fixed user-level path with the standard `mcpServers` shape."""

    def test_install_gemini_cli_print_emits_mcp_servers(self) -> None:
        result = runner.invoke(
            app,
            ["install", "--client", "gemini-cli", "--profile", "alice", "--print"],
        )
        assert result.exit_code == 0
        assert "mcpServers" in result.output

    def test_install_gemini_cli_writes_settings(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        target = tmp_path / "settings.json"
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp._get_client_config_path",
            lambda client: target,  # type: ignore[reportUnknownLambdaType]
        )
        result = runner.invoke(
            app,
            [
                "install",
                "--client",
                "gemini-cli",
                "--profile",
                "alice",
                "--yes",
            ],
        )
        assert result.exit_code == 0
        assert target.exists()
        import json as _json

        payload = _json.loads(target.read_text())
        assert "mcpServers" in payload
        # Concurrency guardrail must fire on per-invocation client installs.
        assert "auto-loads" in result.output


class TestGateNetworkTransport:
    """The `_gate_network_transport` helper enforces the unauthenticated-HTTP gate.

    stdio is local-only and always allowed. Every network transport (sse,
    streamable-http) binds an UNAUTHENTICATED port and must be opted into with
    --insecure; without it the helper refuses with a usage error (exit 2), with
    it the helper emits a loud warning and returns.
    """

    def test_stdio_is_a_noop_regardless_of_insecure(self) -> None:
        """Stdio never triggers the gate — no raise, no warning."""
        _gate_network_transport("stdio", insecure=False)
        _gate_network_transport("stdio", insecure=True)

    def test_streamable_http_without_insecure_raises_usage_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A network transport without --insecure refuses with exit 2 + risk message."""
        with pytest.raises(typer.Exit) as exc_info:
            _gate_network_transport("streamable-http", insecure=False)
        assert exc_info.value.exit_code == 2
        assert "authentication" in caplog.text.lower()
        assert "--insecure" in caplog.text

    def test_sse_without_insecure_also_refuses(self) -> None:
        """The gate covers every non-stdio transport, not just streamable-http."""
        with pytest.raises(typer.Exit) as exc_info:
            _gate_network_transport("sse", insecure=False)
        assert exc_info.value.exit_code == 2

    def test_streamable_http_with_insecure_warns_and_returns(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """With --insecure the gate warns loudly on stderr and allows startup."""
        with caplog.at_level(logging.WARNING):
            _gate_network_transport("streamable-http", insecure=True)
        assert "authentication" in caplog.text.lower()
        assert "! Starting" in caplog.text

    def test_network_gate_uses_ascii_policy_symbols(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Policy-driven diagnostics keep their state marker in portable terminals."""
        monkeypatch.setattr(
            "moneybin.cli.commands.mcp.get_terminal_policy", _paging_policy
        )

        with caplog.at_level(logging.WARNING):
            _gate_network_transport("streamable-http", insecure=True)

        assert "! Starting" in caplog.text
        assert "⚠" not in caplog.text


@contextmanager
def _mock_server_start() -> Generator[MagicMock, None, None]:
    """Patch out the real MCP server boot so `serve` can reach `mcp.run` inertly.

    Forces the unconfigured branch (fewest external calls) and replaces the
    FastMCP server, DB lifecycle, observability setup, and profile-resolver
    wiring with mocks. Yields the mock server so callers can assert on
    `mock.run(...)`.
    """
    mock_mcp = MagicMock()
    with (
        patch("moneybin.cli.commands.mcp.importlib"),
        patch("moneybin.cli.commands.mcp._is_unconfigured", return_value=True),
        patch("moneybin.mcp.server.init_db"),
        patch("moneybin.mcp.server.close_db"),
        patch("moneybin.mcp.server.mcp", mock_mcp),
        patch("moneybin.observability.setup_observability"),
        patch("moneybin.config.register_profile_resolver"),
        patch("moneybin.mcp.first_run.FirstRunSetupMiddleware"),
    ):
        yield mock_mcp


class TestMCPServe:
    """The `serve` command wires the unauthenticated-HTTP gate to a CLI flag."""

    def test_network_transport_without_insecure_refuses(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """`serve --transport streamable-http` (no --insecure) exits 2 with the risk stated.

        No server mock is needed: the gate raises before `serve` imports the
        server stack, so the command never reaches startup.
        """
        result = runner.invoke(app, ["serve", "--transport", "streamable-http"])
        assert result.exit_code == 2
        assert "authentication" in caplog.text.lower()
        assert "--insecure" in caplog.text

    def test_invalid_transport_is_a_usage_error(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An unknown transport value exits 2 (usage error), matching the flag conventions."""
        result = runner.invoke(app, ["serve", "--transport", "bogus"])
        assert result.exit_code == 2
        assert "Invalid transport" in caplog.text

    def test_insecure_flag_starts_network_transport_with_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """`--insecure` allows the network transport to start after a loud warning."""
        with _mock_server_start() as mock_mcp:
            with caplog.at_level(logging.WARNING):
                result = runner.invoke(
                    app, ["serve", "--transport", "streamable-http", "--insecure"]
                )
        assert result.exit_code == 0
        mock_mcp.run.assert_called_once_with(transport="streamable-http")
        assert "authentication" in caplog.text.lower()

    def test_stdio_default_starts_without_warning(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The default stdio path is unaffected — it starts and emits no auth warning."""
        with (
            _mock_server_start() as mock_mcp,
            patch("moneybin.mcp.server.purge_expired_import_previews_at_boot") as purge,
        ):
            result = runner.invoke(app, ["serve"])
        assert result.exit_code == 0
        purge.assert_not_called()
        mock_mcp.run.assert_called_once_with(transport="stdio")
        assert "authentication" not in caplog.text.lower()

    def test_mocked_serve_keeps_stdout_for_the_protocol_only(self) -> None:
        """No human receipt or lifecycle message may enter the stdio protocol stream."""
        with _mock_server_start():
            result = runner.invoke(app, ["serve"])

        assert result.exit_code == 0, result.output
        assert result.stdout == ""

    def test_configured_startup_purges_expired_import_previews(
        self,
        tmp_path: Path,
    ) -> None:
        """Configured server startup runs preview-retention maintenance."""
        mock_mcp = MagicMock()
        events: list[str] = []

        def record_run(**_kwargs: object) -> None:
            events.append("run")

        with (
            patch("moneybin.cli.commands.mcp.importlib"),
            patch("moneybin.cli.commands.mcp._is_unconfigured", return_value=False),
            patch(
                "moneybin.config.get_database_path",
                return_value=tmp_path / "moneybin-test.duckdb",
            ),
            patch("moneybin.config.get_current_profile", return_value="test"),
            patch("moneybin.mcp.server.init_db"),
            patch("moneybin.mcp.server.check_schema_at_boot") as check_schema,
            patch("moneybin.mcp.server.purge_expired_import_previews_at_boot") as purge,
            patch("moneybin.mcp.server.close_db"),
            patch("moneybin.mcp.server.mcp", mock_mcp),
            patch("moneybin.observability.setup_observability"),
        ):
            check_schema.side_effect = lambda: events.append("schema")
            purge.side_effect = lambda: events.append("purge")
            mock_mcp.run.side_effect = record_run
            result = runner.invoke(app, ["serve"])

        assert result.exit_code == 0
        purge.assert_called_once_with()
        mock_mcp.run.assert_called_once_with(transport="stdio")
        assert events == ["schema", "purge", "run"]
