<!-- Last reviewed: 2026-12-26 -->
# Configure MCP clients

Connect MoneyBin to your AI client with one `moneybin mcp install` command, a restart if your client needs one, and a check. This guide covers the eight clients we test against. After setup and troubleshooting, it covers where your data goes, lock contention, approval prompts, and transport.

Local installs use stdio and connect to any MCP-spec-compliant client. The [MCP server guide](mcp-server.md) has the protocol details: envelope shape, tool catalog, and sensitivity tiers.

## Review assistant setup on a Mac

Choose Claude or ChatGPT and review either desktop installation or a redacted
report export. By default, setup grants no access. It never installs,
exports or uploads anything. [Check the prerequisites](#before-you-begin),
including provider data sharing. From a source checkout, prefix commands
with `uv run`.

1. Start setup in your local terminal with a registered profile. Replace
   `example` with its name.

   ```bash
   moneybin mcp remote setup --profile example
   ```

   A temporary page opens in your default browser. Keep the terminal open
   and the link private. If you lack a registered profile, run
   `moneybin profile create NAME` first.

2. Verify the profile on the page. To switch profiles, cancel and start
   again with another name.
3. Choose the assistant and goal. **Check profile** verifies registration.
   Account eligibility, assistant compatibility and dashboard capture remain
   unverified.
4. Review the suggested command. **Finish** closes setup. Run the command
   separately in the same terminal, keeping any original `--home` option.

**Cancel setup** or Ctrl+C stops the listener. Closing or reloading the tab
loses access. If the command is still running, press Ctrl+C before starting
setup again. Start again after 60 seconds without opening the page,
10 minutes without a successful workflow change, or 30 minutes total.

### Pair an assistant with an enabled remote profile

Use this option only on a Mac where you already enabled remote access.
The wizard cannot enroll a passkey, publish an address or start the service.
Real client compatibility and dashboard refresh remain unverified.

1. Open setup with live pairing available.

   ```bash
   moneybin mcp remote setup --profile example --live
   ```

   The local page still defaults to desktop guidance.

2. Choose Claude or ChatGPT, then **Live access** and **Check profile**.
   If setup is waiting, check `moneybin --profile example mcp remote status`
   in another terminal. Reopen the desktop client that runs the service or
   restart your [foreground service](../reference/cli/mcp.md#moneybin-mcp-remote-serve).
   Choose **Check runtime**.
3. Choose **Pair browser**. Keep the page open. Paste the MCP URL into
   your assistant’s remote connector URL field. Sign in with your passkey
   in the same browser.
4. Choose **Check progress**. Verify the assistant and profile before deciding.
   **Allow** shares financial reports and lets the assistant create or
   reactivate categories. Those changes survive disconnection. Chat and AI Data
   share this connection. **Decline** limits it to temporary aggregate reports
   without writes and preserves existing sharing permission.

   If the profile is already unlocked, access can begin immediately.
   Cancelling after this decision keeps that access.

5. Choose **Resume for this Mac session** or set a shorter timer.
   This unlocks the whole service for the profile, including other approved connections.
6. Ask the assistant for a fresh check. Try “List the available MoneyBin
   tools without calling any of them or reading financial data.”
   Choose **Verify connection**, then **Finish** once MoneyBin observes the request.

Closing setup keeps approvals and any active unlock. In the same terminal,
check access with `moneybin --profile example mcp remote status`.
Use `lock` to pause access or `connections` followed by `revoke --grant ID`
to withdraw one approval. Use `disable` to stop remote access across restarts.

If several connections match, cancel setup and inspect `connections`.
Disconnect unused connectors in the assistant before retrying. Restarting
setup alone keeps previous connections.

### Continue without a browser

If the page cannot open or you use another platform, preview either
desktop configuration in the terminal. `--print` leaves the client configuration unchanged.
If setup used `--home PATH`, put it immediately after `moneybin` in each command below.
The Claude Desktop installer always targets the macOS configuration path.
On other platforms, keep `--print` and configure Claude Desktop manually.

```bash
moneybin --profile example mcp install --print --client claude-desktop
moneybin --profile example mcp install --print --client chatgpt-desktop
```

For a snapshot, review [one report and its parameters](reports.md#export-a-report).
Keep the redacted default and inspect the local file before sharing it.
An uploaded cloud copy survives disconnect and does not refresh.

```bash
moneybin --profile example export report --help
```

## Before you begin

- **MoneyBin installed.** Follow [Getting started](getting-started.md) for a source checkout. [Homebrew](installing-with-homebrew.md) becomes available with the first release. From a source checkout, type `uv run moneybin …` wherever this page shows `moneybin …`.
- **A MoneyBin profile.** Run `moneybin profile create <name>` if you have none.
- **A decision about your data.** Your client sends what it reads to its model provider. Read [What the AI Provider Sees](what-the-ai-sees.md) before you connect real data.

## Install into a client

1. Run `moneybin mcp install --client <name>`.
2. Restart the client if [its section](#per-client-setup) says to.
3. [Verify the connection](#verifying-the-connection).

The command writes the MoneyBin server entry into the client's canonical config file. It creates the file if it doesn't exist and preserves any unrelated entries already in it.

The command does *not* start the server. It only edits config; the client launches MoneyBin on its own when it needs the tools.

```bash
# Default client is claude-desktop. -y skips the confirmation prompt.
moneybin mcp install --client claude-desktop -y

# Print the snippet without writing, for inspection or for clients
# with no programmatic install path.
moneybin mcp install --client cursor --print

# Embed a specific profile in the generated entry. Each profile installed
# this way appears as a separate server (e.g. "MoneyBin (alice)").
moneybin mcp install --client claude-code --profile alice -y
```

The [`moneybin mcp` reference](../reference/cli/mcp.md#moneybin-mcp-install) lists every option, its default, and its help text. This page adds which file each client reads, whether it must restart, and how many server processes it runs.

### Supported clients

If `--client` is omitted, `claude-desktop` is the default. The supported `--client` values are:

- `claude-desktop`
- `claude-code`
- `cursor`
- `windsurf`
- `vscode`
- `gemini-cli`
- `codex` (CLI and IDE extension — both share `~/.codex/config.toml`)
- `chatgpt-desktop` (shares that same file — installing for either covers both)

The ChatGPT desktop app has hosted Codex since the two apps merged in July 2026, per [OpenAI's desktop app docs](https://learn.chatgpt.com/docs/app). ChatGPT on the **web** cannot reach a local MoneyBin. See [ChatGPT desktop app](#chatgpt-desktop-app).

To look up the path the command would write to, without writing, use:

```bash
moneybin mcp config path --client <name> [--profile <name>]
```

### Preview the snippet

`--print` emits the exact bytes the command would write, leaving the client configuration unchanged. Review the snippet before merging it into a shared config. Claude Desktop, Cursor, Windsurf, Gemini CLI, and Claude Code all take JSON under an `mcpServers` key:

```console
$ uv run moneybin mcp install --client cursor --print
{
  "mcpServers": {
    "MoneyBin (demo)": {
      "command": "/opt/homebrew/bin/uv",
      "args": [
        "run",
        "moneybin",
        "--profile",
        "demo",
        "mcp",
        "serve"
      ],
      "env": {
      }
    }
  }
}
```

*Three lines and a stderr note trimmed; see [About these transcripts](#about-these-transcripts).*

VS Code and Codex use other shapes:

- **VS Code** uses `{"servers": {...}}` with an explicit `"type": "stdio"`.
- **Codex** uses TOML under `[mcp_servers.MoneyBin]`, and carries a `startup_timeout_sec = 30`. Codex defaults to 10s, but a cold `uv run` (building the environment on first launch) routinely takes longer.

With Codex, the very first connection is the one most likely to time out.

A profile named `default` gets the entry name `MoneyBin`. Any other profile's name is added in parentheses, such as `MoneyBin (alice)`. See [Switching profiles](#switching-profiles).

#### Which executable the entry runs

The entry follows how the running `moneybin` is installed, not the directory you run install from:

- **Source checkout.** The entry is `uv run --directory <checkout> moneybin …`. When install runs from a linked worktree, the entry is anchored at the main checkout.
- **Installed package.** `command` is the absolute path of the `moneybin` executable on `PATH`, for example `/opt/homebrew/bin/moneybin`. Install prints that path to stderr, and exits 1 when no `moneybin` is on `PATH`.

The entry never fetches MoneyBin from PyPI. The version it runs changes only when you upgrade that install.

For a source checkout, `command` is the **absolute path** to `uv`, resolved when you run install. Clients on macOS launched from the GUI (Claude Desktop, Cursor) do not inherit your shell's `PATH`. There, a bare `uv` resolves to nothing, and the server dies at launch with an error the client reports as a generic failure.

If `uv` isn't on your `PATH` at install time either, the bare name is emitted. The client will tell you it couldn't start.

#### Which home directory the server opens

The server opens the profile the entry names, in the home directory install resolved. Without an `env` block, that home depends on the form:

- **Source checkout:** the checkout's `.moneybin/`, because `uv run --directory` starts the server inside the checkout.
- **Installed package:** `~/.moneybin`, assuming the client starts the server outside any MoneyBin checkout.

When install resolved a different home, an `env` block in the server entry pins it as `MONEYBIN_HOME`. The client then launches the server with the same home directory you used. That happens when install ran:

- anywhere but that checkout's root directory (a subdirectory such as `src/` resolves `~/.moneybin`);
- inside another checkout; or
- with `MONEYBIN_HOME` set.

## Per-client setup

Read only your own client's section. Each one gives the install command for step 1 above, the config file it writes, and the restart rule for step 2.

### Claude Desktop

Install into Anthropic's desktop app for macOS and Windows, then quit and reopen it.

```bash
moneybin mcp install --client claude-desktop -y
```

- **Config file:** `~/Library/Application Support/Claude/claude_desktop_config.json` (macOS). Windows uses the equivalent `%APPDATA%\Claude\claude_desktop_config.json`.
- **Format:** JSON, under the `mcpServers` key.
- **Restart required:** Yes. Quit Claude Desktop entirely (menu bar → Quit, not just closing the window) and reopen it. The app reads its MCP config only at launch.
- **Server lifecycle:** One server process per app instance, spawned at launch and reused across all chats. Opening "New chat" does not spawn another server.
- **Confirmation UI:** Renders Claude's standard tool-call approval prompt. Tools marked `destructiveHint=true` (categorization commits, rule deletes, refresh runs) render with a more explicit confirmation than read-only tools.

**One-click bundle.** MoneyBin's `.mcpb` bundle arrives with its first release, which is not published yet. Until then, use the config-file command above and restart the app. [One-click install](setting-up-claude-desktop.md#one-click-install) describes the bundle.

Anthropic now documents **desktop extensions (`.mcpb` bundles)** as the way to add a local MCP server. They are "single-click installable packages" installed through Settings → Extensions, with no JSON editing. Hand-editing `claude_desktop_config.json` still works, and it is the path `moneybin mcp install` takes. Anthropic's own setup article no longer covers it.

**Cowork sessions can't see MoneyBin.** Claude's Cowork surface runs *remote* sessions in Anthropic's cloud. A remote session cannot reach an MCP server running on your machine, so it behaves as though MoneyBin isn't installed and sees no MoneyBin tools. This is not a misconfiguration. Use a local Claude Desktop session, which sees MoneyBin normally.

**Managed / work devices.** If an organization administers Claude Desktop, two admin flags decide whether any of this is available to you:

- `isLocalDevMcpEnabled`: local MCP servers at all.
- `isDesktopExtensionEnabled`: `.mcpb` extensions.

With them off, MoneyBin cannot be installed into that Claude Desktop, and the failure looks like the server silently never appearing. Check with whoever administers the device before debugging further.

### Claude Code

MoneyBin attaches to Claude Code, Anthropic's CLI agent, only when you launch a session that explicitly opts in.

```bash
moneybin mcp install --client claude-code --profile <name> -y
```

To launch Claude Code **with** MoneyBin attached from a MoneyBin source checkout, run one of:

```bash
make claude-mcp                       # active profile
make claude-mcp PROFILE=<name>        # explicit profile
./scripts/claude-mcp.sh <name>        # equivalent without Make
```

These resolve to `claude --mcp-config <profile-config-path>`. With an installed package, run that command directly. To get the path, run `moneybin mcp config path --client claude-code --profile <name>`.

MoneyBin attaches to that one session **alongside** whatever MCP servers you normally have configured.

- **Config file:** `~/.moneybin/profiles/<profile>/claude-code-mcp.json`, by default.
- **Format:** JSON, under the `mcpServers` key.
- **Restart required:** None — each `make claude-mcp` invocation is a fresh session.
- **Server lifecycle:** Per-invocation. Each new `make claude-mcp` launches a new MoneyBin server bound to that one session.

Inside a `make claude-mcp` session, the `/mcp` slash command shows MoneyBin's tool list as a quick sanity check.

**Why the config lives elsewhere.** Unlike every other client here, the config sits in the **MoneyBin profile directory**, not Claude Code's own MCP config. Plain `claude` invocations in your repo therefore don't load MoneyBin and don't take the database lock. The opt-in comes from that location, outside Claude Code's own config sources, not from suppressing your other servers.

Claude's built-in **Personal Finance** feature does not reach here. Anthropic's [help article](https://support.claude.com/en/articles/18185620-use-personal-finance-in-claude) states that linked bank accounts cannot be used in Claude Code, scheduled tasks, or Cowork. A `make claude-mcp` session is one way bank data gets into a Claude Code conversation. The data stays in your profile's encrypted file.

### Cursor

Install into Cursor, an AI-first editor with native MCP support, then quit and reopen it.

```bash
moneybin mcp install --client cursor -y
```

- **Config file:** `~/.cursor/mcp.json`.
- **Format:** JSON, under the `mcpServers` key.
- **Restart required:** Yes — quit Cursor and reopen. The MCP server list is read at launch.
- **Server lifecycle:** One server process per Cursor instance.
- **Confirmation UI:** Cursor surfaces tool calls in its agent chat panel. It honors `readOnlyHint` for the auto-approve UI.

Cursor does not render distinct treatment for `destructiveHint`-flagged tools today. Be deliberate with what you let it auto-approve.

The Cursor **Settings → MCP Servers** panel shows MoneyBin with its tool count populated when the server starts cleanly.

### Windsurf

Install into Windsurf, Codeium's editor, then quit and reopen it.

```bash
moneybin mcp install --client windsurf -y
```

- **Config file:** `~/.codeium/windsurf/mcp_config.json`.
- **Format:** JSON, under the `mcpServers` key.
- **Restart required:** Yes — quit Windsurf and reopen.
- **Server lifecycle:** One server process per Windsurf instance.
- **Confirmation UI:** Tool-call approval is shown in the Cascade chat panel. Like Cursor, Windsurf reads `readOnlyHint` but doesn't currently distinguish `destructiveHint` in its UI.

**MoneyBin's 50-tool registry fits Windsurf's limit.** Cascade holds a maximum of **100 tools at any one time**, across *all* connected MCP servers. MoneyBin uses 50 slots and leaves 50 slots for other servers.

Windsurf gives no warning when the combined total crosses the limit. If your overall configuration exceeds 100, disable unused servers in **Settings → MCP Servers**.

### VS Code (Copilot Chat, agent mode)

GitHub Copilot Chat in agent mode reads workspace-scoped MCP config from `.vscode/mcp.json`. Run the install inside a git repo:

```bash
# Must be run inside a repo checkout — VS Code MCP config is workspace-local
moneybin mcp install --client vscode -y
```

- **Config file:** `<repo>/.vscode/mcp.json` (workspace-local; created in whichever repo you ran the command from).
- **Format:** JSON, under the `servers` key, with an explicit `"type": "stdio"` field per VS Code's schema.
- **Restart required:** Reload the VS Code window (Command Palette → "Developer: Reload Window") after install. New servers are not picked up live.
- **Server lifecycle:** One server process per workspace, loaded only when that workspace is open. Closing the workspace stops the server.
- **Confirmation UI:** Copilot Chat agent mode shows a tool-call confirmation card. It honors `readOnlyHint` for auto-approval defaults; `destructiveHint` rendering depends on the Copilot Chat version.

Outside a repo, `find_repo_root()` does not resolve and the command fails with a clear error. That is intentional: `.vscode/mcp.json` is meaningful only in a workspace.

### Gemini CLI

Install into Google's `gemini` command-line agent. It needs no restart.

```bash
moneybin mcp install --client gemini-cli -y
```

- **Config file:** `~/.gemini/settings.json`.
- **Format:** JSON, under the `mcpServers` key.
- **Restart required:** No — `gemini` reads settings on each invocation.
- **Server lifecycle:** Per-invocation. Every `gemini` command in any terminal spawns its own MoneyBin server. Multiple `gemini` sessions on the same profile coexist; see [Concurrency](#concurrency-which-clients-share-a-server) for when a call can fail.
- **Confirmation UI:** `gemini` prompts in the terminal before invoking tools by default. Tool annotations are not currently surfaced in the prompt text.

**`trust` is deliberately not set.** Gemini CLI supports a per-server `"trust"` boolean. In its own words, it "bypasses all tool call confirmations for this server (default: `false`)."

MoneyBin does not write it. Our surface includes write tools — import, categorize, delete, refresh — and those should ask before they act on your financial data. Add it by hand only if you accept that every MoneyBin tool call runs unprompted.

### Codex (CLI, IDE extension)

OpenAI's Codex surfaces share `~/.codex/config.toml`. A single install covers the CLI, the IDE extension, and the ChatGPT desktop app.

```bash
moneybin mcp install --client codex -y
```

- **Config file:** `~/.codex/config.toml`.
- **Format:** TOML, under `[mcp_servers.<name>]`. The merge is done through `tomlkit`, so existing comments, key ordering, and unrelated settings in `config.toml` survive.
- **Surfaces covered:**
    - **Codex CLI** — the `codex` command.
    - **Codex IDE extension** — VS Code and JetBrains.
- **Restart required:** Restart the IDE extension after install. The CLI re-reads `config.toml` on each invocation.
- **Server lifecycle:** Per-invocation for the CLI; per-app-instance for the IDE extension.
- **Confirmation UI:** The IDE extension renders an approval dialog for tool calls. Today it doesn't visibly distinguish `destructiveHint` from non-destructive read tools. Assume every approval is "yes, run this" without a softer "read-only" path.

The standalone Codex desktop app merged into the ChatGPT desktop app in July 2026; see [ChatGPT desktop app](#chatgpt-desktop-app).

As an alternative install path, OpenAI also documents `codex mcp add` for managing servers from the CLI. The block `moneybin mcp install --client codex` writes is equivalent.

### ChatGPT desktop app

The ChatGPT desktop app **hosts Codex**, so it takes an ordinary local stdio server: the same `~/.codex/config.toml` entry the Codex CLI uses.

```bash
moneybin mcp install --client chatgpt-desktop -y
```

- **Config file:** `~/.codex/config.toml` — **the same file as `--client codex`**. Installing for either one covers the ChatGPT desktop app, the Codex CLI, and the Codex IDE extension. There is no need to run both.
- **Format:** TOML, under `[mcp_servers.<name>]`, carrying `startup_timeout_sec` (see [Preview the snippet](#preview-the-snippet)).
- **Restart required:** Yes. In ChatGPT, the server appears under **Settings → MCP servers**; select **Restart** there to pick it up.
- **Server lifecycle:** One server per app instance. The shared config also means every `codex` shell invocation auto-loads MoneyBin; see [Concurrency](#concurrency-which-clients-share-a-server).

You can also add the server through that UI by hand: Add server → choose **STDIO** → paste the command.

**Why one config covers both.** The standalone Codex desktop app merged into this app in July 2026. Codex is now a mode beside Chat and Work. Per OpenAI's docs, "The ChatGPT desktop app, Codex CLI, and IDE extension support MCP servers and share MCP configuration for the same Codex host."

**ChatGPT on the web cannot see this.** "ChatGPT web doesn't read local Codex configuration files." It reaches MCP only through *remote* connectors over HTTPS, and MoneyBin's server is local.

> [!WARNING]
> **Do not** reach for `moneybin mcp serve --transport streamable-http --insecure` to bridge that gap. It has no authentication at all, so anyone who can reach the port can change your data. Over that listener, MoneyBin withholds amounts, descriptions, and dates. ChatGPT's cloud can't reach a port on your laptop anyway. See [Transport](#transport).

## Verifying the connection

For a local install, restart the client if needed and ask it to call one low-risk MoneyBin tool. For example: "Call MoneyBin's `system_status` tool with `sections=["overview"]`." Approve the call if the client asks. Either of these tools works:

- `system_status(sections=["overview"])` — data inventory and freshness snapshot. This overview-only call is low sensitivity and contains no PII.
- `accounts` — lists configured accounts.

Both return the standard MoneyBin envelope, and `"status": "ok"` means the call succeeded. On the family demo profile, `system_status(sections=["overview"])` returns every block the overview carries:

```json
{
  "status": "ok",
  "summary": {
    "total_count": 1,
    "returned_count": 1,
    "has_more": false,
    "sensitivity": "low",
    "display_currency": null
  },
  "data": {
    "kind": "sections",
    "sections": [
      {
        "kind": "overview",
        "overview": {
          "profile": {
            "name": "demo",
            "kind": "sample"
          },
          "accounts": {
            "count": 4,
            "withheld": 0
          },
          "transactions": {
            "count": 2886,
            "date_range": [
              "2023-01-01",
              "2025-12-31"
            ],
            "last_import_at": null
          },
          "matches": {
            "pending_review": 108
          },
          "account_links": {
            "pending_review": 0
          },
          "merchant_links": {
            "pending_review": 0
          },
          "security_links": {
            "pending_review": 0
          },
          "investment_matches": {
            "pending_review": 0
          },
          "account_names": {
            "pending_review": 4
          },
          "auto_rules": {
            "pending_review": 0
          },
          "rule_conflicts": {
            "pending_review": 0
          },
          "source_categories": {
            "pending_review": 0
          },
          "categorization": {
            "uncategorized": 413,
            "pending_review": 413
          },
          "reviews": {
            "pending_review": 525
          },
          "transforms": {
            "pending": false,
            "last_apply_at": "2026-12-24T23:31:25.137334Z",
            "missing_models": []
          },
          "schema_drift": null,
          "gsheet": {
            "total_connections": 0,
            "by_status": {},
            "needs_attention": []
          },
          "database_connections": {
            "writers": [],
            "readers": []
          },
          "build": {
            "version": "0.1.0",
            "revision": "e6c963697f9904aeef5d27eddf7a489e6ca81c1a"
          }
        }
      }
    ]
  },
  "actions": [
    "Use reviews for per-queue review counts",
    "Use reports(report_id='core:spending_trend') for a spending trend snapshot"
  ]
}
```

*Indented for reading; see [About these transcripts](#about-these-transcripts).*

`profile` names the profile this server is bound to, so compare it with the one you meant to connect. If it is the wrong one, see [Switching profiles](#switching-profiles). Its `kind` is one of these:

- `sample` — only data that `moneybin demo` or `moneybin synthetic` generated. Notes and settings you add to it do not change this.
- `personal` — no generated data, including a new, empty profile.
- `mixed` — both.
- `null` — another process was writing, so MoneyBin could not read the data to tell. Ask again when it finishes.

Check that the server actually started if the response is missing `sections`, has `degraded: true` unexpectedly, or surfaces a raw error. MoneyBin's stderr is forwarded into the client's process logs. Each client writes its own log, so consult that client's documentation for log paths.

### Check from the CLI

The CLI reaches the same inventory without a client in the loop. It reads the CLI's active profile, which can differ from the client's:

```console
$ uv run moneybin system status --output json
{"status": "ok", "summary": {"total_count": 2, "returned_count": 2, "has_more": false, "sensitivity": "medium", "display_currency": null}, "data": {"kind": "sections", "sections": [{"kind": "overview", "overview": {"profile": {"name": "demo", "kind": "sample"}, "accounts": {"count": 4, "withheld": 0}, "transactions": {"count": 2886, "date_range": ["2023-01-01", "2025-12-31"], "last_import_at": null}, "matches": {"pending_review": 108}, "account_links": {"pending_review": 0}, "merchant_links": {"pending_review": 0}, "security_links": {"pending_review": 0}, "investment_matches": {"pending_review": 0}, "account_names": {"pending_review": 4}, "auto_rules": {"pending_review": 0}, "rule_conflicts": {"pending_review": 0}, "source_categories": {"pending_review": 0}, "categorization": {"uncategorized": 413, "pending_review": 413}, "reviews": {"pending_review": 525}, "transforms": {"pending": false, "last_apply_at": "2026-12-24T23:31:25.137334Z", "missing_models": []}, "schema_drift": null, "gsheet": {"total_connections": 0, "by_status": {}, "needs_attention": []}, "database_connections": {"writers": [], "readers": []}, "build": {"version": "0.1.0", "revision": "e6c963697f9904aeef5d27eddf7a489e6ca81c1a"}}}, {"kind": "exports", "destinations": [{"name": "local:exports", "kind": "local", "ready": true, "write_capable": true, "reasons": []}]}]}, "actions": []}
```

That is the `data` and `summary` of `system_status(sections=["overview", "exports"])`: the overview section above, then the exports section. What to notice:

- **`sensitivity`** is `medium` here and `low` for the overview alone, because export destinations carry names you chose.
- **`actions`** is the only difference between the two surfaces. MCP fills it with tool calls, and the CLI leaves it empty.

The MCP tool's default call, with no `sections`, adds the `doctor` and `categorization` sections. On the CLI those are separate commands, `moneybin system doctor` and `moneybin transactions categorize stats`.

`moneybin accounts list --output json` is the CLI side of `accounts`. The [CLI reference](cli-reference.md) has the full command list.

### Inspect the server directly

To debug tool schemas or reproduce a client-side issue, inspect stdio without going through a client. Run `moneybin mcp serve` in the foreground and drive it with the MCP inspector or any JSON-RPC client.

## Switching profiles

Re-running `moneybin mcp install` with a different `--profile <name>` adds a **second** entry to the client config. It does not replace the previous one, so you have, for example, `MoneyBin` and `MoneyBin (alice)`.

The client sees both servers. Some clients let you toggle them; others always start both.

To switch which profile is "primary," remove the unwanted entry with the steps in [Uninstall and reset](#uninstall-and-reset). See the [profiles guide](profiles.md) for the durable model.

## Uninstall and reset

Remove MoneyBin from a client by editing its config file by hand. There is no `moneybin mcp uninstall` command today. <!-- cli-invocation-ok: names a command that deliberately does not exist -->

1. Run `moneybin mcp config path --client <name>` to print the resolved config path.
2. Open the file in an editor.
3. Delete the MoneyBin entry:
    - **Claude Desktop, Cursor, Windsurf, VS Code, Gemini CLI (JSON):** delete the `"MoneyBin"` (or `"MoneyBin (<profile>)"`) entry under `mcpServers` / `servers`.
    - **Codex:** delete the `[mcp_servers.MoneyBin]` table, or the table named for `MoneyBin (<profile>)`.
    - **Claude Code:** delete the per-profile file `~/.moneybin/profiles/<profile>/claude-code-mcp.json` outright. That file holds only MoneyBin's entry.
4. Restart the client, per its restart rule in [Per-client setup](#per-client-setup).

### Recover from a broken config file

If `mcp install` errored out with `Cannot parse existing config`, rebuild the file from a clean entry:

1. Rename the broken file to `<name>.bak`. Renaming preserves the original for forensics; the next step creates a fresh file alongside.
2. Run `moneybin mcp install --client <name>` to write the fresh file. To see the clean snippet first, run `moneybin mcp install --client <name> --print`.
3. Merge your prior unrelated entries back by hand from the `.bak` file.
4. Restart the client, per its restart rule in [Per-client setup](#per-client-setup).

## Troubleshooting

Find the symptom you see and read only that section.

### Server doesn't start

Check that MoneyBin can read the encryption key. `moneybin db info` shows `Key: available` when it can.

If it shows `missing`, unlock your OS keychain and run `moneybin db info` again. If it still says `missing`, the entry is gone: [supply your saved key](database-security.md#keychain-wiped-os-reinstall-profile-reset-new-machine). If there is no profile yet, create one with `moneybin profile create <name>`.

### Client doesn't see any tools

Restart the client after install; most clients read MCP config only at launch. If it is still empty:

1. Run `moneybin mcp config path --client <name>` to print the resolved config path.
2. Verify the file exists.
3. Verify it contains a `MoneyBin` or `MoneyBin (<profile>)` entry under `mcpServers` (or `servers` for VS Code, `[mcp_servers.<name>]` for Codex).

### Tools error with "no profile" or similar

Install an entry for the right profile, then remove the old one. The install snippet embeds whichever profile was active when you ran `mcp install`.

1. Re-run `mcp install` with `--profile <name>`. This adds a second entry (see [Switching profiles](#switching-profiles)).
2. Delete the old entry and restart the client, per [Uninstall and reset](#uninstall-and-reset).

### "Database is locked"

Run `moneybin db ps` to see who holds the file and `moneybin db kill` to clear stuck processes, or switch profiles. The server fails to start, or a tool call errors, because another process is holding a conflicting lock. It has held that lock on the same profile past the ~10 s retry window.

The holder is typically a long operation in progress:

- a `moneybin transform apply` or large `import` running in another terminal;
- a desktop client mid-import or mid-transform on the same profile;
- a long-running read (a slow `sql_query` or large `reports` call) holding the read lock, which only blocks writers, not other readers;
- a stuck process that never released the lock.

If a read fails with a lock error, only a long write is the cause. If a write fails, either a long write or a long read can be.

### "Cannot parse existing config" on install

Fix the syntax in your editor and re-run, or [recover from a `<name>.bak` copy](#recover-from-a-broken-config-file). The target file has invalid JSON or TOML.

### Slow first call after launch

Expect only the first call to pay this cost. Cold start imports the MCP runtime and loads settings. Subsequent calls in the same session reuse the connection.

### `make claude-mcp` reports "No active profile and --profile not supplied"

Activate a profile or name one, because no profile is active and none was named. Do one of these:

- Run `moneybin profile create <name>` if you have none.
- Run `moneybin profile switch <name>` to activate an existing one.
- Pass `PROFILE=<name>` to the make target.

Once a profile is active, the bare `make claude-mcp` resolves it on its own.

## Where data goes

Desktop installs use local stdio. Live pairing uses the enabled profile’s public HTTPS address.
MoneyBin has no ambient telemetry or background egress, but the **client** you connect to is usually cloud-hosted. Explicit connector calls are the exception to the local default.

**Treat anything you ask the agent as if you sent it directly to the model provider.**

Treat every answer as sent to that client's model provider, too. Read [What the AI Provider Sees](what-the-ai-sees.md) before you connect real data.

### The server side

`moneybin mcp serve` makes no outbound calls at startup, from local data tools, or in idle sessions. There is no telemetry, update check, license ping, or enrichment lookup.

Two kinds of explicit call do go out. Both are opt-in operations, not ambient server behavior:

- **`sync_*` calls** reach the opaque `moneybin-sync` API. Plaid connector calls flow through it.
- **`gsheet_*` calls** reach Google OAuth/Sheets through a direct OAuth/API connector.

**Other MoneyBin surfaces** follow the same split: Plaid through `moneybin-sync`, Google Sheets through its direct connector. See [`docs/reference/server-api-contract.md`](../reference/server-api-contract.md).

### The MCP client

The MCP client (Claude Desktop, Cursor, Codex, …) sends your prompt and the tool-result payloads MoneyBin returns to its own hosted LLM provider. The client's privacy policy governs that.

When you ask "what did I spend on groceries?", the agent receives row-level transaction data from MoneyBin. It forwards that data upstream as ordinary tool-result context.

### Masking and consent

Account and routing number fields are masked. Statement text and `raw.pdf_*` rows need your consent. A client on your computer gets amounts, balances, descriptions, and dates with no consent step.

- **Masking.** Critical fields, the tier that covers account and routing numbers, are masked now. Only account and routing numbers are masked.
- **Consent.** Statement text and `raw.pdf_*` rows need consent. No other sensitive response is gated on consent.

**Sensitivity tiers** label how sensitive a response is, and each response reports its tier in `sensitivity`. They are `low` / `medium` / `high` / `critical` per [`mcp-server.md`](mcp-server.md).

Static tools derive classification from typed payloads; projection-varying tools classify dynamically under a declared maximum.

### Local models

**Local-LLM clients** are not supported. No first-class MCP-compatible local-LLM agent is shipping today: Ollama doesn't expose MCP, and LM Studio's support is experimental. Neither appears in the `--client` list, so run a hosted client or drive the CLI directly.

When one becomes stable, MoneyBin will connect to it the same way it connects to Claude Desktop. The server side doesn't care which LLM is on the other end of the stdio pipe.

## Bounded tool surface

MoneyBin exposes one **50-tool standard registry**. Generic clients receive all 50 tools. Reports are catalog entries behind `reports`, not additional tool slots.

A capable host may defer schemas from that same registry to reduce prompt cost, without reconnect, packs, or profiles. Deferring means loading a tool's definition only when it is needed. Tool names, approvals, allowlists, annotations, and audit identity do not change. No host has been measured deferring them.

The current registry advertises zero output schemas, the machine-readable descriptions of what a tool returns. A future schema or tool must pass the admission record in [`mcp-tool-surface-scaling.md`](../specs/mcp-tool-surface-scaling.md).

## Concurrency: which clients share a server

**Multiple MoneyBin processes (MCP servers and CLI commands) can run against the same profile at once.** Each profile's data is in a single-writer DuckDB file. Each process opens **short-lived, per-operation connections** rather than holding the file open for its whole lifetime.

- **Reads** attach in shared mode and coexist with other reads.
- **Writes** take the exclusive lock one at a time, retrying briefly (up to 10 s) on contention.
- **Read and write opens that cross each other** retry on the same backoff in both directions.

A call fails only when the operation holding the conflicting lock exceeds the retry window. Only that one call fails, not the whole session. What can hold the lock that long:

- **A long write** (large import or transform) can fail a read or a write.
- **A long-running read** (a slow `sql_query` or large `reports` call) can fail a write, never another read.

How many servers run depends on the client:

| Pattern | Clients | Server processes |
|---|---|---|
| App-shared connection | Claude Desktop, ChatGPT desktop app, Codex IDE extension, Cursor, Windsurf | One per app instance, spawned at launch and reused across all chats. |
| Workspace-shared connection | VS Code | One per workspace, loaded only when that workspace is open. |
| Per-invocation | Claude Code (via `make claude-mcp`), Codex CLI, Gemini CLI | One per CLI invocation. Each new shell session spawns a fresh server. |

Per-invocation servers coexist on the same profile. They contend only when operations need conflicting locks: concurrent writes, or a write racing a long-running read.

Different *profiles* never collide, because each has its own DB and lock. `MoneyBin (alice)` and `MoneyBin (bob)` can coexist in the same client without issue. Write contention only ever arises between concurrent sessions on the **same** profile.

### Avoid lock contention

- **One app-based client per profile is still simplest.** Two app instances on the same profile both run fine, but their writes serialize.
- **Writes wait during a long operation.** A write can wait, then fail with a lock-timeout error. That happens when another app instance on the same profile is mid-import or mid-transform.
- **CLI writes contend with a client's writes.** Examples are `moneybin import` and `moneybin transform apply`. When both write to the same profile, one of them can wait or time out.
- **CLI reads rarely contend with writes.** Examples are `moneybin transactions` and `moneybin reports`. If a read fails with a lock error, a long write in progress is the cause.

**CLI clients (codex, gemini-cli) auto-load on every invocation.** Once installed, every `codex` or `gemini` command in any terminal will try to spawn the MoneyBin server. For occasional use, prefer `mcp install --print` and paste the snippet manually only when you want it. Claude Code is the deliberate exception: `make claude-mcp` makes it explicit per-session.

## Approve tool calls and answer prompts

Read MoneyBin's tool descriptions before approving a call; they name the mutation surface explicitly. Where the client doesn't render a distinct destructive-tool confirmation, treat every tool-call approval as "yes, run this."

Every MoneyBin tool emits the four MCP protocol annotations (`readOnlyHint`, `destructiveHint`, `idempotentHint`, `openWorldHint`). What each client actually renders varies:

| Client | `readOnlyHint` | `destructiveHint` |
|---|---|---|
| Claude Desktop | Honored (affects auto-approve) | Confirmation prompt is more explicit on destructive tools |
| Claude Code | Honored | Honored |
| Cursor | Honored | Not currently distinguished in UI |
| Windsurf | Honored | Not currently distinguished in UI |
| VS Code Copilot Chat | Honored | Version-dependent |
| Gemini CLI | Not surfaced in prompt | Not surfaced in prompt |
| Codex (CLI / IDE) | Approval dialog uniform | Approval dialog uniform |
| ChatGPT desktop app | Approval dialog uniform (Codex host) | Approval dialog uniform (Codex host) |

### Confirmation and choice prompts

MoneyBin asks you to confirm an operation or choose an option. Answer the native form, the one your client displays. This is separate from tool-call approval, which lets the client start a tool.

- **A declined, cancelled, expired or invalid answer** stops the operation.
- **A failed prompt** never produces a fallback token.
- **A refused `confirmation_token`**, the value that confirms an operation without a form, remains unconsumed. If MoneyBin refuses one you supplied, retry without it.

Only operations that allow confirmation by token return one. For a prompt-only operation, follow the terminal instructions in the refusal.

On MCP 2026-07-28, the client [repeats the call with your answer](https://gofastmcp.com/docs/servers/elicitation). Let the client handle that retry. Each prompt works once for the same operation and profile. If the preview or destination changed, review it again in a fresh call.

#### Choose redaction for an export

MoneyBin asks you to choose `redacted` or `unredacted` when an export omits `redaction_mode`. An explicit `redaction_mode` covers one export. When forms are unavailable, choose `redacted` or `unredacted` explicitly for an export.

#### Approve disclosure for a PDF import

MoneyBin asks for disclosure approval before the AI app sees PDF content, unless remembered consent already covers it. Approving disclosure lets the AI app see the requested material. Current remembered consent covers PDF disclosure to the identified AI app. Sign reversal needs separate approval.

On a direct MCP 2026-07-28 connection, submit PDFs individually. If `import_files` needs disclosure approval, start with `import_preview` for that PDF, then use `import_confirm`. Never repeat a whole batch to answer a prompt for one file.

#### Confirm signs for Google Sheets

For Google Sheets sign confirmation, use the suggested terminal command. MoneyBin cannot safely repeat the connection flow to collect an answer.

### Tested prompt routes

Prompts are confirmed to display in Claude Code 2.1.352 and Codex CLI 0.179.0. Other clients and routes remain unverified. A route is the connection between the client and MoneyBin; `mcp install` sets up direct stdio.

| Client | Route | Negotiated MCP version | Request and display evidence |
|---|---|---|---|
| Claude Code 2.1.352 | Direct stdio and in-process FastMCP proxy | 2026-07-28 | Displayed a confirmation toggle and a redaction selector. Repeated each call with the answer. |
| Codex CLI 0.179.0 | Direct stdio and in-process FastMCP proxy | 2026-07-28 | Displayed True/False and redacted/unredacted selectors. Repeated each call with the answer. |
| Claude Code 2.1.352 | Test-only stdio bridge | 2025-11-25 | Displayed a confirmation toggle and a single-choice control during the original calls. |
| Codex CLI 0.179.0 | Test-only stdio bridge | 2025-06-18 | Displayed True/False and redacted/unredacted selectors during the original calls. |

Each accepted prompt authorized one simulated operation. Both clients advertised forms on direct stdio but displayed none before the change. Separate Codex app-server checks confirmed receipt of both requests on all three routes.

How the checks ran:

- They used a local synthetic model and test harness with FastMCP 4.1.6 and MCP Python SDK 2.3.0.
- The harness called the registered `import_confirm` and `export_run` tools with simulated storage and publication.
- The test bridge returned “method not found” for `server/discover` and relayed `initialize`. MoneyBin does not ship this bridge.

## Transport

Today MoneyBin's MCP server speaks **stdio only** for the install paths above. The client launches MoneyBin as a child process and communicates over stdin/stdout. There is one server process per client session, and the server's lifetime is bound to the client's.

### Network transports

Keep the local `moneybin mcp serve` client and data on one host.
Its FastMCP network transports (`sse`, `streamable-http`) have **no HTTP authentication**.

> [!WARNING]
> The `--insecure` listener lets anyone who can reach the port change your data. MoneyBin answers it with Low-sensitivity data only. Never expose the `--insecure` listener to an untrusted network.

`moneybin mcp serve` therefore refuses to start any non-stdio transport unless you pass `--insecure`. Even then it is only a localhost-only escape hatch, for example for ChatGPT Desktop builds that accept no stdio connector. It prints a loud startup warning.

[Live pairing](#pair-an-assistant-with-an-enabled-remote-profile) requires the separate authenticated remote service.
Never use `--insecure` for it.

### Headless and daemon use

MoneyBin works on a headless box when the client runs there too, but not as a daemon that remote clients connect to. The client process needs to be on the same host so it can fork-and-pipe `moneybin mcp serve`.

What works today on a headless box:

- **Headless MCP clients on the same host.** Codex CLI, Gemini CLI, and Claude Code (via `make claude-mcp`) run without a GUI. In tmux on a NAS / homelab box, they spawn MoneyBin per invocation against the local DuckDB profile.
- **Desktop client on a workstation, data on the same workstation.** Standard install path; no networking involved.

"MoneyBin as a long-running daemon with remote clients connecting in" isn't a supported deployment shape yet. You cannot run `moneybin mcp serve` as a systemd unit or Docker container and connect a Claude Desktop on a separate laptop. The `--insecure` HTTP transport is unauthenticated and localhost-only.

## Next steps

- [MCP server guide](mcp-server.md): the tools your client now has, and the stability of tool names, parameter shapes, and envelope fields.
- [What the AI Provider Sees](what-the-ai-sees.md): what reaches the model provider when you ask a question.
- [`docs/licensing.md`](../licensing.md): what the AGPL license on MoneyBin means for your deployment.

## About these transcripts

**The install preview.** Three lines are trimmed from the [`--print` block](#preview-the-snippet):

- The `args` pair `"--directory"` and the absolute path of the checkout `uv` runs from.
- The `"MONEYBIN_HOME"` entry inside `env`. It holds the absolute path of the MoneyBin home directory that was set when install ran.

The `env` block appears only when `MONEYBIN_HOME` is set, or when the server would otherwise open a different home.

A one-line note `mcp install` writes to stderr is trimmed as well. It appears when install runs inside a linked git worktree and names the main checkout the config was anchored at. It carries no status symbol, because anchoring the config is information, not an outcome.

**The `system_status` envelope.** It was captured through an in-process FastMCP client with no host in the loop. The tool returns the envelope as one line of serialized JSON; `json.dumps(indent=2)` did the indenting. The `profile` block was added later, from a new run on the demo profile.
