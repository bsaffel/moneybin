<!-- Last reviewed: 2026-12-26 -->
# Setting up MoneyBin in Claude Desktop

Connect Claude Desktop to MoneyBin and ask it questions about your money in plain language. There are two ways to connect:

- **From source, today.** Install MoneyBin, then follow the three steps below.
- **One-click bundle.** The [bundle](#one-click-install) needs no terminal. It arrives with MoneyBin's first release, which is not published yet.

This guide covers the Claude Desktop happy path only. The [MCP clients guide](mcp-clients.md) covers every other client (Claude Code, Cursor, Codex, VS Code, Gemini CLI, the ChatGPT desktop app). It also has the per-client config details and troubleshooting.

## Before you begin

- **MoneyBin installed**, with at least one profile holding some data. If you have not installed it yet, follow the [source-install instructions](../../README.md#try-it). [Homebrew](installing-with-homebrew.md) becomes available with the first release.
- **Data in that profile.** The [data import guide](data-import.md) covers adding your own. The demo below needs none.
- **A terminal in your MoneyBin checkout.** Run every command on this page there, with `uv run` in front of `moneybin`.
- **Claude Desktop**, Anthropic's macOS or Windows app. MoneyBin itself supports macOS and Linux; Windows is untested.

To try it with no real data, run `uv run moneybin demo`. It builds a populated, categorized `demo` profile you can point Claude at immediately. It also makes `demo` the active [profile](profiles.md), the separate database that commands use by default.

Claude Desktop forwards the tool results it receives to Anthropic's model. Before you connect real data, read [Where your data goes](#where-your-data-goes).

## The flow

With MoneyBin installed, one command writes the server entry into Claude Desktop's config. Then restart the app and ask a question. Only the restart is manual work; the install command edits one JSON file.

```mermaid
flowchart LR
    A["moneybin mcp install<br/>--client claude-desktop"] --> B["Restart<br/>Claude Desktop"]
    B --> C["Ask a question<br/>in plain language"]
    C --> D["Claude calls MoneyBin<br/>over local stdio"]
```

## Step 1 — Wire MoneyBin into Claude Desktop

Add MoneyBin to Claude Desktop's config with one command. MCP is the protocol Claude Desktop uses to call MoneyBin's tools.

The entry embeds whichever profile is active when you run the command. To install a specific one, add `--profile <name>`.

Preview the entry first, and check the profile name in it. `--print` shows the entry without writing it:

```console
$ uv run moneybin mcp install --client claude-desktop --print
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

*Three lines, including the one inside `env`, and one stderr note trimmed; see [About this transcript](#about-this-transcript).*

To write the entry into the config file, drop `--print` and add `-y`. From a source checkout, put `uv run` in front:

```bash
moneybin mcp install --client claude-desktop -y
```

- **Where it writes.** On macOS, the config file is `~/Library/Application Support/Claude/claude_desktop_config.json`. The command uses that path on every platform. Any other MCP servers already configured are preserved.
- **What it starts.** Nothing. Claude Desktop launches MoneyBin on its own when it needs the tools.

Every option this command takes is in the [`moneybin mcp` reference](../reference/cli/mcp.md#moneybin-mcp-install).

## Step 2 — Restart Claude Desktop

Quit Claude Desktop **fully** (menu bar → Quit, not just closing the window) and reopen it. The app reads its MCP config only at launch, so a running instance will not see MoneyBin until it restarts.

## Step 3 — Ask your first question

Start a new chat and ask in plain language:

- *"What's my net worth right now?"*
- *"What did I spend on groceries last month?"*
- *"Find my recurring subscriptions and their annual cost."*
- *"Show me the SQL behind that number."*

Claude calls MoneyBin's tools locally over stdio (standard input and output, with nothing to set up) and answers from your own data.

**Approvals.** Tools that change data (categorization commits, rule deletes, refresh runs) are marked destructive. They prompt for a more explicit confirmation than read-only queries. Read them before approving.

**Start-up time.** The first call after launch pays MoneyBin's start-up cost. Six consecutive `moneybin system status` runs on the machine that wrote this guide took 1.3–1.8 s each. All of them had the `uv` environment already built. The first launch after an install also builds that environment, which takes longer.

**Cowork.** Claude's *remote* Cowork sessions can't see MoneyBin. They run in Anthropic's cloud and cannot reach a server on your machine. A local session sees MoneyBin normally; a remote one behaves as though it is not installed. Ask in a local chat.

## Verifying and troubleshooting

To confirm the connection, ask Claude to run `system_status` (a low-sensitivity data inventory) or check the tool list. Claude Desktop shows MoneyBin's tools once the server starts cleanly.

If tools never appear, check the two most common causes:

- **The app was not restarted.** Repeat [step 2](#step-2--restart-claude-desktop).
- **The database is locked.** Its key is not in your keychain. Run `moneybin db unlock`, enter the passphrase, then restart Claude Desktop. This works on a passphrase-mode database only; [Lifecycle commands](database-security.md#lifecycle-commands) covers the default mode.

The [MCP clients guide](mcp-clients.md#verifying-the-connection) has the full smoke test and troubleshooting table. Its [Claude Desktop section](mcp-clients.md#claude-desktop) covers the Cowork caveat and the managed-device admin flags that can disable local MCP.

## Disconnect MoneyBin

To undo step 1, delete the MoneyBin entry from Claude Desktop's config file by hand, then restart the app. [Uninstall and reset](mcp-clients.md#uninstall-and-reset) has the steps.

## One-click install

The one-click bundle is not published yet; until it is, use the `mcp install` command in [step 1](#step-1--wire-moneybin-into-claude-desktop). Each release will attach a `moneybin-<version>.mcpb` file to its [GitHub Releases page](https://github.com/bsaffel/moneybin/releases).

The bundle needs a Mac with Apple silicon and an internet connection for the first launch. You do not need Python, `uv` or a copy of the repository.

1. Download the `.mcpb` file and double-click it. If nothing opens, use Settings → Extensions → Advanced settings → Install Extension in Claude Desktop.
2. Review what Claude Desktop shows you, keep or change the profile name (`personal` unless you edit it), then install.
3. Start a new chat and ask *"What's my MoneyBin status?"*

Which profile the bundle uses depends on what you already have:

- **If you have no profile yet**, MoneyBin creates one with the profile name you chose during install and an encrypted database under `~/.moneybin`.
- **If you already have an active profile**, the bundle opens that one and ignores the name you chose during install.

The bundle does not add the `moneybin` command to your terminal. Any advice to run a `moneybin` command needs a [Homebrew](installing-with-homebrew.md) or source install.

### What the bundle downloads

The first launch downloads Python, if a suitable one is missing, and MoneyBin's dependencies from PyPI. Each dependency must match a hash recorded in the bundle. MoneyBin itself is inside the file.

### Upgrade the bundle

The bundle never upgrades itself. To upgrade, install the `.mcpb` file from a newer release.

A newer version may migrate your database when it opens it, and an older version may then refuse to open it. If you also use the `moneybin` command, keep both on the same version.

### Remove the bundle

Remove MoneyBin under Settings → Extensions. Your profiles and database stay in `~/.moneybin`.

### If the bundle's tools do not appear

- **The first launch was offline or slow.** Reconnect to the internet, then turn the extension off and on under Settings → Extensions. Finished downloads are kept.
- **You have an Intel Mac.** The bundle does not support it, because a required encryption library no longer ships for Intel Macs.
- **Your organization manages Claude Desktop.** An administrator can block extensions; see [managed devices](mcp-clients.md#claude-desktop).

The extension's log is in `~/Library/Logs/Claude/`.

## Where your data goes

Claude Desktop forwards the tool results it receives to Anthropic's model as ordinary context.

- **No consent step for local AI apps.** A client on your computer gets amounts, balances, descriptions, and dates with no consent step. Treat every answer as sent to that client's model provider.
- **What is protected.** Only account and routing numbers are masked. Statement text and `raw.pdf_*` rows need consent. [Privacy posture](data-import.md#privacy-posture) explains how PDF consent works.
- **What MoneyBin sends itself.** MoneyBin has no telemetry or ambient egress. Explicit `sync_*` (bank sync) and `gsheet_*` (Google Sheets) connector calls do reach their configured services.

Read [What the AI Provider Sees](what-the-ai-sees.md) before you connect real data. The [MCP clients guide](mcp-clients.md#where-data-goes) and the [threat model](threat-model.md) spell out the boundary.

## Next steps

- [Data import guide](data-import.md): bring in more of your history.
- [MCP server guide](mcp-server.md): the full tool catalog and response envelope.
- [MCP clients guide](mcp-clients.md): every other client MoneyBin supports.

## About this transcript

Three lines are trimmed from the `--print` block in step 1:

- the `args` pair `"--directory"` and the absolute path of the checkout `uv` runs from;
- the `"MONEYBIN_HOME"` entry inside `env`, which holds the absolute path of the MoneyBin home directory that was set when install ran.

The `env` block appears only when `MONEYBIN_HOME` is set, or when the server would otherwise open a different home. [Preview the snippet](mcp-clients.md#preview-the-snippet) gives the rule.

A one-line note `mcp install` writes to stderr is trimmed as well. It appears when install runs inside a linked git worktree and names the main checkout the config was anchored at. It carries no status symbol, because anchoring the config is information, not an outcome.
