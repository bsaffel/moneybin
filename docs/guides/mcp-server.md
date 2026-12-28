<!-- Last reviewed: 2026-12-26 -->
# MCP Server

MoneyBin's Model Context Protocol (MCP) server gives an AI client, such as Claude Desktop, 50 tools over your MoneyBin data. This page covers connecting a client, the first calls to make, the prompts, the export tools, and what data a client receives.

## Connect and orient

Connect a client with one install command, a restart if the client needs one, and a check.

> [!WARNING]
> A client on your computer gets amounts, balances, descriptions, and dates with no consent step. A cloud-hosted client can send them to its model provider. Read [What the AI Provider Sees](what-the-ai-sees.md) before connecting real data.

You need these first:

- **MoneyBin installed.** [Getting started](getting-started.md#1-install-from-source) covers it. From a source checkout, run each command as `uv run moneybin …` inside the checkout. With [Homebrew](installing-with-homebrew.md), leave out `uv run`.
- **A profile.** A [profile](profiles.md) is one isolated, encrypted MoneyBin database. Run `moneybin profile create <name>` if you have none.
- **An unlocked database.** If a passphrase-mode database is locked, run `moneybin db unlock`.

Then connect the client:

1. Install a client entry with `moneybin mcp install --client <name>`. The values for `<name>` are under [Supported clients](mcp-clients.md#supported-clients). For Claude Desktop:

   ```bash
   uv run moneybin mcp install --client claude-desktop
   ```

2. Restart the client if [its section](mcp-clients.md#per-client-setup) says to. The client launches `moneybin mcp serve` on its own.
3. [Verify the connection](mcp-clients.md#verifying-the-connection).

Every option the command takes is in the [`moneybin mcp` reference](../reference/cli/mcp.md#moneybin-mcp-install). [`mcp-clients.md`](mcp-clients.md) lists the supported clients, config paths, and restart requirements.

### Preview the client entry

Pass `--print` to see the exact bytes without writing any file:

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

*Three lines and one stderr note trimmed; see [About these transcripts](#about-these-transcripts).*

### Make the first calls

You type requests in the client, and the client calls the tools. After the client starts `moneybin mcp serve`, ask it to work in this order:

1. Call `system_status` first. For example: *"Check the MoneyBin system status."*
2. Call `reports` without a `report_id` to inspect the analytical catalog. For example: *"List the MoneyBin reports."*
3. Call `reports(report_id=..., parameters=...)` for a selected report. For example: *"Run the spending trend report."*

For SQL, use these:

- **Curated surface.** `sql_schema` and the `moneybin://schema` resource explain the curated read-only SQL surface.
- **Every queryable relation.** `sql_schema(table='raw.*')` lists the queryable relations one schema at a time, curated or not.
- **Queries.** `sql_query` is the operator escape hatch.

If no profile exists, the first tool call does one of two things. Which one depends on the client's elicitation support, meaning whether MoneyBin can ask you a question while the call is still running:

- elicits a profile name;
- returns the CLI profile-creation instruction.

### Disconnect a client

Remove the MoneyBin entry from the client's config file by hand. There is no `mcp uninstall` command. [Uninstall and reset](mcp-clients.md#uninstall-and-reset) lists the file and the key per client.

## What the 50 tools cover

MoneyBin exposes one **50-tool standard registry** to every generic MCP client. The registry is the full set of tools the server offers.

- **Size.** The tools span 13 user-facing domain groups across 17 literal tool-name prefixes. A prefix is the part of a tool name before the first underscore.
- **Reports.** Reports are registered catalog entries behind the single `reports` tool, not extra tool slots.
- **Deferral.** A capable host may defer schemas from that same registry to reduce prompt cost. Tool names, approvals, allowlists, annotations, and audit identity do not change.

Each part of the contract has its own page:

| To find | Read |
|---|---|
| Every tool and its current input properties (the canonical contract) | [`moneybin-mcp.md`](../specs/moneybin-mcp.md) |
| Each tool's client-visible definition: description, parameters, annotations, and declared sensitivity, generated from the code | [MCP tool reference](../reference/mcp-tools.md) |
| The registry budget, admission record, byte evidence, and promotion gates | [`mcp-tool-surface-scaling.md`](../specs/mcp-tool-surface-scaling.md) |
| Client installation and local-data handling | [`mcp-clients.md`](mcp-clients.md) |

## Prompts

Prompts are conversation starters a client can offer as a menu entry, such as a monthly review. Alongside the tools, the server registers seven. Client support varies. List the live catalog of your installed version:

```console
$ uv run moneybin mcp list-prompts
7 registered prompts:
  categorization_organize  Organize uncategorized transactions into categories.
  curate_recent_transactions  Walk the user through curating recently-imported transactions.
  monthly_review  Monthly financial review — spending, budget status, and trends.
  onboarding  First-time setup — import data and establish baseline.
  review_auto_rules  Review persisted categorization rules and apply confirmed state changes.
  review_curation_history  Summarize the last 7 days of curation activity from the audit log.
  sync_review  Review sync health and suggest the next action.
```

The seven indented rows are the prompts, under a header that counts them.

Each prompt returns text, not data. It describes a workflow over the tools above and grants no capability of its own. It therefore takes no tool slot and changes no approval. All seven are defined in [`src/moneybin/mcp/prompts.py`](../../src/moneybin/mcp/prompts.py).

## Export data

Publish data with `export_run`. The built-in local destination, `local:exports`, needs no setup; configure any other with `exports_set`. The two are the only export-specific tools in the 50-tool standard registry, which sits at the 50-tool hard limit exactly.

To inspect destination readiness, call `system_status(sections=["exports"])`; there is no third export tool.

### Configure a destination with `exports_set`

`exports_set` creates, updates, or removes the MoneyBin configuration for one named local or Sheets destination. Each call asserts that destination's target state.

Removal does not delete existing files, workbooks, or tabs. It requires a payload-bound confirmation token when elicitation is unavailable. MoneyBin returns that token for the exact removal requested, and the client repeats the call with it to confirm.

### Publish with `export_run`

`export_run` publishes the closed 13-table canonical bundle or one registered report to a named local or Google Sheets destination. The [export spec](../specs/export.md#r1--two-export-subjects) lists the 13 tables, which include accounts, transactions, and balances.

Supply `redaction_mode="redacted"` or `redaction_mode="unredacted"` on every run. [Export files](what-the-ai-sees.md#export-files) states what each choice masks. An explicit `redaction_mode` does not prompt. If the value is omitted, the result depends on the client:

- **Clients with elicitation** ask.
- **Other clients** receive a structured `mutation_redaction_choice_required` refusal.

### Google Sheets limits and safeguards

Sheets destinations are output-only and cannot be the same workbook as an inbound `gsheet` connection. MoneyBin protects the workbook in three ways:

- It stages and validates its managed tabs before promotion.
- It preserves the latest good visible tabs on failure.
- It never touches user-owned tabs.

## Data handling

The server runs locally, while a cloud-hosted MCP client can send prompts and tool results to its model provider. Account and routing numbers are masked. What else a client receives depends on its [transport](mcp-clients.md#transport), the way it connects:

- **A client on your computer** gets everything else it asks for with no consent step. That includes amounts, balances, descriptions, and dates. Statement text and `raw.pdf_*` rows are the exception: they need consent.
- **A client that connects over a network** gets no amounts, balances, dates, merchants or descriptions without your consent.

Treat every answer to a local client as shared with that client's model provider. [Consent](what-the-ai-sees.md#consent-gates-some-pdf-content-and-network-apps-only) explains what a grant covers and how to revoke one.

Read [What the AI Provider Sees](what-the-ai-sees.md) before connecting real data. It is the detailed, code-verified account of provider exposure, masking, local records, connector egress, and local-model use.

## Limits of the tool contract

Generic clients receive all 50 tool schemas at connect. The registry is at its 50-tool limit and passes its deterministic contract check. Three limits apply:

- **No output schemas.** The registry advertises zero. Every tool returns the documented envelope, and clients that can validate structured output have nothing to validate against. Read the payload shapes from the [MCP tool reference](../reference/mcp-tools.md).
- **Host-native schema deferral is unobserved.** No host has been measured deferring MoneyBin's schemas, and no context-budget measurement exists.
- **Growth gate (deferral and context budget):** until both measurements exist, no tool, report slot, profile, pack, or reconnect mode is added without the admission record. The [scaling spec](../specs/mcp-tool-surface-scaling.md#tool-admission-record) defines that record.

## Next steps

- [MCP clients guide](mcp-clients.md): install MoneyBin in a specific client.
- [What the AI Provider Sees](what-the-ai-sees.md): check what reaches the model provider before connecting real data.
- [MCP tool reference](../reference/mcp-tools.md): look up a tool's parameters and sensitivity.

## About these transcripts

**`mcp install --print`.** Three lines are trimmed from the block:

- the two `args` entries `"--directory"` and the absolute path of the checkout `uv` runs from;
- the `"MONEYBIN_HOME"` entry inside `env`, which carries the absolute path of the MoneyBin home directory that was set when install ran.

The `env` block appears only when `MONEYBIN_HOME` is set, or when the server would otherwise open a different home. [Preview the snippet](mcp-clients.md#preview-the-snippet) gives the rule.

A one-line note `mcp install` writes to stderr is trimmed as well. It appears when install runs inside a linked worktree and names the main checkout the config was anchored at. It carries no status symbol because it reports information rather than an outcome.

**`mcp list-prompts`.** Nothing is trimmed from that block. The registry-build log record the command used to emit ahead of the list no longer reaches the console.
