<!-- Last reviewed: 2026-12-26 -->
# MCP Server

MoneyBin exposes one **50-tool standard registry** to every generic MCP client. This page covers connecting a client, the prompts, the export tools, data handling, and the limits of the contract.

## The registry

- **Size.** The tools span 13 user-facing domain groups across 17 literal tool-name prefixes. A prefix is the part of a tool name before the first underscore.
- **Deferral.** A capable host may defer schemas from that same registry to reduce prompt cost. Tool names, approvals, allowlists, annotations, and audit identity do not change.
- **Reports.** Reports are registered catalog entries behind the single `reports` tool, not extra tool slots.

Each part of the contract has its own page:

| To find | Read |
|---|---|
| Every tool and its current input properties (the canonical contract) | [`moneybin-mcp.md`](../specs/moneybin-mcp.md) |
| Each tool's client-visible definition: description, parameters, annotations, and declared sensitivity, generated from the code | [MCP tool reference](../reference/mcp-tools.md) |
| The registry budget, admission record, byte evidence, and promotion gates | [`mcp-tool-surface-scaling.md`](../specs/mcp-tool-surface-scaling.md) |
| Client installation and local-data handling | [`mcp-clients.md`](mcp-clients.md) |

## Connect and orient

Install a client entry with `moneybin mcp install --client <name>`. Pass `--print` to see the exact bytes without writing any file:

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

Every option the command takes is in the [`moneybin mcp` reference](../reference/cli/mcp.md#moneybin-mcp-install). [`mcp-clients.md`](mcp-clients.md) lists the supported clients, config paths, and restart requirements.

If no profile exists, the first tool call does one of two things, depending on the client's elicitation support:

- elicits a profile name;
- returns the CLI profile-creation instruction.

### Make the first calls

After the client starts `moneybin mcp serve`, ask it to work in this order:

1. Call `system_status` first.
2. Call `reports` without a `report_id` to inspect the analytical catalog.
3. Call `reports(report_id=..., parameters=...)` for a selected report.

For SQL, use these:

- **Curated surface.** `sql_schema` and the `moneybin://schema` resource explain the curated read-only SQL surface.
- **Every queryable relation.** `sql_schema(table='raw.*')` lists the queryable relations one schema at a time, curated or not.
- **Queries.** `sql_query` is the operator escape hatch.

### Disconnect a client

Remove the MoneyBin entry from the client's config file by hand. There is no `mcp uninstall` command. [Uninstall and reset](mcp-clients.md#uninstall-and-reset) lists the file and the key per client.

## Prompts

Alongside the tools, the server registers seven prompts: conversation starters a client can offer as a menu entry. Client support varies. List the live catalog of your installed version:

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

Two tools handle exports: `export_run` publishes data, and `exports_set` configures where it goes. They are the only export-specific tools in the 50-tool standard registry, which sits at the 50-tool hard limit exactly.

To inspect destination readiness, call `system_status(sections=["exports"])`; there is no third export tool.

### Publish with `export_run`

`export_run` publishes the closed 13-table canonical bundle or one registered report to a named local or Google Sheets destination.

Supply `redaction_mode="redacted"` or `redaction_mode="unredacted"` on every run. An explicit `redaction_mode` does not prompt. If the value is omitted, the result depends on the client:

- **Clients with elicitation** ask.
- **Other clients** receive a structured `mutation_redaction_choice_required` refusal.

### Configure a destination with `exports_set`

`exports_set` asserts one named local or Sheets destination's target state. It creates, updates, or removes MoneyBin configuration.

Removal does not delete existing files, workbooks, or tabs. It requires a payload-bound confirmation token when elicitation is unavailable.

### Google Sheets destinations

Sheets destinations are output-only and cannot be the same workbook as an inbound `gsheet` connection. MoneyBin protects the workbook in three ways:

- It stages and validates its managed tabs before promotion.
- It preserves the latest good visible tabs on failure.
- It never touches user-owned tabs.

## Data handling

The server runs locally, while a cloud-hosted MCP client can send prompts and tool results to its model provider. Account and routing numbers are masked. What else a client receives depends on how it connects:

- **A client on your computer** gets everything else it asks for with no consent step, including amounts, balances, descriptions, and dates. PDF content is the exception: it needs consent.
- **A client that connects over a network** gets no amounts, balances, dates, merchants or descriptions without your consent.

Treat every answer to a local client as shared with that client's model provider.

Read [What the AI Provider Sees](what-the-ai-sees.md) before connecting real data. It is the detailed, code-verified account of provider exposure, masking, local records, connector egress, and local-model use.

## Contract status

The registry is at its 50-tool limit and passes its deterministic contract check. Three limits apply:

- **No output schemas.** The registry advertises zero. Every tool returns the documented envelope, and clients that can validate structured output have nothing to validate against. Read the payload shapes from the [MCP tool reference](../reference/mcp-tools.md).
- **Host-native schema deferral is unobserved.** No host has been measured deferring MoneyBin's schemas, and no context-budget measurement exists. Generic clients receive all 50 tool schemas at connect.
- **Growth gate:** until both measurements exist, no tool, report slot, profile, pack, or reconnect mode is added without the admission record in the scaling spec.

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
