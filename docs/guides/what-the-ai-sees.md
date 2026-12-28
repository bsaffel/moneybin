<!-- Last reviewed: 2026-12-26 -->
# What the AI Provider Sees

When you drive MoneyBin with an AI agent, **anything the agent reads to answer you, the model provider receives**. The exception is any field MoneyBin knows holds an account or routing number, masked before it ever leaves MoneyBin. A number inside a note, a description, or a file preview [is not caught](#what-the-masking-does-not-catch).

That provider is Anthropic, OpenAI, Google, or whoever your MCP client is configured against. An MCP client is the AI app you connect to MoneyBin, such as Claude Desktop. This page states exactly what reaches the provider, so you can decide before you connect. To look before exposing real data, [try it on synthetic data first](#try-it-on-synthetic-data-first).

If that trade is unacceptable, [Ways to send less, or nothing, to a provider](#ways-to-send-less-or-nothing-to-a-provider) lists how to narrow or eliminate it. One is a fully local model, so nothing reaches a model provider at all. A local model removes the *provider* hop only. The `sync_*` and `gsheet_*` connector tools still reach their own endpoints when you use them (see [the trust boundary](#the-trust-boundary)).

This page is the single owner of "what leaves, what's masked, what's recorded". Two companion pages point here:

- The [Threat Model](threat-model.md) has the full in-scope/out-of-scope threat list.
- The [MCP Server guide](mcp-server.md) covers how to connect and use tools.

---

## The trust boundary

For the AI data flow, data leaves at one point: your MCP client sends your prompt and MoneyBin's tool results to its model provider. MoneyBin has no server of its own in that path. The MCP server is a local subprocess that reads your encrypted DuckDB file and hands results back to your MCP client.

**MoneyBin never calls a model.** The model call happens inside your MCP client (Claude Desktop, Cursor, Codex, …), which talks to whichever provider you chose.

```mermaid
flowchart LR
    You[You] -->|"prompt"| Client[MCP Client<br/>Claude Desktop / Cursor / …]
    Client -->|"prompt + tool results"| LLM[Model provider<br/>Anthropic / OpenAI / …]
    Client <-->|"stdio JSON-RPC (local)"| MB["moneybin mcp serve<br/>(local subprocess)"]
    MB <--> DB[(Encrypted<br/>DuckDB)]
```

Two consequences fall out of that shape:

- **The provider is your MCP client's provider, chosen by you.** MoneyBin does not add, change, or route around it. Point the client at a local model and the provider disappears (see [Total privacy](#total-privacy-run-a-local-model)).
- **Tool results ride the same wire as your prompt.** When the agent calls a MoneyBin tool, the tool result travels back to the model. The model needs it to continue the conversation.

For the AI data flow, that is the whole trust boundary: your client's process and your client's provider. MoneyBin itself sends no telemetry, analytics, or update checks.

The exception is the connector tools you opt into. They are a separate egress path, not a hop to the model provider (see the [network boundary in the threat model](threat-model.md#network-boundary)):

- `sync_*` reaches the moneybin-sync broker when invoked. The broker fetches bank data through [Plaid](threat-model.md#plaid-itself-when-you-use-bank-direct-sync) or SimpleFIN, and you supply its address.
- `gsheet_*` reaches the Google Sheets API when invoked.

---

## What leaves, per kind of tool

What a tool returns is what leaves: descriptions, amounts, dates, and balances, depending on the tool. Every MoneyBin tool returns a structured envelope, and the table is what a given envelope contains once it reaches the model.

A *declared* column is one MoneyBin's code marks CRITICAL, the [sensitivity tier](threat-model.md#sensitivity-tiers) for account and routing numbers and fields that can carry one.

| Tool kind | Goes to the provider | Masked or removed first | Recorded locally |
|---|---|---|---|
| Transaction reads (`transactions`) | Descriptions, merchant names, amounts, dates, notes, tags, categories | Account/routing numbers | Per-call event |
| Report views (`reports(report_id="core:net_worth")`, `reports(report_id="core:spending_trend")`, …) | Balances, totals, amounts, merchant names, dates | Account/routing numbers | Per-call event |
| Ad-hoc SQL (`sql_query`) | Whatever your `SELECT` returns from `core`/`app`/`reports`/`raw`/`prep` (amounts, descriptions, merchants, dates, locations, untouched importer output). Connected-sheet cells and consented `raw.pdf_*` rows go out as stored | Account/routing numbers in declared columns | Per-call event |
| Categorization assist (`transactions_categorize_assist`) | Scrubbed description (**merchant kept**, amount as a sign) + structural fields incl. `check_number` | Amount value, date, account ID, locations, embedded PII | Per-call event |
| Mutations (categorize, note, tag, split, …) | The values you're writing + confirmation | Account/routing numbers | Per-call event **+ audit row** (app-state mutations are undoable; `import_revert` [is not](#audit-log-for-mutations)) |
| Exports (`export_run`, `exports_set`) | Export configuration and the receipt (destination, format, row counts, checksums, and export ID) — no row data | Nothing to mask in the receipt; the artifact itself masks account/routing numbers when `redacted` | Per-call event; destination changes also create an audit row |
| Errors / timeouts | A generic message; no row content, no SQL text | — | Per-call event |

The rest of this page expands each column.

### Export files

The export tools return a receipt to the provider, with no row data. The export itself is a durable artifact outside the MCP response. Local exports write to the selected local destination. A Sheets export sends the selected rows to the Google Sheets API.

Each run asks for `redacted` (the default) or `unredacted`:

- **Redacted** exports use the same column-classification masking as other MoneyBin responses. Account and routing numbers are masked. Balances, amounts, merchant names, descriptions, and dates remain present.
- **Unredacted** export is an explicit per-run choice and bypasses that masking.

On the CLI, the choice is the `--unredacted` flag on [`moneybin export`](../reference/cli/export.md). Over MCP, it is the `redaction_mode` parameter of [`export_run`](../reference/mcp-tools.md#export_run), which the agent can set. When the agent omits it, MoneyBin asks you, or refuses the export if your client cannot prompt.

---

## Always masked (enforced today)

MoneyBin masks every field it knows holds an account or routing number, in every MCP result, before the result leaves the process. [What the masking does not catch](#what-the-masking-does-not-catch) lists the gaps. A masked value reads:

- **Account identifiers** → `****1234` (last four kept).
- **Routing numbers** → `*****` (fully masked).

In `sql_query` each hidden value also carries a short code, `****1234~a3b54a21`, so two accounts that share a last four stay apart. The code comes from a random key that is never sent, so it can't be turned back into the number.

**An agent with a shell can read unmasked CLI output.** The CLI is local output. `moneybin sql query` hides the same columns, but `--output json` on a command such as `moneybin accounts get` prints them as stored.

### Read an account payload yourself

The masking is in the payload, not in the renderer. To check, read the accounts table on the demo profile, which [`moneybin demo`](#try-it-on-synthetic-data-first) creates. The `uv run` prefix is for a source checkout; [a Homebrew install omits it](installing-with-homebrew.md).

```console
$ uv run moneybin sql query "SELECT account_name, institution_name, last_four, routing_number FROM core.dim_accounts ORDER BY account_name LIMIT 3" --output json
{"status": "ok", "summary": {"total_count": 3, "returned_count": 3, "has_more": false, "sensitivity": "critical", "display_currency": null}, "data": [{"account_name": "Ally Bank Savings", "institution_name": "Ally Bank", "last_four": "0002", "routing_number": null}, {"account_name": "Chase Bank Checking", "institution_name": "Chase Bank", "last_four": "0001", "routing_number": null}, {"account_name": "Chase Bank Credit Card", "institution_name": "Chase Bank", "last_four": null, "routing_number": null}], "actions": []}
```

`institution_name` and `account_name` come back whole. `last_four` is all that shows of the number. An MCP client receives the same object for the same query.

No value here reads `****1234`: the query selects no full account-number column, and `routing_number` is null on all three rows. For a query that returns masked values, see [How `raw` and `prep` are masked](sql-access.md#how-raw-and-prep-are-masked).

### How the masking is enforced

Masking is enforced by **field classification**, not convention. Every tool in MoneyBin's 50-tool standard registry must declare the privacy class of each field it returns, or it fails to register at startup. A field **typed as** an account or routing number is always masked.

The two dynamic surfaces reach the same result two different ways:

- **`sql_query`** runs your query on views where declared columns are already hidden, so no query can reach the number behind one.
- **Report views** mask by a **declared per-report column→class map**. Tracing each column to its source is deliberately *not* used there. A `reports.*` view is `SELECT * FROM <internal table>`, so tracing would classify the pointer and leak ([ADR-013](../decisions/013-report-classification-declared.md)).

Where a column carries a declared class, raw SQL is not a bypass. A filter on a full number matches nothing, and an undeclared report column is hidden. `raw`/`prep` columns mostly carry no declaration and [come back as stored](#what-comes-back-as-stored).

You can still give the AI an account number and ask which account it is. The account search matches it and answers with the account's name, never the number. The number you typed has already gone to the provider.

### What the masking does not catch

**The masking follows a field's declared class, not a content scan.**

A raw account number that rides *inside* a field classified as something else is not caught. Neither is one in a `raw` or `prep` column that carries no declaration. The real cases, disclosed rather than hidden:

- **Free-text notes and descriptions**: an account number you typed into a note, or one a bank embedded in a description, reaches the model verbatim. See [Not masked](#not-masked-stated-plainly) below.
- **Import samples and PDF hand-offs**: both carry content from the file being imported.
    - **Samples.** `import_preview` / `import_files` return a `sample_values` preview of the file, classified as description text. A raw account-number column in that file shows up in the sample.
    - **PDF consent.** When MoneyBin cannot read a PDF's layout itself, it can hand the document to your AI app. It asks for [your consent](#consent-gates-some-pdf-content-and-network-apps-only) before it sends anything from the document.
    - **PDF payload.** The payload is then the statement's full text and the first rows of each table. Account numbers, routing numbers, and SSNs MoneyBin identified are redacted to their last four digits. One it did not identify goes as written.
    - **PDF record.** Every hand-off writes an `app.audit_log` row (`action: smart_import_parse`). Replay them with `moneybin system audit list`.
- **Audit snapshots**: `system_audit` list and detail views return the before/after row of a change with its account and routing keys masked. A number inside any other key, such as a note's text, passes as stored.
- **`raw` and `prep` columns with no declaration**: [returned as stored](#what-comes-back-as-stored).
- **Connected sheets**: cells in a `raw.gsheet_<alias>` view go out [as you typed them](#what-comes-back-as-stored).
- **`raw.pdf_*` rows**: once you consent, they go out [with nothing masked](#what-comes-back-as-stored).

Masking protects the typed account/routing *fields*. It does not scrub account numbers out of free text, file samples, or other audit keys. There the field's own class governs, and it isn't `critical`.

### Unmasked operator commands

The operator commands `moneybin db query`, `db shell`, and `db ui` are the deliberate exception. They are raw, unmasked, local operator access and print a banner saying so. On their own they involve no AI, but an agent with a shell can read what they print.

Over MCP every CRITICAL-classed column is masked. In `raw` and `prep` that covers only the declared columns. No value is scanned for an account or SSN shape. The gap is named under [What the agent gets](#what-the-agent-gets-is-scoped-to-what-it-asked-for).

---

## Not masked (stated plainly)

Everything else in a tool result reaches the provider **as-is**, except in [categorization assist](#categorization-assist-sends-a-reduced-payload):

- Transaction **descriptions** and **merchant names**
- **Amounts**, **balances**, and **totals**
- **Dates**
- Your **notes**, **tags**, and **category** choices
- Any **location** fields (e.g. merchant lat/long carried from a provider)

MoneyBin does **not** scan free text for secondary PII. If you typed an SSN into a transaction note, that note reaches the model verbatim. Descriptions arrive from your bank unfiltered, and MoneyBin does not rewrite them.

Outside categorization assist, notes, descriptions, import samples, and audit snapshots are not scanned for account numbers or SSNs. Keep such values out of free text, or ask the question on the CLI instead of through an agent.

---

## Categorization assist sends a reduced payload

Categorization assist is the only place MoneyBin minimizes a payload before an AI sees it. `transactions_categorize_assist` sends a scrubbed description, not the full transaction. The **merchant name is kept**, because it is the signal the model categorizes on. Before the prompt is built, the tool:

- replaces the amount with a single **sign** (`+`, `-`, or `0`), never the value;
- drops the **date** and the **account identifier** entirely;
- runs a best-effort scrub of embedded **locations, emails, phone numbers, card-reference tails, and store numbers** out of the description and memo.

The scrub is regex-based: it catches common forms, not every one. A card tail fused to other characters (`xxxxxxxxx5648`) can slip through. Treat it as noise reduction, not a guarantee.

For example, the model categorizing "SQ *BLUE BOTTLE #0123 OAKLAND CA" sees **"BLUE BOTTLE"** with an outflow sign. It gets the merchant, but not the amount, the date, the account, or the location. It still learns *where* you shopped. It does not learn *how much*, *when*, or *from which account*.

That is real minimization, but it is not anonymization. Do not read it as "the model never sees my merchants."

### What the assist payload still carries

Only the free-text *description and memo* are scrubbed. The assist payload also carries these structural fields verbatim:

- `transaction_id`
- `source_type`
- `transaction_type`
- `is_transfer`
- `transfer_pair_id`
- `payment_channel`
- **`check_number`**

The check number in particular is a real identifying value and is *not* redacted. "Scrubbed description" is not the same as "scrubbed payload."

No other tool minimizes at all. The reads and reports above send the merchant name and every other field in the clear.

### Read the assist payload yourself

The CLI returns the same records the MCP tool does, so you can read the payload before an agent ever sees one:

```console
$ uv run moneybin transactions categorize assist --limit 2 --output json
{"status": "ok", "summary": {"total_count": 2, "returned_count": 2, "has_more": false, "sensitivity": "medium", "display_currency": null}, "data": {"transactions": [{"transaction_id": "5bbc2331ca753a4b", "description_scrubbed": "TARGET", "memo_scrubbed": "", "source_type": "csv", "transaction_type": null, "check_number": null, "is_transfer": false, "transfer_pair_id": null, "payment_channel": null, "amount_sign": "-"}, {"transaction_id": "8621e03e0d342b35", "description_scrubbed": "ONLINE PAYMENT CHASE CARD", "memo_scrubbed": "", "source_type": "csv", "transaction_type": null, "check_number": null, "is_transfer": false, "transfer_pair_id": null, "payment_channel": null, "amount_sign": "+"}]}, "actions": []}
```

There is no `amount`, no `transaction_date`, and no `account_id` field in that payload, only `amount_sign`. `check_number` is present and null on these two rows. On a check it carries the number.

---

## What the agent gets is scoped to what it asked for

The provider sees the *results of the queries the agent ran*, not your database. Typed reads return the rows matching the filter the agent chose, capped and paginated. `sql_query` has the wall described next.

### What `sql_query` can reach

Through `sql_query` an agent can read five schemas and change nothing. The [data model](../reference/data-model.md#schema-layers) says what each schema holds: `raw` is data as imported, `app` your notes and settings.

- **Five schemas.** It is walled to `core`, `app`, `reports`, `raw`, and `prep`. It cannot read `meta` or `seeds`, read local files, or exfiltrate to a URL.
- **Read-only.** Writes, DDL, and file/URL functions are rejected.
- **Capped.** Results stop at 1,000 rows, with a 30-second limit.

The wall binds every statement that names a table, `DESCRIBE meta.model_freshness` as much as the `SELECT`.

One statement names no table and so is not gated: `SHOW ALL TABLES` lists the catalog. DuckDB's listing carries a `column_names` and `column_types` array per table. An agent can therefore still learn the *shape* of `meta` and `seeds`: table names, column names, and types. No statement returns their values.

PDF tables (`raw.pdf_<alias>`) are listed without their columns until you have consented, because those names come from the document.

### What comes back as stored

**`raw` and `prep` are readable, and few of their columns are masked.** An agent can read what an importer produced. The point is answering "did my import land correctly?" without an operator shell. In these schemas, 70 columns across 36 tables carry an explicit CRITICAL declaration and are masked. Every other value is returned as stored. MoneyBin never masks a value because of what it looks like.

**A sheet you connect is readable as you typed it.** `raw.gsheet_<alias>` views hold your own cells with nothing masked. An account number in a cell reaches the model. If a sheet's cells should not reach a model, disconnect it with `moneybin gsheet disconnect <connection-id> --purge`.

**`raw.pdf_*` rows** are refused to an AI app until you have given remembered consent for that app to receive PDF content. The refusal covers `raw.pdf_<alias>` views and saved reports over them. After consent they go out with nothing masked, account numbers included. `moneybin privacy revoke smart-import-parsing --recipient <host>` closes them again. [Consent](#consent-gates-some-pdf-content-and-network-apps-only) shows how to give it.

**Saved PDF layouts follow the same consent.** `app.pdf_formats` keeps statement headers and lines in `layout_fingerprint` and `extraction_recipe`. `sql_query` hides them until that consent exists.

### How much a session can add up to

Over a long session **an agent can ask for a lot**. Nothing stops a cooperative agent from paging through every transaction if you ask it to summarize everything. "Scoped per call" is not "small in aggregate."

The floor on exposure for any single answer is the set of rows that answer needed. The ceiling over a session is whatever you direct.

---

## Total privacy: run a local model

The provider in the diagram exists only because your MCP client points at a cloud model. Run a **local** model instead and the cloud provider drops out entirely: prompts and tool results no longer reach any model provider. The `sync_*` / `gsheet_*` connector tools still call their own endpoints if you use them. A local model removes the provider hop, not those.

This is the only way to get a genuine privacy *guarantee* against the model provider rather than a narrowed exposure. With any cloud model, the results you ask about reach that model, the same as any cloud assistant.

### Find a client that runs one

MoneyBin makes this possible but does not do it for you. The server side doesn't care which model is on the other end of the stdio pipe. A local model connects exactly like Claude Desktop does.

The gap is on the client side. You need an MCP client that *both* speaks MCP *and* runs against a local model. That combination is still thin today: Ollama doesn't expose MCP, and LM Studio's support is experimental. See the [supported-client notes on local LLMs](mcp-clients.md#local-models) for the current state.

When a first-class local-MCP client stabilizes, MoneyBin already works with it. No MoneyBin change is required.

### Masking stays on with a local model

The same account/routing masking applies either way. CRITICAL fields stay masked whatever model the client runs against, and there is no unmask-when-local switch. For unmasked access, use the local operator commands `moneybin db query` / `db shell`, which involve no model.

A "verified-local" mode is planned. It would additionally unmask CRITICAL fields when, and only when, the backend is confirmed local.

---

## Ways to send less, or nothing, to a provider

Four options, ranked from strongest guarantee to smallest change:

1. **Run a local model.** Keep the AI agent, but send nothing to a cloud provider. This is the strongest option that preserves the agent workflow (see [Total privacy](#total-privacy-run-a-local-model)). Client support is [still thin today](#find-a-client-that-runs-one).
2. **Use the CLI instead of the agent.** `moneybin` commands answer from your local data with no model in the loop at all. The CLI is a first-class surface, not a fallback.
    - Run the commands yourself in a terminal. An agent with a shell can read their output, and what it reads reaches its provider.
3. **Import from files only, skip Plaid.** OFX/QFX/QBO/CSV/PDF imports never touch the network, so nothing reaches the sync broker.
    - See [the threat model on Plaid](threat-model.md#plaid-itself-when-you-use-bank-direct-sync).
    - This alone does **not** keep the data off the model provider. When you query it through an agent, it reaches the provider like any other tool result.
    - Pair it with the CLI or a local model (options 1–2) to close that path too.
4. **Lock the profile when you're not actively using the agent.**
    - On an auto-key profile (the default, with no passphrase), save the key with `db key show` first. `db unlock` re-derives a key only from a passphrase ([Database security](database-security.md#lifecycle-commands)).
    - Run `moneybin db lock`. After that, a new MCP session can't open the profile at all.
    - Quit the AI app too. A session already running can still open the profile until it exits (see the `db lock` section of the [threat model](threat-model.md)).

---

## Consent gates some PDF content and network apps only

Today MoneyBin's consent ledger **gates** some PDF content and network connections, and is only a **record** for an app on your own computer. You reach it through `privacy_consent_set` and `privacy(view="status")`. Grants and revocations are stored and audited.

- **Some PDF content is gated.** Statement text and `raw.pdf_*` rows reach an AI app only after you consent (`smart-import-parsing`).
- **PDF transactions are not gated.** A statement imported as transactions reads like any other source. A local app needs no consent for those rows.
- **Network connections are gated.** An app connected over a network gets Low data only. No grant lifts that yet, because MoneyBin cannot verify which app is calling. Running `moneybin privacy grant mcp-data-sharing --recipient <app>` does not lift it either.
- **Nothing else is gated for a local app.** Granting or revoking `mcp-data-sharing` does not change what any tool returns to it: the full (CRITICAL-masked) result.

Low data is aggregates, counts, category labels, institution names, and system metadata. Medium covers merchant names, descriptions, notes, and transaction dates. High covers balances and amounts. The threat model has the [full tier table](threat-model.md#sensitivity-tiers).

To give or withdraw remembered PDF consent, name the AI app as the recipient, such as `claude-code`. Run the grant in your own terminal; MoneyBin refuses it inside an AI agent's shell:

```bash
moneybin privacy grant smart-import-parsing --recipient claude-code
moneybin privacy revoke smart-import-parsing --recipient claude-code
```

An app on your own computer gets Medium and High data with no consent step. Installing MoneyBin into it is the decision. To see what a session actually pulled, read `moneybin privacy log`.

The planned model degrades `medium`/`high` tools to aggregate-only responses when consent is absent (never failing outright). It is designed and specified, not shipped. Until it lands, **treat `mcp-data-sharing` for a local app as a log of your intentions, not an enforcement layer**. Treat anything you ask the agent as sent to your provider, because it was.

A "one-time" grant currently persists until you revoke it, because one-time expiry is not yet enforced. Revoke it yourself with `moneybin privacy revoke <category>`. Its options are in the [`privacy` CLI reference](../reference/cli/privacy.md#moneybin-privacy-revoke).

---

## What MoneyBin records locally

MoneyBin keeps two independent local records: a per-call privacy log and an audit log for mutations. Both are stored locally, and neither is transmitted anywhere on its own.

That does not mean the model can never see them. Both are exposed through MCP tools (`privacy(view="log")`, `system_audit`). An agent that calls those tools pulls the records into a tool result, which then reaches the provider like any other. That matters most for `system_audit`, whose payload deliberately includes high-sensitivity before/after values.

### Per-call privacy log

The log is `privacy.log.jsonl`. Read it with `privacy(view="log")` or `moneybin privacy log`. It holds one line per tool call: the tool name, its sensitivity tier, the data classes returned, and the row **count**. It records **no row content, no row identifiers, no filters, and no SQL text**.

So it tells you *how many* rows of *what sensitivity* a past session pulled, not *which* specific rows. That is a coarse floor on impact if you later regret a question.

The two `--output json` reads earlier on this page wrote one privacy-log line each:

```console
$ uv run moneybin privacy log --last 2
Showing last 2 events (all actors; total matching events unknown)
Returned: 2

2026-12-24T20:23:14.837048+00:00
Action:      tool_call
Actor:       cli.categorize_assist
Sensitivity: medium
Classes:     description, record_id, txn_type
Rows:        2

2026-12-24T20:23:13.905549+00:00
Action:      tool_call
Actor:       cli.sql_query
Sensitivity: critical
Classes:     institution, institution_account_number, routing_number, user_note
Rows:        3
```

The SQL text, the account names, and the descriptions those calls returned are absent. The line carries the tier, the classes, and the row count and nothing else.

Every MCP tool call writes one. So does every CLI read, whether it prints text or JSON, so your own terminal reads appear here too. The exceptions are the operator commands with no response envelope: `db query`, `db info`, `db ps`, `stats`, `logs`, and `migrate status`. The flags `privacy log` takes are in the [`privacy` CLI reference](../reference/cli/privacy.md).

### Audit log for mutations

App-state mutations an agent makes (categorization, note, tag, split) land in `app.audit_log` with before/after values and an operation id. Read them with the `system_audit` tool, and reverse them with `system_audit_undo`.

`system_audit` and `moneybin system audit` mask account identifiers inside those values. `sql_query` whole-masks the before/after columns. The stored row keeps the full values undo needs.

Three limits apply:

- **Reads are not written to this table.**
- **Not every write is undoable.** `import_revert` hard-deletes the raw rows its batch produced. They are recovered only by re-importing the source file, not through the undo path.
- **The log is a forensic aid for an honest operator.** It is not tamper-proof evidence against someone who already holds your key. See [audit-log integrity](threat-model.md#audit-log-integrity).

---

## Training and retention

### By MoneyBin: nothing

There is no MoneyBin server in the agent path, so there is nothing for MoneyBin to store, sell, or train on. Your data stays in your local encrypted file.

### By your provider: your agreement with them

Tool results that reach the model become part of that conversation. They persist in your chat history and the provider's logs on whatever terms you accepted when you signed up. Those terms include whether they may be used for training. MoneyBin cannot change or override them.

If a question would be regrettable in your provider's hands, the recall story is the same as for any chat: there is none. Ask the CLI instead (no model in the loop), or use a local model.

### On Claude: tool results are not training data

Anthropic's [training policy](https://privacy.claude.com/en/articles/10023580-is-my-data-used-for-model-training) excludes "raw content from connectors (e.g. Google Drive), including remote and local MCP servers" from model training. A MoneyBin tool result on Claude is therefore not training data. Two bounds apply:

- Content you paste into the chat yourself is not covered by that exclusion.
- The tool results stay in your chat history under Anthropic's retention terms.

For every other provider, your agreement with them governs, as above.

### Artifacts outlive the chat

Deleting a conversation may not delete an artifact built from it. A chart or table your client renders from tool results into an artifact is a separate object. Anthropic documents this for artifacts built from its own [Personal Finance feature](https://support.claude.com/en/articles/18185620-use-personal-finance-in-claude). A published artifact there stays until you delete it, even after the chat is deleted.

Treat an artifact built from MoneyBin tool results the same way.

---

## Verify these claims

MoneyBin is [AGPL-3.0](../licensing.md), and these claims can be checked in its source. The masking, the classification contract, the `sql_query` gate, and the per-call log are all under `src/moneybin/privacy/`:

- `redaction.py` holds the masking transforms.
- `taxonomy.py` holds the column classes.
- `sql_query.py` holds the `sql_query` gate.
- `log.py` holds the per-call log.

Where this page and that code disagree, the code governs.

---

## Try it on synthetic data first

You do not have to expose a single real row to see how an agent behaves against MoneyBin. `moneybin demo` builds a complete synthetic profile that the agent can drive exactly like real data. It has accounts, categorized transactions, and a clean `system doctor`. Kick the tires there, watch what the tools return, then decide what to connect to your real profile.

Build the profile:

```bash
moneybin demo
```

Then add it to your AI app with `--profile demo`, as in [Install into a client](mcp-clients.md#install-into-a-client). The entry opens that profile, not your real one. `moneybin demo` also makes `demo` the active profile; [the getting-started guide](getting-started.md) shows how to switch back.
