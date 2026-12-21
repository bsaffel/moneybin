<!-- Last reviewed: 2026-11-07 -->
# What the AI Provider Sees

When you drive MoneyBin with an AI agent, some of your financial data reaches
the model provider behind that agent — Anthropic, OpenAI, Google, or whoever
your MCP client is configured against. This page states exactly what, so you can
decide before you connect.

The one-sentence version: **anything the agent reads to answer you, the model
provider receives** — except account and routing numbers, which are masked
before they ever leave MoneyBin. If that trade is unacceptable, the [last
section](#if-that-isnt-acceptable) lists the ways to narrow or eliminate it,
including running a fully local model so nothing reaches a model provider at all.
(The `sync_*` and `gsheet_*` connector tools still reach their own endpoints when
you use them — see the trust boundary below; "local model" removes the *provider*
hop, not those.)

This is the AI-data-flow companion to the [Threat Model](threat-model.md) (the
full in-scope/out-of-scope threat list) and the [MCP Server
guide](mcp-server.md) (how to connect and use tools). It is the single owner of
"what leaves, what's masked, what's recorded"; the other two point here.

---

## The trust boundary

MoneyBin has no server of its own in this picture. The MCP server is a local
subprocess that reads your encrypted DuckDB file and hands results back to your
MCP client. **MoneyBin never calls a model.** The model call happens inside your
MCP client (Claude Desktop, Cursor, Codex, …), which talks to whichever provider
you chose.

```mermaid
flowchart LR
    You[You] -->|"prompt"| Client[MCP Client<br/>Claude Desktop / Cursor / …]
    Client -->|"prompt + tool results"| LLM[Model provider<br/>Anthropic / OpenAI / …]
    Client <-->|"stdio JSON-RPC (local)"| MB["moneybin mcp serve<br/>(local subprocess)"]
    MB <--> DB[(Encrypted<br/>DuckDB)]
```

Two consequences fall out of that shape:

- **The provider is your MCP client's provider, chosen by you.** MoneyBin does
  not add, change, or route around it. Point the client at a local model and the
  provider disappears (see [Total privacy](#total-privacy-run-a-local-model)).
- **Tool results ride the same wire as your prompt.** When the agent calls a
  MoneyBin tool, the result envelope travels back to the model so it can continue
  the conversation. For the AI data flow, that is the whole trust boundary: your
  client's process and your client's provider. MoneyBin itself sends no telemetry,
  analytics, or update checks. The exception is the connector tools you opt into —
  `sync_*` reaches the moneybin-sync broker and `gsheet_*` reaches the Google
  Sheets API when invoked — which is a separate egress path, not a hop to the
  model provider (see the [network boundary in the threat
  model](threat-model.md#network-boundary)).

---

## What leaves, per kind of tool

Every MoneyBin tool returns a structured envelope. The table is what a given
envelope contains once it reaches the model.

| Tool kind | Goes to the provider | Always masked first | Recorded locally |
|---|---|---|---|
| Transaction reads (`transactions`) | Descriptions, merchant names, amounts, dates, notes, tags, categories | Account/routing numbers | Per-call event |
| Report views (`reports(report_id="core:net_worth")`, `reports(report_id="core:spending_trend")`, …) | Balances, totals, amounts, merchant names, dates | Account/routing numbers | Per-call event |
| Ad-hoc SQL (`sql_query`) | Whatever your `SELECT` returns from `core`/`app`/`reports`/`raw`/`prep` (amounts, descriptions, merchants, dates, locations, untouched importer output) | Account/routing numbers — by column class in `core`/`app`/`reports`, by value shape in `raw`/`prep` | Per-call event |
| Categorization assist (`transactions_categorize_assist`) | Scrubbed description (**merchant kept**, amount as a sign) + structural fields incl. `check_number` | Amount value, date, account ID, locations, embedded PII | Per-call event |
| Mutations (categorize, note, tag, split, …) | The values you're writing + confirmation | Account/routing numbers | Per-call event **+ audit row** (app-state mutations are undoable; `import_revert` is not — see below) |
| Exports (`export_run`, `exports_set`) | Export configuration and the receipt (destination, format, row counts, checksums, and export ID) — no row data | Nothing to mask in the receipt; the artifact itself masks account/routing numbers when `redacted` | Per-call event; destination changes also create an audit row |
| Errors / timeouts | A generic message; no row content, no SQL text | — | Per-call event |

The rest of this page expands each column.

An export writes a durable artifact outside the MCP response. Local exports write
to the selected local destination; a Sheets export sends the selected rows to the
Google Sheets API. Each run asks for `redacted` (the default) or `unredacted`.
Redacted exports use the same column-classification masking as other MoneyBin
responses: account and routing numbers are masked, while balances, amounts,
merchant names, descriptions, and dates remain present. Unredacted export is an
explicit per-run choice and bypasses that masking.

---

## Always masked (enforced today)

MoneyBin masks account and routing numbers before a result leaves the process, on
the MCP tools and the CLI `--output json` surface alike:

- **Account identifiers** → `****1234` (last four kept).
- **Routing numbers** → `*****` (fully masked).

Read the accounts table on the demo profile and the masking is in the payload,
not in the renderer:

```console
$ uv run moneybin sql query "SELECT display_name, institution_name, last_four, routing_number FROM core.dim_accounts ORDER BY display_name LIMIT 3" --output json
{"status": "ok", "summary": {"total_count": 3, "returned_count": 3, "has_more": false, "sensitivity": "critical", "display_currency": null}, "data": [{"display_name": "Ally Bank savings \u20260002", "institution_name": "Ally Bank", "last_four": "****0002", "routing_number": null}, {"display_name": "Chase Bank checking \u20260001", "institution_name": "Chase Bank", "last_four": "****0001", "routing_number": null}, {"display_name": "Chase Bank credit card", "institution_name": "Chase Bank", "last_four": null, "routing_number": null}], "actions": []}
```

`institution_name` and `display_name` come back whole, `last_four` comes back
masked, and an MCP client receives the same object for the same query.

This is enforced by **field classification**, not convention. Every tool in
MoneyBin's 50-tool standard registry must declare the privacy class of each field it
returns, or it fails to register at startup; a field **typed as** an account or
routing number is always masked. The two dynamic surfaces reach the same result
two different ways: `sql_query` traces each output column back to its source
column through the SQL and masks by the resolved class (a column it can't resolve
**fails closed** to the most-sensitive treatment), while the report views mask by a **declared
per-report column→class map** — lineage tracing is deliberately *not* used there
(a `reports.*` view is `SELECT * FROM <internal table>`, so tracing would classify
the pointer and leak; per ADR-013). Where a column carries a declared class,
raw SQL is not a bypass: `SELECT last_four FROM core.dim_accounts` comes back
masked, and an undeclared report column fails closed. `raw`/`prep` columns
mostly carry no declaration, and there the floor is a value scan — weaker, and
named [below](#what-the-agent-gets-is-scoped-to-what-it-asked-for).

**On every typed surface the masking follows a field's declared class, not a
content scan — so a raw account number that rides *inside* a field classified as
something else is not caught.** (`sql_query` reads of `raw`/`prep` are the one
exception, and they scan values; see [below](#what-the-agent-gets-is-scoped-to-what-it-asked-for).)
Three real cases, disclosed rather than hidden:

- **Free-text notes and descriptions** — an account number you typed into a note,
  or one a bank embedded in a description, reaches the model verbatim (see [Not
  masked](#not-masked-stated-plainly) below).
- **Import samples and PDF bridge payloads** — `import_preview` / `import_files`
  return a `sample_values` preview of the file being imported, classified as
  description text; a raw account-number column in that file shows up in the
  sample. When a PDF's layout defeats the deterministic extractor, the
  escalation payload goes further: the statement's full text and its sample
  table rows travel verbatim, with no redacted preview. Every hand-off writes
  an `app.audit_log` row (`action: smart_import_parse`) — replay them with
  `moneybin system audit list`.
- **Audit snapshots** — `system_audit` list and detail views return the before/after
  row of a change; if that change set an account's `last_four`, the snapshot
  carries the raw digits.

Masking protects the typed account/routing *fields*. It does not scrub account
numbers out of free text, file samples, or audit snapshots — there the field's own
class governs, and it isn't `critical`.

> The operator commands `moneybin db query`, `db shell`, and `db ui` are the
> deliberate exception — they are raw, unmasked, local operator access and print
> a banner saying so. They involve no AI. On the agent path every CRITICAL-classed
> column is masked, and `raw`/`prep` values are scanned for account and SSN shapes
> — which is weaker, and the gap is named
> [below](#what-the-agent-gets-is-scoped-to-what-it-asked-for).

---

## Not masked (stated plainly)

Everything else in a tool result reaches the provider **as-is**:

- Transaction **descriptions** and **merchant names**
- **Amounts**, **balances**, and **totals**
- **Dates**
- Your **notes**, **tags**, and **category** choices
- Any **location** fields (e.g. merchant lat/long carried from a provider)

MoneyBin does **not** scan free-text for secondary PII. If you typed an SSN into
a transaction note, that note reaches the model verbatim. Descriptions arrive
from your bank unfiltered — MoneyBin does not rewrite them.

There is one exception, and it is the only place MoneyBin minimizes a payload
before an AI sees it:

**Categorization assist** (`transactions_categorize_assist`) sends a scrubbed
description, not the full transaction. The **merchant name is kept** — it is the
signal the model categorizes on — but before the prompt is built, it:

- replaces the amount with a single **sign** (`+`, `-`, or `0`) — never the value,
- drops the **date** and the **account identifier** entirely,
- runs a best-effort scrub of embedded **locations, emails, phone numbers,
  card-reference tails, and store numbers** out of the description and memo. This
  is regex-based: it catches common forms, not every one — a card tail fused to
  other characters (`xxxxxxxxx5648`) can slip through, so treat it as noise
  reduction, not a guarantee.

So the model categorizing "SQ *BLUE BOTTLE #0123 OAKLAND CA" sees **"BLUE
BOTTLE"** with an outflow sign — the merchant, yes, but not the amount, the date,
the account, or the location. It still learns *where* you shopped; it does not
learn *how much*, *when*, or *from which account*. That is real minimization, but
it is not anonymization — do not read this row as "the model never sees my
merchants."

One caveat specific to this tool: only the free-text *description and memo* are
scrubbed. The assist payload also carries structural fields verbatim —
`transaction_id`, `source_type`, `transaction_type`, `is_transfer`,
`transfer_pair_id`, `payment_channel`, and the transaction's **`check_number`**.
The check number in particular is a real identifying value and is *not* redacted,
so "scrubbed description" is not the same as "scrubbed payload." No other tool
minimizes at all; the reads and reports above send the merchant name and every
other field in the clear.

The CLI returns the same records the MCP tool does, so you can read the payload
before an agent ever sees one:

```console
$ uv run moneybin transactions categorize assist --limit 2 --output json
{"status": "ok", "summary": {"total_count": 2, "returned_count": 2, "has_more": false, "sensitivity": "medium", "display_currency": null}, "data": {"transactions": [{"transaction_id": "5bbc2331ca753a4b", "description_scrubbed": "TARGET", "memo_scrubbed": "", "source_type": "csv", "transaction_type": null, "check_number": null, "is_transfer": false, "transfer_pair_id": null, "payment_channel": null, "amount_sign": "-"}, {"transaction_id": "8621e03e0d342b35", "description_scrubbed": "ONLINE PAYMENT CHASE CARD", "memo_scrubbed": "", "source_type": "csv", "transaction_type": null, "check_number": null, "is_transfer": false, "transfer_pair_id": null, "payment_channel": null, "amount_sign": "+"}]}, "actions": []}
```

There is no `amount`, no `transaction_date`, and no `account_id` field in that
payload — only `amount_sign`. `check_number` is present and null on these two
rows; on a check it carries the number.

---

## What the agent gets is scoped to what it asked for

The provider sees the *results of the queries the agent ran*, not your database:

- `sql_query` is walled to five schemas — `core`, `app`, `reports`, `raw`, and
  `prep` — is read-only (writes, DDL, and file/URL functions are rejected), and
  caps results at 1,000 rows with a 30-second limit. It cannot read `meta` or
  `seeds`, read local files, or exfiltrate to a URL. The wall binds every
  statement that names a table, `DESCRIBE meta.model_freshness` as much as the
  `SELECT`.
  One statement names no table and so is not gated: `SHOW ALL TABLES` lists
  the catalog, and DuckDB's listing carries a `column_names` and
  `column_types` array per table. An agent can therefore still learn the
  *shape* of `meta` and `seeds` — table names, column names, and types — but no
  statement returns their values.
- **`raw` and `prep` are readable, and masked differently.** An agent can read
  what an importer produced — the point is answering "did my import land
  correctly?" without an operator shell. 71 columns across 34 tables carry an
  explicit CRITICAL declaration; every other value is scanned at read time and
  masked when it looks like an SSN or an unbroken run of 8 or more digits. A
  4-to-7 digit account number, one written `1234-5678`, or one stored as a
  decimal passes through. For a `raw.gsheet_<alias>` or `raw.pdf_<alias>` view —
  minted from your own spreadsheet headers or document fields — that scan is the
  only masking there is. Disconnect the sheet with `moneybin gsheet disconnect
  <connection-id> --purge` if its cells should not reach a model.

  A read of the demo profile's OFX rows shows both halves of that floor at once:

  ```console
  $ uv run moneybin sql query "SELECT source_transaction_id, date_posted, payee, amount FROM raw.ofx_transactions ORDER BY date_posted DESC LIMIT 3"
  ┏━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━┓
  ┃ source_transaction_id ┃ date_posted         ┃ payee                           ┃ amount ┃
  ┡━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━┩
  │ SYN****...2886        │ 2025-12-31 00:00:00 │ CAR WASH #3180 BOISE ID         │ -18.43 │
  │ SYN****...2883        │ 2025-12-30 00:00:00 │ TARGET #4058 SEATTLE WA         │ -55.82 │
  │ SYN****...2882        │ 2025-12-29 00:00:00 │ TRADER JOE'S #9114 CHARLOTTE NC │ -42.85 │
  └───────────────────────┴─────────────────────┴─────────────────────────────────┴────────┘
  ```

  The digit run inside `source_transaction_id` is masked in place by the value
  scan; the four-digit store numbers in `payee` are below the eight-digit
  threshold and pass through, as does every amount and date. A real account
  number of four to seven digits would pass through the same way.
- Typed reads return the rows matching the filter the agent chose, capped and
  paginated.

Be clear-eyed about the flip side: **over a long session an agent can ask for a
lot.** Nothing stops a cooperative agent from paging through every transaction if
you ask it to summarize everything. "Scoped per call" is not "small in
aggregate." The floor on exposure for any single answer is the set of rows that
answer needed; the ceiling over a session is whatever you direct.

---

## Total privacy: run a local model

The provider in the diagram exists only because your MCP client points at a cloud
model. Run a **local** model instead and the cloud provider drops out entirely:
prompts and tool results no longer reach any model provider. (The `sync_*` /
`gsheet_*` connector tools still call their own endpoints if you use them — a
local model removes the provider hop, not those.) This is the only way to get a
genuine privacy *guarantee* against the model provider rather than a narrowed
exposure — with any cloud model, the results you ask about reach that model, the
same as any cloud assistant.

MoneyBin makes this possible but does not do it for you: the server side doesn't
care which model is on the other end of the stdio pipe, so a local model connects
exactly like Claude Desktop does. The gap is on the client side — you need an MCP
client that *both* speaks MCP *and* runs against a local model, and that
combination is still thin today (Ollama doesn't expose MCP; LM Studio's support is
experimental). See the [supported-client notes on local LLMs](mcp-clients.md) for
the current state. When a first-class local-MCP client stabilizes, MoneyBin
already works with it — no MoneyBin change required. The same account/routing
masking applies either way.

*(Planned: a "verified-local" mode that additionally unmasks CRITICAL fields when
— and only when — the backend is confirmed local. Not shipped; today CRITICAL
stays masked regardless of backend.)*

---

## Consent: what the ledger does, and doesn't

MoneyBin has a consent ledger (`privacy_consent_set` and
`privacy(view="status")`). Today it is a **record**, not a **gate**:

- Grants and revocations are stored and audited.
- **Nothing is currently gated on them.** Granting or revoking `mcp-data-sharing`
  does not change what any tool returns. Every tool executes and returns its full
  (CRITICAL-masked) result regardless of consent state.
- A "one-time" grant currently persists until you revoke it — one-time expiry is
  not yet enforced.

The planned model degrades `medium`/`high` tools to aggregate-only responses when
consent is absent (never failing outright). It is designed and specified, not
shipped. Until it lands, **treat the consent ledger as a log of your intentions,
not an enforcement layer** — and treat anything you ask the agent as sent to your
provider, because it was.

---

## What MoneyBin records locally

Two independent local records. Both are stored locally and neither is transmitted
anywhere on its own — but note that both are exposed through MCP tools
(`privacy(view="log")`, `system_audit`), so an agent that calls those tools pulls the
records into a tool result, which then reaches the provider like any other. That
matters most for `system_audit`, whose payload deliberately includes
high-sensitivity before/after values. "Stored locally, not transmitted on their
own" — not "the model can never see them."

- **Per-call privacy log** (`privacy.log.jsonl`, `privacy(view="log")` / `moneybin
  privacy log`). One line per tool call — the tool name, its sensitivity tier,
  the data classes returned, and the row **count**. It records **no row content,
  no row identifiers, no filters, and no SQL text**. So it tells you *how many*
  rows of *what sensitivity* a past session pulled — a coarse floor on impact if
  you later regret a question — not *which* specific rows.
- **Audit log for mutations** (`app.audit_log`, `system_audit` tool). App-state
  mutations an agent makes — categorization, note, tag, split — land here with
  before/after values and an operation id, and can be reversed
  (`system_audit_undo`). `system_audit` and `moneybin system audit` mask account
  identifiers inside those values, and `sql_query` whole-masks the before/after
  columns; the stored row keeps the full values undo needs. Two caveats: **reads are not written to this table**,
  and **not every write is undoable** — `import_revert` hard-deletes the raw rows
  its batch produced and is recovered only by re-importing the source file, not
  through the undo path. The audit log is a forensic aid for an honest operator,
  not tamper-proof evidence against someone who already holds your key (see
  [audit-log integrity](threat-model.md#audit-log-integrity)).

The two `--output json` reads earlier on this page wrote one privacy-log line
each:

```console
$ uv run moneybin privacy log --last 2
Showing last 2 events (all actors; total matching events unknown)
Returned: 2
┏━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
┃ When                             ┃ Action    ┃ Actor                 ┃ Details                   ┃
┡━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
│ 2026-09-27T16:05:10.573911+00:00 │ tool_call │ cli.categorize_assist │ sensitivity=medium        │
│                                  │           │                       │ classes=description,recor │
│                                  │           │                       │ d_id,txn_type rows=2      │
│ 2026-09-27T16:05:03.347128+00:00 │ tool_call │ cli.sql_query         │ sensitivity=critical      │
│                                  │           │                       │ classes=institution,insti │
│                                  │           │                       │ tution_account_number,rou │
│                                  │           │                       │ ting_number,user_note     │
│                                  │           │                       │ rows=3                    │
└──────────────────────────────────┴───────────┴───────────────────────┴───────────────────────────┘
```

Each timestamp renders whole at this 100-column width. The class lists still wrap mid-token: `classes=institution,institution_account_number,routing_number,user_note` is one value split across three rows.

The SQL text, the account names, and the descriptions those calls returned are
absent — the line carries the tier, the classes, and the row count and nothing
else. On the CLI the line is written by the `--output json` path; a text-mode
read writes none. Every MCP tool call writes one. The flags `privacy log` takes
are in the [`privacy` CLI reference](../reference/cli/privacy.md).

---

## Training and retention

- **By MoneyBin: nothing.** There is no MoneyBin server in the agent path, so
  there is nothing for MoneyBin to store, sell, or train on. Your data stays in
  your local encrypted file.
- **By your provider: governed by your agreement with them.** Tool results that
  reach the model become part of that conversation, and persist in your chat
  history and the provider's logs on whatever terms you accepted when you signed
  up — including whether they may be used for training. MoneyBin cannot change or
  override those terms. If a question would be regrettable in your provider's
  hands, the recall story is the same as for any chat: there is none. Ask the CLI
  instead (no model in the loop), or use a local model.
- **On Claude, tool results are connector content.** Anthropic's [training
  policy](https://privacy.claude.com/en/articles/10023580-is-my-data-used-for-model-training)
  excludes "raw content from connectors (e.g. Google Drive), including remote and
  local MCP servers" from model training, so a MoneyBin tool result on Claude is
  not training data. Two bounds: content you paste into the chat yourself is not
  covered by that exclusion, and the tool results stay in your chat history under
  Anthropic's retention terms. For every other provider, the bullet above governs.
- **Artifacts outlive the chat.** A chart or table your client renders from tool
  results into an artifact is a separate object. Anthropic documents, for artifacts
  built from its own [Personal Finance feature](https://support.claude.com/en/articles/18185620-use-personal-finance-in-claude),
  that a published artifact stays until you delete it, even after the chat is
  deleted. Treat an artifact built from MoneyBin tool results the same way:
  deleting the conversation may not delete it.

---

## Try it on synthetic data first

You do not have to expose a single real row to see how an agent behaves against
MoneyBin. `moneybin demo` builds a complete synthetic profile — accounts,
categorized transactions, a clean `system doctor` — that the agent can drive
exactly like real data. Kick the tires there, watch what the tools return, then
decide what to connect to your real profile.

---

## If that isn't acceptable

Ranked from strongest guarantee to smallest change:

1. **Run a local model** (above) — keep the AI agent, but send nothing to a cloud
   provider. The strongest option that preserves the agent workflow.
2. **Use the CLI instead of the agent.** `moneybin` commands answer from your
   local data with no model in the loop at all. The CLI is a first-class surface,
   not a fallback.
3. **Import from files only, skip Plaid.** OFX/QFX/QBO/CSV/PDF imports never touch
   the network, so nothing reaches the sync broker (see [the threat model on
   Plaid](threat-model.md#plaid-itself-when-you-use-bank-direct-sync)). This alone
   does **not** keep the data off the model provider — the moment you query it
   through an agent, it reaches the provider like any other tool result. Pair it
   with the CLI or a local model (options 1–2) to close that path too.
4. **`moneybin db lock` when you're not actively using the agent.** A locked
   profile can't be opened by a new MCP session at all. On an auto-key profile
   save the key with `db key show` first: `db unlock` re-derives a key only
   from a passphrase ([Database security](database-security.md#lifecycle-commands)).

---

## Verify these claims

MoneyBin is [AGPL-3.0](../licensing.md) — the masking, the classification
contract, the `sql_query` gate, and the per-call log are all in the source tree
under `src/moneybin/privacy/`: the masking transforms in `redaction.py`, the
column classes in `taxonomy.py`, the `sql_query` gate in `sql_query.py`, and the
per-call log in `log.py`. Where this page and that code disagree, the code
governs.

---

## What is not built yet

- **Consent gating.** The consent ledger records grants and revocations; no
  tool's output changes with consent state. To see what a session actually
  pulled, read `moneybin privacy log`.
- **One-time grant expiry.** A grant taken as one-time persists until you revoke
  it. Revoke it yourself with `moneybin privacy revoke <category>`.
- **Verified-local mode.** CRITICAL fields stay masked whatever model the client
  runs against; there is no unmask-when-local switch. For unmasked access, use
  the local operator commands `moneybin db query` / `db shell`, which involve no
  model.
- **Free-text PII scrubbing outside categorization assist.** Notes, descriptions,
  import samples, and audit snapshots are not scanned for account numbers or
  SSNs. Keep such values out of free text, or ask the question on the CLI
  instead of through an agent.
