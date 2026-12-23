# Privacy & AI Trust

> Last updated: 2026-12-21 — narrow AI-egress guarantee and its limits
> Status: Ready — framework spec for MoneyBin's privacy model across all AI data flows.
> Companions: [`privacy-security-roadmap.md`](privacy-security-roadmap.md) (data custody tiers), [`ADR-002: Privacy Tiers`](../decisions/002-privacy-tiers.md) (data custody architecture), [`smart-import-overview.md`](smart-import-overview.md) (pillar F depends on this), [`matching-overview.md`](matching-overview.md) (audit log shared), `CLAUDE.md` Security section, `.claude/rules/security.md`

### Relationship to existing privacy docs

[ADR-002](../decisions/002-privacy-tiers.md) defines MoneyBin's **data custody model** — where data lives at rest (Local Only, Encrypted Sync, Managed). That model was designed before AI-first features were planned. This spec fills the gap: even in the Local Only custody tier, AI features may send data to external services. This spec governs **data in motion** to AI backends — what leaves, how it's minimized, when consent is required, and how every flow is audited. The two models are complementary: custody tiers define where data *lives*; AI trust tiers define how data *moves*.

## Mission

> **Financial data is sensitive. MoneyBin treats every external data flow — whether you initiated it or the system did — as something you should know about and control.**

MoneyBin is an AI-first financial application. AI makes it better — smarter imports, better categorization, conversational analysis. But "AI-first" does not mean "privacy-last." This spec defines how MoneyBin balances the two, honestly and without pretending the tension doesn't exist.

### Governing principles

1. **Minimize by default.** Always try to mask, aggregate, or limit data before it leaves the machine. If a question can be answered with category totals instead of individual transactions, send totals.
2. **Consent when minimization isn't sufficient.** If the question can't be answered with masked data, get the user's consent — at least once per flow category. The user sees what's going, where, and why.
3. **Every byte that leaves has a receipt.** The audit log records what was sent, to which backend, when, and what came back. The user can query it at any time. The log stores metadata, not a second copy of sensitive data.
4. **Capabilities matter alongside privacy.** When a user chooses an AI backend, they should see both the provider's privacy stance and what features it unlocks. MoneyBin does not artificially limit features to the lowest common denominator across providers — it helps the user make an informed choice.
5. **Deterministic code owns the numbers.** LLMs may explain, summarize, or draft prose from already-computed MoneyBin results; they must not be the source of financial calculations, classifications that bypass review, or report truth. Any AI-written summary cites the deterministic result/report/lineage reference it summarizes.

### Enforcing the prose invariant (design inputs for `llm-prose-summaries.md`)

Principle 5 is a contract; the planned `llm-prose-summaries.md` feature is where it gets enforced. Two requirements land there, captured now so they are not lost:

- **Grounding is a code check, not a prompt instruction.** Before an AI-written summary is returned, code verifies that every number (and every named entity) in the prose appears in the cited `result_ref` / retrieved rows. If any figure is not grounded, the summary is refused — not softened, not warned. A prompt that merely *asks* the model to stay grounded is insufficient; the check is mechanical and post-generation.
- **Approved corrections become learned routing overrides.** When a user corrects or approves a generated diagnosis/summary, persist that decision as a routing override consulted *before* generation thereafter — so the same question does not re-earn the same correction. The override is mutable `app.*` user state (audited via a `*Repo`), not baked into a prompt.

## What MoneyBin guarantees when data leaves the machine

This section is the canonical statement of the guarantee. Masking work is
judged against it.

### The threat

MoneyBin runs for one person on their own machine. Showing that person their
own data is not a disclosure. The exposure is data that leaves the machine:
every MCP response and `sql_query` result is read by the AI host and sent to
its model provider, a third party that can keep it in logs and transcripts the
person cannot recall. Logs, bug reports and data at rest are covered by
[`privacy-data-protection.md`](privacy-data-protection.md); public text by
`.claude/rules/branching.md`.

### The guarantee

A value in a field MoneyBin classifies as Critical (account identifiers,
routing numbers, institution account numbers, and composite or unresolved
fields that can carry one) never reaches the AI host in the clear. MCP
responses and `sql_query` results mask it, whole or to its last four
characters, with or without consent.

This guarantee is deliberately narrow. A full account number, together with a
routing number, is enough to attempt unauthorized debits and is slow to
change, and a retained transcript cannot be withdrawn. A last four, an amount,
a description or a date does not enable that, and those are the values AI
features need.

### What it does not cover

- **Identifiers inside free text.** Descriptions, memos, sheet headers, column
  names, file names, status messages and statement text can contain anything
  a person or institution typed. MoneyBin does not promise to find an account
  number written there. MoneyBin never masks a
  value for looking like one, so this applies to every undeclared column.
- **Rows of a Google Sheet the person connected** (`raw.gsheet_seeds` and
  `raw.gsheet_<alias>`). The person chose the sheet, so `sql_query` and saved
  reports return its cells as stored, whatever they hold.
- **Statement content the person consented to disclose.** PDF text sent to the
  AI host, and rows stored from a PDF (`raw.pdf_seeds` and `raw.pdf_<alias>`),
  can carry an account number to the AI host because the person chose it. Those
  rows are refused until the host has a remembered PDF consent, and are
  returned as stored after it. The statement headers and lines saved with a PDF
  layout (`app.pdf_formats`) follow the same consent, masked until it exists.
- **Local output.** CLI output goes to the person running it. An agent with a
  shell can also run the CLI, so CLI masking would not be a boundary anyway.
- **Data the AI host already has**, such as a file the person shared with it
  directly.
- **A compromised machine.** See the honest limitations in
  [`privacy-data-protection.md`](privacy-data-protection.md).

### Applying it to a new field or surface

1. **Does the value leave the machine?** If not, do not mask it.
2. **Is the field built to hold an identifier, or whole source records?**
   Classify it Critical and mask it. Examples: a column filled from a parsed
   account-number slot such as OFX `<ACCTID>`, a column a mapping assigns to
   the account number, or a snapshot of whole parsed rows. Judge the worst
   case by what the field's writers can put there, not by whether one sample
   value looks synthetic.
3. **Is it free text, a label, a name, a header or a message?** Let it pass.
   Do not mask a field because a person could have typed a number into it.
4. **Does masking cost usefulness?** Write down the cost and who pays it. A
   mask that protects only an edge case, and makes the surface worse for every
   normal case, is not worth having.

## Data sensitivity taxonomy

MoneyBin classifies financial data fields into sensitivity tiers. These tiers determine default redaction behavior across all AI data flows.

| Tier | Fields | Default treatment |
|---|---|---|
| **Critical (PII)** | Account numbers, routing numbers, SSNs, full names, addresses, phone numbers | **Always masked.** Never sent unmasked to any external service, even with consent. Replaced with deterministic synthetic values (e.g., `****1234`) or structural placeholders. |
| **High (financial)** | Exact transaction amounts, account balances, income/salary figures, net worth | **Masked by default.** Can be sent unmasked when the user grants tier-2 or tier-3 consent. Masking: round to nearest order of magnitude or replace with synthetic values preserving format. |
| **Medium (behavioral)** | Transaction descriptions, merchant names, memo fields, specific dates | **The signal AI needs.** Format detection can sometimes work with synthetic samples; categorization and analysis cannot. Sent when consent is granted. Can be partially masked (truncated, generalized) for some use cases. |
| **Low (structural)** | Category labels, transaction types (debit/credit), column headers, date formats, institution names, currency codes | **Low privacy risk.** Sent freely in masked/minimized data flows. No consent required. |

The key tension this taxonomy makes explicit: **medium-tier data — descriptions and merchant names — is exactly what makes AI useful for financial analysis.** The spec does not pretend this can always be masked. Instead, it ensures the user knows when it's being shared and has the ability to control it.

## AI data flow tiers

Every path where data might leave the user's machine falls into one of four tiers. The tier determines the consent model.

### Tier 0 — Local only

**Examples:** Heuristic format detection (smart-import pillars A–E), local ML categorization (scikit-learn), auto-rule generation, all SQLMesh transformations, all DuckDB queries.

**Data state:** Never leaves the machine.
**Consent:** None required.
**Audit:** Not logged (no external flow to audit).

### Tier 1 — Masked / minimized

**Examples:** MCP tool returns spending totals by category (no individual transactions). MCP tool returns account count and types (no account numbers). Smart-import sends file structure metadata (column headers, row count, date format patterns) with all values replaced by synthetic data.

**Data state:** Leaves the machine, but critical and high-sensitivity fields are stripped or replaced. Only low-sensitivity and structural data is sent.
**Consent:** None required — the system handles minimization automatically.
**Audit:** Logged in unified `app.audit_log` with `action='ai.external_call'` and `context_json.flow_tier=1` (see §Audit log).

### Tier 2 — User-initiated, real data

**Examples:** MCP tool returns actual transaction descriptions and amounts in response to a user's query ("show me my Amazon purchases last month"). MCP tool returns account balances. Any MCP interaction where the user's question can only be answered with real medium/high-tier data.

**Data state:** Real financial data (descriptions, amounts, dates) sent to the AI backend. Critical fields (account numbers, SSNs) remain masked.
**Consent:** One-time persistent consent per feature category. Fires the first time the feature would send unmasked data. Persists across sessions until explicitly revoked.

**Feature categories for tier-2 consent:**
- `mcp-data-sharing` — MCP tools returning real transaction/account data
- `smart-import-parsing` — Smart Import sending file content to AI for format detection or parsing
- `ml-categorization` — ML categorization service sending descriptions to a cloud model (if using a cloud backend instead of local scikit-learn)
- `matching-overview` — Matching engine sending transaction details to AI for fuzzy matching assistance

**Consent prompt example:**
> MoneyBin MCP tools can share transaction details (descriptions, amounts, dates) with **Anthropic (Claude)** to answer your questions.
>
> **Privacy:** Anthropic does not train on API data. Columns classed as account or routing numbers are always masked. Any other column, a connected spreadsheet's cells included, is shared as stored.
>
> Allow? This can be revoked anytime with `moneybin privacy revoke mcp-data-sharing`. [y/N]

### Tier 3 — Programmatic, real data

**Examples:** Future autonomous AI analysis runs (scheduled spending summaries, anomaly detection) once the in-process cloud rung (separate `AIBackend`) lands.

**Status:** Not used by any v1 surface. The smart-import-pdf path that earlier drafts placed here uses the **bridge-to-driving-agent** model below instead — a different trust shape that doesn't fit the redacted-preview promise.

**Data state:** Real financial data, sent by the system — not in response to a direct user question.
**Consent (when this tier activates):** Per-invocation with redacted preview. Every call shows:
- What will be sent (redacted preview of the actual payload)
- Where it will be sent (backend name and provider privacy stance)
- What response shape is expected (e.g., "column mapping," not raw transactions)

The user confirms, declines, or switches backend each time. No persistent consent for tier 3 in v1. If a single user action would trigger multiple AI calls, the consent prompt covers the full set of calls for that action — not one prompt per internal API call.

### Bridge-to-driving-agent (smart-import-pdf, Phase 2b)

**Examples:** Native-text PDF whose deterministic recipe extraction can't reconcile, or whose saved recipe broke — the document is handed to the same agent the user is *already* driving MoneyBin with, the agent proposes a Recipe + rows, and `import_confirm` ratifies (apply arm in follow-up PR). See `smart-import-pdf.md` Reqs 14–16.

**Trust model — a consented disclosure to an identified AI host.** The recipient is not a third-party backend MoneyBin chose; it is the **AI host** running the user's MoneyBin session. Starting a session with that host is not consent to send it a statement's contents, so the bridge is two-phase: the first response says AI help is needed and carries no document content, and content is released only after a person accepts a plain risk statement (elicitation prompt, agent-relayed approval, CLI flag or prompt, or a remembered grant tied to that host and its vendor-terms version). An approval an agent carries (relay token or CLI flag) covers one request and never creates a remembered grant; only the elicitation prompt or the person's own `moneybin privacy grant --recipient` can. Account numbers, routing numbers and SSNs MoneyBin identified are redacted; everything else is sent as-is. Vendor terms are summarized from a release-shipped registry (`privacy/disclosure.py`). MoneyBin controls only what it emits: a file the user already shared with the host is already there. Full design: [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md), which replaces the earlier "no new egress relationship, no new privacy stance" model.

**Honest egress — no "redacted preview" claim.** The values are the payload. MoneyBin states plainly that proceeding will surface the document's content (text lines + table headers + a small per-table row sample) to the AI host. There is no synthesized-values preview. The only redaction is the narrow, named one: the account numbers, routing numbers and SSNs MoneyBin identified; a Critical value it did not identify can still go out. The user's choice is binary: consent (the host reads the document) or decline, which imports nothing; a statement is never stored as tables instead ([`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2).

**Local-first guarantee (Req 15).** Every native-text PDF that the deterministic rung extracts cleanly imports with **zero network calls and no bridge hand-off**. The bridge is reached only when the deterministic rung produces a bridge-eligible failure (low confidence, replay reconciliation failure, auto-derive reconciliation failure, incomplete balance metadata). Verifiable from the audit log — a `SELECT * FROM app.audit_log WHERE action = 'smart_import_parse'` returns zero rows for a deterministic-only session.

**Consent + audit.** Every consent decision writes a `smart_import_consent` audit row (outcome, `approved_via`, recipient, terms version, file hashes; no content) and increments `moneybin_pdf_disclosure_consent_total`. Every release writes one `smart_import_parse` row carrying the consent reference and increments `moneybin_pdf_bridge_egress_total{outcome="released"}`; nothing is written for a disclosure that did not happen. No silent send: the egress event is recoverable and reportable independently of whether the agent ratifies.

**Consent request, not a notice in the payload.** The first response is a typed, content-free `ai_assistance_required` result carrying the risk statement; `BridgeRequest.transparency_notice` is removed. The agent shows the statement before any content exists to leak.

## Provider profiles

MoneyBin supports multiple AI backends through an abstract `AIBackend` interface. Each provider gets a profile documenting both its privacy stance and its capabilities. Profiles are hardcoded in each MoneyBin release and updated with every major or minor version. For AI hosts (the apps people drive MoneyBin with), the release-shipped registry in `privacy/disclosure.py` carries the vendor terms summary (retention, training use, policy URL, plan caveat) and a `terms_version`; changing that version makes remembered host consent inactive. See [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md) §6.

### Profile schema

Each provider profile includes:

- **Provider name and version** — e.g., "Anthropic (Claude)" with the model used
- **Privacy stance**
  - Data retention policy (e.g., "30-day retention for abuse monitoring, no permanent storage")
  - Training policy (e.g., "API data is never used for training")
  - Compliance certifications (SOC 2, GDPR, etc.)
  - Data residency (where data is processed)
- **Capabilities**
  - MCP Apps support (yes/no)
  - Function/tool calling (yes/no)
  - Vision/image input (yes/no — matters for PDF and image parsing)
  - Structured output / JSON mode (yes/no)
  - Context window size (affects how much of a file can be sent)
  - Streaming support (yes/no)
- **Quality tier** — expected quality for MoneyBin's use cases, based on testing:
  - Format detection accuracy
  - Categorization accuracy
  - Document parsing accuracy
- **Cost model** — per-token, subscription, or free (local)
- **Local?** — whether data stays entirely on the user's machine

### v1 adapters

| Provider | Privacy | Key capabilities | Local? |
|---|---|---|---|
| **Anthropic (Claude)** | No training on API data; 30-day retention for trust & safety | MCP Apps, function calling, vision, structured output, large context | No |
| **OpenAI** | API data not used for training by default (can be confirmed in settings) | Function calling, vision, structured output, JSON mode | No |
| **Ollama** | Fully local — no data leaves the machine | Varies by model; no MCP Apps; context window varies | Yes |

Additional providers (Google Gemini, local llama.cpp, etc.) can be added by implementing the `AIBackend` interface and registering a provider profile.

### Surfacing profiles in consent prompts

When a consent prompt fires (tier 2 or 3), it includes the relevant provider's privacy stance — not just the provider name. The user sees *why* they might trust (or distrust) this provider before deciding. Provider capabilities are surfaced in setup/configuration, not in consent prompts (consent is about privacy, not features).

## Redaction engine

The redaction engine transforms data before it leaves the machine. It is the mechanism that makes tier-1 flows possible and that generates the "redacted preview" for tier-3 consent prompts.

### Design

- **Input:** Raw financial data (DataFrame, dict, or file content) + target tier
- **Output:** Redacted data appropriate for that tier, plus a mapping table for reverse-lookup
- **Deterministic:** Same input → same masked output. Uses seeded hashing (keyed to the user's local profile, never transmitted), not random replacement. This allows the AI's response (which references masked values) to be mapped back to real records.
- **Field-level rules:** Keyed to the data sensitivity taxonomy. Each field has a redaction strategy per tier:

| Field | Tier 1 (masked) | Tier 2/3 (consented) |
|---|---|---|
| Account number | `****1234` (last 4 preserved) | `****1234` (always masked — critical tier) |
| Amount | Synthetic (e.g., `$12.34`) | Real value |
| Description | `DESCRIPTION_001` | Real value |
| Date | Shifted (preserve format, offset by random-but-consistent days) | Real value |
| Category | Real value (low sensitivity) | Real value |
| Institution name | Real value (low sensitivity) | Real value |

- **What the user sees is what gets sent.** The redacted preview in tier-3 consent prompts is generated by the same engine that produces the actual payload. No divergence.

### Open design question

**Redaction for format detection specifically.** Can Smart Import pillar F's format detection work with fully synthetic sample rows (tier 1), or does it need real descriptions and amounts (tier 2) to detect patterns like European decimal commas, institution-specific description formats, or date ambiguity (MM/DD vs DD/MM)? Deferred to `smart-import-tabular.md` — the answer depends on the detection algorithm's sensitivity to real vs synthetic data.

## Audit log — "the receipt"

Every external AI call is recorded. The audit log is a user-facing feature, not just infrastructure — it's how the user "checks the receipt."

### Storage: unified `app.audit_log`

AI-call audit rows live in the unified `app.audit_log` defined by [`transaction-curation.md`](transaction-curation.md) §Data Model — there is no separate `app.ai_audit_log` table. One audit surface, one retention story; AI-specific metadata rides `context_json`. Rows produced by AI calls use `action='ai.external_call'`; the per-row contract:

| `app.audit_log` column | AI-call value |
|---|---|
| `audit_id` | UUID for this audit entry |
| `occurred_at` | Equivalent of the legacy `timestamp` column |
| `actor` | The feature initiating the call (e.g., `smart_import_parse`, `mcp_transaction_query`) — equivalent of the legacy `feature` column |
| `action` | `ai.external_call` |
| `target_schema` / `target_table` / `target_id` | The entity the call was about, when scoped (e.g., one transaction). NULL for cross-cutting calls. |
| `before_value` / `after_value` | Generally NULL — AI calls don't mutate row state directly. Used when an AI-driven update writes through a service that captures before/after. |
| `context_json` | AI-specific fields, conventions below |

#### `context_json` conventions for `action='ai.external_call'`

| Key | Type | Notes |
|---|---|---|
| `flow_tier` | integer | 1, 2, or 3 (tier 0 is not logged — no external flow) |
| `backend` | string | Provider used (`anthropic`, `openai`, `ollama`, …) |
| `model` | string | Specific model (`claude-sonnet-4-6`, `gpt-4o`, `llama3`, …) |
| `data_sent_summary` | string | Human-readable summary: row count, field list, redaction level. NOT the payload. |
| `data_sent_hash` | string | SHA-256 of the actual payload — forensic verification without retention. |
| `response_summary` | string | What came back: schema/shape, not content. |
| `consent_reference` | string | FK to the `app.ai_consent_grants` row that authorized the call. |
| `user_initiated` | boolean | True for direct MCP queries; false for system-initiated calls (Smart Import). |

The audit consumer described here is not registered. The standard privacy log
projection is `privacy(view="log")`; it reads JSONL privacy-event records rather
than the `app.audit_log` rows described above.

### Why no payload storage

The audit log stores metadata, not data. Storing the actual payload would:
- Create a second copy of sensitive financial data in a less-protected location
- Make the audit log itself a privacy liability
- Grow large quickly with file-based smart-import calls

The `data_sent_hash` allows forensic verification ("was this specific payload sent?") without retaining the payload.

### User interface

- **CLI:** `moneybin privacy audit [--last N] [--feature X] [--backend Y] [--since DATE]`
- **MCP:** `privacy(view="log")` for the cursor-paginated privacy-event stream.
- **Example output:**
  ```
  2026-04-17 14:32:01 | tier 3 | smart_import_parse | anthropic/claude-sonnet-4-6
    Sent: 5 sample rows (descriptions, dates, amounts — account numbers masked)
    Received: column mapping (8 columns detected)
    Consent: per-invocation #a1b2c3

  2026-04-17 14:15:22 | tier 2 | mcp_transaction_query | anthropic/claude-sonnet-4-6
    Sent: 23 transactions (descriptions, amounts, dates)
    Received: spending analysis response
    Consent: mcp-data-sharing (granted 2026-04-10)
  ```

## MCP field minimization

The MCP server returns structured data to the AI host. This section defines how MCP tools minimize returned fields and classify the data they do expose.

### Tool-level sensitivity declarations

Static MCP tools derive sensitivity from the data classes on their typed response
payloads. Tools whose projection varies at runtime opt into dynamic classification
and declare a maximum ceiling. For example,
`reports` classifies dynamically because catalog and executed-report projections
differ, while `transactions` is statically high. `accounts` and `reports` declare
maximum critical because some validated views can carry critical fields before
masking. Classification and critical-field masking are enforced now; global consent
enforcement and automatic degraded responses remain deferred.

High-sensitivity responses include financial amounts and balances. Critical fields
remain masked independently of the deferred global-consent gate.

### Response filtering (deferred)

> **Ledger shipped; enforcement gate deferred.** The `app.ai_consent_grants`
> table, `ConsentService` (grant/revoke/status/log), and the
> `moneybin privacy grant/revoke/revoke-all/status/log` CLI commands and
> `privacy_consent_set` and `privacy` MCP tools ship the consent state-set and
> read projections. The degrade-to-aggregate
> enforcement gate described below lands when a consumer actively needs it
> (hosted multi-user deployment or a direct cloud-AI feature). Always-on
> CRITICAL masking shipped in PR 2 and is already enforced.

The deferred target is for an ungranted medium/high request to return an
aggregate response or refusal with a consent action, while a granted request
returns the classified payload. This behavior is **not active today**.
Critical-tier fields remain masked today independently of the consent ledger.

### Aggregation preference

MCP tools prefer returning the minimum data needed to answer the query:
- "How much did I spend on groceries?" → total (low sensitivity, no consent needed)
- "Show me my grocery transactions" → row-level list (high sensitivity; future consent-policy target)
- "What's my checking account number?" → masked `****1234` (critical fields always masked)

## Consent management

### Schema: `app.ai_consent_grants`

| Column | Type | Description |
|---|---|---|
| `grant_id` | `VARCHAR PRIMARY KEY` | Unique identifier |
| `feature_category` | `VARCHAR` | e.g., `mcp-data-sharing`, `smart-import-parsing` |
| `backend` | `VARCHAR` | Provider this consent applies to |
| `granted_at` | `TIMESTAMPTZ` | When consent was given |
| `revoked_at` | `TIMESTAMPTZ` | When revoked; NULL if active |
| `grant_prompt` | `TEXT` | The exact prompt text the user saw and agreed to |
| `consent_mode` | `VARCHAR` | `persistent` or `one-time` |

### CLI commands

- `moneybin privacy status` — shows active consent grants, configured backend, and consent_policy
- `moneybin privacy grant <category>` — grant consent (`--backend`, `--mode persistent|one-time`, `--yes`)
- `moneybin privacy revoke <category>` — revoke a specific consent; takes effect immediately (`--backend`, `--yes`)
- `moneybin privacy revoke-all` — revoke all consents; nuclear option (`--yes`)
- `moneybin privacy log [--last N] [--actor NAME]` — query recent privacy-log events (see Audit Log section)

### MCP tools

- `privacy(view="status")` — returns active consents and backend info. Status
  does not accept pagination overrides.
- `privacy(view="log", limit=..., cursor=...)` — reads the exact,
  cursor-paginated privacy-event stream.
- `privacy_consent_set(categories=[...], state="granted", backend=..., mode=...)`
  atomically declares grants for one or more feature categories.
- `privacy_consent_set(categories=[...], state="revoked", backend=...,
  confirmation_token=...)` revokes one or more categories. Revocation requires
  payload-bound confirmation; `mode` is not valid for this state.

### Deferred config override

For maximum-paranoia users:

```
MONEYBIN_AI__CONSENT_POLICY=strict
```

This proposed `strict` mode would require per-invocation consent and disable
persistence. It is a target contract, not a currently enforced configuration.

## Configuration model

New `AIConfig` section in `MoneyBinSettings`, following the existing pattern (`DatabaseConfig`, `SyncConfig`, etc.):

```python
class AIConfig(BaseModel):
    """AI backend and privacy configuration."""

    model_config = ConfigDict(frozen=True)

    default_backend: str | None = Field(
        default=None,
        description="Default AI backend (anthropic, openai, ollama). None = AI features disabled.",
    )
    consent_policy: Literal["standard", "strict"] = Field(
        default="standard",
        description="standard: tier-2 consent persists. strict: all AI calls prompt every time.",
    )


class AnthropicConfig(BaseModel):
    """Anthropic (Claude) backend configuration."""

    model_config = ConfigDict(frozen=True)

    api_key: SecretStr | None = Field(default=None, description="Anthropic API key")
    model: str = Field(
        default="claude-sonnet-4-6", description="Model to use for AI features"
    )


class OpenAIConfig(BaseModel):
    """OpenAI backend configuration."""

    model_config = ConfigDict(frozen=True)

    api_key: SecretStr | None = Field(default=None, description="OpenAI API key")
    model: str = Field(default="gpt-4o", description="Model to use for AI features")


class OllamaConfig(BaseModel):
    """Ollama (local LLM) backend configuration."""

    model_config = ConfigDict(frozen=True)

    base_url: str = Field(
        default="http://localhost:11434", description="Ollama server URL"
    )
    model: str = Field(default="llama3", description="Model name")
```

Environment variables follow the existing `MONEYBIN_` prefix with `__` nesting:

```bash
MONEYBIN_AI__DEFAULT_BACKEND=anthropic
MONEYBIN_AI__ANTHROPIC__API_KEY=sk-ant-...
MONEYBIN_AI__CONSENT_POLICY=standard
MONEYBIN_AI__OLLAMA__MODEL=llama3
```

When `default_backend` is `None` (the default), all AI-dependent features gracefully degrade: Smart Import falls back to heuristic-only; MCP tools return what they can without AI enrichment; ML categorization uses local scikit-learn only.

## Verified-local mode (deferred target)

The following describes a deferred provider-policy target. MoneyBin does not
currently change consent enforcement or critical masking based on a configured
local backend.

### What changes in verified-local mode

| Concern | Cloud backend | Verified-local backend |
|---|---|---|
| **Tier-2 consent** | One-time persistent consent required per feature category | **Skipped** — data stays on the machine; no consent gate needed |
| **Tier-3 consent** | Per-invocation with redacted preview | **Skipped** — still logged in audit log, but no confirmation prompt |
| **Critical-field masking** | Always masked (invariant for cloud) | **Optional** — user can set `MONEYBIN_AI__LOCAL_UNMASK_CRITICAL=true` to send account numbers, SSNs, etc. to the local model unmasked. Default is still masked. |
| **Redaction engine** | Always runs at the appropriate tier | Runs unless `LOCAL_UNMASK_CRITICAL` is enabled, in which case all fields are sent as-is |
| **Audit log** | Full logging | **Still logged** — even local calls get audit entries, but marked `backend_local=true` |

### Verification

A backend is verified-local when:
1. The provider type is explicitly local (e.g., `ollama`, `llama-cpp`)
2. The configured `base_url` resolves to a loopback address (`127.0.0.1`, `::1`, `localhost`)

A backend on `192.168.x.x` or a remote hostname is NOT verified-local — it's a network service that happens to be nearby. The distinction matters: "local" means "on this machine, in this process or a process only this user controls."

### Why this matters

The target rationale is awareness and control, not restriction: once verified-local provider policy ships, data that genuinely never leaves the machine should not incur cloud-egress consent friction. Until then, this section defines intended behavior only; it is not an active masking or consent bypass.

## Open questions

- **MCP Apps and provider capability framing.** MCP Apps currently requires Anthropic. The provider profile documents this as a capability. How should this be presented to users — as a neutral capability difference, or with guidance? The spec should avoid appearing to recommend a provider while being honest about feature gaps.
- **Redaction for format detection.** Deferred to `smart-import-tabular.md`. The detection algorithm's sensitivity to real vs synthetic data determines whether format detection is tier 1 (masked) or tier 2 (consent needed).
- **Future: per-provider consent.** v1 ties consent to feature categories, not providers. If a user consents to `mcp-data-sharing` with Anthropic, does that consent transfer when they switch to OpenAI? Probably not — different privacy stances. Future enhancement: consent is per (category, provider) tuple.
