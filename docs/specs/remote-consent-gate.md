# Feature: Remote Consent Gate

## Status

implemented

## Goal

An AI app that reaches MoneyBin over a network receives no Medium- or
High-sensitivity data until the person has granted that app consent. Critical
values stay masked with or without it.

## Background

- [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md): sensitivity tiers, the
  `mcp-data-sharing` category, and the guarantee about data leaving the machine.
- [`mcp-architecture.md`](mcp-architecture.md): where the gate sits.
- [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md): the first enforced
  consent, and the source of the rule that an agent cannot grant itself
  standing access.
- [`privacy-data-classification.md`](privacy-data-classification.md): how a
  response or a query gets its tier.

The consent ledger, classification and Critical masking came first; this gate is
what makes an `mcp-data-sharing` grant decide a response. The remote transport
identifies the app independently of the profile owner. An unverified app can
receive Low data only.

## Requirements

### Who is gated

1. The gate applies to every call that arrives over a network transport
   (`streamable-http`, `sse`), and to any call whose transport is unknown.
2. `stdio` calls are not gated. Installing
   MoneyBin into a local AI app is the person's sharing decision. The docs state
   that a local app receives Medium and High data with no consent step.
3. A network call with no authenticated caller can never satisfy the gate, so
   `--insecure` transports return Low data only.

### What an ungranted call gets

4. The call is refused. The response is the standard error envelope with code `privacy_sharing_consent_required`, no data,
   a one-sentence reason and the command that grants consent. It contains no
   counts, dates, names or amounts from the withheld result.
5. This gate allows Low responses such as consent status, category names and
   record counts. The report catalog qualifies until it lists a saved report
   whose name and description the person wrote. Local schema discovery still
   works. [Authenticated remote MCP](authenticated-remote-mcp.md) withholds
   schema discovery until its runtime metadata is classified.
6. A mixed response is refused whole. MoneyBin does not remove the Medium and
   High fields and return the rest, because a partial answer can read as a
   complete one.
7. There is no totals-only response. Report totals such
   as `total_spend` are declared `TXN_AMOUNT` (High), so sending them without
   consent would contradict the classification.

### When the gate decides

8. A tool that writes is decided **before it runs**, from its declared tier.
   Deciding afterwards would commit the write and then report a refusal.
9. A tool with a static tier of Medium or higher is also decided before it runs.
10. A read that classifies per call runs first and is decided on the tier it
    returned, before any of its content is sent.
11. If any ungranted call fails, its error keeps the code and drops the message,
    hint, details and recovery actions, which can quote stored values. That
    includes a Low write, whose error may list candidates. The gate's own
    refusals keep their text: it quotes nothing stored.
12. Consent is read from the ledger on every call and checked again immediately
    before release. It is never cached. A revocation applies to the next
    response, including one already being prepared.
13. If the ledger cannot be read, the call is refused.

### SQL and reports

14. For `sql_query` and every report (built-in, extension or saved), the gate uses the highest tier of **every
    column the query reads**, including `WHERE`, `JOIN`, `HAVING` and `ORDER BY`.
    The output tier is not enough: `SELECT COUNT(*) … WHERE amount > 500` returns
    a Low count and answers a question about an amount. Critical masking
    accepts that limit because the caller is the database owner's own agent; a
    remote caller without consent is not.
15. An undeclared `raw` or `prep` column counts as High for the gate. It is
    stored as Low only because nothing states what it holds.
16. A query whose columns cannot be resolved is refused. So is one that reads
    columns without naming them: a whole-row value, `NATURAL JOIN`, `COLUMNS(...)`,
    `PIVOT`, `SUMMARIZE`, `#1` positions, or a table function.
17. PDF rows still need PDF consent as well. An `mcp-data-sharing` grant does not
    open them.

### Granting and revoking

18. A grant binds the category, the profile and the AI app the authentication
    layer verified. The name an app reports about itself is not enough. Consent
    for one app never covers another. The ledger lives in the profile's own
    database, so the authentication layer supplies a verified caller only for the
    person who owns the profile; anyone else counts as no caller.
19. A grant covers Medium and High together and lasts until revoked. One-time
    mode is refused for remote grants: the ledger records it but never expires it.
20. Only the person can grant. The main path is an Allow or Decline step on
    MoneyBin's own screen while the person connects the app. It names the app and
    what it will receive. Decline still connects, with Low data only. The grant
    is stored apart from the sign-in, so it can be revoked without disconnecting.
    Authenticated transport delivers this step. The fallback, after a decline or
    a revocation, is `moneybin privacy grant mcp-data-sharing --recipient <app>`
    at an interactive terminal. `privacy_consent_set` refuses to grant from a
    gated call, and an approval an agent relays is refused.
21. Revoking needs no grant and works from the CLI or MCP. Undoing a revocation
    never restores an app's grant, because an agent can call undo.
22. A grant for an AI backend (`--backend`) or a local app never satisfies the
    gate. A change to the vendor's summarized terms or to the redaction policy
    makes a grant inactive, as it does for PDF consent.

### Audit

23. Each gated call's privacy-log event adds the decision (`not_required`,
    `allowed` or `refused`), the grant id when allowed, and the recipient key.
    It never records query text, arguments or withheld counts.
24. `moneybin_mcp_sharing_consent_total{decision}` counts decisions.

## Design

```mermaid
flowchart TD
    C[Tool call] --> T{Network or<br/>unknown transport?}
    T -->|No| RUN[Run, mask Critical, return]
    T -->|Yes| G{Active grant for this<br/>person, app and profile?}
    G -->|Yes| RUN2[Run and mask Critical]
    RUN2 --> G2{Grant still active?}
    G2 -->|Yes| OK[Return]
    G2 -->|No| D
    G -->|No| W{Declared tier?}
    W -->|"Low write or read"| RUN3[Run and return]
    W -->|"Write or static read,<br/>Medium or higher"| NO[Refuse before running]
    W -->|"Read judged per call"| D[Run, then check the tier]
    D -->|Low| OK
    D -->|"Medium or higher"| NO2[Refuse, drop the content]
```

A write that already ran under a grant revoked mid-call returns `ok`, its
operation id and `result_withheld: true`, so the caller does not retry it.

**One gate.** It lives in the `mcp_tool` decorator, which every registered tool
passes through, so a new tool is covered without opting in. Resources and prompts
do not pass through it and hold no rows. A test enumerates the registry and fails
if a tool or resource bypasses it.

**Verifying the app.** After successful code exchange, MoneyBin recognizes
Claude only when the exchanged code and the stored client registration agree
on the client ID and the sole registered callback is
[Claude’s documented HTTPS callback](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp),
`https://claude.ai/api/mcp/auth_callback`. The code must use that same URL.
The encrypted connection record preserves this decision through refresh.
An unknown, shared, loopback or mixed callback set needs independent client
verification. Without that proof, Requirement 3 applies. App names and upstream
identity claims cannot select a sharing grant.

**Browser connection review (MB-32 and MB-397).** The trusted launcher retains
one `moneybin.services.remote_access.review.ConnectionReview` for an expiring
setup attempt. It must first correlate the OAuth result to that attempt, the
selected profile, the expected assistant and the running generation. An
unattributed callback or a newly appearing catalog row alone is insufficient.
The local wizard owns browser authentication, CSRF protection and cancellation.
No public MCP method or generic control proxy may create a review.

**Scope of the implemented flow.** The steps below describe the current report
grant. The [remote MCP contract](authenticated-remote-mcp.md#one-assistant-connection-per-profile)
extends the same review to financial operations. The owner must see the
verified assistant, profile, disclosures and supported changes before Allow.
A disclosure record alone never permits a mutation. Recheck the operation,
current grant and disclosure at their enforcement points. Require fresh review
for wider terms. Sharing a connector with AI Data adds no authority.

- `review()` returns the recipient, profile, read operations, classes, purpose,
  duration for each choice, review expiry, standing disclosure and opaque revision. Display these together in
  the connection flow. The existing disclosure applies to the host across the
  profile. Each connection has its own narrower limits.
- `decide(attempt=…, revision=…, choice=…)` takes the attempt from the trusted
  session. The browser supplies only the revision and `allow` or `decline`.
  Both choices keep the device locked if it was locked. Allow enables report
  reads covering amounts, balances and income and records any missing standing
  disclosure. MoneyBin remembers Allow until revoked for this verified
  connection only. Previously timed approvals still expire. Decline permits
  time-limited Low report reads only, preserving any existing
  app consent. Neither action grants writes or SQL access. A report filter must
  also stay within the connection's approved input classes.
- `close()` cancels a pending review. For a stale review, start a new review.
  After submission the connection grant and the host ledger are separate
  writes. A lost acknowledgement, cancellation during a write or a failed
  readback can leave a partial decision. On `DecisionUnconfirmedError`, show
  the owner the current connection and sharing state before recovery. Never
  replay the decision, automatically grant access or silently withdraw a
  shared consent. A new attempt requires a fresh connection if the old one
  has already been approved or revoked.

For ChatGPT, the worker uses [OpenAI's signed client authentication](https://developers.openai.com/plugins/build/auth#client-identification).
The passkey identifies the owner. FastMCP advertises issuer identification,
so the client ID `https://chatgpt.com/oauth/client.json` pairs exclusively with
`https://chatgpt.com/connector_platform_oauth_redirect`. For callback-specific
client IDs, the redirect must carry the same callback ID on `chatgpt.com`.
MoneyBin requires a fresh
`private_key_jwt` at code exchange and refresh, verified against the named
key from `https://chatgpt.com/oauth/jwks.json`. An unsigned registration,
display name or callback alone cannot identify ChatGPT. The browser can
review the paired connection only after exchange succeeds. The receipt grants
no financial access. ChatGPT has its own `remote:chatgpt` sharing consent.

**Sending the result.** MoneyBin rechecks the same grant before sending headers
and again before the response body. If it was withdrawn, replaced or cannot be
read, the protected body stays local.

**The ledger.** `mcp-data-sharing` rows use the existing `ai_host` recipient kind
with a `remote:` key. The PDF gate and this one share a lookup that takes the
category as an argument.

## Implementation Plan

### Key Decisions

| Decision | Chosen | Alternative and why not |
|---|---|---|
| Ungranted response | Refuse | Totals: they are High data, every tool needs a second form, and free-form SQL still has to refuse |
| Where the person consents | While connecting the app | A separate terminal command first: too much friction for a step every remote user takes. A prompt sent through the client: the remote app draws it, so it could answer it |
| Local apps | Not gated | Gate them too: stops every existing local setup until its owner grants consent |
| Placement | Decorator | Per tool: one missed tool is a leak |
| SQL tier | Every column read | Output columns: a filter can answer questions about hidden values |

### Files

- `src/moneybin/mcp/sharing_consent.py`: the gate and the caller seam.
- `src/moneybin/mcp/decorator.py`: call the gate before and after the tool.
- `src/moneybin/services/consent_service.py`: host grants for a second category.
- `src/moneybin/privacy/sql_query.py`, `sql_lineage.py`: tier of all columns read.
- `src/moneybin/privacy/log.py`, `metrics/registry.py`: the audit fields and counter.
- `src/moneybin/cli/commands/privacy/`: `--recipient` for `mcp-data-sharing`.
- `src/moneybin/reports/_framework/`: judge a report's SQL before it runs.
- `src/moneybin/repositories/consent_repo.py`, `services/undo_service.py`: undo
  never restores an app's grant.

## MCP Interface

No tool is added. `privacy(view="status")` lists remote grants, and the server
instructions say that a remote app needs consent for Medium and High data.

## Testing Strategy

- Every registered tool, called over a network transport without a grant,
  returns Low data or the refusal. Canary amounts, merchants, dates and notes
  appear in no response, error, prompt, log or audit row.
- A refused write leaves the database unchanged.
- A filter, join, sort or aggregate over a withheld column is refused.
- A grant for another app, category, transport or terms version is refused.
- Revocation between the first check and release withholds the result.
- An unreadable ledger, a missing caller and an unknown transport are refused.
- `stdio` behavior is unchanged.
- With a grant, Critical values are still masked and PDF rows still need PDF
  consent.

## Dependencies

Authenticated transport supplies the verified caller and the Allow step. No new
package.

## Out of Scope

- Authentication, transport and the local unlock step.
- Asking for consent on every call (`MONEYBIN_AI__CONSENT_POLICY=strict`).
- Changing the classification of any column.
- Relaxing Critical masking.
