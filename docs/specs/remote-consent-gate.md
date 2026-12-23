# Feature: Remote Consent Gate

## Status

draft

Two product choices are still open and are marked **Open** below. The rest of
the document follows the recommended answer to each.

## Goal

An AI app that reaches MoneyBin over a network receives no Medium- or
High-sensitivity data until the person has granted that app consent. Critical
values stay masked with or without it.

## Background

- [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md): sensitivity tiers, the
  `mcp-data-sharing` category, and the guarantee about data leaving the machine.
- [`mcp-architecture.md`](mcp-architecture.md): the target flow this replaces.
- [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md): the first enforced
  consent, and the source of the rule that an agent cannot grant itself
  standing access.
- [`privacy-data-classification.md`](privacy-data-classification.md): how a
  response or a query gets its tier.

Classification, Critical masking, the consent ledger and its grant, revoke,
status and log surfaces already ship. No tool's output depends on an
`mcp-data-sharing` grant today.

## Requirements

### Who is gated

1. The gate applies to every call that arrives over a network transport
   (`streamable-http`, `sse`), and to any call whose transport is unknown.
2. **Open: local apps.** Recommended: `stdio` calls are not gated. Installing
   MoneyBin into a local AI app is the person's sharing decision. The docs state
   that a local app receives Medium and High data with no consent step.
3. A network call with no authenticated caller can never satisfy the gate, so
   `--insecure` transports return Low data only.

### What an ungranted call gets

4. **Open: refusal or totals.** Recommended: refuse. The response is the
   standard error envelope with code `privacy_sharing_consent_required`, no data,
   a one-sentence reason and the command that grants consent. It contains no
   counts, dates, names or amounts from the withheld result.
5. Low responses are unaffected: the report catalog, the schema, consent status,
   category names and record counts still work.
6. A mixed response is refused whole. MoneyBin does not remove the Medium and
   High fields and return the rest, because a partial answer can read as a
   complete one.
7. The totals-only design in `mcp-architecture.md` is retired. Report totals such
   as `total_spend` are declared `TXN_AMOUNT` (High), so sending them without
   consent would contradict the classification.

### When the gate decides

8. A tool that writes is decided **before it runs**, from its declared tier.
   Deciding afterwards would commit the write and then report a refusal.
9. A tool with a static tier of Medium or higher is also decided before it runs.
10. A read that classifies per call runs first and is decided on the tier it
    returned, before any of its content is sent.
11. If a per-call read fails without consent, its error keeps the code and drops
    the message, hint and details, which can quote stored values.
12. Consent is read from the ledger on every call and checked again immediately
    before release. It is never cached. A revocation applies to the next
    response, including one already being prepared.
13. If the ledger cannot be read, the call is refused.

### SQL and reports

14. For `sql_query` and saved reports, the gate uses the highest tier of **every
    column the query reads**, including `WHERE`, `JOIN`, `HAVING` and `ORDER BY`.
    The output tier is not enough: `SELECT COUNT(*) … WHERE amount > 500` returns
    a Low count and answers a question about an amount. Critical masking
    accepts that limit because the caller is the database owner's own agent; a
    remote caller without consent is not.
15. An undeclared `raw` or `prep` column counts as High for the gate. It is
    stored as Low only because nothing states what it holds.
16. A query whose columns cannot be resolved is refused.
17. PDF rows still need PDF consent as well. An `mcp-data-sharing` grant does not
    open them.

### Granting and revoking

18. A grant binds the category, the profile, the authenticated person and the AI
    app the authentication layer verified. The name an app reports about itself
    is not enough. Consent for one app never covers another.
19. A grant covers Medium and High together and lasts until revoked. One-time
    mode is refused for remote grants: the ledger records it but never expires it.
20. Only the person can grant: at an interactive terminal with
    `moneybin privacy grant mcp-data-sharing --recipient <app>`, or by answering
    a prompt MoneyBin sends through the client. `privacy_consent_set` refuses to
    grant from a gated call, and an approval an agent relays is refused.
21. Revoking needs no grant and works from the CLI or MCP.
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
    G -->|No| W{Writes, or static tier<br/>Medium or higher?}
    W -->|"Static tier Low"| RUN3[Run and return]
    W -->|"Tier Medium or higher"| NO[Refuse before running]
    W -->|"Per-call read"| D[Run, then check the tier]
    D -->|Low| OK
    D -->|"Medium or higher"| NO2[Refuse, drop the content]
```

A write that already ran under a grant revoked mid-call returns its outcome code
and operation id without the withheld fields, so the caller does not retry it.

**One gate.** It lives in the `mcp_tool` decorator, which every registered tool
passes through, so a new tool is covered without opting in. A test enumerates
the registry and fails if a tool or resource bypasses it.

**The caller seam.** The gate asks for a verified caller: subject, app and
session. Until authenticated transport supplies one, the answer is always "none"
and Requirement 3 applies. The gate can therefore ship and be tested before
authenticated transport does.

**The ledger.** `mcp-data-sharing` rows use the existing `ai_host` recipient kind
with a `remote:` key. The PDF gate's lookup becomes shared, with the category as
an argument, rather than gaining a second copy.

## Implementation Plan

### Key Decisions

| Decision | Chosen | Alternative and why not |
|---|---|---|
| Ungranted response | Refuse (**Open**) | Totals: they are High data, every tool needs a second form, and free-form SQL still has to refuse |
| Local apps | Not gated (**Open**) | Gate them too: stops every existing local setup until its owner grants consent |
| Placement | Decorator | Per tool: one missed tool is a leak |
| SQL tier | Every column read | Output columns: a filter can answer questions about hidden values |

### Files to Modify

- `src/moneybin/mcp/decorator.py`: call the gate before and after the tool.
- `src/moneybin/mcp/pdf_disclosure.py`: share its host and grant lookup.
- `src/moneybin/services/consent_service.py`: host grants for a second category.
- `src/moneybin/privacy/sql_query.py`, `sql_lineage.py`: tier of all columns read.
- `src/moneybin/privacy/log.py`, `metrics/registry.py`: the audit fields and counter.
- `src/moneybin/cli/commands/privacy/`: `--recipient` for `mcp-data-sharing`.
- Docs that say the gate is deferred, including `docs/guides/what-the-ai-sees.md`
  and `docs/guides/threat-model.md`.

## MCP Interface

No tool is added. `privacy(view="status")` lists remote grants, and the server
instructions say that a remote app needs consent for Medium and High data.

## Testing Strategy

- Every registered tool, called over a network transport without a grant,
  returns Low data or the refusal. Canary amounts, merchants, dates and notes
  appear in no response, error, prompt, log or audit row.
- A refused write leaves the database unchanged.
- A filter, join, sort or aggregate over a withheld column is refused.
- A grant for another app, person, profile, category or terms version is refused.
- Revocation between the first check and release withholds the result.
- An unreadable ledger, a missing caller and an unknown transport are refused.
- `stdio` behavior is unchanged.
- With a grant, Critical values are still masked and PDF rows still need PDF
  consent.

## Dependencies

Authenticated transport supplies the verified caller. No new package.

## Out of Scope

- Authentication, transport and the local unlock step.
- Asking for consent on every call (`MONEYBIN_AI__CONSENT_POLICY=strict`).
- Changing the classification of any column.
- Relaxing Critical masking.
