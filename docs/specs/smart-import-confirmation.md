# Feature: Smart Import — Confirmation & Confidence Contract

> Last updated: 2026-05-24 — initial draft from brainstorm.
> Companions: [`smart-import-overview.md`](smart-import-overview.md) (umbrella; this spec realizes the deferred `import_confirm` tool and the "no silent failure" success criterion), [`smart-import-tabular.md`](smart-import-tabular.md) (column-mapping engine `map_columns`; this spec adds the confirm gate the tabular Goal already promised), [`smart-import-pdf.md`](smart-import-pdf.md) (PDF extraction + bridge; **consumes this spec's contract** instead of re-deriving `import_confirm`), [`connect-gsheet.md`](connect-gsheet.md) (gsheet connect/reconnect confidence gates; aligned to the shared bands here), [`surface-design.md`](../../.claude/rules/surface-design.md) (operation-shape taxonomy; the `_confirm` verb), [`moneybin-mcp.md`](moneybin-mcp.md) / [`moneybin-cli.md`](moneybin-cli.md) (surface specs), [`moneybin-capabilities.md`](moneybin-capabilities.md) (capability map), [`data-recovery-contract.md`](data-recovery-contract.md) (audit-log undo, the recovery counterweight).

## Status
<!-- draft | ready | in-progress | implemented -->
in-progress

## Goal

Make "confirm the columns before they land" a single, coherent trust step shared by
every smart-import channel — tabular (CSV/TSV/Excel/Parquet), Google Sheets, and PDF.
Today each channel detects a column mapping with the same engine but treats the result
differently: tabular waves a medium-confidence guess through with a log warning, gsheet
blocks medium until `--yes`, and PDF (landing separately) carries a third, continuous
confidence model inherited from the cut W-2 extractor. This spec replaces those three
divergent behaviors with **one confidence contract and one confirm flow**, so a user or
agent gets the same trust guarantee regardless of where the file came from:

> **Nothing lands unconfirmed on first contact; a confirmed layout is reused silently;
> recovery from a wrong guess is one obvious step away.**

This spec is the **source of truth** for the shared confirm contract: the confidence
representation, the `import_confirm` tool signature, and the channel-agnostic
`resolve_or_confirm` service primitive. `smart-import-pdf.md` is amended to reference it
(see [Cross-spec amendments](#cross-spec-amendments)); the PDF extractor still ships
first, implementing this shared shape rather than a PDF-only one.

## Background

- [`smart-import-overview.md`](smart-import-overview.md) — the umbrella already named
  an `import_confirm` MCP tool and a propose→review→confirm wizard as v1 surface
  (Resolved questions, "MCP Apps wizard timing"), and lists "No silent failures" /
  "Graceful degradation" as success criteria. Both were deferred when the magic-first
  flow shipped. This spec realizes them.
- [`smart-import-tabular.md`](smart-import-tabular.md) — its Goal states the engine
  "presents it for confirmation, and saves the result for next time." The save-format
  half shipped (`app.tabular_formats`); the **present-for-confirmation half did not** —
  only an opt-in, read-only `moneybin import preview` exists. This spec closes that
  spec-vs-code drift and reuses `map_columns` unchanged underneath the new contract.
- [`smart-import-pdf.md`](smart-import-pdf.md) — `ready`, ships first. It assumes
  `import_preview` → `import_confirm` and "matching the tabular confirm flow," and its
  **bridge rung** has the driving agent hand back a recipe + extracted rows — a genuine
  data-carrying confirmation that cannot collapse into a flag. That requirement is what
  makes `import_confirm` (a `_confirm`-shaped tool) the right cross-channel primitive,
  not a tabular-only convenience.
- [`connect-gsheet.md`](connect-gsheet.md) — already the most evolved confirm story:
  `connect` detects, gates on confidence (`--yes` / `--column-mapping`), pins a
  per-connection mapping, and refuses on drift. It keeps its `connect`/`reconnect`
  lifecycle verbs; only its confidence policy aligns to the shared bands here.
- [`surface-design.md`](../../.claude/rules/surface-design.md) — the `_confirm` verb
  (added in #221) is defined for "accept or override an interactively-presented proposal
  (terminal step of a propose→review→confirm workflow)," with `import_confirm` as its
  example. Distinct from `_commit` (finalize externally-decided proposals, e.g.
  `transactions_categorize_commit`): with `_confirm`, MoneyBin proposes the mapping and
  the caller accepts or overrides it — we propose, they ratify.
- [`data-recovery-contract.md`](data-recovery-contract.md) — the audit-log undo
  consumer (`system_audit_undo` / `history` / `get`) makes every audited `app.*`
  mutation reversible. Format saves and PDF recipe versions route through it; this is
  the recovery counterweight that lets agent autonomy be generous.

### Design rationale (decisions made during brainstorm)

| Decision | Reason |
|---|---|
| **The format is the unit of trust, not the file** | Confirmation attaches to a *layout* (header signature / layout fingerprint + mapping + conventions), confirmed once and reused silently. Confirm count scales with distinct layouts, not files — honors the umbrella's "tenth import is easier" mastery curve. gsheet (per-connection pin) and tabular/PDF (saved format) already work this way. |
| **First encounter always confirms — unless a hard check *proves* the extraction** | Upholds the umbrella's "never imported but wrong." Confidence decides *who* satisfies the confirm and *how cheap* the prompt is — never *whether* a confirm step exists. **Carve-out:** a channel that can *prove* an extraction correct (today: PDF balance reconciliation, `smart-import-pdf.md` Req 8) may auto-persist without the interactive step. This is "skip on proof," distinct from the rejected "skip on high confidence" (a guess). |
| **Confidence shapes ergonomics, not whether-to-confirm** | `high` → one-step accept; `medium` → flagged fields to eyeball; `low` → must supply the missing required fields. The engine already computes this signal; wasting it (advisory-only) was rejected. |
| **One confidence contract across all three channels** | The headline coherence fix. Categorical `high/med/low` (tabular/gsheet) and continuous `0.7·required + 0.3·important` (PDF, ex-W-2) are unified into a normalized `score ∈ [0,1]` + derived `tier`. The score drives gating math; the tier drives ergonomics + autonomy. |
| **Gate (`import_files`) and confirm (`import_confirm`) compose** | `import_files` stays the entry/fast-path and *detects* the gate; `import_confirm` is the data-carrying confirm step. Not either/or — the gated-establish ergonomics and the propose→confirm pair are the same workflow with two tools. Revives the originally-specced `import_confirm`. |
| **gsheet keeps `connect`/`reconnect`** | They are `_connect`-family lifecycle modes (establish a live binding), distinct from one-shot file import. Coherence is the shared confidence contract + `resolve_or_confirm` primitive underneath, not identical tool names (functional parity, per project convention). |
| **Generous autonomy paid for by visible recovery** | Tiered agent autonomy (self-accept `high`) is the target, but ships **gated behind calibration** — we don't trust "high = auto-accept" until measured. The counterweight is recovery made obvious: every confirmed new-format import surfaces undo + re-map as `actions[]`. |
| **`medium` gates on every channel** | Tabular's current "wave through with a log warning" is the odd one out and becomes a gate, matching gsheet. A behavior change to a shipped surface, justified by coherence. |
| **Override is partial-merge, not whole-map** | A correction supplies only the fields it changes, merged over the detected mapping. Unifies tabular's per-field `--override` with gsheet's whole-map `--column-mapping` (coherence fix for gsheet). |

## Requirements

### Confidence contract

1. **Uniform `Confidence` value.** Every detection — column mapping (tabular/gsheet) or
   extraction (PDF) — emits a `Confidence`: a normalized `score: float ∈ [0,1]`, a
   derived `tier: "high" | "medium" | "low"`, `flagged: list[str]` (fields matched
   weakly / needing a human glance), and `missing_required: list[str]` (required
   destination fields not resolved). The *inputs* differ per channel; the *output
   contract* and everything built on it are identical.
2. **Tier derived from score via shared bands.** `tier = high if score ≥ T_high; medium
   if score ≥ T_med; else low`. Defaults `T_high = 0.90`, `T_med = 0.70` (PDF's
   inherited `0.70` threshold becomes `T_med`). Bands are config
   (`settings.import.confidence.t_high` / `t_med`), not hardcoded, and are
   calibration-validated (Requirement 12).
3. **Channel scorers feed the contract.**
   - **tabular/gsheet** — `map_columns` today returns a bare tier; it is refactored to
     compute a `score` (header-alias matches weigh full, content-fallback matches weigh
     partial, missing required fields drive toward 0) and band it. Existing tier
     consumers keep working.
   - **PDF** — the `0.7·required_completeness + 0.3·important_completeness` formula
     already yields `[0,1]`; it slots in as the `score` directly.
4. **`low` is unresolvable without explicit input.** A `low` result can never be
   auto-accepted by anyone (human or agent); it requires an explicit mapping/recipe
   that fills `missing_required`.

### Confirm flow (shared across channels)

5. **First encounter always confirms — except when a hard correctness check proves the
   extraction.** When a layout is not recognized (no header-signature / fingerprint /
   connection match), the import does **not** load data: `import_files` returns
   `status="confirmation_required"` carrying the proposed mapping (or PDF bridge
   payload), the `Confidence`, sample values, and `actions[]` pointing at `import_confirm`.

   **Carve-out (reconciles with `smart-import-pdf.md` Req 8):** a channel that can
   *prove* the extraction correct may skip the interactive step and auto-persist. Today
   the only such proof is PDF **balance reconciliation** — when a deterministic
   extraction's rows tie to the statement's stated opening/closing balance, the math
   *is* the confirmation, so no `import_confirm` call is required. This is "skip on
   proof," **not** the rejected "skip on high confidence" (a guess). The proof covers the
   money math (dates, amounts, balance), **not** descriptions or account assignment — so
   the always-confirm default holds for all of tabular/gsheet and for any PDF that does
   not reconcile.
6. **Known layouts reuse silently.** A recognized layout loads with no prompt
   (subject to the replay/validation guard, Requirement 9).
7. **`import_confirm` is the confirm step.** It consumes an unchanged
   `preview_id` and accepts only the staged-preview inputs: `account_bindings`,
   `account`, `account_metadata`, `new_account`, `bridge_response`,
   `confirmation_token`, `approved_sign_convention`, `force`, `refresh`, and
   `save_format`. It validates, saves the format when
   requested, and loads. The CLI additionally accepts an explicit human-owned
   tabular `--sign` override. `--confirm-sign` approves the inferred
   `negative_is_income` inversion; `--sign negative_is_expense` rejects that
   inversion and keeps the statement's printed signs. It is the terminal
   `_confirm` step of the propose→review→confirm workflow.
8. **Staged previews are immutable.** A confirmation call cannot replace the
   detected mapping or extraction. Correct a detection by creating a fresh
   preview from the source file, then confirm that new `preview_id`. For
   tabular, `import_preview(file_path=..., mapping={...}, omit_fields=[...])` takes the
   partial-merge override at preview time (the same validation
   `resolve_or_confirm`'s Override signal used to apply at first contact,
   Requirement 11) — the mapping-override capability lives on the preview
   step, never on `import_confirm`. Optional omissions suppress detection before
   sign and account metadata are derived; required destinations and conflicting
   overrides are refused. The resolved mapping persists through the existing
   reviewed plan and saved format, without adding a mapping sentinel or schema.
9. **A known format can still fail validation and re-surface.** Reuse, not just first
   contact, is guarded: tabular's running-balance / sign checks and PDF's balance
   reconciliation can fail on a recognized layout. On failure the import does not load
   silently — it re-enters the confirm flow (PDF: re-escalates to the bridge per its
   spec; tabular: surfaces `confirmation_required` with the failing signal).

### Agent autonomy & recovery

10. **Tiered autonomy, calibration-gated.** Target behavior: via MCP, an agent MAY
    self-accept a `high`-tier first encounter; `medium`/`low` MUST be surfaced to the
    human. This is **disabled until calibration** (Requirement 12) proves the `high`
    band earns it; until then the agent surfaces every tier to the human. The CLI human
    path always shows a prompt on first encounter regardless of tier (the prompt is just
    one keystroke at `high`). "Always confirm" means a confirm *step* always exists; the
    tier + calibration decide who satisfies it.
11. **Recovery is a first-class, surfaced step.** Every confirmed new-format import
    returns `actions[]` with the concrete recovery paths: undo the data load
    (`import_revert(operation="revert_import", import_id=...)`), undo the format save / PDF recipe-version bump
    (`system_audit_undo(operation_id=...)` per `data-recovery-contract.md`), and create a
    fresh preview before a new confirmation. On a detection or transform error, the
    source is previewed again rather than modifying a prior confirmation payload.

### Calibration

12. **Ship gate on `high` precision.** Build a fixture corpus (YAML per project
    convention) of real-world layouts per channel with known-correct mappings — the
    existing migration formats (Tiller/Mint/YNAB/Maybe), a spread of bank CSVs, and the
    PDF spec's fixture statements. Measure **per-tier field-exact precision**: of
    mappings the engine calls `high`, what fraction match ground truth exactly. The
    `high` band (`T_high`) is set so its precision clears a bar (proposal: ≥ 0.99
    field-exact on the corpus; the number is tuned to the data). Tiered agent
    self-accept (Requirement 10) flips on only when that bar is met and locked by a
    test; until then it stays off.

## Confidence contract (detail)

```python
# moneybin/extractors/confidence.py  (new, channel-agnostic)
Tier = Literal["high", "medium", "low"]


@dataclass(frozen=True)
class Confidence:
    score: float  # normalized [0, 1]
    tier: Tier  # derived via shared bands
    flagged: tuple[str, ...]  # weakly-matched fields (eyeball these)
    missing_required: tuple[str, ...]  # required dest fields not resolved


def tier_for(score: float, *, t_high: float, t_med: float) -> Tier: ...
```

The seam is deliberate: a channel produces `score` from whatever signal it has, then
`tier_for` bands it once, centrally. Nothing downstream — gating, prompt ergonomics,
agent autonomy — branches on a channel; it branches on the `Confidence` contract. This
is what "coherent confidence story" means concretely.

**Structural red flags override the tier, not the score.** A channel can also detect
a structural signal outside content-matching — the tabular channel's
`header_row_looks_like_data` (the row consumed as the header also parses as a
transaction, from either auto-detection or an explicit `skip_rows` override) is the
first instance. `MappingResult.structural_red_flag=True` forces `tier="low"`
regardless of `score`, while `score` is still reported honestly for diagnostics. This
keeps `score` meaning "how well did content matching go" and `tier` meaning "should
this self-accept" — a structural red flag answers the second question directly
without corrupting the first.

## Architecture

The reason the three channels diverged is duplicated gate logic:
`import_service._import_tabular` and `connection_service.connect` each hand-rolled their
confidence handling. The fix is one channel-agnostic resolver both call (and PDF dispatch
calls), sitting above the shared `map_columns` / PDF extractor.

```python
# moneybin/services/import_confirmation.py  (new)
def resolve_or_confirm(
    *,
    confidence: Confidence,
    proposed: ProposedMapping | BridgePayload,
    human_approved: bool,
    self_accept_enabled: bool,  # calibration gate (Req 12)
    actor_kind: Literal["human", "agent"],
) -> Resolved | ConfirmationRequired: ...
```

```mermaid
flowchart TD
    A[import entry: files / connect / pdf dispatch] --> B{is_known_layout?}
    B -- yes --> G{replay / validation guard}
    G -- pass --> LOAD[load: tabular_transactions or seed]
    G -- "validation failed" --> RC
    B -- no --> RC[resolve_or_confirm]
    RC --> D{human approval?}
    D -- yes --> V{validate + tier allows?}
    D -- no --> CR[ConfirmationRequired:\nproposed mapping / bridge payload\n+ Confidence + samples + actions]
    V -- ok --> SAVE[(save format:\ntabular_formats / pdf_formats / gsheet connection)]
    V -- "low or invalid" --> CR
    SAVE --> LOAD
    CR --> SURFACE{actor_kind}
    SURFACE -- human / CLI TTY --> PROMPT[interactive prompt: tier-shaped]
    SURFACE -- agent / MCP --> ENV[confirmation_required envelope + actions]
    LOAD --> REC[actions: undo / fresh preview]
```

- The known-layout lookup is the **channel's** job (tabular: header-signature match
  against saved formats; PDF: `app.pdf_formats` fingerprint; gsheet: an existing
  connection). A recognized, valid layout loads silently *without* calling
  `resolve_or_confirm`; the primitive is invoked only when a confirm decision is needed
  — an unknown layout, or a known layout whose validation guard failed (Req 9). It
  therefore takes no `is_known_layout` flag.
- Validation failure creates a fresh staged preview. PDF can re-escalate to the
  bridge; tabular returns the new preview and its failing signal.
- `Resolved` carries the confirmed result and saved-format reference;
  `ConfirmationRequired` carries the proposed mapping/bridge payload,
  `Confidence`, and samples.
- `ProposedMapping`, `BridgePayload`, `Resolved`, and `ConfirmationRequired` are
  defined at implementation; their shapes follow the payloads described above.
- **Account-binding facet (M1S.4).** `ConfirmationRequired` carries a third,
  optional facet beyond the column mapping: `account_proposals` with
  `reason="account_confirmation"`. This covers two cases: (a) a source account
  that resolves to weak merge candidate(s) (`institution+last4` / name) — the
  resolver found candidates but confidence is too low to auto-adopt; and (b) a
  source that states no account identity at all (`account_id`, `account_name`,
  and account-name column all absent) — `identity_unknown` on the proposal,
  because its display name would otherwise be only a filename-derived
  placeholder. PDF still uses an opaque document digest for exact-file
  idempotency; that digest is not evidence that two different statements are
  the same account. Both cases ride the same one-shape envelope and are ratified
  via `account_bindings`.

  A first-contact mint is **not** case (b). A source that states an identity
  and matches nothing has no second answer available, so it resolves and the
  import reports the accounts it created (`accounts_created`) rather than
  gating. Candidates alone cannot express case (b): on a first import the
  fallback pick-list comes back empty, so the proposal would be
  indistinguishable from a confident mint.

  **Every account-resolving channel gates, and neither case is actor-gated.**
  `tabular`, `ofx`, and `pdf` raise the same envelope through one shared gate,
  and both human and agent callers receive it — for case (b) because no silent
  fallback exists, and for case (a) because a weak signal is never eligible for
  agent self-accept (`design-principles.md`, "magic stays visible"). OFX gates
  before raw ingest and PDF before `begin_import`, so a gated import loads no
  rows and opens no batch on any channel; the caller answers by re-entering
  with `account_bindings`, keyed by each proposal's `proposal_ref` (`@0` is the
  file's first source account) or its raw `source_account_key` — one vocabulary
  across all three channels, and the ref is the half that survives MCP masking.
  For multiple files, MCP `import_files` accepts `account_bindings_by_path`,
  a map from each pending file's path to its own `proposal_ref` answers.
  Before any import it rejects mixing the path map with `account_bindings`
  or `account_metadata`, unknown paths, duplicate resolved paths and aliases.
  Only the path selects a file. Each
  file resolves its answers independently, including when two proposals
  share the same last four digits or position. A batch reference must name
  a position in that file, even if a raw source key has the same spelling.
  An accepted native link remains in effect on a `"new"` answer.
  A missing answer leaves the usual gate in
  place and an invalid target fails that file. One refresh follows the
  batch when enabled and needed. Sign approval and PDF disclosure remain
  separate decisions.

  `gsheet` is absent from that list deliberately: it
  runs no account resolution at all, so its `Channel` value carries only the
  column-mapping facet. The column-mapping and account-binding facets ride
  the same envelope; see
  [`account-identity-resolution.md`](account-identity-resolution.md) Decision 7
  for when each gates.

## Surface Design

Per [`surface-design.md`](../../.claude/rules/surface-design.md): **no new operation
shapes or verbs.** The confirm flow uses the existing import tools plus
`import_confirm`.

| Tool / command | Shape | Role |
|---|---|---|
| `import_files(paths=[...], ...)` | Shape 3 (discrete event) | Entry + fast-path. Known layout → load. Unknown → `confirmation_required` (no data loaded) with `actions[]` → `import_confirm`. |
| `import_preview(file_path=..., mapping=...)` | Shape 3 (staged preview) | Persists encrypted preview state while returning the proposed mapping, `Confidence`, samples, and unmapped columns. `mapping` is an optional tabular-only partial-merge override (Requirement 8); a validated override reports `confidence="high"` only when the plan is actually confirmable, and otherwise keeps the detector's own tier — a structural red flag pins it to `low`, and an unparseable date column leaves it wherever the score bands it, because neither is a question the override answers. Its live annotation is `readOnlyHint=false` and `idempotentHint=false`. For PDF, it also emits the bridge payload (IR / page image + extraction request). |
| `import_confirm(preview_id=..., ...)` | Shape 3, `_confirm` | Atomically consume an unchanged staged preview, import its file, then refresh derived tables (`refresh=False` defers). A person approves a proposed sign change through a native form or, when forms are unavailable, through an agent relaying the decision. |
| `import_status(sections=["formats"])` | Shape 5 | List learned formats (tabular + pdf). |
| `gsheet_connect` | `_connect` lifecycle | Its `connection_id` mode re-detects and reconnects a binding; its `url` mode creates one. Both retain inline `confirm_mapping` / `column_mapping` and share the confidence bands + `resolve_or_confirm` primitive underneath. |

**CLI (human, TTY).** `import files X` on a new layout prints the mapping + sample rows +
flagged fields and offers explicit accept, edit, or cancel choices (`low` → must
edit). Editing prioritizes missing and flagged destinations and offers all mapped
and unmapped source columns. Corrections merge in memory through the shared mapping
validator. Read-only preparation retains the existing `ReviewedTabularPlan` and
source bytes in memory while sign and account questions are answered in dependent
order. Workbook plans retain the actual worksheet name, including explicit
`--sheet` selections, through review and serialized replay. A final review shows
the settled mapping, omissions, sign convention and
account bindings before explicit approval. Apply revalidates the source and account
state through the existing service and completion/inbox lifecycle. Preparation and
questions write no import or account state, and prompts occur outside the writer
lock. Sign and account authority remain independent; structural refusals retain
their specific recovery. No new CLI saved-state system is introduced.
This field correction does not implement the broader presenter consolidation.
Non-TTY text retains its recovery receipt; `--output json` returns the
`confirmation_required` envelope. The caller re-runs with
`--confirm` / `--mapping field=col,…` and repeatable `--omit-field destination`
for explicit optional omissions on files, confirm, and preview. Omission inputs
are refused for non-tabular files, ambiguous batches, required destinations,
conflicting overrides, or saved-format precedence that would ignore them.
A tabular sign proposal then offers two lossless
`import confirm` commands: `--confirm-sign` to approve the inferred inversion, or
`--sign negative_is_expense` to keep amounts as printed (non-interactive parity per
`cli.md`).

**MCP (agent).** `import_files` returns the `confirmation_required` envelope; the agent
inspects (optionally `import_preview`), then calls `import_confirm`. After confirming,
`actions[]` carries the undo + re-map hints (Requirement 11). Sensitivity tiers and
envelope shape per `mcp.md` — the proposed mapping and samples are row-shaped
(`medium`), counts/tiers are `low`.

## Observability

Per `observability.md` and `src/moneybin/metrics/registry.py` (counts / IDs / status
only — no PII):

| Metric | Type | Purpose |
|---|---|---|
| `import_confirmations_total{channel,tier,outcome}` | counter | First-encounter confirms by channel, tier, and `outcome` (`accepted`/`overridden`/`declined`). |
| `import_detection_score` | histogram | Distribution of the normalized confidence score; the primary calibration-tuning signal. |
| `import_self_accept_total{channel}` | counter | Agent self-accepts at `high` (zero until the calibration gate opens). |
| `import_override_total{channel}` | counter | Confirms that supplied a mapping override — high values flag weak detection on a layout. |
| `import_known_format_reuse_total{channel}` | counter | Silent reuses of a confirmed layout. The mastery-curve KPI. |
| `import_revalidation_failure_total{channel}` | counter | Known layout that failed the replay/validation guard and re-surfaced (Req 9). |

(PDF's own extraction metrics — `pdf_recipe_hit_total`, `pdf_bridge_escalation_total`,
etc. — stay in `smart-import-pdf.md`; the table above is the cross-channel confirm layer.)

## Data Model

The confidence contract is a code-level type, while staged confirmation is durable,
encrypted state. `import_preview` writes metadata to `app.import_previews` and staged
bytes to `raw.import_preview_snapshots`; this is why its live annotation is
`readOnlyHint=false`. Preview issuance, consumption, and expiry are audit events, and
unconsumed rows expire after the configured preview TTL. Learned formats continue to
live in `app.tabular_formats`, `app.pdf_formats`, and the gsheet connection row.
- **Possible additive column (deferred):** persisting the confidence score at save time
  on `app.tabular_formats` / `app.pdf_formats` (`detected_confidence DECIMAL`) would let
  `import_status(sections=["formats"])` show how a saved format was originally vetted. Out of scope for v1
  unless calibration shows it's needed; called out so a future additive migration has a
  home.
- **Config:** `settings.import.confidence.t_high` / `t_med` (band thresholds);
  `settings.import.self_accept_high` (calibration gate, default `false`).

### Google Sheets sign convention (PR #324)

Google Sheets transactions are a tabular source and must not become a second
sign-inversion policy. Before `connect` or `reconnect` persists
`negative_is_income`, the connection service requires one of two human-owned
signals:

- **CLI:** `--sign` is the explicit human override. Without it, connect/reconnect
  fail before saving the connection or running a pull and name the exact command
  to re-run.
- **MCP:** `gsheet_connect` does not accept `sign`. Its `url` and `connection_id`
  modes surface the proposed inversion through `confirm_or_raise`; only a
  successful human elicitation retry carries an internal confirmation signal to
  the service.

The confirmation is not persisted separately: a successful connection pins the
selected convention in the existing `app.gsheet_connections` row. Every later
reconnect re-detects and re-gates a newly inferred inversion before replacing
that pinned mapping. No rejected or timed-out confirmation writes a connection
or runs an initial pull.

### Sign approval for a staged import

The [MCP confirmation rules](moneybin-mcp.md) select the prompt or the relay.
Both describe the proposed convention, its effect on amounts, any prior
convention and whether MoneyBin will try to save the layout. Only the native
prompt includes evidence and sample rows from the file. Consent to disclose a
PDF for extraction is independent of approval to change signs.

The relay requires both `confirmation_token` and `approved_sign_convention`.
The latter must match the pending proposal and cannot override it. The grant
binds the profile, actor, authorization context, preview, source bytes, proposal,
bridge response, account arguments and `save_format`. A redeemed token is spent
even on a mismatch or rollback. If an account still needs confirmation, the
preview stays pending. Retry with the account decision and obtain fresh sign
approval. A successful import consumes the preview once.

`import_confirm` also uses `timeout_seconds=180.0`, matching the existing
human-elicitation tools. The default 30-second tool timeout is shorter than a
reasonable review of a ledger-wide sign inversion.

## Implementation Plan

Sequencing note: PDF ships first and **implements this contract** — so the shared pieces
(`Confidence`, `resolve_or_confirm`, `import_confirm`) land with or before the PDF
extractor, and tabular/gsheet adopt them in this spec's work.

### Files to create
- `src/moneybin/extractors/confidence.py` — `Confidence`, `Tier`, `tier_for`.
- `src/moneybin/services/import_confirmation.py` — `resolve_or_confirm`, `Resolved` /
  `ConfirmationRequired`, generalized mapping validation (lifted from gsheet's
  `_validate_transactions_column_mapping`).
- `tests/moneybin/test_import_confirmation/` — primitive unit tests + the calibration
  harness + fixture corpus (YAML).

### Files to modify
- `src/moneybin/extractors/tabular/column_mapper.py` — `map_columns` computes a `score`
  and returns a `Confidence` (keep `confidence` tier for back-compat consumers).
- `src/moneybin/services/import_service.py` — `_import_tabular` routes through
  `resolve_or_confirm`; **`medium` now gates** (remove the wave-through warning);
  partial-merge override; emit `confirmation_required` from `import_files`.
- `src/moneybin/connectors/gsheet/connection_service.py` — `connect`/`reconnect` adopt
  the shared bands + `resolve_or_confirm`; keep inline `--yes`/`--column-mapping`.
- `src/moneybin/mcp/tools/import_tools.py` — add `import_confirm`; `import_files` returns
  the `confirmation_required` state; `actions[]` recovery hints.
- `src/moneybin/cli/commands/import_cmd.py` — interactive first-encounter prompt + flag
  parity (`--confirm`, partial `--mapping`); `import confirm` subcommand.
- `src/moneybin/config.py` — confidence band + self-accept settings.
- `src/moneybin/metrics/registry.py` — the metrics above.

### Cross-spec amendments

**Done in this PR:**
- **`smart-import-pdf.md` (#221)** — points at this spec as the owner of the confidence
  contract + `import_confirm` signature + `resolve_or_confirm` primitive (Companions +
  Surface Design + MCP Interface), and corrects its prior "specified in
  `smart-import-tabular.md`" attribution. Its bridge payload remains PDF-specific.

**Deferred to the implementation PR:**
- **`smart-import-overview.md`** — mark the deferred `import_confirm` / "no silent
  failure" items as owned here.
- **`smart-import-tabular.md`** — note the present-for-confirmation half is realized
  here; `medium` now gates.
- **`connect-gsheet.md`** — note (a) the confidence policy is aligned to the shared
  bands, and (b) `--column-mapping` changes from whole-map replacement to
  **partial-merge** (fields not supplied fall back to the detected mapping) — a behavior
  change to a shipped (`implemented`) surface, so it also needs a CHANGELOG `Changed` entry.
- **`moneybin-mcp.md` + `moneybin-cli.md` + `moneybin-capabilities.md`** — register
  `import_confirm` and the `import_files` confirmation-required state (per the
  surface-change-discipline rule).
- **`.claude/rules/surface-design.md`** — the `_confirm` verb is already in place (#221);
  record the gated-establish (`import_files`) + `_confirm` (`import_confirm`) pairing as
  the canonical confirm shape, and resolve the standing `confirm`-vs-`_commit` overlap
  in favor of `_confirm` for system-proposed-then-ratified flows.

## Testing Strategy

- **Unit:** `tier_for` banding; `resolve_or_confirm` across the matrix
  (known/unknown × tier × human approval × actor_kind × self_accept_enabled).
- **Calibration harness:** per-tier field-exact precision over the YAML corpus; a test
  asserts the chosen `T_high` meets the precision bar and that `self_accept_high`
  defaults off until it does.
- **Channel integration:** tabular `medium` now gates (regression — was a wave-through);
  gsheet medium/low behavior unchanged under the shared bands; PDF bridge confirm via
  `import_confirm` persists the format and loads (faked agent response, no real LLM).
- **Recovery:** confirmed import → `import_revert` removes rows;
  `system_audit_undo` reverses the format save; a fresh preview begins another
  confirmation attempt.
- **CLI/MCP parity:** both surfaces preserve the staged-preview confirmation
  boundary. CLI keeps its explicit mapping flags; MCP confirms the immutable
  preview and never accepts a public sign or mapping override.

## Out of Scope

- **Unified `ConfirmationRequired` envelope for gsheet connect/reconnect.**
  Google Sheets stays a persistent-connection surface, so it does not reuse the
  one-shot import envelope. CLI uses a domain error with a `--sign` recovery;
  MCP performs its own human elicitation and retries internally. The shared
  invariant is the approval boundary, not an identical response shape.
- **CLI `import files <single-file>` preserves fail-loud refresh.**
  the single-file service path raises `RuntimeError` when
  refresh fails after a successful raw load — the CLI exit code reflects
  the broken state. The MCP `import_files` path bypasses this for
  single-file calls (round 6 fix: it invokes the batch path with refresh disabled
  and runs `_refresh` separately so `import_id` survives a refresh
  failure for `import_revert`). The CLI fail-loud is intentional;
  `moneybin import status` exposes the orphaned raw load if recovery is
  needed.
- **Interactive MCP wizard (MCP Apps).** Phase 2 per the overview; v1 is the tool-level
  propose→confirm exchange.
- **Per-field confidence in the contract.** v1 confidence is per-detection (one score +
  flagged-field list), not a score per column. Revisit if calibration needs it.
- **Persisting confidence at save time** — deferred additive column (see Data Model).
- **PDF extraction internals** (IR, recipe executor, bridge, reconciliation) — owned by
  `smart-import-pdf.md`; this spec owns only the confirm/confidence seam it plugs into.
- **A "trust this source forever" mode** — first encounter always confirms; no global
  auto-accept toggle in v1 (consistent with the privacy spec's posture).
- **Account-identity binding in the confirm flow.** v1 confirms *column mapping*
  only. Extending the same `confirmation_required` / `import_confirm` envelope to
  also propose and ratify **which canonical account** a file belongs to (proposal
  + candidates + an `account_id` pin) is specified in
  [`account-identity-resolution.md`](account-identity-resolution.md) (M1S,
  Decision 7). It is a new *facet* of this contract — **one envelope shape**, not
  a second confirmation flow — and lands with M1S, not here.

## Open Questions

1. **`T_high` / `T_med` defaults** — `0.90` / `0.70` are proposals; the corpus sets the
   real `T_high` against the precision bar (Requirement 12). Resolve during calibration.
2. **Score formula for `map_columns`** — how to weight header-alias vs content-fallback
   matches and missing-required penalties so the resulting score bands sensibly against
   the same thresholds PDF uses. Resolve against the fixture corpus; does not block
   `draft → ready`.
3. **gsheet `reconnect` re-confirm cadence** — a medium-confidence remap already
   requires `--yes`; confirm that aligning to shared bands doesn't loosen its current
   strict-drift refusal. Verify against `connect-gsheet.md` drift requirements.
