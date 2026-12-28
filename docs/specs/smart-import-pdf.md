# Feature: Smart Import — PDF (Generic PDF Import)

> Companions: [`smart-import-recovery.md`](smart-import-recovery.md) (**amends Requirements 5, 7, 8, 9, 11 and 18**: a statement that cannot be read fails and is never seeded), [`smart-import-overview.md`](smart-import-overview.md) (umbrella; this spec fuses Pillar C + the PDF slice of F), [`smart-import-tabular.md`](smart-import-tabular.md) (the pipeline reused once a PDF becomes rows), [`connect-gsheet.md`](connect-gsheet.md) (the seed-adapter pattern reused for the catch-all), [`categorization-cold-start.md`](categorization-cold-start.md) (the **export/apply bridge** pattern reused for LLM extraction), [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md) (AI data-flow tiers — **this spec amends its parsing posture**), [`privacy-data-classification.md`](privacy-data-classification.md) (DataClass + redaction engine), [`matching-overview.md`](matching-overview.md) (`source_type` taxonomy), [`categorization-overview.md`](categorization-overview.md), [`app-integrity-invariant.md`](app-integrity-invariant.md) (audit-paired `app.*` mutations), [`identifiers.md`](../../.claude/rules/identifiers.md), [`surface-design.md`](../../.claude/rules/surface-design.md), [`observability.md`](observability.md), [`moneybin-cli.md`](moneybin-cli.md), [`moneybin-mcp.md`](moneybin-mcp.md), [`smart-import-confirmation.md`](smart-import-confirmation.md) (**owns the shared confidence contract + `import_confirm` signature + `resolve_or_confirm` primitive that this spec's confirm/vetting flow plugs into**).

Successor to the cut W-2 extractor (PR #186), whose removal note named this design directly: *"PDF parsing may be the wrong primitive given LLM PDF parsing capability."* This spec makes PDF a *generic ingestion primitive*, not a per-document bespoke parser.

## Status
<!-- draft | ready | in-progress | implemented -->
implemented

**Phase 1 (seed path, deterministic rung)** — implemented (PR #228). Every PDF flows native-text → `pdfplumber` → IR → `raw.pdf_seeds` (JSON) → auto-generated `raw.pdf_<alias>` view. No recipe layer, no fingerprint match, no bridge, no transactions routing yet. The shared `generate_seed_view_sql` builder is lifted (gsheet + PDF share it).

**Phase 2a (deterministic recipe ladder + replay + transactions routing)** — implemented (PR #233). Adds `app.pdf_formats` (V027) with `PdfFormatsRepo` (audited per Invariant 10), the bounded recipe executor (`regex` package with per-pattern timeout), the layout-fingerprint match (`compute_fingerprint` + `match_format`, scoped to the transaction-shaped table and preserving header order), the routing state machine (`route_pdf_import` with confidence + metadata + reconciliation gates), the auto-derive path (`derive_recipe` over `pdfplumber` IR with end-anchor sentinel scan, header-line start-anchor detection, dash-placeholder exclusion, and sign-convention sanity check), and the transactions-routing wire-up in `_import_pdf_transactions`. Successful PDFs land in `raw.tabular_transactions` (`source_type='pdf'`) and feed the SQLMesh pipeline; reconciliation failures, low confidence, missing balance metadata, no-transaction-shaped-table, replay failures, and unsupported number formats all fall back to the Phase 1 seed path. (Phase 2c below narrows that fallback list: a document that *is* transaction-shaped but defeated derivation now escalates to the bridge instead of seeding. [`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2 then ended the fallback for every statement: only a document that is not a statement seeds.) CLI gains `--type {tabular,pdf,all}` filtering on `import formats list` and a cross-namespace `import formats show`; both surfaces read one `formats` array whose rows carry a `type` discriminator, through `import_formats` or `import_status(sections=["formats"])`. Three Prometheus metrics expose the routing decision (`pdf_extraction_confidence`, `pdf_recipe_hit_total{outcome}`, `pdf_replay_guard_failure_total`).

**Phase 2c (unruled-statement derivation + honest routing reasons)** — implemented. Corrects two defects that made the deterministic rung blind on real statements:

- **Derivation reads text lines, not just ruled tables.** `derive_recipe` selected its transaction table from `doc.tables`, which pdfplumber populates only from *drawn ruling lines* — while `execute_recipe` reads `doc.text_lines`. Real bank statements are typeset with whitespace-aligned columns and no rules, so `doc.tables` came back empty and derivation went blind on exactly the input the executor consumes: a real Chase statement with a clean `ACCOUNT ACTIVITY` section extracted **0 transactions** and landed as an opaque seed. `_select_transaction_table` now falls back to reconstructing candidate tables from `text_lines` with the same `\s{2,}` splitter the recipe executes with, so a derived recipe is self-consistent with the executor by construction. Ruled tables still win when present. Fixture `chase_checking_unruled.pdf` is the ruled twin's unruled counterpart with identical ground truth; every prior fixture drew ruling lines specifically so `extract_tables()` would find them, which is why the suite could not catch this.
- **`no_transaction_table` no longer swallows derivable-but-unparsed statements.** Routing reported *every* derivation failure as `no_transaction_table` — a reason deliberately excluded from bridge escalation on the premise that the document "isn't transaction-shaped." That premise silently buried statements that *were* transaction-shaped and merely defeated derivation. `derive_recipe` collapses all failures into `None`, so a new `derivation_failure_reason(doc)` names which one occurred, and routing splits three ways:

  | Outcome | Reason | Route | Why |
  |---|---|---|---|
  | Not a transaction document | `no_transaction_table` | seed; fails when the document has card disclosures or a transaction header | A brokerage positions statement; the bridge would be off-target. |
  | Transaction table, non-US number locale | `unsupported_number_format` | fail, no bridge | `execute_recipe` rejects a non-US `number_format` outright, so **no** recipe the agent could author would run. Escalating would egress the user's statement text to an LLM and prompt for a confirmation, then fail anyway. |
  | Transaction table the deterministic rung can't crack | **`transaction_table_underivable`** | **bridge**; fails without one | Exactly what the ladder's escalation rung is for. |

  Only the first row can seed. [`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2 is the rule for every routing reason: an unreadable statement fails with `import_pdf_needs_help` and is never seeded.

  The "is this a statement?" test (`_looks_transactional_anywhere`) is deliberately **looser** than the derivability test (`_is_transaction_shaped`): it accepts a debit/credit column pair, which `_classify_sign_convention` rejects by design (Phase 2b deferral). Those two questions are different, and answering the first with the second classed the *most common real bank layout* — separate `Withdrawals` / `Deposits` columns — as "not a transaction document" and silently seeded it. Because `\s{2,}` collapses the blank side of a debit/credit row, such a statement's rows don't even reconstruct to header width when unruled, so the predicate falls back to detecting a transaction-shaped header line with dated rows beneath it. The number-locale probe runs off that same loose table — probing the strict one would skip the check for exactly the split-column statements and escalate a European debit/credit statement the bridge could never serve.

**Limit — the seed store can't accept an unruled document.** `write_pdf_seed` builds its rows from `doc.tables`, which pdfplumber populates only from drawn ruling lines. So a document routed to seed that has a text layer but no ruled tables — a *non-transactional unruled* PDF, e.g. a whitespace-typeset brokerage positions statement — has nothing to file. It is unsupported: the import fails with `import_pdf_no_tables` and leaves one `failed` row in `app.import_log`. Storing such a document means giving the seed a row shape for documents with no recoverable column structure, which is a change to the public `raw.pdf_<alias>` view contract — deliberately not decided inside a bugfix.

**Phase 2b (bridge + auto-bump + no-agent degradation)** — implemented. The bridge round-trip, recipe auto-bump, whole-ladder scenario tests, and the no-agent scanned-PDF degradation outcome all land. The in-process **LLM / vision rung** (a cloud or local backend that would read a scanned PDF without a driving agent present) remains deferred / Out of Scope (Req 5).

- **Bridge egress** (shipped) — `extractors/pdf/bridge.py` builds the typed `BridgeRequest`/`BridgeResponse`; `ImportService.pdf_preview` escalates bridge-eligible layouts with a content-free *AI assistance required* result first (consent rules in [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md), which supersedes Req 14); only after consent does it release the redacted payload, writing the `smart_import_parse` audit row and the `pdf_bridge_egress_total` metric.
- **Bridge apply round-trip** (shipped) — `route_forced_recipe` runs an agent-authored recipe through the shared execute → confidence → reconcile engine; `ImportService.apply_pdf_bridge_response` re-executes the recipe (the reconciliation gate on the re-executed rows is the authority; the agent's returned rows are verified against them and a row-count divergence is surfaced), persists the recipe, and loads to `raw.tabular_transactions`. The parser rejects an agent recipe whose amount fields don't match its declared `sign_convention` (a mismatch sums absent reconciliation keys to 0 and would load all-zero amounts on a zero-delta statement). MCP: `import_files`/`import_preview` escalate to the driving agent (gated on `actor_kind="agent"`) and `import_confirm(preview_id=..., bridge_response=...)` applies. A `negative_is_income` bridge recipe must pass a human MCP elicitation; a client without elicitation uses `moneybin import confirm <file> --bridge-response response.json --confirm` instead.
- **Auto-bump on a stale saved recipe** (shipped, Req 9a) — when a saved recipe stops serving its layout (fails `model_validate` on replay → auto-derive; stops reconciling → bridge re-derive; reconciles but reads a digit-free account id → deterministic self-heal), the re-derived recipe is installed as a new version via `PdfFormatsRepo.bump_version` (audited, undo-reversible per Invariant 11) instead of colliding with the stale row and being skipped. Serves both the bridge apply and deterministic auto-derive paths.
- **Deterministic self-heal on a stale saved recipe** (shipped, Req 9a) — a saved recipe is a frozen snapshot of the derivation logic that authored it, so a later fix to `derive_recipe` can never reach a format already in `app.pdf_formats`: the saved copy keeps mis-parsing and no future statement of that layout loads. `_attempt_self_heal` adds the missing rung between them — **replay → re-derive → fail** — re-deriving from the document and accepting the result only if it clears the same ±1¢ reconciliation gate a first-contact recipe must clear, then persisting it via `bump_version`. This is the no-bridge counterpart to the bridge re-derive below: it needs neither an agent nor a human, so a plain CLI import repairs itself where it previously seeded. Two guards bound the rewrite, because a recipe change the user never sees is exactly the kind of magic that must stay narrow (see *Magic stays visible* in `design-principles.md`): it declines when `source != "detected"` (never overwrite a bridge- or human-authored recipe with a machine guess — which required splitting the `source` vocabulary, since first-contact saves previously stamped `"detected"` on both rungs and the column's original semantics folded "bridge-proposed + vetted" *into* `"detected"`, making this guard a no-op for the case it names; the bridge rung now records `source="bridge"`), and a re-derived `sign_convention` that differs from the saved one is never applied on routing's own authority — the decision carries `rederived_from_sign` and `_gate_pdf_sign_convention` holds it for human ratification in **either** direction (that gate's own short-circuit exempts replays and only proposes for `negative_is_income`, so an income → expense repair would otherwise un-invert a ratified convention silently). Refusing outright was the first shape of this guard and was strictly worse: routing seeded, the gate ignores seed decisions, so no `--sign` or `--confirm` could authorize the repair and the statement became permanently unimportable. Discovered by a statement whose sub-dollar FX fee prints as `.39`: the fix that taught derivation to read it could not reach the recipe already saved.

  **Two triggers, one repair** (`_self_heal_trigger`). Reconciliation failure is the loud one. The quiet one is a replay that captures an **account id carrying no digits** — a masked account line read by an anchor that stops at the first whitespace yields the bare mask, the rows still reconcile to the cent, and the only damage is an account identity the matcher cannot bind to the same card from another source. Both share the frozen-snapshot cause, so both re-derive; they differ only in the reason recorded in the audit log, which the decision carries as `rederived_reason` rather than assuming reconciliation failed. A digit-free id is accepted as *repaired* only when the fresh derivation actually gains a digit — a statement that genuinely discloses none (a fully-masked `XXXX`) would otherwise be "repaired" into a new version and audit row on every future import while its identity never improves, the same reason a *missing* id is not a trigger at all.
- **No-agent degradation** (shipped, Req 5) — a scanned / image-only PDF with no selectable text layer returns an explicit `import_pdf_no_text_layer` unsupported outcome ("needs a vision-capable backend"), for agent and human callers alike, instead of a generic parse failure or a silent empty seed. A native-text statement the rung can't structure fails with `import_pdf_needs_help`; only a document that is not a statement takes the seed path.

## Goal

Turn an arbitrary PDF into one of two outcomes, reusing existing machinery for both:

- **Transaction-shaped → core.** Rows that look like a ledger route through `raw.tabular_transactions` (`source_type='pdf'`) and the full matching / categorization / reporting pipeline — exactly as a CSV would.
- **Not a statement → seed.** A document with tables that we can't (or shouldn't) map to a financial schema lands in `raw.pdf_seeds` as queryable JSON with an auto-generated typed view per source, available via `sql_query` MCP and `moneybin://schema`. The catch-all escape hatch — "any PDF works to some level." Domain packages (`us_tax`) interpret seeds later.

The only genuinely new code is **PDF → rows extraction + the routing decision.** Extraction is a two-rung ladder: a free, local **deterministic** rung (`pdfplumber`) handles native-text PDFs, and when that can't crack a layout it escalates to the **bridge** — the AI agent the user is *already* driving MoneyBin with (Claude Code, an MCP host) does the extraction and hands structured rows back, the same export/apply pattern cold-start categorization uses. A newly-seen layout is *learned once* into a reusable, deterministic recipe so the next statement from the same issuer replays for free.

## Background

- [`smart-import-overview.md`](smart-import-overview.md) — umbrella. Pillar C (native-text PDF) and Pillar F (AI-assisted parsing) were planned as separate child specs; this spec **fuses them for the PDF case** (one user-facing feature, one import command). Pillar F's separate spec, if written, covers only non-PDF file types.
- [`smart-import-tabular.md`](smart-import-tabular.md) — the five-stage tabular pipeline. Once a PDF is extracted to a DataFrame, the transaction-shaped path is *ordinary tabular import* — detection (where applicable), transform, and load (`ingest_dataframe`) are reused unchanged. New code lives upstream (PDF → rows) and in routing.
- [`connect-gsheet.md`](connect-gsheet.md) — the `seed` adapter (`raw.gsheet_seeds` JSON + auto-generated `raw.gsheet_<alias>` views, schema-discoverable, excluded from curated reports). The PDF seed path is the same pattern over `raw.pdf_seeds`. Its `generate_seed_view_sql` view-builder is **lifted to a shared module** so PDF reuses it without depending on the gsheet connector. **Note its line-54 decision: seeds use plain DuckDB views, NOT SQLMesh `SEED` models** — that holds here too (see Key Decisions).
- [`categorization-cold-start.md`](categorization-cold-start.md) — the **export/apply bridge**: MoneyBin emits a payload for the driving agent to process and applies the agent's structured result back via a CLI/MCP call, with **no in-process LLM call**. PDF's LLM rung *is* this pattern. (This is why no `AIBackend` abstraction is needed in v1 — see Key Decisions.)
- [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md) — defines `smart-import-parsing` flows. This spec **replaces that spec's parsing "redacted preview" promise** for the PDF path with an honest model: in v1 the only egress is to the agent the user is already using (the bridge), logged and transparent (see Privacy Posture).
- W-2 extractor (archived `w2-extraction.md`, cut in #186) — prior art. Carries forward: **confidence scoring** (`0.7·required + 0.3·important`, threshold 0.7) and **cross-method agreement**; **typed-spine + JSON-tail** storage for variable fields. Discards: bespoke per-form positional parsing, local OCR/pytesseract.
- [`identifiers.md`](../../.claude/rules/identifiers.md) — seed row identity is a content hash (`pdf_` prefix, strategy 2); `app.pdf_formats.name` is a semantic slug (strategy 4).
- [`matching-overview.md`](matching-overview.md) / `.claude/rules/database.md` — `source_type` is the canonical provenance column; add value `'pdf'`. Reconciliation confirms it is an **unconstrained `VARCHAR`** (no CHECK/enum), so adding `'pdf'` needs no migration — exactly how gsheet added `'gsheet'`. Matching/categorization are source-agnostic and pick up PDF transactions with zero changes.

### Design rationale (decisions made during brainstorm)

| Decision | Reason |
|---|---|
| **Deterministic-first; the bridge is the escalation** | Native-text PDFs (~70%+ of bank statements; the dominant self-download case) extract locally and free via `pdfplumber`. The bridge handles only what the deterministic rung can't crack. Matches the umbrella's posture: the local path is free + offline. |
| **LLM is a one-time *recipe generator*, not a per-import parser** | The reusable artifact is a deterministic extraction *recipe* (declarative IR→rows rules), authored via the bridge once and user-vetted, then replayed for free. Without this, every recurring statement re-pays bridge cost and there is no "adaptation." |
| **One normalized intermediate representation (IR)** | `pdfplumber` (text), `camelot` (tables), and the bridge (text or page image) all normalize to a common IR (text spans + table cells + positions). The recipe operates on the IR, not the mechanism — so a saved format is front-end-agnostic and the "two mechanisms can't share a config" problem dissolves. |
| **Bridge-only LLM in v1; no separate `AIBackend`, in-process keys, or `ollama`** | The agent the user is already driving MoneyBin with *is* the LLM. It reads text and scans (vision) natively and returns rows — zero new infrastructure, reusing the cold-start export/apply pattern. A separate `AIBackend` (MoneyBin holding its own keys / making its own outbound calls) is too much surface for this stage. In-process cloud backends and a local-first `ollama` rung are clean additive follow-ups on the same recipe/routing machinery. |
| **Honest egress, not fake redaction** | You cannot reliably redact a document you haven't parsed, and for *extraction* the sensitive values ARE the payload (unlike categorization, which redacts amounts and keeps description shape). So the lever is *controlling where the raw document goes*. In v1 it goes nowhere (deterministic) or to the agent the user already chose (bridge) — never a MoneyBin-initiated third-party send. Replaces the spec's unbacked "redacted preview" for parsing. |
| **Vision in v1 via the bridge; no `pytesseract`** | Scans (~≤30%, upper bound) are read by the driving agent's vision in one step (image→rows). `pytesseract`+`poppler` (the deps #186 deleted) would add system-install friction for a noisier, two-step path serving the smallest slice. A fully-offline-zero-key scan path is a clean additive follow-up. |
| **Reuse `raw.tabular_transactions` (`source_type='pdf'`)** | Coherence: a PDF's transaction rows ARE tabular data. Matching, categorization, and reports pick them up unchanged. `source_type` is unconstrained, so no migration. |
| **Seeds use plain DuckDB views, not SQLMesh `SEED` models** | Inherited from `connect-gsheet.md` line 54: SQLMesh `SEED` is for static git-versioned CSV; per-import apply overhead and the replace-on-load contract fight a mutable, re-importable seed store. (Directly answers the brainstorm's "treat as custom SQLMesh seeds?" — no.) |
| **One unified spec** | The deterministic + bridge + routing ladder is a single user-facing feature with one import command. Splitting C and F across two docs would force a reader to hold both to follow one escalation path. |

## Requirements

### Extraction ladder

1. **Deterministic rung (default, zero egress).** Native-text PDFs are extracted with `pdfplumber` (and optionally `camelot` for ruled tables) into the IR, then to rows. No network, no LLM, no notice.
2. **Confidence-gated escalation.** Every extraction yields a confidence score (`0.7·required_field_completeness + 0.3·important_field_completeness`, carried forward from W-2). Below threshold (default 0.7) the rung escalates to the bridge; above, it proceeds. Thresholds are config, not hardcoded.
3. **Bridge rung (escalation).** When the deterministic rung can't crack a layout — or the PDF is a scan with no text layer — MoneyBin emits the document (extracted text and/or page image) plus an extraction request for the **driving agent** to fulfill, and applies the agent's returned recipe + rows back. No MoneyBin-initiated LLM call; the agent is the model. Surfaced to the user and audit-logged (Requirement 14).
4. **Scanned/image PDFs (vision via the bridge).** A PDF with no extractable text layer skips the deterministic rung and goes straight to the bridge, whose agent reads the page image (vision). No `pytesseract`, no vision backend in MoneyBin. When no bridge is present, a scan falls to Requirement 5's explicit unsupported outcome — there is no text to seed.
5. **No-agent degradation.** When no bridge is present (a bare CLI invocation with no driving agent): native-text PDFs still extract on the deterministic rung, and a native-text statement the rung can't *structure* fails with `import_pdf_needs_help` and loads nothing ([`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2). A **scanned PDF (no text layer) has nothing to seed and no bridge to read it** — it returns an explicit "needs a vision-capable backend (agent/bridge)" unsupported outcome, never a silent failure. Cloud/local in-process backends that would close this gap are deferred (Out of Scope).

### Recognition & learning

6. **Layout fingerprint match.** On import, compute a layout fingerprint and look it up in `app.pdf_formats`. A match on a **text/table** front-end replays the saved recipe deterministically — **no bridge**. A match on a **`vision`** front-end (scanned layout) re-runs through the bridge — vision IR carries no cheap deterministic replay (see Open Question 3).
7. **Recipe authoring & save on first contact.** On first contact with an unseen layout, MoneyBin produces and saves a recipe so the next statement from the same issuer replays for free (Requirement 6). The *author* depends on the rung: a **high-confidence deterministic extraction auto-derives** the recipe from the structure it detected (anchors / columns / date format / sign convention / mapping) — no bridge; a **low-confidence or scanned layout escalates to the bridge**, which authors the recipe, a field mapping, and a routing decision (`transactions` | `seed`). Either way the recipe is saved (auto-save default, Requirement 8) so deterministic replay (Requirement 6) fires on the dominant clean-statement case, not only on layouts that had to escalate. The recipe is human-readable text-structural rules, not pixel geometry.
7a. **Statement-metadata capture (both rungs).** Capturing statement metadata distinct from the transaction rows — account identifier and label, account type/product, routing number, currency, statement period, and opening/closing balances — is part of *extraction*, not bridge-exclusive. The deterministic rung finds conservative labelled anchors and the bridge freezes the same captures into its recipe. These fields are evidence: complete identifiers feed Requirement 10a; labels/products and currency improve account context and review; balances drive reconciliation; routing is retained as issuer context. None becomes an independent silent-match key. A captured balance keeps its printed sign: a minus or parentheses means negative, and `CR`/`DR` follow the recipe's sign convention (`CR` is negative under `negative_is_income` and positive otherwise; `DR` is the reverse). A balance whose sign cannot be determined is not captured, never stored unsigned, and no later balance label is read in its place. A parenthesised mention that disagrees with a plain one of the same label captures nothing. A dash set apart from both label and amount is a separator, not a sign.
8. **Vetting & persistence.** Bridge-authored recipes (semantic guesses) are surfaced for confirmation (CLI interactive / MCP `import_confirm`) before persisting; a high-confidence deterministic auto-derived recipe that passes reconciliation (Requirement 9) persists without mandatory vetting — the gate is the check. Auto-save by default; `--no-save-format` to skip; an interactive session can always review or override either way. Persisted recipes live in `app.pdf_formats`.
9. **Reconciliation gate — the primary validator, on every transaction load.** Before **any** extraction is routed to transactions — first-seen deterministic, replayed, or bridge-authored — it must pass **balance reconciliation**: the extracted rows tie to the statement's stated opening/closing balance and totals — money-in minus money-out equals `closing − opening`, computed on the **raw extracted values pre-sign-normalization**, in the statement's own terms (split debit/credit columns: `sum(credits) − sum(debits)`; a single signed-amount column: `sum(amounts)`; MoneyBin's canonical `negative = expense` sign is applied only *after* the gate passes). This is the strongest correctness signal a financial document offers, and the backstop for signal/noise separation (see *Signal vs. noise* under Architecture). Secondary checks: confidence score, row-count sanity, sign-convention. Any failure — typically a subtotal counted as a transaction or a dropped row — blocks the silent load: a replayed recipe is first **re-derived deterministically** from the document, and the fresh recipe is accepted only if it passes this same gate (the self-heal rung — see Req 9a; bounded by the source and sign-convention guards described there); failing that it re-escalates to the bridge and refreshes — or, with no bridge present, the stale replay is rejected and the import fails (Requirement 5) rather than loading unbalanced; a first-seen deterministic extraction likewise escalates to the bridge, or, with no bridge present, fails (Requirement 5). Neither is seeded, on any surface. Documents that expose no stated totals fall back to confidence + row-count and are flagged `unreconciled`. The gate applies to the transactions route only — seeds carry no schema contract to reconcile.

9a. **Recipe versioning.** A recipe refresh — triggered by the reconciliation gate (Requirement 9) or a manual edit — creates a new **version**, never a silent overwrite. `app.pdf_formats.version` increments; the change is audited via `PdfFormatsRepo` (Invariant 10) and is reversible to a prior version through the audit-log undo (Invariant 11, per `data-recovery-contract.md`). Undo of a bad refresh restores the previous recipe version. History lives in the audit log — no separate version table. **Status:** Phase 2a landed the `PdfFormatsRepo.bump_version` primitive (manual-edit and undo paths). Phase 2b lands the **automatic** `bump_version` on a stale saved recipe: when a saved recipe stops serving its layout — it fails `model_validate` on replay (→ deterministic auto-derive), stops reconciling (→ deterministic self-heal, else bridge re-derive), or replays and reconciles while capturing an account id carrying no digits (→ deterministic self-heal, accepted only when the fresh derivation gains a digit) — the re-derived recipe is installed as a new version in place of the stale row, rather than colliding with it on the fingerprint-derived primary key and being skipped. The self-heal rung exists because a persisted recipe freezes the derivation logic that wrote it: without it, a fix to `derive_recipe` never reaches an already-saved format, and the layout stays broken forever with no signal beyond a growing seed pile. The bump is audited and undo-reversible (Invariant 11), so a bad refresh restores the prior version.

9c. **Sign convention — derive by disclosure, confirm the inversion, defer to the human.** A single signed-amount column carries no evidence of which way it points: a checking statement (`−50` groceries, `+150` paycheck) and a credit-card statement (`+150` charge, `−50` payment) have identical sign distributions, and — because the reconciliation gate (Requirement 9) sums the raw pre-normalization amounts — **both reconcile cleanly with the signs exactly backwards**. Reconciliation therefore offers zero protection here; the signal has to come from outside the numbers. It comes from the statement's own legally-required card disclosures (`minimum payment`, `credit limit`, `available credit`, `payment due date`, `annual percentage rate`). When those are present, derivation *proposes* `negative_is_income` (charges are expenses, payments are credits); when they are absent and no amount is negative, the convention is genuinely ambiguous and the document escalates rather than guessing. The inversion is **never applied silently on first contact** — it is confirmed once per statement format (`--confirm` = "yes, a card"; `--sign negative_is_expense` = "no, not a card"), because a wrong inversion corrupts every row on this import and on every future replay, and a persisted recipe replays forever. Two guards keep it honest: the replay guard is **symmetric** — a saved card (`negative_is_income`) recipe refuses to replay onto a document that no longer carries card disclosures, exactly as a saved bank recipe refuses a card — and an explicit `--sign` override that *overrules* the detector is recorded as ratified (`Recipe.sign_ratified`) so it survives replay, while an agreeing override or a `--confirm` does not disarm the guard. Ratification is a **human** act: the bridge cannot set `sign_ratified` (it is rejected at the response boundary and stripped from the recipe shown to the agent), and `import_confirm(preview_id=..., bridge_response=...)` uses the shared MCP elicitation gate or, for a client without elicitation, the explicit CLI `moneybin import confirm <file> --bridge-response response.json --confirm` fallback. A confirmed card additionally types its account `credit` (Requirement 10a), so it is negated as a liability in `core.fct_balances`. **Deliberately out of scope:** `split_debit_credit` card statements (Phase 2b — the reconciliation direction for a card's separate debit/credit columns is unsupported and declines), and trusting a bound account's type over the document scan (the account is unknown at derivation time and PDF-minted accounts carry no type until this requirement sets one — a future improvement seeded by the `credit` typing above).

9b. **Bounded recipe execution (security).** The recipe executor runs bridge-authored patterns against untrusted document text, so a pathological or hostile pattern — catastrophic-backtracking regex, or a crafted PDF that triggers ReDoS on a benign one — must not hang import. Two bounds, both required: **(a) static, at recipe-save** — reject any pattern exceeding a max length (config `pdf.recipe.max_pattern_len`, default 200 chars) or containing nested unbounded quantifiers (e.g. `(a+)+`), via inspection of the compiled pattern; **(b) dynamic, at execution** — run each pattern under a hard wall-clock timeout (config `pdf.recipe.pattern_timeout_ms`, default 100 ms) enforced with the `regex` module's `timeout=` parameter — which takes **seconds**, so convert at the call site: `timeout = pattern_timeout_ms / 1000` (100 ms → `timeout=0.1`); stdlib `re` has no timeout at all — failing the row to re-escalation rather than hanging. Metric: pattern length + quantifier-nesting depth (static) and per-pattern wall-clock (dynamic); values are named config constants. Prefer simple anchor/delimiter patterns over arbitrary regex. Finance + AI = zero trust budget (`AGENTS.md`).

### Routing — the two outcomes

10. **Transaction-shaped → core.** Rows the format routes as `transactions` are written to `raw.tabular_transactions` with `source_type='pdf'` and flow through the existing matching / categorization / reporting pipeline. v1 core targets: transactions and balances.
10a. **Account resolution.** Every PDF uses an opaque document-content `source_native` key under an issuer-independent origin, so exact-file re-import is idempotent without treating issuer+last-four as identity or drifting when issuer detection changes. An identifier captured by a complete-number anchor is normalized, scoped by a validated routing number, and retained only as the existing encrypted `full_number` ref; exact equality may auto-adopt and shares the scope emitted by OFX. Issuer-only, masked, suffix-only, bridge-authored, unscoped, or otherwise unproven identifiers remain review evidence alongside statement traits and incoming transaction overlap. Legacy issuer-plus-last-four PDF links are migration candidates shown with current candidates, never strong refs. Old auto-derived recipes gain newly introduced default metadata fields on replay; bridge/manual recipe omissions remain authoritative. PDF transactions never land account-less.
11. **Catch-all → seed.** Documents that are not statements and have at least one table ([`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2 defines the test) are stored in `raw.pdf_seeds` as JSON, with an auto-generated `raw.pdf_<alias>` view projecting inferred typed columns. Seeds require an `--alias` (kebab/slug; default derived from issuer + document type, refused on collision).
12. **Seed access boundary.** Seeds do not participate in matching, categorization, or curated `reports.*`. They ARE queryable via `sql_query` MCP, the REPL, and user SQL joining to `fct_transactions`, and appear in `moneybin://schema` with a `pdf-seed` origin marker. Documented at import time.
13. **Investments deferral.** Brokerage *positions/holdings* PDFs route to seed until an investments core schema lands (M1J). No positions core table is invented here.

### Privacy & egress

14. **Bridge transparency + audit.** *Superseded by [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md): the bridge is now a two-phase, consented disclosure to an identified AI host, with a content-free first response, Critical-field redaction and a `smart_import_consent` audit row. The `transparency_notice` field no longer exists. Historical text:* In v1 the only document egress is to the agent the user is *already* driving MoneyBin with. MoneyBin states plainly that extraction will surface the document's content to that agent, and writes a privacy audit-log row (`smart_import_parse` actor) for every bridge hand-off. No silent send; no MoneyBin-initiated third-party call. There is no "redacted preview" claim — the values are the payload (see rationale).
15. **Local-first guarantee.** A user can import every native-text PDF on the deterministic rung with zero network calls and no bridge. Verifiable from the audit log — a grep for `smart_import_parse` returns nothing for a deterministic-only session.
16. **Best-effort minimization (deferred lever).** *Superseded by [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md) §7: the released bridge payload now redacts exactly the account numbers, routing numbers and SSNs MoneyBin identified, and nothing else is masked. Historical text:* Masking standalone identifiers (SSN, full account numbers) before egress is a defense-in-depth option that becomes meaningful when the in-process cloud rung lands (Out of Scope). It is never presented as redaction. The v1 bridge surfaces to the user's own already-trusted agent, so no masking is applied by default.

### Operational

17. **Reversible imports.** PDF imports are logged to `app.import_log` (each import gets an `import_id`) and are undoable, identical to tabular and OFX imports.
18. **Inbox support.** PDFs dropped in the watched inbox folder import via the existing inbox flow; success/failure routing and YAML error sidecars are reused. (The inbox already references PDF in its messaging.) A statement the drain cannot read is routed to `failed/` rather than blocking or seeding, whatever the routing reason. Its sidecar carries `error_code: needs_extraction`, the `route_reason`, and a next step that offers AI help only when the bridge could read the file. Nothing is written to `raw.pdf_seeds`; `app.import_log` gets one `failed` row with zero rows. The drain still seeds a document that is not a statement (Requirement 11). A person's own CLI import follows the same rule: there is no seed fallback for a statement ([`smart-import-recovery.md`](smart-import-recovery.md) Requirement 2).
19. **No silent failure.** Every import produces a visible outcome — loaded (to core or seed), pending-vetting, failed with a reason and a next step, or declined — never "imported but wrong."
19a. **Bounded MCP preview snapshots.** `import_preview` refuses a PDF larger
than `ImportSettings.pdf_preview_size_limit_mb` (default 100 MB, configurable
with `MONEYBIN_IMPORT___PDF_PREVIEW_SIZE_LIMIT_MB`) before materializing file
content or inserting the encrypted snapshot. Capture reads no more than the
preflight size plus one byte and rejects a file that changes before parsing,
hashing, or persistence.

## Data Model

### New table: `raw.pdf_seeds` (catch-all storage) — implemented Phase 1

Pure-JSON storage (we don't know the schema); the auto-generated per-alias view supplies the typed projection. Mirrors `raw.gsheet_seeds`, minus live-mirror soft-delete (PDFs are one-shot files, not a live connection — re-imports dedup by content+position hash).

```sql
/* Row-level storage for the PDF seed (catch-all) path. JSON column holds the
   extracted row verbatim; per-alias auto-generated views in raw.pdf_<alias>
   project JSON paths into typed columns for ergonomic SQL. Identity is a
   position-aware content hash (see "Row identity" below) so re-importing
   the same statement under the same alias is a no-op (idempotent within an
   alias; PK is (alias, row_hash) — the same document under a different alias
   is a distinct seed source by design). */
CREATE TABLE IF NOT EXISTS raw.pdf_seeds (
    alias VARCHAR NOT NULL,        -- Logical seed source; becomes view name raw.pdf_<alias>
    row_hash VARCHAR NOT NULL,     -- Position-aware content hash (pdf_ prefix); stable identity for dedup
    data JSON NOT NULL,            -- Extracted row as a JSON object: field-name -> value
    source_file VARCHAR NOT NULL,  -- Original filename (informational; basename only, no path)
    page INTEGER,                  -- Source page number (informational)
    import_id VARCHAR NOT NULL,    -- Import that wrote this row (FK to app.import_log; reversibility)
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, -- First observed; does not change on re-import
    PRIMARY KEY (alias, row_hash)
);
```

**Row identity — position-aware, not pure content.** `row_hash = "pdf_" + SHA-256(alias|p<page>r<row_idx>|json(row))[:16]`, where `row_idx` is a per-page running counter over extracted cells (sorted). The page+index component is load-bearing: a statement legitimately contains repeated rows (two same-day same-amount coffee charges), and a pure content hash would silently collapse them to one. Position-awareness keeps the dedup invariant — *same content at the same physical position* — narrow enough to preserve true duplicates while still making re-imports of the same statement a no-op. The pure content hash described in earlier drafts of this spec was discarded for this reason during Phase 1.

**First-import ownership.** Re-imports use `INSERT OR IGNORE`: rows already present keep their original `import_id`, so reverting a later import never removes rows the first import's log claims as complete. Audit/metrics report the *inserted* count (≤ extracted), not the extracted count, so re-imports don't inflate dashboards.

**Carry columns + system-column boundary.** The auto-generated `raw.pdf_<alias>` view projects inferred typed columns from the `data` JSON, plus a small set of *carry columns* lifted from row metadata: today `_page` and `_loaded_at` for PDF, `_page`/`_row_number`/`_deleted_from_source_at`/`_loaded_at` for gsheet. Carry columns are emitted with a leading underscore by the shared `generate_seed_view_sql` builder so they never collide with extracted field names and so any consumer (SQL/MCP/recipe) can tell a system column from extracted content by syntax alone. Phase 2 recipes MUST treat any `_`-prefixed key in the IR as system-owned and never map it to a destination field.

### New table: `raw.pdf_balances` (statement balances)

A statement whose rows load and reconcile also stores the balances it prints, one row each. A rejected or pending statement stores none. DDL: `src/moneybin/sql/schema/raw_pdf_balances.sql`.

- **Dates.** `closing` is dated `period_end`; `opening` is dated the day before `period_start`. A balance whose period date is missing is skipped.
- **Sign.** The stored balance is the printed one, negated under `negative_is_income`, so an amount owed is negative. A `sign=` override re-reads the balances under the new convention; if they no longer add up with the rows, neither is stored.
- **Identity.** The primary key includes `source_file`, so a copy imported from another path adds rows for the same account and date. Deduplication belongs to staging.
- **Revert.** Reverting the import removes its rows. A forced re-import of a loaded file records no balance; one for an already-imported statement is recorded by reverting it and importing again.

`prep.stg_pdf__balances` keeps one balance per account and date: `closing` wins over `opening`, then the latest load. `core.fct_balances` reads it as `source_type='pdf'`. On one date it ranks below a typed-in or bank-feed balance and above a running-balance column.

Reverting and importing again keeps the notes, tags and categories on the re-imported transactions.

### Running balance on transaction rows

A column headed `Balance` or `Running Balance` fills `raw.tabular_transactions.balance`. Like other tabular running balances, it reaches `core.fct_balances` as `source_type='tabular'`, below the statement's own `pdf` balance.

- **Parsed at write.** The recipe keeps the cell as printed, whatever cast it declares, so saved formats work unchanged.
- **Sign.** The rule for statement balances applies, including `CR` and `DR`. A cell that is not one signed amount, or whose sign cannot be determined, stores NULL.
- **Blank cells.** A line one column short of a layout ending in the balance column is a row with no balance, unless it is a balance line. Its last number is read as the amount. Reconciliation is what rejects a line that printed only a balance.
- **Identity.** The balance is not part of `transaction_id`.
- **Already imported.** Revert the statement and import it again.

A non-statement file named `balances.pdf` or `seeds.pdf` gets the view `raw.pdf__<alias>`, which keeps the table names free.

### New table: `app.pdf_formats` (learned layouts) — Phase 2

Parallels `app.tabular_formats`; shares the field-mapping / sign / date / number concepts, adds the PDF-specific fingerprint, front-end, recipe, and routing.

```sql
/* Learned PDF layouts. On first contact the bridge proposes a recipe + mapping +
   routing; the user vets it; it is saved here. Future PDFs whose fingerprint
   matches replay the recipe deterministically with no bridge. Parallels
   app.tabular_formats. */
CREATE TABLE IF NOT EXISTS app.pdf_formats (
    name VARCHAR PRIMARY KEY,            -- Machine identifier (e.g. "chase_checking_pdf")
    institution_name VARCHAR NOT NULL,   -- Human-readable issuer (e.g. "Chase")
    document_kind VARCHAR NOT NULL,      -- Free slug for the document type (e.g. "checking_statement", "1099b")
    layout_fingerprint JSON NOT NULL,    -- Text/structural signature used to recognize this layout on future imports
    front_end VARCHAR NOT NULL,          -- IR producer for replay: text (pdfplumber), table (camelot), or vision (re-run via bridge; not cheap-replay)
    extraction_recipe JSON NOT NULL,     -- Declarative rules: metadata-capture anchors (account id, period, balances) + IR->rows rules (region anchors, row delimiters, field order, type/sign)
    routing VARCHAR NOT NULL CHECK (routing IN ('transactions', 'seed')), -- Outcome this format produces
    field_mapping JSON,                  -- Destination field -> extracted field (transactions routing); NULL for seed
    seed_alias VARCHAR,                  -- View alias for routing='seed' (raw.pdf_<seed_alias>); NULL for transactions
    sign_convention VARCHAR,             -- negative_is_expense | negative_is_income | split_debit_credit (transactions)
    date_format VARCHAR,                 -- strftime format for date parsing
    number_format VARCHAR NOT NULL DEFAULT 'us', -- us | european | swiss_french | zero_decimal
    source VARCHAR NOT NULL DEFAULT 'detected', -- detected (bridge-proposed + vetted) | manual
    version INTEGER NOT NULL DEFAULT 1,         -- Bumped on each recipe refresh; prior versions recoverable via app.audit_log (Invariant 11); undo restores a previous version
    times_used INTEGER NOT NULL DEFAULT 0,      -- Successful imports using this format
    last_used_at TIMESTAMPTZ,                     -- Most recent successful use
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
```

### Reused

- `raw.tabular_transactions` — transaction-shaped rows land here with `source_type='pdf'`. **No migration needed**: `source_type` is an unconstrained `VARCHAR`; only the value-list comments in `app_import_log.sql` and `.claude/rules/database.md` get `'pdf'` appended.
- `app.import_log` — reversibility (each import gets an `import_id`).
- `app.audit_log` — `app.pdf_formats` mutations route through a `PdfFormatsRepo` emitting a paired audit row (Invariant 10); also holds recipe-version history for undo (Req 9a / Invariant 11).
- `moneybin://schema` — `raw.pdf_<alias>` seed views surface here with a `pdf-seed` origin marker.
- *Deferred:* `app.ai_consent_grants` is **not** used in v1 (the bridge needs no per-backend consent grant); it attaches to the future in-process cloud rung.

### `tables.py` constants

`PDF_SEEDS = TableRef("raw", "pdf_seeds")` (Phase 1, shipped). `PDF_BALANCES = TableRef("raw", "pdf_balances")`. `PDF_FORMATS = TableRef("app", "pdf_formats")` (Phase 2).

## Architecture

```mermaid
flowchart TD
    A[PDF file] --> B{Text layer present?}
    B -- yes --> C[Deterministic: pdfplumber/camelot -> IR]
    B -- no scan --> BR
    C --> F{Fingerprint in app.pdf_formats?}
    F -- match --> R[Replay saved recipe]
    F -- no match --> S{Confidence >= threshold?}
    S -- yes --> DSAVE[Auto-derive + save recipe]
    DSAVE --> ROUTE
    S -- low --> BR[Bridge: driving agent extracts -> proposes recipe + mapping + routing]
    BR -- "no driving agent, or the bridge cannot help" --> FAIL[Fail: import_pdf_needs_help, failed import_log row, nothing seeded]
    BR --> NOTICE[Surface doc to agent + audit log]
    NOTICE --> VET[User vets recipe + mapping + routing]
    VET --> SAVE[(Save app.pdf_formats)]
    SAVE --> ROUTE
    R --> ROUTE
    ROUTE{Routing}
    ROUTE -- transactions --> GUARD{Reconciliation gate: balances / confidence / row-count}
    GUARD -- pass --> IDCHK{"Replay captured an account id with no digits?"}
    IDCHK -- no --> T[raw.tabular_transactions source_type=pdf -> matching/categorization/reports]
    IDCHK -- yes --> HEAL
    GUARD -- "fail (replay of a detected recipe)" --> HEAL[Self-heal: re-derive from the document]
    GUARD -- fail --> BR
    HEAL --> HGATE{"Fresh recipe reconciles, and gains a digit if that was the trigger?"}
    HGATE -- "no (or underivable): reconciliation trigger" --> BR
    HGATE -- "no: digit-free trigger, statement still loads" --> T
    HGATE -- "yes, same sign convention" --> BUMP[bump_version: repair the saved recipe] --> T
    HGATE -- "yes, sign convention changed" --> HSIGN{Human ratifies the flip?}
    HSIGN -- confirm --> BUMP
    HSIGN -- "override (--sign)" --> BUMP
    ROUTE -- "seed (not a statement)" --> SEED[raw.pdf_seeds JSON + raw.pdf_alias view -> SQL/MCP]
```

**Intermediate representation (IR).** A front-end-neutral structure: ordered text spans with positions, plus any table cells (`row`, `col`, `bbox`, `text`). `pdfplumber`, `camelot`, and the bridge all emit it; the recipe consumes it. This is the seam that lets one saved format survive a change of rung.

**Recipe (the reusable artifact).** Declarative, human-vettable rules over the IR — e.g. *anchor on a line matching `Date\s+Description\s+Amount`; rows until `Total`; split on 2+ spaces; fields = [date, description, amount]; date `%m/%d/%Y`; parenthesized = negative.* Executes as regex + split + cast (deterministic, no model). The field-mapping half reuses the `app.tabular_formats` concept; the IR-extraction half is new.

**The bridge.** When escalation is needed, MoneyBin returns the IR (or page image) plus a structured extraction request from `import_preview`; the driving agent fills it and calls `import_confirm` with the proposed recipe + rows. This is the cold-start export/apply pattern — MoneyBin makes no LLM call of its own.

**Signal vs. noise — three categories, not two.** A statement isn't "table + noise." It's three things: the **transaction rows**; the **statement metadata** (account number, statement period, opening/closing balances) that lives in the header/summary box; and genuine **noise** (logo, marketing, legal disclaimers, page numbers). The first two are *both* signal — and crucially, the summary box is where reconciliation gets the balances it checks against, so it is *captured*, not dropped. The recipe separates the three in layers:

1. **Metadata capture** pulls the account identifier, statement period, and opening/closing balances from the header/summary via labelled anchors (the value after `Account Number:`, after `Beginning Balance`, …). These feed account resolution (Requirement 10a) and supply reconciliation's expected totals.
2. **Region anchors** carve the transaction-table region by *text boundary*, not page coordinates — start after the line matching `Date\s+Description\s+Amount`, stop at `Total` / a `Member FDIC` footer line. A text anchor survives the region shifting a few lines month to month (a pixel bbox would not).
3. **Row filters** drop the junk that interleaves *within* the region — section headers, subtotals, running-balance lines, `^Page \d+ of`, blanks — via skip-patterns in the recipe.
4. **Reconciliation** proves the split was correct: surviving rows must tie to the captured balances by the pre-normalization identity defined in Requirement 9 (money-in − money-out = `closing − opening`). A summary line mistaken for a transaction (double-count) or a dropped row breaks the identity and re-escalates (Requirement 9).

The hard semantic call — "this is the table, that's the summary, that's boilerplate" — is made once by the bridge on first contact (LLMs are reliable at it) and frozen into the anchors + captures. Replay needs no intelligence, only the reconciliation backstop.

## Observability

Per `observability.md` and `src/moneybin/metrics/registry.py`, instrument the import path with metrics recorded manually at the relevant call sites. New metrics (counts/IDs/status only — no PII per `.claude/rules/security.md`):

| Metric | Type | Purpose |
|---|---|---|
| `pdf_import_total{outcome,rung}` | counter | Imports by `outcome` (`transactions`/`seed`/`failed`/`unsupported`/`needs_extraction`) and `rung` (`deterministic`/`bridge`). |
| `pdf_extraction_confidence` | histogram | Confidence-score distribution; surfaces threshold tuning needs. |
| `pdf_recipe_hit_total` | counter | Fingerprint matched → deterministic replay (no bridge). The "adaptation" KPI. |
| `pdf_bridge_escalation_total` | counter | Imports that needed the bridge. Ratio to `recipe_hit_total` tracks learning payoff. |
| `pdf_replay_guard_failure_total` | counter | Saved recipe drifted and re-escalated. Rising values flag fingerprint or recipe brittleness. |
| `pdf_seed_rows_total{alias}` | counter | Rows landed in `raw.pdf_seeds` per alias. |
| `pdf_balances_total{outcome}` | counter | Statement balances `recorded`, or skipped for `no_period_date` or `unreadable_sign`. |
| `pdf_bridge_egress_total` | counter | Documents surfaced to the bridge — the observable companion to the `smart_import_parse` audit rows. |

## Surface Design

Per `.claude/rules/surface-design.md`, PDF import stays within the existing import workflow. It uses **`import_confirm`** for the propose→review→confirm step — the `confirm` verb (a sanctioned entry in the surface-design verb vocabulary: accept-or-override an interactively-presented proposal, the terminal step of a propose→review→confirm workflow). This is the **shared import-family tool specified in [`smart-import-confirmation.md`](smart-import-confirmation.md)** (the owner of the confirm flow, the unified confidence contract, and the `resolve_or_confirm` primitive), not a PDF-exclusive addition; it is registered and PDF extends its payload with a `bridge_response`. The bridge payload is a data-shape addition to `import_preview`'s response and `import_confirm`'s input. PDF introduces no new command *group* — it is fused into `import`, not a parallel surface.

## Implementation Plan

### Files to Create

Phase 1 (shipped) and Phase 2 (next) are interleaved here so the layout reads as one unit.

- `src/moneybin/extractors/pdf/__init__.py` — `PDFExtractor` exports. **Phase 1: shipped** (re-exports `PDFExtractor` from `extractor.py`). Phase 2 evolves this if rung-dispatch needs its own surface above the front-ends.
- `src/moneybin/extractors/pdf/ir.py` — IR dataclasses + normalization. **Phase 1: shipped** (`PdfDocument`, `PdfTable`).
- `src/moneybin/extractors/pdf/extractor.py` — Phase 1's deterministic front-end (`pdfplumber` → IR). **Phase 1: shipped.** Phase 2 may rename to `frontends/text.py` and add `frontends/__init__.py` if a second front-end (vision-via-bridge) materializes; until then a single file is simpler than a two-file `frontends/` package for one front-end.
- `src/moneybin/extractors/pdf/recipe.py` — recipe schema, deterministic executor (bounded: per-pattern timeout + complexity cap, Req 9b), confidence scorer, replay guard. **Phase 2.**
- `src/moneybin/extractors/pdf/routing.py` — known/seed routing + fingerprinting. **Phase 2.**
- `src/moneybin/extractors/pdf/bridge.py` — build the bridge extraction request (IR / page image) and parse the agent's returned recipe + rows. (No `AIBackend`; this is the export/apply seam.) **Phase 2.**
- `src/moneybin/extractors/pdf/seed_store.py` — `write_pdf_seed`: position-aware hash, `INSERT OR IGNORE` ownership, per-alias view (re)generation, typed-column inference. **Phase 1: shipped.** Phase 2 calls this on the `seed` routing branch unchanged.
- `src/moneybin/repositories/pdf_formats_repo.py` — audited `app.pdf_formats` mutations (Invariant 10) + recipe versioning (bump `version`, history via audit log, Req 9a). **Phase 2.**
- `src/moneybin/sql/seed_view.py` — `generate_seed_view_sql` **lifted** from `connectors/gsheet/view_generator.py` so both gsheet and PDF use one implementation. **Phase 1: shipped** (with carry-column auto-prefix; see Data Model).
- `src/moneybin/sql/schema/raw_pdf_seeds.sql` — **Phase 1: shipped.** `src/moneybin/sql/schema/app_pdf_formats.sql` — **Phase 2.**
- `src/moneybin/sql/migrations/V025__add_pdf_seeds.sql` — **Phase 1: shipped.** Phase 2 adds `V0NN__add_app_pdf_formats` (number assigned at implementation by checking `src/moneybin/sql/migrations/` for the current latest, to avoid a collision); fresh DBs get the schema file above via `init_schemas`.
- Tests under `tests/moneybin/test_extractors/test_pdf/` (+ fixtures) and a scenario. **Phase 1: shipped** for the seed path; Phase 2 adds recipe / routing / bridge / replay-guard / reconciliation tests.

### Files to Modify

- `src/moneybin/tables.py` — add `PDF_SEEDS`, `PDF_FORMATS`.
- `src/moneybin/connectors/gsheet/view_generator.py` — re-export / import the lifted `generate_seed_view_sql` from the shared module (no behavior change for gsheet).
- `src/moneybin/connectors/gsheet/adapters/raw_seed.py` — imports `generate_seed_view_sql` directly from `view_generator` (line 31); verify the re-export keeps this import path resolving (no edit expected beyond confirming it).
- `src/moneybin/services/import_service.py` — dispatch `.pdf` to `PDFExtractor`; wire routing → tabular load or seed store; resolve the captured account id via the existing account-matching (Req 10a).
- `src/moneybin/services/inbox_service.py` — accept `.pdf`; non-interactive drains that need the bridge route to `failed/` with a "needs extraction" sidecar.
- `src/moneybin/mcp/tools/import_tools.py` — extend `import_preview` for the PDF bridge payload (request out); register the import-family `import_confirm` tool if `smart-import-confirmation.md` hasn't already (vetted recipe + rows in).
- `docs/specs/moneybin-mcp.md` + `docs/specs/moneybin-capabilities.md` — record the `import_confirm` branch and `import_preview`'s live staged-write contract: dynamic file-derived classification, maximum critical sensitivity, changed escalation response, and audit side effect.
- `moneybin://schema` provider — surface `raw.pdf_<alias>` views with a `pdf-seed` marker.
- `src/moneybin/sql/schema/app_import_log.sql` + `.claude/rules/database.md` — append `pdf` to the `source_type` value-list comments.
- `docs/specs/privacy-and-ai-trust.md` — replace the parsing "redacted preview" promise with the bridge-transparency model (Requirements 14–16). **Lands with the implementation that introduces the egress path (Phase 3/4), not in this spec-design PR** — until then the two specs are transiently inconsistent on the parsing-redaction promise; this spec is the authority, and `privacy-and-ai-trust.md` catches up when the code ships.

### Key Decisions

Captured in the Design Rationale table. The load-bearing ones: **bridge-only LLM** (no `AIBackend`, no in-process keys, no `ollama` in v1); LLM-as-recipe-generator (not per-import parser); one IR with the recipe above the rung; honest egress (no fake redaction; v1 egress is the user's own agent); vision via the bridge, no `pytesseract`; seeds as DuckDB views, not SQLMesh seeds; `source_type` reuse needs no migration.

## CLI Interface

PDF is just another type to the existing `import` group — no new top-level command.

```bash
moneybin import ~/Downloads/chase_checking_may.pdf      # auto: deterministic -> (match? replay : escalate to bridge)
moneybin import statement.pdf --adapter=seed --alias=fidelity-positions  # force the catch-all
moneybin import statement.pdf --no-save-format          # extract but don't persist the learned recipe
moneybin import formats --type=pdf                      # list learned PDF layouts
```

Vetting is interactive on a TTY (show the proposed recipe + sample rows + routing; confirm/edit/abort), matching the tabular confirm flow. When the bridge is needed, MoneyBin states that the document will be surfaced to the driving agent before doing so.

## MCP Interface

Reuses the existing `import_files`, `import_preview`, and `import_status(sections=["formats"])` read, plus the import-family **`import_confirm`** (specified in `smart-import-confirmation.md`; registered with its PDF-bridge branch in PR #241):

- `import_preview` on a PDF returns the extraction outcome and, when escalation is needed, the **bridge payload**: the IR (or page image) + a structured request for the agent to propose recipe / mapping / routing. The live tool is a staged write (`readOnlyHint=false`, non-idempotent), classifies its file-derived payload dynamically, and declares maximum critical sensitivity. The bridge payload also carries the **Req 14 transparency notice** — the plain statement that proceeding surfaces the document to the driving agent; in MCP mode this is how the notice reaches the user (the agent surfaces it before calling `import_confirm`), and the audit row writes on the hand-off.
- `import_confirm` (`read_only=False`; shared import-family tool, registered) accepts the vetted recipe + rows via `bridge_response` → saves `app.pdf_formats` (audited, reversible via Invariant 11) → loads (to core or seed).
- Seed views are discoverable through `moneybin://schema`; query via `sql_query`.

Registering `import_confirm` **and** the `import_preview` contract change trigger the surface-change discipline (`mcp.md`): the implementation PR updates `moneybin-mcp.md` (tool definitions + sensitivity tiers) and `moneybin-capabilities.md` (new capability row). Response envelope and error shapes otherwise follow `moneybin-mcp.md`.

### Bridge contract notes

- **`saved_recipe_for_re_derive` is the *failing* recipe, not a proposal.** On a `replay_failed_re_derive` egress (a saved recipe stopped reconciling), the bridge payload includes the saved recipe purely as reference — the patterns the agent should inspect and refresh — alongside the document. The agent still returns a *new* recipe; the saved one is never re-applied as-is.
- **Two distinct `reason` namespaces.** Escalation (`ConfirmationRequired.reason`, in the `import_preview`/`import_files` egress envelope) uses `unknown_layout` / `validation_failure`. Apply (`BridgeApplyResult.reject_reason`, from `import_confirm`) uses the routing reason that failed re-execution (e.g. `reconciliation_failed`). They describe different lifecycle stages — egress (why we're asking) vs. apply (why the proposal was rejected) — so an agent reading both should not expect a shared vocabulary.

## Testing Strategy

- **Fixture PDFs + expected YAML** (per `testing-normalize-description-fixtures.md` convention): a small corpus of native-text statement layouts with ground-truth rows. Contributor-friendly.
- **Unit:** IR normalization; recipe executor (regex/split/cast); confidence scorer; replay guard (reconciliation pass/fail); fingerprint match; routing decision.
- **Seed path:** `raw.pdf_seeds` write + `raw.pdf_<alias>` view generation (shared `generate_seed_view_sql`) + `moneybin://schema` surfacing.
- **Reversibility:** import → undo restores prior state (core and seed).
- **Scenario:** empty DB → import fixture PDF → assert core rows / seed view contents against ground truth.
- **E2E:** subprocess `moneybin import <fixture.pdf>` golden path (deterministic rung — no bridge needed).
- **Bridge:** faked — feed a canned agent response (recipe + rows) into `import_confirm` and assert it persists the format and loads correctly. No real agent/LLM in tests. (Per `.claude/rules/agent-experience.md`, harness-driven tests need no AX report.)

## Synthetic Data Requirements

Generate native-text PDF fixtures from existing synthetic personas: a checking statement, a credit-card statement, and one non-transaction document (e.g. a positions summary) to exercise the seed path. Each ships with ground-truth rows for assertion. Scanned-PDF fixtures are deferred with the vision/bridge work.

## Dependencies

- **`pdfplumber`** (re-added; pure Python, `uv`-installable, no system binary) — deterministic native-text + table extraction.
- **`regex`** (third-party, pure Python, `uv`-installable) — the recipe executor's ReDoS guard (Requirement 9b) needs a per-pattern wall-clock timeout; stdlib `re` has no `timeout=` parameter and `regex` does. Required for the dynamic bound. These two are the only required new dependencies (kept minimal — no LLM SDKs).
- **`camelot`** — optional, ruled-table extraction; prefer its `stream` flavor to avoid the `ghostscript` system dep. Optional extra.
- **No LLM SDK, no `ollama`, no `AIBackend`** in v1 — the bridge is the driving agent, reached through the existing MCP/CLI export-apply seam.
- **No `pytesseract` / `poppler` / `pdf2image`** in v1 (the deps #186 removed stay removed).
- **Prerequisites (all shipped):** `app.import_log`, the tabular pipeline + `ingest_dataframe`, the `app.audit_log` repo pattern, the import workflow, and the gsheet `generate_seed_view_sql` (to be lifted).

## Out of Scope

- **Separate `AIBackend` abstraction / in-process cloud backends** (MoneyBin holding its own keys and making its own outbound LLM calls) — deferred. Lands on the same recipe/routing machinery when justified; would add the per-file consent flow + `app.ai_consent_grants` usage and `moneybin[anthropic]`-style optional SDKs.
- **Local-first `ollama` rung** — a future zero-egress LLM option for users without a bridge; added as a local-first approach when prioritized.
- **Local OCR (`pytesseract`) zero-key offline scan path** — additive follow-up if real users need offline scans without an agent.
- **Multi-account / combined statements** (checking + savings + card in one PDF) — the PDF face of the multi-account problem; deferred to the future multi-tab / multi-account tabular-format work and solved there once, not as a PDF-specific path. (Single-account statements with a captured account id per Requirement 10a are in scope.)
- **Document semantics** — W-2/1099 → tax, positions → investments. These belong to packages (`us_tax`) / future core (investments, M1J), consuming seeds. The importer stays generic.
- **Receipts** — different doc shape (one transaction per doc); separate feature per the umbrella.
- **Password-protected PDFs** — user unlocks before import (umbrella scope line).
- **Write-back / annotation of source PDFs** — read-only.

## Open Questions

1. **Fingerprint robustness** — what signal best identifies "same layout, next month" without false-matching a different document from the same issuer? Candidate: a hash of structural anchors + column headers, tolerant of row-count and date changes. Resolve during implementation against the fixture corpus. Does not block `ready`: a weak fingerprint degrades to re-extraction (a missed match re-runs the rung; a false match fails reconciliation and re-escalates), never a silent mis-parse.
2. **Recipe expressiveness ceiling** — some layouts defeat declarative text-structural rules: a multi-section statement with interleaved running-balance lines, an account-summary box that is *itself* table-shaped (double-count risk), a transaction description that contains an anchor keyword (e.g. the literal word "Total"), or a table that breaks mid-row across a page boundary. Define "not recipe-able" operationally — no stable anchor set survives reconciliation across sample statements — and pin such layouts to per-import bridge, or fail with a next step, rather than persist a brittle recipe. Does not block `ready`: these degrade gracefully (per-import bridge → explained failure), never a silent mis-parse or dead end.
3. **Vision recipe replay** — bridge-vision IR is noisier than native text; quantify how often vision layouts re-escalate, and whether a `front_end='vision'` format is worth persisting at all or should always re-run through the bridge. Decide after the fixture work.
