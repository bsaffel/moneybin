<!-- Last reviewed: 2026-12-26 -->

# Auto-Rule Pipeline

How MoneyBin learns categorization rules from your manual choices and proposes new ones. This reference also covers how to review, tune, and roll back auto-rules, and how to drive the queue from an agent.

This is the deep technical view; for the user-facing flow, see [`docs/guides/categorization.md`](../guides/categorization.md). Design rationale and acceptance criteria live in [`docs/specs/categorization-auto-rules.md`](../specs/categorization-auto-rules.md).

Two services collaborate:

- **`CategorizationOrchestrator`** — the apply layer. It calls `AutoRuleService.record_categorization` after every successful write and `AutoRuleService.check_overrides` at end-of-batch.
- **`AutoRuleService`** — the learn layer. It owns proposal extraction, dedup, promotion, and override-driven deactivation.

`AutoRuleService` calls back into the matcher for canonical rule semantics. Observation, dedup, and override detection therefore all use the same logic as rule evaluation.

## The pipeline at a glance

A categorization can create or strengthen a proposal. You accept the proposal, and the resulting rule categorizes matching rows. Repeated corrections deactivate the rule.

```mermaid
flowchart LR
    user[User or LLM<br/>categorizes a txn] --> orch[CategorizationOrchestrator<br/>.categorize_items]
    orch -->|record_categorization| obs[AutoRuleService<br/>observe + propose]
    obs --> staged[(app.proposed_rules<br/>tracking → pending)]
    staged --> cli[transactions categorize auto review]
    cli --> accept[transactions categorize auto accept]
    accept --> rule[(app.categorization_rules<br/>created_by='auto_rule')]
    rule --> apply[CategorizationOrchestrator<br/>.apply_rules]
    apply --> txn[(app.transaction_categories<br/>categorized_by='auto_rule')]
    orch -->|check_overrides| obs
    obs -->|override threshold hit| deact[deactivate rule<br/>is_active=false]
    deact --> audit[(app.audit_log<br/>categorization_rule.deactivate)]
```

A fresh `AutoRuleService` is instantiated per batch and holds no cross-batch state. Per-batch caches live on a recording context, so the observation hook issues no per-item reads.

## Lifecycle states

Proposals move through five states in `app.proposed_rules.status`:

```mermaid
stateDiagram-v2
    [*] --> tracking: first observation<br/>(threshold > 1)
    [*] --> pending: first observation<br/>(threshold == 1)
    tracking --> pending: trigger_count >= proposal_threshold
    pending --> approved: user runs auto accept --accept
    pending --> rejected: user runs auto accept --reject
    pending --> superseded: new proposal with different category replaces
    superseded --> [*]
    rejected --> [*]
```

A `tracking` proposal can also become `superseded`: [Stage 3](#stage-3--proposal-generation) supersedes any in-progress proposal, `pending` or `tracking`, when the category differs.

`approved` proposals stay `approved` for good. The diagram tracks `app.proposed_rules.status`, and `check_overrides` never writes to that table.

Once the override threshold is hit, `check_overrides` deactivates the *rule* (`app.categorization_rules.is_active=false`). The proposal that originally produced it is untouched. See [Deactivation audit trail](#deactivation-audit-trail).

## Stage 1 — Exemplar accumulation

Every categorization writes two things: the categorization itself and (best-effort) a merchant exemplar. An exemplar is a row's exact normalized text, stored on a merchant so identical text matches next time.

Merchants are the *primary* learning surface; rule proposals are a secondary derived signal extracted from the same observations.

For each item in the batch:

1. **Resolve any existing merchant** against the cached `core.dim_merchants` rows. If a merchant matches, its `merchant_id` is carried into the write.
2. **Write the categorization** through the source-precedence guard (see [Source precedence](#source-precedence)).
3. **If the write landed**, fire `AutoRuleService.record_categorization`. The gate is the write actually succeeding, so rejected suggestions cannot poison training.
4. **If no merchant matched**, do one of two things:
   - Append the row's normalized text as a new exemplar on an existing `oneOf` merchant with the same canonical name.
   - Create a fresh exemplar-only merchant (`match_type='oneOf'`, `created_by='ai'`).

Exemplars live on `core.dim_merchants` as `oneOf` set-membership entries, with no pattern needed. The merchant accumulator path covers more cases than auto-rule proposals because exemplars don't require a threshold. One categorization seeds future matches for identical text.

### Manual-source exemption

Rows with `source_type='manual'` do not seed auto-rule training. `record_categorization` short-circuits before pattern extraction, so neither proposal creation nor increment paths observe manual rows. Manual rows are user-curated by definition. Using them as evidence would conflate authoring intent with rule-discovery signal.

## Stage 2 — Pattern extraction

Pattern extraction decides what string the proposed rule should match. Two paths:

```mermaid
flowchart TD
    start[record_categorization<br/>txn_id, merchant_id?] --> hasm{merchant_id<br/>provided?}
    hasm -->|yes| mread[Read raw_pattern, match_type<br/>from dim_merchants]
    mread --> mok{raw_pattern<br/>non-null?}
    mok -->|yes| use_merchant[Use merchant's<br/>raw_pattern + match_type]
    mok -->|no| fallback
    hasm -->|no| fallback[normalize_description on<br/>description, then memo]
    fallback --> empty{any text?}
    empty -->|no| skip[Return None — no proposal]
    empty -->|yes| use_desc[Use cleaned text +<br/>match_type='contains']
```

The merchant pattern is preferred over the description. The merchant's `raw_pattern` is the substring that actually matches statement text (e.g., `AMZN MKTP`) rather than the canonical display name (`Amazon`). Description fallback handles the cold-start case where no merchant exists yet.

Pattern extraction, dedup, and override detection always work against the same canonical normalized form so behavior is consistent across stages.

## Stage 3 — Proposal generation

A brand-new pattern becomes a proposal only when no active rule or merchant mapping already covers it. If a proposal is already in progress for the pattern, the observation strengthens it. An observation with a different category supersedes it instead.

Once a pattern is extracted, three dedup gates run in order before any write:

1. **Active-rule coverage** — if any active rule (user or auto) already produces the same `(category, subcategory)` for this transaction, no proposal.
2. **In-progress proposal lookup** — case-insensitive lookup on `(merchant_pattern, match_type)` for a `pending` or `tracking` proposal.
3. **Merchant-mapping coverage** — *only when no in-progress proposal exists*. It iterates the cached merchant list, evaluating each row's `raw_pattern` + `match_type` against the candidate pattern.

Two details of the merchant-mapping check:

- **What it compares.** `(category, subcategory)` equality is part of the check. `oneOf` (exemplar-only) merchants are skipped because they don't carry a pattern.
- **The "no in-progress proposal" gate.** It exists so tracking proposals cannot get stuck below threshold once a merchant mapping is created during the same batch.

After the gates, one of three things happens. In pseudocode:

```python
def observe(txn, category, subcategory, merchant_id):
    pattern, match_type = extract_pattern(txn, merchant_id)
    if pattern is None:
        return  # no text to learn from
    if active_rule_covers(txn, pattern, category, subcategory):
        return  # gate 1
    proposal = find_in_progress(pattern, match_type)  # gate 2
    if proposal is None and merchant_mapping_covers(pattern, match_type, category):
        return  # gate 3
    if proposal is None:
        insert_proposal(
            pattern,
            match_type,
            category,
            subcategory,
            status="tracking" if proposal_threshold > 1 else "pending",
            trigger_count=1,
            sample_txn_ids=[txn.id],
        )
        return
    if (proposal.category, proposal.subcategory) != (category, subcategory):
        mark_superseded(proposal)
        insert_proposal(...)  # fresh proposal with new category
        return
    if txn.id in proposal.sample_txn_ids:
        return  # replay — never double-counts
    proposal.trigger_count += 1
    proposal.sample_txn_ids = ([txn.id] + proposal.sample_txn_ids)[
        :auto_rule_sample_txn_cap
    ]
    if proposal.trigger_count >= proposal_threshold:
        proposal.status = "pending"
    persist(proposal)
```

Distinct-`transaction_id` dedup matters because retries and re-imports can replay the same observation. Counting them would silently promote `tracking` → `pending` without genuinely new evidence. The check looks only in `sample_txn_ids`, which keeps the newest IDs up to `auto_rule_sample_txn_cap`. A replay of an ID that has already dropped off is not recognized.

## Stage 4 — Review queue and acceptance

A `pending` proposal categorizes nothing until you accept it. You accept or reject it with `auto accept` or the MCP `reviews_decide` tool. Every CLI command in this table starts with `moneybin`; `auto accept` is short for `moneybin transactions categorize auto accept`.

| Operation | CLI | MCP | Mutation | Idempotent? |
|---|---|---|---|---|
| List pending proposals | `transactions categorize auto review` | `reviews(kind="auto_rules", status="pending")` | None | Yes |
| Promote proposal → rule, back-fill matching rows | `transactions categorize auto accept --accept <id>` | `reviews_decide(decisions=[{"kind": "auto_rule", "decision_id": "...", "decision": "accept"}])` | Write | Yes (per proposal ID) |
| Mark proposal `rejected` | `transactions categorize auto accept --reject <id>` | `reviews_decide(decisions=[{"kind": "auto_rule", "decision_id": "...", "decision": "reject"}])` | Write | Yes |
| Bulk promote (expands to a list) | `transactions categorize auto accept --accept-all` | None (CLI-only convenience) | Write | Yes |
| Active auto-rules, pending proposals, and auto-categorized transaction count | `transactions categorize auto stats` | `system_status(sections=["categorization"], detail="full")` | None | Yes |
| List active auto-rules | `transactions categorize auto rules` | — | None | Yes |
| Soft-delete a rule and re-categorize affected rows | `transactions categorize rules delete <id> --reapply` | — | Write | Yes |

A dash marks an operation with no MCP call listed here. Two MCP tools work on categorization rules in general, not only auto-rules:

- [`transactions_categorize_rules`](mcp-tools.md#transactions_categorize_rules) reads active, inactive, or historical rules.
- [`transactions_categorize_rules_set`](mcp-tools.md#transactions_categorize_rules_set) declares rules present, inactive, or absent.

`--accept-all --reject <id>` means "accept everything pending except `<id>`". The CLI subtracts `reject_set` from `accept_set` before calling the service. The service repeats the dedup, so direct service callers (MCP, scripts) inherit the guarantee.

The CLI verb is `accept`; the underlying service method is named `approve`. They are the same operation. The naming is a historical artifact, preserved because external scripts already call the CLI. The service has both names: `AutoRuleService.accept` takes the accept batch, and `AutoRuleService.approve` runs the guards and promotes.

### Acceptance is atomic

Each accepted proposal runs three writes inside a single transaction: insert rule, mark proposal approved, and back-fill uncategorized rows. A partial failure cannot leave an active rule whose proposal is still `pending`.

### Refusal guards on promotion

Promotion refuses a proposal whose pattern is too short (the specificity floor) or matches far more transactions than its evidence supports (the blast radius).

The two independent guards run inside `AutoRuleService.approve` before a `pending` proposal is promoted (`src/moneybin/services/auto_rule_service.py:638-734`). Both are tuned by settings under `MoneyBinSettings.categorization` (`CategorizationSettings` in `src/moneybin/config.py`).

**Specificity floor** (`is_unselective_contains`). A `contains` pattern shorter than `auto_rule_min_contains_length` (default `4`) is refused. A 2-char pattern like `TO`, invented from a truncated `TRANSFER TO ...`, matches `STORE`, `AUTO`, and `TOTAL`.

**Blast radius** (`_is_broad`). `estimated_match_count` is the estimated number of transactions the pattern matches. A proposal is refused when both conditions hold:

- Its `estimated_match_count` exceeds `auto_rule_broad_match_factor` (default `10`) times its `trigger_count`.
- The match count is at or above the `auto_rule_broad_match_min` floor (default `20`). Thin-evidence proposals under that floor are never flagged, regardless of ratio.

A refused proposal is not rejected. It stays `pending` and counts toward `skipped` in the accept result.

#### Override the guards

`allow_broad` waives *both* guards together; there is no way to waive just one (`auto_rule_service.py:667-675`). Its scope depends on the surface:

- **CLI `auto accept`:** `--allow-broad` covers the whole accept batch.
- **`AutoRuleService.accept`:** `allow_broad=True` covers the whole accept batch.
- **MCP `reviews_decide`:** per-decision `allow_broad` covers only the decision that sets it.

#### Guards on direct rule creation

Direct rule creation (`transactions categorize rules create`, service `CategorizationService.create_rules`) enforces only the specificity floor. Its own `--allow-broad` overrides that check the same way.

This path has no blast-radius check. A hand-authored rule has no `trigger_count` evidence to compare a match count against (`src/moneybin/services/categorization/applier.py:636-644`).

`transactions_categorize_rules_set`, the MCP tool for declaring rule target state, resolves targets through `MatchApplier.plan_rule_targets` rather than `create_rules_core`. That path enforces the specificity floor unconditionally. It takes no `allow_broad` parameter, so a short `contains` pattern is refused with no override (`src/moneybin/services/categorization/applier.py:800-813`).

### Back-fill respects priority

Accepting a proposal back-fills existing uncategorized rows, and the new rule writes only the rows it wins on priority.

The back-fill does *not* simply categorize every uncategorized row whose description matches the new pattern. It runs the row through the full active rule set (sorted by priority) and only writes when the new rule is the priority winner.

Otherwise a higher-priority user rule that also matches would be silently shadowed. Subsequent `apply_rules` runs use `INSERT OR IGNORE` and cannot recover the right answer once an auto-rule has claimed the row.

The scan is bounded by `auto_rule_backfill_scan_cap` (default 50,000). Rows beyond the cap stay uncategorized until the next `apply_rules` sweep picks them up. `moneybin refresh` runs that sweep, by default after each import. To run it immediately, use `moneybin transactions categorize run`. See [What runs when](../guides/categorization.md#what-runs-when).

### Source precedence

A write replaces an existing category only when its source ranks the same or higher, with `user` highest. Every write goes through this source-precedence guard:

```
user (1) > rule (2) > auto_rule (3) > migration (4) > ml (5) > provider_native (6) > ai (7)
```

Lower number = higher priority. A categorization at priority `N` can replace any row at priority `≥ N`. The lone sanctioned bypass is `categorized_by='user'`, which always wins. This is what guarantees auto-rules cannot overwrite user manual edits.

`SOURCE_PRIORITY` (`src/moneybin/services/categorization/_shared.py:77-89`) is the single source of truth. The SQL `CASE` used in the write path is generated from this dict, so the two ladders cannot drift.

`provider_native` replaced the earlier `plaid` value when Plaid's Personal Finance Category taxonomy was bridged into `core.dim_categories`.

### `sample_txn_ids` shape

`sample_txn_ids` is a `VARCHAR[]` (DuckDB array-of-VARCHAR) column on `app.proposed_rules`. It holds up to `auto_rule_sample_txn_cap = 5` transaction IDs, newest first; older samples drop off at the cap. To fetch the underlying transactions for review context:

```sql
SELECT *
FROM core.fct_transactions
WHERE transaction_id IN (?, ?, ?, ?, ?);
```

The CLI text output of `auto review` prints the same IDs after `samples:` on each row.

## Stage 5 — Override detection

After every successful batch, `check_overrides` catches the case where users repeatedly correct an auto-rule's output and rolls the rule back.

```mermaid
sequenceDiagram
    participant Orch as CategorizationOrchestrator
    participant Auto as AutoRuleService.check_overrides
    participant DB as DuckDB

    Orch->>Auto: check_overrides()
    Auto->>DB: probe — any active auto-rules?
    alt none
        DB-->>Auto: empty
        Auto-->>Orch: 0
    else exist
        DB-->>Auto: row
        Auto->>DB: SELECT active auto-rules
        loop each auto-rule
            Auto->>DB: user/ai categorizations<br/>after rule.created_at<br/>where (category, subcategory)<br/>disagrees with the rule<br/>and matches the rule's pattern
            alt override_count >= override_threshold
                Auto->>DB: deactivate rule<br/>(is_active=false)<br/>+ emit categorization_rule.deactivate<br/>audit event
            end
        end
    end
```

`check_overrides` only deactivates. It does not bucket overrides by their replacement `(category, subcategory)` and does not touch `app.proposed_rules`.

Re-proposal, which automatically staged a replacement proposal shaped by the overriding categorizations, was removed: "the replacement-rule heuristic lacks production signal" (`src/moneybin/services/auto_rule_service.py:936-938`). To have the corrected category picked up, categorize enough transactions by hand for a fresh proposal to accumulate through the normal Stage 1–3 path. The alternative is to author a rule.

### Override semantics

An override is any `app.transaction_categories` row that:

- Was written *after* the rule's `created_at` (legacy rows that predate the rule do not count).
- Has `categorized_by IN ('user', 'ai')`. Machine-applied rows (`'rule'`, `'auto_rule'`) are excluded, because counting them would let the auto-rule's own writes deactivate it.
- Has `(category, subcategory)` different from the rule's.
- Matches the rule's `(pattern, match_type)` under the matcher. Manual rows (`source_type='manual'`) are filtered out at the SQL level.

`check_overrides` counts every matching override toward one threshold, with no bucketing by replacement category. Overrides disagreeing with the rule for different reasons all count the same.

### Deactivation audit trail

Every deactivation emits one `categorization_rule.deactivate` event to `app.audit_log` ([Invariant 10](../specs/architecture-shared-primitives.md#architecture-invariants)). Both the override path and a manual `rules delete` route through `CategorizationRulesRepo.deactivate`, which also sets `is_active=false` (`src/moneybin/repositories/categorization_rules_repo.py:111-151`). For the override path, the event carries `context={"reason": "override_threshold", "override_count": N, "sample_ids": [...]}`.

There is no separate `app.rule_deactivations` table. Migration V018 dropped it when re-proposal, and the "winning bucket" metadata it needed, was removed (`src/moneybin/sql/migrations/V018__drop_rule_deactivations.py`). Deactivation events live in the general audit log instead.

### Threshold ordering invariant

`auto_rule_proposal_threshold <= auto_rule_override_threshold` is enforced by a Pydantic validator (`CategorizationSettings.proposal_threshold_lte_override_threshold` in `src/moneybin/config.py`). The deactivation bar must not sit below the creation bar. With a proposal threshold of 5 and an override threshold of 2, two corrections could remove a rule that needed five categorizations to propose.

If `override_threshold` were less than `proposal_threshold`, `check_overrides` could deactivate a pattern's rule too early. Enough user corrections could accumulate before enough auto-categorizations had ever occurred to propose the rule via `record_categorization`. That is an obviously degenerate configuration.

## Concurrency and locking

Concurrent `categorize_items` batches against the same profile serialize via the database lock, with no in-process locking on top. DuckDB is single-writer per database file. Two batches that genuinely run in parallel against *different* profiles do not interact.

- **Within a batch.** The observation hook runs inside the categorize-write transaction, so dedup gates are atomically consistent.
- **Across racing batches that contend for the lock.** Whichever wins commits first. The second batch reads the updated `proposed_rules` and merchant cache on its retry.

Acceptance and override-deactivation are each wrapped in their own transactions. They do not need to coordinate with `categorize_items` beyond the database lock.

## Data model

Four tables carry the pipeline's state:

| Table | Purpose | One row per |
|---|---|---|
| `app.proposed_rules` | Review queue | `proposed_rule_id` (12-char UUID4 hex) |
| `app.categorization_rules` | Active and historical rules | `rule_id` |
| `app.transaction_categories` | The applied categorization | `transaction_id` |
| `app.user_merchants` | Exemplar accumulator (surfaced as `core.dim_merchants`) | — |

What each one carries:

- **`app.proposed_rules`:**
  - The match: `merchant_pattern`, `match_type`.
  - The category: `category`/`subcategory` (text snapshot) + `category_id` (FK to `core.dim_categories`).
  - The evidence: `trigger_count`, `sample_txn_ids`, `source`.
  - The lifecycle: `status`, `proposed_at`, `decided_at`, `decided_by`.
- **`app.categorization_rules`:**
  - Auto-promoted rules have `created_by='auto_rule'` and `priority=auto_rule_default_priority` (default 200).
  - Their shape is the same as user rules: `merchant_pattern`, `match_type`, optional `min_amount` / `max_amount` / `account_id`, `category_id`, `is_active`.
- **`app.transaction_categories`:** auto-rule applies write `categorized_by='auto_rule'`, carrying `rule_id` for back-reference.
- **`app.user_merchants`:** exemplar-only merchants carry `match_type='oneOf'` and a list of exact match-text values.

There is no dedicated deactivation-audit table: `app.rule_deactivations` was dropped in migration V018. Deactivation events live in `app.audit_log`, the shared audit table for all `app.*` mutations ([Invariant 10](../specs/architecture-shared-primitives.md#architecture-invariants)). See [Deactivation audit trail](#deactivation-audit-trail).

Detailed column-by-column reference in [`docs/reference/data-model.md`](../reference/data-model.md).

## Settings reference

Set a threshold with an environment variable: the `MONEYBIN_CATEGORIZATION__` prefix plus the setting name in capitals. Keep the proposal threshold at or below the override threshold, or validation fails. For example, set these two together:

- `MONEYBIN_CATEGORIZATION__AUTO_RULE_PROPOSAL_THRESHOLD=3`
- `MONEYBIN_CATEGORIZATION__AUTO_RULE_OVERRIDE_THRESHOLD=5`

All settings live under `MoneyBinSettings.categorization` in `src/moneybin/config.py`. The model is `frozen=True`, so changes require restarting the process.

| Setting | Default | Effect |
|---|---|---|
| `auto_rule_proposal_threshold` | `1` | Distinct categorizations needed to promote `tracking` → `pending`. At the default (`1`), every observation that survives the dedup gates lands directly in `pending`. |
| `auto_rule_override_threshold` | `2` | User overrides needed to deactivate an active auto-rule. Must be `>= auto_rule_proposal_threshold`. |
| `auto_rule_default_priority` | `200` | `priority` assigned to newly-promoted rules. Higher number = lower priority; user-authored rules at the default `100` win conflicts. |
| `auto_rule_sample_txn_cap` | `5` | Maximum `transaction_id`s retained per proposal in `sample_txn_ids`. Older samples drop off when capacity is hit; the newest survive. |
| `auto_rule_list_default_limit` | `100` | Default `LIMIT` applied to `auto review` and `auto rules` when no `--limit` is given. |
| `auto_rule_backfill_scan_cap` | `50_000` | Maximum uncategorized rows scanned during the accept back-fill. Rows beyond the cap stay uncategorized until the next `apply_rules` run. |
| `auto_rule_min_contains_length` | `4` | Specificity floor. A `contains` pattern shorter than this is refused at promotion. |
| `auto_rule_broad_match_min` | `20` | Blast-radius floor. A proposal matching fewer transactions than this is never flagged broad, however thin its evidence. |
| `auto_rule_broad_match_factor` | `10` | A proposal is broad when its `estimated_match_count` exceeds `factor × trigger_count`, disproportionate to the evidence behind it. |

[Refusal guards on promotion](#refusal-guards-on-promotion) describes the last three. Broad proposals are refused at promotion unless explicitly overridden. [Thresholds by data volume](#thresholds-by-data-volume) suggests values for the first two.

## Review, tune, and roll back auto-rules

The defaults are tuned for fast feedback: a single categorization seeds a proposal, and two corrections retract it. That works well for small-to-medium datasets where users are actively curating. It is too noisy on large historical back-fills. This section is the practical guidance for picking thresholds and operating the queue.

### When to trust auto-rules

Auto-rules are pattern detection, not a learned taxonomy. Don't expect them to figure out your category structure from scratch. The expected workflow:

1. Author user rules for the obvious cases: your top-10 to top-30 merchant patterns. These have higher priority than auto-rules. They short-circuit the auto-rule observer entirely when they already produce the same category (dedup gate 1).
2. Let auto-rules fill in the long tail as you categorize transactions over time.
3. Review the queue periodically and accept the proposals that look right.

User rules and auto-rules coexist in the same `app.categorization_rules` table. The only difference is `created_by` and the default priority.

### Thresholds by data volume

| Dataset | `proposal_threshold` | `override_threshold` | Why |
|---|---|---|---|
| Light (< 1k txn/year) | `1` (default) | `2` (default) | Few signals; surfacing every distinct pattern fast is right. |
| Medium (1k–10k txn/year) | `2` | `3` | Reduces single-observation noise while still catching repeat patterns within a month. |
| Heavy (10k–50k txn/year) | `3` | `5` | At this volume one-offs are common; require multiple observations before staging a proposal. |
| Very heavy (50k+ txn/year, or large historical back-fill) | `5` | `10` | Review the queue weekly; aggressive thresholds keep the proposal table from drowning the reviewer. |

When bulk-importing years of history for the first time, raise the thresholds *before* the import. The observation hook runs during `categorize_items`, so retroactively tightening them does not retract already-staged proposals.

### What a bad proposal looks like in `auto review`

The [refusal guards](#refusal-guards-on-promotion) catch some bad patterns automatically at accept time, but they are not a substitute for review. A proposal can pass both the specificity floor and the blast-radius guard and still be wrong. A pattern like `PAYMENT` clears the 4-character specificity floor. Whether it crosses the blast-radius ratio depends on its `estimated_match_count` relative to its `trigger_count`.

Patterns to reject (and why):

- **Pattern: `PAYMENT`** — too generic; matches every payment of any kind. Reject.
- **Pattern: `STARBUCKS` mapped to `Income`** — categorization mistake captured by the accumulator. Reject *and* correct the underlying transactions so the next round of observations carries the right category.
- **Pattern: `WIRE FEE` mapped to your top spending category** — bank fees and transfers should not mix into spending. Reject; author a user rule for the correct (fee/transfer) category instead.
- **Pattern: a single bank's standard prefix (e.g., `EXTERNAL TRANSFER`)** — matches noise, not a merchant. Reject and use the merchant exemplar path or a more specific user rule.

### Auto-rule vs hand-authored rule

Author a user rule when the pattern is clear and stable: "every Amazon transaction is Shopping", "every Spotify transaction is Subscriptions". User rules outrank auto-rules in the priority chain (default 100 vs 200), so they coexist cleanly.

Let auto-rules surface the patterns you didn't predict:

- a regional grocery chain you started shopping at this year;
- a new gym;
- a recurring service whose merchant name doesn't match anything you'd think to write a rule for.

### Blast radius of acceptance

Accepting a proposal triggers a back-fill that scans up to `auto_rule_backfill_scan_cap` (default 50,000) uncategorized rows. It applies the new rule wherever it wins on priority. There is no built-in dry-run flag.

This scan bound is separate from the promotion-time blast-radius [*refusal* guard](#refusal-guards-on-promotion) (`auto_rule_broad_match_min` / `auto_rule_broad_match_factor`). A proposal can clear that guard and still be worth previewing before its back-fill runs.

To preview before accepting:

- **Inspect the samples.** `transactions categorize auto review` prints the `sample_txn_ids` for each proposal. Those are real transactions. Run `transactions show <id>` on each to confirm the pattern matches what you think it matches.
- **Count the candidates.** To count uncategorized rows a pattern would match, run an ad-hoc read query against `core.fct_transactions` filtered to `category_id IS NULL`. The third [audit recipe](#audit-recipes) tests for a missing category row instead.

### Rollback

To remove a recently accepted auto-rule and re-categorize the affected rows, you need its rule ID, which is not the proposal ID. The first of the [audit recipes](#audit-recipes) returns it as `rule_id`. Then run:

```bash
moneybin transactions categorize rules delete <rule_id> --reapply
```

`--reapply` strips the categorizations that this rule wrote and re-evaluates those rows against remaining active matchers. The rule is *soft*-deleted (`is_active=false`); its row stays in `app.categorization_rules` for audit.

`app.audit_log` carries a paired `categorization_rule.deactivate` event for both a manual `rules delete` and an override-driven deactivation. Two fields distinguish them:

- **`actor`:** `'cli'`/`'mcp'` for a manual delete, `'auto_rule_service'` for an override-driven one.
- **`context_json`:** carries `reason='override_threshold'` only for an override-driven one.

Rejected proposals cannot be un-rejected, but they aren't sticky either. A future observation matching the same pattern can create a fresh proposal, because the in-progress lookup only considers `status IN ('pending', 'tracking')`.

### Audit recipes

Three read-only queries list recent auto-rules, list override-driven deactivations, and count the uncategorized rows a pattern would match. Run them with `moneybin sql query "<sql>"` or the MCP `sql_query` tool. Both can read `core` and `app`; see [SQL access](../guides/sql-access.md#choose-a-query-path).

List recent auto-rules created:

```sql
SELECT rule_id, merchant_pattern, match_type, category, priority, created_at
FROM app.categorization_rules
WHERE created_by = 'auto_rule'
  AND created_at > now() - INTERVAL 7 DAY
ORDER BY created_at DESC;
```

List recent auto-rule deactivations (override-driven rollbacks):

```sql
SELECT audit_id, target_id AS rule_id,
       json_extract_string(context_json, '$.reason') AS reason,
       json_extract_string(context_json, '$.override_count') AS override_count,
       occurred_at
FROM app.audit_log
WHERE action = 'categorization_rule.deactivate'
  AND json_extract_string(context_json, '$.reason') = 'override_threshold'
ORDER BY occurred_at DESC
LIMIT 100;
```

Count the uncategorized rows a candidate pattern *would* match. Neither path above binds parameters, so replace `?` with a quoted literal such as `'STARBUCKS'`. Use parameterization rather than raw interpolation when scripting this:

```sql
SELECT count(*)
FROM core.fct_transactions f
LEFT JOIN app.transaction_categories tc USING (transaction_id)
WHERE tc.transaction_id IS NULL
  AND f.description ILIKE '%' || ? || '%';
```

The first two queries read durable records. For accepted proposals it is `app.categorization_rules.created_at`. For the override path it is the `categorization_rule.deactivate` event in `app.audit_log` (see [Deactivation audit trail](#deactivation-audit-trail)).

## Agent loop pattern

A worked example for an agent (Claude Code, Codex, or an MCP-driving script) polling the queue and auto-accepting high-confidence proposals. It accepts without a person reviewing each one, and a proposal can pass both guards and still be wrong. [Rollback](#rollback) removes a rule accepted in error.

```python
# Poll the queue
review = mcp.call("reviews", kind="auto_rules", status="pending")
for row in review.data["rows"]:
    proposal = row["details"]["proposal"]
    # There is no confidence column; trigger_count plus the server-computed
    # is_broad / estimated_match_count (see "Refusal guards on promotion")
    # are the available signals.
    high_evidence = proposal["trigger_count"] >= 5
    # Pattern plausibility beyond blast radius is still the agent's call —
    # the service doesn't score whether a pattern reads as a real merchant.
    # Reject generic patterns and obviously short tokens before accepting.
    pattern = proposal["merchant_pattern"]
    too_generic = len(pattern) < 5 or pattern.upper() in {
        "PAYMENT",
        "TRANSFER",
        "DEBIT",
        "CREDIT",
        "ACH",
    }
    if high_evidence and not too_generic and not proposal["is_broad"]:
        mcp.call(
            "reviews_decide",
            decisions=[
                {
                    "kind": "auto_rule",
                    "decision_id": row["decision_id"],
                    "decision": "accept",
                }
            ],
        )
    # Otherwise leave for human review.
```

**What the service exposes.** There is no confidence column on `proposed_rules`. The available signals are `trigger_count`, `estimated_match_count`, and `is_broad`.

**What the service refuses.** The server refuses a broad or under-specific promotion outright (see [Refusal guards on promotion](#refusal-guards-on-promotion)). An agent that skips the `is_broad` check above still cannot promote a ledger-wrecking rule without passing `allow_broad=true` explicitly.

**What the agent still judges.** The service does not score pattern *plausibility*: whether `merchant_pattern` reads as a real merchant name. A generic token can happen to clear the specificity floor. That judgment still lives in the agent.

For a stricter policy (minimum sample diversity, category filtering), inspect `sample_txn_ids` and fetch the underlying transactions via `core.fct_transactions` before deciding.

The queue can also be polled from the CLI directly with `--output json`. This version filters on `trigger_count` alone. It skips the generic-pattern and `is_broad` checks above, so do not run it unattended:

```bash
moneybin transactions categorize auto review --output json \
  | jq -r '.data.proposals[] | select(.trigger_count >= 5) | .proposed_rule_id' \
  | xargs -r -I {} moneybin transactions categorize auto accept --accept {}
```

## Idempotency and re-runs

| Operation | Re-runnable | Notes |
|---|---|---|
| `record_categorization` (replay same `transaction_id`) | Yes | `trigger_count` only increments for `transaction_id` not already in `sample_txn_ids`; replays of a retained ID don't promote `tracking` → `pending`. |
| `auto review` | Yes | Read-only. |
| `auto accept --accept <id>` | Yes | Skips proposals not in `status='pending'` and increments `skipped` instead. A second call after a successful approve is a no-op. |
| `auto accept --reject <id>` | Yes | Rejects only fire on `pending` rows. |
| Back-fill at acceptance | Effectively idempotent | Each row goes through the precedence-guarded writer; second runs either re-confirm or skip. |
| `check_overrides` | Yes | Re-evaluates every active auto-rule each batch. A rule that hasn't crossed threshold this cycle won't deactivate; one that has deactivates once (atomic). |

Pattern extraction is incremental, not a periodic rebuild. The pipeline never re-scans historical transactions to extract patterns. It observes only the categorizations that pass through `categorize_items` after the service starts. Approved rules then apply to historical rows via the one-shot back-fill at acceptance time, and to future rows via `apply_rules`.

## Edge cases

### Proposed rule conflicts with an existing user-set rule

The higher-priority user rule wins on every row that both rules match. What happens to the proposal depends on when the conflict appears:

- **Before the proposal is created.** The active-rule coverage gate catches it. If any active rule (user or auto) already produces the same `(category, subcategory)` for the observed transaction, `record_categorization` returns `None`.
- **After the proposal is staged.** A user can author a rule covering the same pattern between observation and acceptance. The acceptance back-fill catches this, because the matcher honors priority.

In the second case, the higher-priority user rule wins on every overlap row. The auto-rule applies only to non-overlapping rows.

### Same merchant pattern has two distinct categories across exemplars

The most recent categorization wins for proposal purposes; there is no merging. The second observation triggers the "existing proposal, different category" branch. The old proposal is marked `superseded`, and a new proposal is created carrying the latest `(category, subcategory)`.

The user sees only the latest version in `auto review`. The superseded row remains in `app.proposed_rules` for audit.

### Rejected proposal can re-surface

A rejected pattern can come back, eventually. `reject` writes `status='rejected'`, which terminates that specific proposal. Reject is per-row, not per-pattern, and no "rejection memory" blocks re-proposal.

Future categorizations matching the same `(pattern, match_type)` go through the in-progress lookup, which only considers `status IN ('pending', 'tracking')`. A fresh proposal can therefore be created from scratch on the next matching observation.

For a hard block, author a user rule for the desired `(category, subcategory)`. The active-rule coverage gate then short-circuits future observations that carry that same category. An observation with a different category still passes the gate.

### Pattern after an override deactivation

The rule stays deactivated; no path re-activates an `is_active=false` auto-rule. `check_overrides` does not stage a replacement proposal (see [Stage 5](#stage-5--override-detection)), so the corrected category is not surfaced automatically.

A deactivated rule is no longer `is_active`, so it no longer satisfies the Stage 3 active-rule coverage gate. Future categorizations matching the same pattern are free to accumulate a brand-new proposal through the normal Stage 1–3 path.

The `categorization_rule.deactivate` event in `app.audit_log` is the durable record of why the original rule stopped applying.

## Next steps

- Run `moneybin transactions categorize auto review` to see your pending proposals.
- Follow the [categorization guide](../guides/categorization.md) for the everyday workflow, from import to reviewed categories.
