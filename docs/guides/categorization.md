<!-- Last reviewed: 2026-12-26 -->
# Categorization

This guide shows how to categorize your transactions, turn repeated patterns into rules, and undo a bad batch.

MoneyBin categorizes transactions with deterministic rules and merchant mappings first. LLM-assist is the human helper for what's left. Source precedence is enforced on every write, so your manual choices outrank automation.

The same workflow is reachable from the CLI (`moneybin transactions categorize ...`) and the bounded MCP categorization tools. Both call the same services. The CLI's `--output json` returns the same [response envelope](../architecture.md#response-envelope) MCP returns.

## A typical session

One session imports transactions and commits reviewed proposals for the rows no rule or merchant covers. Over time, MoneyBin proposes rules from your manual categorizations.

Before you start, install MoneyBin and create a profile. [Get started](getting-started.md) covers both.

1. **Import.** Drop OFX/CSV files into the inbox or run `moneybin sync pull`. Refresh runs automatically. Rules and merchant exemplars from prior sessions take care of the recurring transactions. An exemplar is a row's exact normalized text, [stored on a merchant](#merchant-exemplars-one-row-covers-its-matches).

2. **Check the gap.** See coverage and the per-source breakdown. Anything left in `Uncategorized` is what assist is for.

   ```console
   $ moneybin transactions categorize stats
   Categorization coverage
   Transactions:    2,886
   Categorized:     2,473 (85.7%)
   Uncategorized:   413
   By merchant_map: 2,473
   Plaid unmapped:  0
   Scope: excludes transfers, archived and unresolved accounts.
   ```

   The breakdown keys are `categorized_by` values, with one split. A `rule` write that carries a `merchant_id` but no `rule_id` came from a merchant exemplar. It reports as `merchant_map` so it reconciles against an empty `rules list`.

3. **Export the PII-scrubbed batch.**

   ```bash
   moneybin transactions categorize export-uncategorized -o proposals.json
   ```

   One export holds up to `categorization.assist_default_batch_size` rows (default 100). Pass `--limit` to change that, up to the [batch cap](#batch-size). Repeat steps 3 to 6 for the rest.

   Or stream via stdout: `moneybin transactions categorize assist --limit 100 --output json > proposals.json`.

4. **Have an LLM annotate.** Each row needs `category` and optionally `subcategory` and `canonical_merchant_name`. See [the `proposals.json` shape](#proposalsjson-input-to-commit-from-file).

   Categories must already exist in your taxonomy. `moneybin categories list` prints the valid names to give the LLM.

   From an MCP-aware client (Claude Code, Codex, etc.), the same loop runs via the `transactions_categorize_assist` tool. The LLM gets the PII-scrubbed batch in-context and you confirm before commit.

5. **Review.** Open `proposals.json`, scan the proposed mappings, and fix anything wrong. This one-shot human review is the only gate before the commit lands at `ai`, rung 7 of 7.

   MoneyBin attaches no confidence score to an LLM proposal and applies no threshold to it. The one confidence threshold in categorization is Plaid's, on the `provider_native` path. It is `PLAID_MIN_CONFIDENCE = 0.70`, Plaid's MEDIUM, in `src/moneybin/services/categorization/_shared.py`.

6. **Commit.** Write the categorizations as `ai`-source. For curated historical data, read [Bulk commits write `ai`, not `user`](#bulk-commits-write-ai-not-user) first.

   ```bash
   moneybin transactions categorize commit-from-file proposals.json
   ```

   For each row that proposes a merchant identity, MoneyBin accumulates an exemplar on `app.user_merchants`. The next import then covers the same pattern automatically — see [Merchant exemplars](#merchant-exemplars-one-row-covers-its-matches).

7. **Let the snowball run.** After the batch commits, the deterministic cascade runs once over remaining uncategorized rows. Any rule, auto-rule, or merchant exemplar gets a chance to apply, including ones created in this batch.

   Categorize one `PAYPAL INST XFER` for YouTube and every other identical PayPal-for-YouTube row picks up the category in the same session.

8. **Promote patterns to rules.** Over time MoneyBin watches your manual categorizations and proposes auto-rules: broad patterns it inferred from your edits.

   Review them with `moneybin review list --type auto-rules`. Accept the good ones with `moneybin review decide <id> accept --type auto-rules` (or `--all accept`).

   The queue starts empty and stays empty until your manual corrections accumulate. A fresh profile with no edit history reports nothing to review:

   ```console
   $ moneybin review list --type auto-rules
   auto-rules: waiting
   Items: 0 of 0
   $ moneybin transactions categorize auto stats
   Auto-rule health
   Active auto-rules:        0
   Pending proposals:        0
   Transactions categorized: 0
   ```

   Accepted proposals become active rules at `categorized_by='auto_rule'` and apply on every subsequent refresh. They also promote your data out of `ai`-source on the rows they cover.

   [Auto-rule pipeline](../reference/auto-rule-pipeline.md) describes which writes feed the proposer and when a proposal appears.

## How a category is stored and which source wins

The source that wrote a category decides what can overwrite it. Every transaction either has a category in `app.transaction_categories` or doesn't. Reads from `core.fct_transactions` show `Uncategorized` for missing rows. A category row carries:

- `category` and optional `subcategory` (resolved against `core.dim_categories`)
- `categorized_by` — the source that wrote it
- optional `merchant_id`, `rule_id`, `confidence`

### Source precedence

`categorized_by` is the lock. MoneyBin defines a fixed source-precedence ladder. A write only lands if the incoming source is at least as authoritative as the source already on the row:

```
user > rule > auto_rule > migration > ml > provider_native > ai
```

**`rule`** also covers merchant matches: a merchant exemplar writes `categorized_by='rule'` with a `merchant_id` and no `rule_id`. `transactions categorize stats` reports those rows as `merchant_map`.

**`provider_native`** is an aggregator's own categorization. Today that is Plaid's Personal Finance Category, mapped to your categories through the category-source bridge. It is applied only when Plaid is confident.

It sits just above `ai`, so it clears the long tail automatically. It yields to every deliberate signal: a rule, a merchant default you set, your own edit.

**`ml`** already holds its position between `migration` and `provider_native`, but ML-based categorization is a stub today. See [CLI](#cli) for its hidden commands.

Enforcement happens in the SQL write path, not after the fact. A write at any source can never displace a higher-source row. The single Python ladder generates the SQL `CASE` expression that backs the `ON CONFLICT DO UPDATE WHERE` clause, so Python and SQL cannot drift.

### Bulk commits write `ai`, not `user`

`transactions categorize commit` and `transactions categorize commit-from-file` both write `categorized_by="ai"` — rung 7 of 7, the lowest. Any rule, auto-rule, ML run, Plaid update, or later LLM-assist pass that touches the same row overwrites the commit.

> [!WARNING]
> Do not push years of curated categories from another tool through `commit-from-file`. One typo in a rule you author later re-categorizes the whole batch. Author rules instead — see [Migrating curated categories](#migrating-curated-categories).

The low rank is by design. The LLM is a probabilistic proposer, and `ai`-source means "anything else can override this." That is the right default for a guess.

### Where rules, merchants, and assignments live

Three `app` tables hold your rules, merchants, and category assignments:

| Table | What lives there |
|---|---|
| `app.categorization_rules` | User-authored and auto-promoted rules. Pattern + filters + target category. |
| `app.user_merchants` | Per-merchant canonical name, exemplar set, and optional default category. Surfaced as `core.dim_merchants`. |
| `app.transaction_categories` | The actual category assignment per `transaction_id`. Source-precedence enforced here. |

Categories themselves live in `core.dim_categories`: seeded defaults plus user-created entries from `app.user_categories`. Manage them through `moneybin categories ...` or the MCP `taxonomy` and `taxonomy_set` tools — outside this guide's scope.

Rules, merchants, budgets, splits and assignments store only the category's id. The name lives in one place and is looked up when you read. Saving any of them with a category that doesn't exist is refused, with the closest matches suggested.

The primitives this guide builds on (`TableRef`, source-precedence, response envelope) are in [`docs/architecture.md`](../architecture.md).

## What runs when

`refresh` applies your rules and merchant mappings, by default after each import. Assist and commit handle the rows still uncategorized.

```mermaid
flowchart TD
    A[Import / Plaid sync<br/>writes raw rows] --> B[moneybin refresh<br/>gsheet + match + transform + categorize + identity + rates]
    B --> C{rows still<br/>uncategorized?}
    C -->|no| END[done]
    C -->|yes| D[transactions categorize assist<br/>returns PII-scrubbed batch]
    D --> E[LLM proposes<br/>category + merchant per row]
    E --> F[transactions categorize commit-from-file<br/>writes categorized_by='ai']
    F --> G[Snowball: deterministic cascade<br/>rules then merchant exemplars<br/>fan across remaining rows]
    G --> C
```

- **`refresh` runs the deterministic cascade.** The `moneybin refresh` CLI and `refresh_run` MCP tool both invoke the same canonical pipeline. Imports and `sync pull` auto-refresh by default, so you rarely call this by hand.
- **`transactions categorize assist` never writes.** It returns PII-scrubbed records, an LLM proposes categorizations, and you review. A separate commit call then persists the decisions.
- **Every commit writes `categorized_by='ai'`.** That covers `commit`, `commit-from-file`, and the MCP `transactions_categorize_commit` tool. See [Bulk commits write `ai`, not `user`](#bulk-commits-write-ai-not-user).

The refresh pipeline runs in this order: gsheet pull, cross-source matching, SQLMesh transform, categorization, identity backfill, then exchange-rate gather.

The scrubbed records keep merchant text as the categorization signal. They are scrubbed of embedded PII: card and account numbers, emails, phone numbers, dates, city/state. The LLM can be the one in your MCP host, or a separate pipeline you wire up.

### When a new rule applies

Newly created rules apply on the next refresh. Creating a rule does not retroactively categorize old rows unless you opt in to an immediate run:

- **CLI.** Pass `--reapply` on `rules create`.
- **MCP.** Update the complete rule target state with `transactions_categorize_rules_set`. Invoke `transactions_categorize_run` when you need an immediate run.

## Migrating curated categories

Author rules to carry curated history across: they are the durable answer available today. The goal of a migration is to land at `categorized_by='user'`, the only source that nothing else can overwrite. That applies if you're moving from Tiller, Beancount, hledger, Mint exports, or another tool with years of hand-curated `(transaction, category)` pairs.

Today, there is **no bulk "set existing rows to user-source" path** in either CLI or MCP. Four options exist:

| Option | Writes | Use it for |
|---|---|---|
| [Author rules](#author-rules-from-your-history) | `rule` | The durable answer |
| [Commit, then promote](#commit-then-promote) | `ai`, then `auto_rule` | A stepping stone |
| [Create new entries](#create-new-manual-entries) | `user` | New transactions only |
| [Map a category column](#map-the-category-column-your-export-carries) | `provider_native` | Categories your export carries |

If you need a unified bulk-import-as-user CLI for a migration today, file an issue with your data shape. The existing `set_category_in_active_txn` service method already supports user-source writes. The gap is a CLI/MCP entry point, not a database constraint.

### Author rules from your history

This is the durable answer. For each pattern that produced your prior categorizations, write a `categorization_rules` entry. Rules write `categorized_by='rule'`, which only `user` outranks, so they survive every LLM run and every refresh. Use batch mode:

   ```bash
   moneybin transactions categorize rules create --from-file rules.json --reapply
   ```

`--reapply` immediately runs the deterministic cascade so the rules retroactively cover all matching uncategorized rows.

### Commit, then promote

Commit the rows as `ai`, then accept the auto-rules MoneyBin proposes from them.

Use `commit-from-file` as a stepping stone only if you understand the trade-off: the commit lands as `ai`-source (overwritable).

Over your next few sessions, the auto-rule proposer surfaces patterns it inferred from those categorizations. Accepting them promotes the data to `auto_rule`-source. Anything still on `ai`-source after a few cycles is genuinely one-off. Author a rule for it manually or leave it.

### Create new manual entries

New transactions you enter via `moneybin transactions create --category X` write `categorized_by='user'` at creation time. This is the only path that writes user-source today. It applies to *new* transactions, not imported historical rows.

The category must already exist. A name that matches none is refused with the closest matches, and nothing is saved.

### Map the category column your export carries

A category your old tool wrote into the file is not shown as a MoneyBin category on its own. Until you map it, those transactions read as uncategorized.

1. List each distinct term once, with suggestions: `moneybin review list --type source-categories`.
2. Map a term to a MoneyBin category: `moneybin review decide <id> map --into <category-id> --type source-categories`. This categorizes every transaction that carries the term.

   To create a category instead, answer `new --name <name>`. For example:

   ```bash
   moneybin review decide <id> new --name "Housing" --type source-categories
   ```

   See the [`review decide` reference](../reference/cli/review.md#moneybin-review-decide).

Mappings write `categorized_by='provider_native'`, the lowest rank, so any rule or merchant mapping you add later overrides them.

## Write and manage rules

A rule matches transactions by pattern and filters, then assigns a category. The first match in priority order wins. A rule has:

- `name` — human-readable label, displayed in `rules list`
- `merchant_pattern` — the text to match against `match_text` (description + memo, both normalized)
- `match_type` — `exact`, `contains`, or `regex` (defaults to `contains`)
- `category` and optional `subcategory` — the target assignment
- `priority` — lower runs first (default `100`)
- optional filters: `min_amount`, `max_amount`, `account_id`

Rules today match per-row. Rules that consider sequences (e.g., "this transaction is a refund of an earlier one") would need a new condition primitive.

### How a rule matches

A rule matches when its pattern fits the normalized transaction text and its filters pass.

**Match input.** The matcher concatenates the normalized description and memo into a single `match_text` (`description + "\n" + memo`) and tries patterns against the concatenation.

Anchored patterns (`exact` and anchored `regex`) also get a per-field fallback against the normalized description and memo individually. Patterns that can't span the boundary still hit the original field.

**Filters.** The amount filter applies to the absolute signed value. The account filter pins the rule to one `account_id`.

**Normalization** (applied to both `match_text` and the `merchant_pattern` side-effect-free before matching):

1. Strip POS prefixes (`SQ *`, `TST*`, `PP*`, etc.)
2. Strip trailing location info (city / state / ZIP)
3. Strip trailing store IDs / reference numbers
4. Collapse multiple spaces, trim

Matching is **case-insensitive**: `exact` and `contains` compare both sides lowercased, and `regex` patterns compile with `re.IGNORECASE`. A `(?i)` prefix on a regex is therefore redundant, not required.

**Match outcome.** The first rule that matches in priority order wins. Tie-break for equal `priority` is `created_at ASC` — older rules win ties.

Rules write `categorized_by='rule'` (or `auto_rule` for system-promoted rules). Under the source-precedence guard, a rule write can replace `auto_rule`, `migration`, `ml`, `provider_native`, and `ai` writes, but never a `user` edit.

### Create a regex rule

This example carries a case-insensitive flag, which is redundant because [matching ignores case](#how-a-rule-matches):

```bash
moneybin transactions categorize rules create "Spotify subscription" \
  --pattern "(?i)^spotify( |$)" \
  --match-type regex \
  --category "Entertainment" \
  --subcategory "Music"
```

### Create a rule and re-read coverage

Create with `--reapply`, then re-read coverage. This run is against the demo profile, whose 413 uncategorized rows carried no active rules:

```console
$ moneybin transactions categorize rules create "Target department store" \
    --pattern "TARGET" --category "Shopping" --subcategory "Department Stores" --reapply
✓ Rules created
Created:       1
Updated:       0
Existing:      0
Recategorized: 79 rows (every active rule, not just this one)
$ moneybin transactions categorize stats
Categorization coverage
Transactions:    2,886
Categorized:     2,552 (88.4%)
Uncategorized:   334
By merchant_map: 2,473
By rule:         79
Plaid unmapped:  0
Scope: excludes transfers, archived and unresolved accounts.
```

What to notice:

- **`Recategorized: 79 rows`** counts the whole rule pass, not this rule, which is why the receipt says so on the line. It is what the deterministic cascade wrote over the uncategorized rows with every active rule in play.
- **`By rule:`** totals every rule-sourced categorization. It equals the `Recategorized:` count here only because no other rule was active.

No command reports a per-rule count. `--reapply` re-evaluates every active rule over the uncategorized rows. On a profile with existing rules, even the change in `By rule:` across the create can include rows an older rule newly matched. The count of what one rule touched is not available.

Without `--reapply` the rule is created and nothing is categorized until the next refresh.

### Short `contains` patterns are refused

The specificity floor refuses a short `contains`. Exit code 1, nothing written:

```console
$ moneybin transactions categorize rules create "Store" --pattern "TO" --category "Shopping"
× No rules saved
Submitted: 1
Refused:   1
Attention: Store: This pattern is too short for a 'contains' rule: it would match unrelated merchants, as 'TO' matches STORE, AUTO and TOTAL. Use an exact match for a short pattern.
› Rerun with an exact match: moneybin transactions categorize rules create Store --pattern TO --category Shopping --match-type exact
```

The `›` line is the same command with `--match-type exact` appended, so the exact-match rule can be created without retyping it. `--allow-broad` is the other way out and is not offered as a command: taking the risk is a decision, not a rerun.

### One refused rule stops the whole batch

`rules create --from-file` saves every rule in the file or none of them. If any rule is refused, the command exits 1 and names each refused rule with its reason. Fix the file and run the same command again.

These refuse a rule:

- a row MoneyBin can't read, such as one without a category
- an account it doesn't know
- a `contains` pattern that is too short
- a rule that repeats or contradicts another one in the file
- a [conflict](#rule-conflicts) with an active rule, which also waits in the review queue

With `--output json`, the error's `details.problems` lists each refused rule and `details.conflict_ids` lists each conflict. The MCP tool `transactions_categorize_rules_set` follows the same rule.

### Switch a rule off, or delete it

Switching a rule off keeps it for later. Deleting removes it for good.

| To | Run | An AI app declares |
|---|---|---|
| Switch a rule off | `rules set <rule_id> --inactive` | `state="inactive"` |
| Switch it back on | `rules set <rule_id> --active` | `state="present"` |
| Delete it for good | `rules delete <rule_id>` | `state="absent"` |
| See switched-off rules | `rules list --include-inactive` | `view="inactive"` |

`rules delete` asks first; pass `--yes` in a script. Each change prints the `moneybin system audit undo` command that reverses it, a deletion included. Switching on a rule that disagrees with an active one is refused. The message names the other rule and the command that switches it off.

Transactions the rule already categorized keep their category. To clear them, add `--reapply` when you switch the rule off or delete it. It strips categorizations the rule wrote (`categorized_by IN ('rule', 'auto_rule')` with this `rule_id`). It then re-runs the deterministic cascade so the affected rows fall back to other matchers. Higher-precedence writes (`user`, `migration`, etc.) that happen to reference this `rule_id` are left intact.

## Rule conflicts

MoneyBin refuses a rule whose matcher an active rule already owns under a different category. Two rules whose canonical matcher is equal fire on exactly the same transactions. If they also disagreed about the category, priority and creation order would silently pick the winner. The other rule would have no effect, while creation reported success.

- **Same matcher, same category** → the same rule. It keeps its `rule_id` and takes the new name and priority. If nothing differs, nothing is written.
- **Same matcher, different category or subcategory** → a conflict. No rule is activated, and the refused proposal is recorded in `app.rule_conflicts`.

On a conflict, the CLI prints an `Attention:` line naming the existing rule and both categories. One runnable `review decide` command per resolution follows, and the command exits 1.

In JSON and over MCP, the call fails with `taxonomy_rule_conflict`, or with `mutation_invalid_input` if other rules in the batch were refused too. Either way, `details.conflict_ids` names each conflict.

### What counts as the same matcher

Sameness is canonical, so a case variant of an existing pattern is the same rule, not a second one. It mirrors the matcher exactly, which is why surrounding whitespace is *significant*. `contains "CAFE "` matches strictly fewer descriptions than `contains "CAFE"`, so they are two matchers rather than two spellings of one.

A `regex` pattern is the exception and is compared verbatim. Lower-casing it would rewrite `\D` (non-digit) into `\d` (digit) and invert what it matches.

### Resolve a conflict

With the `TARGET` rule above already active, proposing the lower-case same matcher under a different category is refused. This run shows creation, queue, and resolution in one pass:

```console
$ moneybin transactions categorize rules create "Target groceries" \
    --pattern "target" --category "Food & Drink" --subcategory "Groceries"
× No rules saved
Submitted: 1
Refused:   1
Attention: Target groceries: Rule be7f29711a4a already matches this pattern and assigns Shopping / Department Stores; the proposal assigns Food & Drink / Groceries.
› Decide it: moneybin review decide --type rule-conflicts conf_3aca9c43698066b7 replace
› Or: moneybin review decide --type rule-conflicts conf_3aca9c43698066b7 reprioritize --priority <N>
› Or: moneybin review decide --type rule-conflicts conf_3aca9c43698066b7 cancel
$ moneybin review list --type rule-conflicts
rule-conflicts: waiting
Items: 1 of 1
Id:           conf_3aca9c43698066b7
Pattern:      target
Match type:   contains
Active rule:  Department stores: Shopping / Department Stores (priority 100)
Refused rule: Target groceries: Food & Drink / Groceries (priority 100)
Next: moneybin review decide --type rule-conflicts <id> replace | reprioritize --priority <number> | cancel
$ moneybin review decide conf_3aca9c43698066b7 cancel --type rule-conflicts
rule-conflicts answered
Answer: cancel
Saved:  1
```

What to notice:

- **Case is not a distinguisher.** `target` and `TARGET` are one matcher, which is why the second `rules create` conflicts instead of adding a second rule.
- **The refusal exits 1.** The first command prints its receipt to stdout. On stderr it names the existing rule `be7f29711a4a`, both categories, and one runnable command per resolution.
- **The conflict id is already there.** It need not be read off the queue first.

Nothing in the transcript is trimmed. The other two resolutions take the same shape:

```bash
moneybin review decide <conflict_id> replace --type rule-conflicts
moneybin review decide <conflict_id> reprioritize --priority 50 --type rule-conflicts
```

| Resolution | Effect |
|---|---|
| `replace` | Deactivates *every* active rule sharing the matcher and activates the refused rule at its own priority. |
| `reprioritize --priority N` | Activates the refused rule *beside* the existing one at priority `N`. Both stay active, so the lower number decides. |
| `cancel` | Discards the refused rule. Live state is unchanged. |

`replace` can deactivate more than one rule, because a prior `reprioritize` can have left more than one active.

Agents use the same queue and decisions through `reviews(kind="rule_conflicts")` and `reviews_decide` with `kind="rule_conflict"`. Several ids in one `review decide`, or one `decisions` batch over MCP, apply together or not at all.

### Stale conflicts and undo

**Conflicts go stale on purpose.** A recorded conflict binds to the existing rule's `updated_at`. Edit or deactivate that rule and the comparison no longer describes anything live. The conflict leaves the queue, and a resolution quoting it is refused rather than applied against a rule you never saw. List the queue again and decide.

**Resolutions are reversible.** Every write — the recorded conflict, the deactivation, the new rule — is audited.

To reverse one from the CLI, find its operation id with `moneybin system audit history`. Then run `moneybin system audit undo <operation_id>`. The MCP equivalent is `system_audit_undo`. See the [`system audit` reference](../reference/cli/system.md#moneybin-system-audit).

## Auto-rule safety guards

Two independent guards run on the write/accept path itself. They refuse before the row lands, not merely flag in review output. A caller that skips the review step still cannot push a ledger-wrecking rule through.

Both guards' thresholds live under `MoneyBinSettings.categorization` in `src/moneybin/config.py`.

### Specificity floor

A `contains` pattern shorter than `auto_rule_min_contains_length` (default 4 characters) is refused. A 2-character `contains "TO"` rule matches `STORE`, `AUTO`, and `TOTAL`. The floor applies to both manually authored rules (`rules create`) and auto-rule proposals at accept time.

For a manual rule, CLI `rules create --allow-broad` overrides it. Use `--match-type exact` instead where possible. The MCP `transactions_categorize_rules_set` tool has no override.

### Blast-radius guard

This guard covers auto-rule proposals only. It catches a pattern that would recategorize far more rows than the evidence that produced it.

`moneybin review list --type auto-rules` marks a proposal `(broad)` when its `estimated_match_count` exceeds `auto_rule_broad_match_factor` (default 10) times its `trigger_count`. Proposals matching fewer than `auto_rule_broad_match_min` (default 20) transactions are never flagged, however thin the evidence.

### Accept a broad proposal

Two options bypass the specificity floor and the blast-radius guard together for the accepted proposal:

- **CLI:** `review decide --allow-broad`
- **MCP:** `reviews_decide`'s per-decision `allow_broad` field for `kind="auto_rule"` items

There is no way to waive one guard without the other on that path.

Without the flag, `review decide` leaves each refused proposal pending, names it with the guard that refused it, and exits 1.

Without the field, `reviews_decide` leaves each refused proposal `pending` with `changed: false` and a result `reason` naming the guard. The rest of the batch still applies:

- **Partial batch.** The response stays `ok`.
- **Nothing applied.** The response is `status: "error"` with code `mutation_constraint_violation` and the same `details` lists. `data.results[]` still carries every outcome and `reason`.

## Merchant exemplars: one row covers its matches

Commit one row with a merchant name, and uncategorized rows with identical normalized text can pick up its category.

An exemplar is a row's exact normalized `match_text`, stored on a merchant as evidence. Take a row with `canonical_merchant_name='Google YouTube'`, processed by `commit`, `commit-from-file`, or MCP `transactions_categorize_commit`. MoneyBin creates a merchant in `app.user_merchants` with that name and stores the row's `match_text` as a `oneOf` exemplar.

Subsequent rows whose `match_text` equals one of that merchant's exemplars match immediately — set membership, no pattern needed.

The snowball is the cumulative effect:

1. Each session creates merchants and accumulates exemplars.
2. The post-commit deterministic cascade applies them to remaining uncategorized rows in the same batch.
3. The next import gets categorized at refresh time before you ever see it.

How fast the assist backlog shrinks depends on how repetitive the ledger is. Read it off `transactions categorize stats` after each import rather than assuming a rate.

### Exact exemplars, not inferred patterns

Categorizing one `PAYPAL INST XFER` row for YouTube does not category-stamp every other PayPal row. Only rows whose normalized `match_text` matches one of the exemplars pick it up.

If you want a broad pattern like "everything containing COSTCO is Groceries," author it as a rule explicitly. Rules are a user choice; exemplars are evidence.

### Rows under one canonical name merge

When several rows in the same batch share a `canonical_merchant_name`, they accumulate exemplars on the same merchant. They do not spawn per-row merchants.

### Inspect and prune exemplars

There is no first-class "list exemplars" or "remove this exemplar from a merchant" CLI today. To surgically remove a bad exemplar, do one of:

- edit `app.user_merchants` directly via `moneybin db query` (advanced)
- delete the merchant with `moneybin merchants delete <merchant_id>` and re-categorize the affected rows

`moneybin transactions categorize auto stats` reports active auto-rule count, pending proposals, and transactions categorized by auto-rules. It does not report an exemplar count.

No MCP route lists or removes single exemplars. `taxonomy(view="merchants")` lists the merchants themselves, and `taxonomy_set` edits or deletes one.

### Fix a wrong merchant mapping

Find the mapping's id, then change only what is wrong. This corrects a misspelled pattern:

```bash
moneybin merchants list
moneybin merchants set <merchant_id> --pattern "COFFEE"
```

`set` also takes `--canonical-name`, `--match-type`, `--default-category`, and `--default-subcategory`. `--clear-default-category` removes the category. A merchant that matches by exemplars accepts a new name or category, not a pattern.

A new name shows on matched transactions at once. Other changes apply to transactions categorized from then on.

To remove a mapping, run `moneybin merchants delete <merchant_id>`. It asks first; `--yes` skips the question. Matched transactions keep their category.

Both commands print the `moneybin system audit undo` command that reverses them.

## LLM-assist in depth

MoneyBin does not call an LLM provider itself. The CLI/MCP tool produces the PII-scrubbed batch. The LLM in your MCP host (or a pipeline you build around the CLI export) does the proposing. That keeps the provider, the model, and the prompt entirely under your control.

### What each row contains

`transactions_categorize_assist` (and the matching CLI command) returns a `RedactedTransaction` per uncategorized row. The shape is frozen:

- `transaction_id`
- `description_scrubbed`, `memo_scrubbed` — merchant text kept as the categorization signal, scrubbed of [embedded PII](#privacy-posture)
- `source_type` — `csv`, `ofx`, `plaid`, etc.
- `transaction_type` — `DEBIT` / `CREDIT` / `CHECK` / `XFER` / `ATM` / ...
- `check_number` — for handwritten checks
- `is_transfer`, `transfer_pair_id` — flagged by the transfer-detection subsystem
- `possible_transfer` — true when the source typed the row a transfer (`XFER`) but no other leg is confirmed
- `payment_channel` — `online` / `in_store` / `other` (Plaid-only today)
- `amount_sign` — `+`, `-`, or `0` (no magnitude, no currency)

The scrub removes card and account numbers, emails, phone numbers, P2P recipient names, dates, and city/state.

When `possible_transfer` is true, look for the other leg in `moneybin review list --type matches` before categorizing the row as spending or income.

What's not in the payload: full amount, date, account identifier. Adding any new field requires modifying the frozen dataclass, which means a code review on the privacy contract.

Two rows from the demo profile, as returned:

```console
$ moneybin transactions categorize assist --limit 2 --output json | jq .
{
  "status": "ok",
  "summary": {
    "total_count": 136,
    "returned_count": 2,
    "has_more": true,
    "sensitivity": "medium",
    "display_currency": null
  },
  "data": {
    "transactions": [
      {
        "transaction_id": "2d9eadf3b496d928",
        "description_scrubbed": "ONLINE PAYMENT CHASE CARD",
        "memo_scrubbed": "",
        "source_type": "ofx",
        "transaction_type": "XFER",
        "check_number": null,
        "is_transfer": false,
        "possible_transfer": true,
        "transfer_pair_id": null,
        "payment_channel": null,
        "amount_sign": "-"
      },
      {
        "transaction_id": "f03fd1c463df54c2",
        "description_scrubbed": "TRANSFER TO SAVINGS",
        "memo_scrubbed": "",
        "source_type": "ofx",
        "transaction_type": "XFER",
        "check_number": null,
        "is_transfer": false,
        "possible_transfer": true,
        "transfer_pair_id": null,
        "payment_channel": null,
        "amount_sign": "-"
      }
    ]
  },
  "actions": []
}
```

### Batch size

An assist batch holds 100 rows by default, capped at 200 unless you change the setting. Two settings are the only knobs the service exposes. Both live under `MoneyBinSettings.categorization`:

- `categorization.assist_default_batch_size` (default 100)
- `assist_max_batch_size` (default 200, hard cap)

## Privacy posture

`assist` gives the LLM scrubbed descriptions and memos, structural fields, the source type, and the transaction ID. It does not send the full amount, the transaction date, or the account ID.

What crosses to the LLM on `assist`:

- PII-scrubbed description and memo (merchant text kept; embedded PII scrubbed — card and account numbers, emails, phone numbers, dates, city/state)
- Structural fields: type, check number, transfer flags, channel, sign
- `source_type` and `transaction_id`

What does not:

- The full amount, the transaction date, the account ID
- Anything matched by the PII redactor (card numbers, emails, phones, P2P recipients)

What lands in the audit log: every `assist` call records `tool`, `sensitivity=medium`, `txn_count`, and `account_filter`. The scrubbed content is not logged — the audit confirms a session occurred, not what was discussed.

See [`docs/guides/threat-model.md`](threat-model.md) for the broader threat model and [`docs/specs/privacy-data-protection.md`](../specs/privacy-data-protection.md) for the redaction spec.

## Audit and undo

There is no `categorize revert` command and no `commit-from-file --undo` today. Audit-based revert tooling is planned. Investigate or undo with the paths below.

### Find the batch

List recent per-row edits:

```bash
moneybin db query "SELECT * FROM app.audit_log WHERE action LIKE 'category.%' ORDER BY recorded_at DESC LIMIT 50"
```

Bulk paths (`commit-from-file`, `run`, rule reapply) are deliberately audit-silent today. Broader coverage is tracked under the app-integrity invariant 10 work. An "undo last batch" tool would need both audit coverage and a revert primitive.

### Undo a single user edit

Rewrite the row by hand from the audit row, which carries `before` and `after` JSON. Use the MCP `transactions_categorize_commit` path or direct SQL.

The commit path writes `ai`. If the row is still at `user`, the commit is skipped as `lower_priority_source`, so use direct SQL.

### Undo a rule batch

This is the cleanest path for "I committed a bad rule." It strips every row the rule wrote and re-evaluates against remaining matchers:

```bash
moneybin transactions categorize rules set <rule_id> --inactive --reapply
```

To remove the rule as well, use `rules delete <rule_id> --reapply`.

### Undo a `commit-from-file` batch

Correct or clear the affected rows by hand; no first-class path exists.

> [!WARNING]
> The `DELETE` below removes the category rows, and no `categorize revert` command brings them back. Merchant exemplars the batch created stay stored, so the next refresh can apply the same categories again. [Prune them](#inspect-and-prune-exemplars) first.

The pragmatic approach:

1. Identify the affected `transaction_id`s from your input file.
2. Correct or clear the rows in one of two ways:
    - Author a higher-priority rule that corrects them.
    - Use `moneybin db query` to `DELETE FROM app.transaction_categories WHERE transaction_id IN (...)` and let the next refresh re-evaluate.

## Surfaces

### CLI

All commands live under `moneybin transactions categorize ...`. Every read command accepts `-o/--output {text,json}` and `-q/--quiet`. On `export-uncategorized`, `-o` names the output file instead. JSON is the same response envelope MCP returns.

Every command, flag, and default is generated from the code in these references:

- [`docs/reference/cli/transactions.md`](../reference/cli/transactions.md), under `moneybin transactions categorize`
- [`docs/reference/cli/categories.md`](../reference/cli/categories.md) for the category taxonomy itself
- [`docs/reference/cli/review.md`](../reference/cli/review.md) for the unified queue

What `--help` cannot tell you:

- **`commit` and `commit-from-file`** write `categorized_by='ai'` — rung 7 of 7. Read [Bulk commits write `ai`, not `user`](#bulk-commits-write-ai-not-user) before committing curated history.
- **`rules apply`** is `run --methods rules`. It skips the merchant and provider-native passes.
- **`improve-ai`** re-looks-up every `categorized_by='ai'` row against the Plaid category bridge. It upgrades the row to `provider_native` where the bridge match is MEDIUM confidence or higher. It never touches `user`, `rule`, or `auto_rule` rows.
- **`rules create`** refuses three things:
    - A category or subcategory that `moneybin categories list` doesn't print. The refusal names close matches.
    - A `contains` pattern shorter than 4 characters, unless you pass `--allow-broad`. See [Auto-rule safety guards](#auto-rule-safety-guards).
    - A matcher an active rule already owns under a different category. See [Rule conflicts](#rule-conflicts).
- **`ml status`, `ml train`, and `ml apply`** (`transactions categorize ml {status,train,apply}`) are registered but hidden from `--help`. Each prints a not-implemented notice and exits 1.

### MCP

MCP uses the bounded standard surface rather than one tool for every CLI subcommand.

| Tool | Purpose |
|---|---|
| `transactions_categorize_assist` | Return PII-scrubbed candidates for a human or model to propose. |
| `transactions_categorize_commit` | Commit reviewed categorizations, including an optional `canonical_merchant_name` per item. |
| `transactions_categorize_rules` | Inspect the current or historical categorization-rule projection. |
| `transactions_categorize_rules_set` | Set the complete reviewed rule target state. |
| `transactions_categorize_run` | Run the deterministic engines, or the `improve-ai` upgrade pass. See [Run operations](#run-operations). |
| `system_status` | Return categorization coverage and queue counts with `sections=["categorization"]`. |
| `reviews` | Read the pending categorization, auto-rule, or rule-conflict queue with `kind="categorization"`, `kind="auto_rules"`, or `kind="rule_conflicts"`. |
| `reviews_decide` | Decide reviewed categorization proposals, auto-rule proposals, or rule conflicts. Rule conflicts and auto-rules each need their own `decisions` batch. See [Review decisions](#review-decisions). |
| `taxonomy` / `taxonomy_set` | Read or declare category and merchant target state with `view="categories"` or `view="merchants"`. |

Every tool returns the standard response envelope (`summary`, `data`, `actions`). `summary.display_currency` carries the currency for any amount-bearing data. Amounts follow the accounting convention: negative = expense, positive = income; transfers exempt.

#### Run operations

`transactions_categorize_run` takes one of two operations:

- `operation="categorize"` (default) runs the deterministic engines (`methods=["rules","merchants"]`).
- `operation="improve_ai"` runs the `improve-ai` upgrade pass instead (forbids `methods`).

#### Review decisions

The decisions `reviews_decide` takes depend on the kind:

- **Categorization proposals** are accepted or rejected.
- **`kind="auto_rule"`** decisions are accepted or rejected, and may set a per-decision `allow_broad` field. See [Auto-rule safety guards](#auto-rule-safety-guards).
- **`kind="rule_conflict"`** decisions take `replace`, `reprioritize` (with `priority`), or `cancel`. See [Rule conflicts](#rule-conflicts).

Submit categorization, auto-rule, and rule-conflict decisions in separate `reviews_decide` calls. An atomic decision batch cannot mix them. It may contain one of:

- ordinary review kinds together
- only `kind="auto_rule"` items
- only `kind="rule_conflict"` items

#### Rule writes

For rule lifecycle writes, use one discriminated `rules` batch:

- **Create or update:** `{"kind": "rule", "state": "present", "rule_id": ..., "matcher": {"type": "contains", "value": "..."}, "category": "...", "priority": 200}`. Omit `rule_id` for a new rule.
- **Disable:** `{"kind": "rule", "state": "inactive", "rule_id": ...}`.
- **Remove:** `{"kind": "rule", "state": "absent", "rule_id": ...}`.

Read the relevant projection first:

- `transactions_categorize_rules(view="active")`
- `transactions_categorize_rules(view="inactive")`
- `transactions_categorize_rules(view="history")`

#### Taxonomy and annotation writes

Taxonomy writes follow the same target-state discipline. `taxonomy_set` accepts two kinds of item:

- `kind="category"` with `state="present" | "inactive" | "absent"`
- `kind="merchant"` with `state="present" | "absent"`; add `merchant_id` to edit that mapping in place

Transaction notes, tags, splits, and tag renames share `transactions_annotate(requests=[...])`. Each request has a `kind` of `note_add`, `note_edit`, `note_delete`, `tags_set`, `splits_set`, or `tag_rename`.

## JSON shapes

### `proposals.json` (input to `commit-from-file`)

A top-level JSON array. Use the names `moneybin categories list` prints. Each item:

```json
[
  {
    "transaction_id": "csv_a1b2c3d4e5f60718",
    "category": "Food & Drink",
    "subcategory": "Restaurants",
    "canonical_merchant_name": "Chipotle"
  },
  {
    "transaction_id": "ofx_FITID_20250412_0042",
    "category": "Transportation"
  }
]
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `transaction_id` | string (1–64) | yes | Must exist in `core.fct_transactions`. Unknown IDs surface as per-row errors; the batch continues. |
| `category` | string (1–100) | yes | Must match a row in `core.dim_categories` (active). Misspellings get "did you mean" suggestions. |
| `subcategory` | string (1–100) | no | Must pair validly with `category` in the taxonomy if present. |
| `canonical_merchant_name` | string (1–200) | no | Accepted by `commit`, `commit-from-file`, and `transactions_categorize_commit`. It merges the row's exact match text into the canonical merchant's exemplar set. |

Export rows from `export-uncategorized` carry additional keys for the LLM to read (`description_scrubbed`, `memo_scrubbed`, `transaction_type`, `is_transfer`, etc.). The CLI `commit-from-file` silently drops keys outside `{transaction_id, category, subcategory, canonical_merchant_name}` at the boundary. You can pipe the export → annotated payload back through unchanged.

### `rules.json` (input to `rules create --from-file`)

A top-level JSON array. Each item:

```json
[
  {
    "name": "Whole Foods groceries",
    "merchant_pattern": "WHOLE FOODS",
    "match_type": "contains",
    "category": "Food & Drink",
    "subcategory": "Groceries",
    "priority": 100
  },
  {
    "name": "Costco refunds only",
    "merchant_pattern": "COSTCO",
    "match_type": "contains",
    "category": "Shopping",
    "min_amount": 0.01,
    "account_id": "acct_chase_visa",
    "priority": 50
  }
]
```

| Field | Type | Required | Notes |
|---|---|---|---|
| `name` | string (1–200) | yes | Human-readable label; not part of the dedup key. |
| `merchant_pattern` | string (1–500) | yes | Pattern to match against the normalized `match_text`. |
| `category` | string (1–100) | yes | Target category. |
| `subcategory` | string (1–100) | no | Target subcategory. |
| `match_type` | `"exact"` / `"contains"` / `"regex"` | no (default `contains`) | Match strategy. |
| `priority` | int (0–10000) | no (default 100) | Lower runs first. |
| `min_amount`, `max_amount` | float | no | Absolute-value bounds on signed amount. |
| `account_id` | string (1–64) | no | Pin the rule to one account. |

## Idempotency and re-runs

### Re-run `commit-from-file`

Re-running the same `proposals.json` is safe and idempotent. Each row attempts a write at `ai`-priority:

- **First run.** The write lands.
- **Second run.** It finds an existing row already at `ai`-priority. The SQL precedence guard (`<=`) lets it overwrite with identical values.

No new exemplars accrue. The merchant accumulator only creates a new merchant or appends a new exemplar when the row's `match_text` isn't already covered (`list_distinct(list_append(...))`).

If a rule or `user` write covered a row between the two runs, the second `ai` write is rejected. It surfaces as a per-row `lower_priority_source` skip — no overwrite, no error. See [Error taxonomy](#error-taxonomy).

### Re-run `rules create`

Retrying the same payload returns the existing `rule_id` and writes nothing. A rule is the same rule when these fields match:

- their *canonical matcher*: `merchant_pattern`, `match_type`, `min_amount`, `max_amount`, `account_id`
- `category` and `subcategory`

`name` and `priority` are metadata, so a rerun with new values updates the stored rule. A rule you deleted becomes active again under its old `rule_id`. The same matcher with a *different* category is a conflict, not a second rule — see [Rule conflicts](#rule-conflicts).

The matcher is canonical, not literal:

- **`contains` and `exact` patterns** compare case-insensitively. This matches the matcher's own behavior, which lower-cases both sides.
- **Amount bounds** compare at the stored `DECIMAL(18,2)` grain.
- **A `regex` pattern** compares verbatim.

The result envelope reports `created`, `updated`, and `existing` separately. A batch is saved whole or not at all, so a refused one is an error instead. See [One refused rule stops the whole batch](#one-refused-rule-stops-the-whole-batch).

### Re-run `run` or `rules apply`

`run` executes its selected deterministic engines. `rules apply` executes only rules. Both are idempotent against a stable database: a second run with no new uncategorized rows writes nothing.

  ```console
  $ moneybin transactions categorize run
  Categorization run complete
  rules:         0
  merchants:     0
  Total applied: 0
  ```

That run followed the `--reapply` in [Create a rule and re-read coverage](#create-a-rule-and-re-read-coverage), which had already applied every matching rule.

## Error taxonomy

`commit-from-file` returns partial-success — bad rows don't abort the batch. The response envelope's `data.error_details` is a list of per-row failures with `transaction_id`, `reason`, and an `error` code:

| `error` code | Meaning |
|---|---|
| (parse error) | The row was malformed JSON or failed Pydantic validation (missing `transaction_id`, `category` too long, unknown extra keys, etc.). Surfaced first in `error_details`. |
| `invalid_category` | `category` not in the active `core.dim_categories`. The error carries `did_you_mean` suggestions and the full `valid_categories` list. |
| `invalid_subcategory` | The category exists but has no such subcategory, or it can only be used with one. The error carries `did_you_mean` suggestions and that category's `valid_subcategories`. |
| `lower_priority_source` | A higher-precedence source already covers this row. The write was rejected and the existing categorization stands. |
| (unhandled) | DuckDB raised an untyped error during the write (FK violation, constraint failure). Logged; the row is counted as an error. |

A `lower_priority_source` row is not a failure. It's the precedence guard doing its job.

The counts sum to the input row count:

- `applied` — writes that landed
- `skipped` — precedence-blocked
- `errors` — parse/validation/runtime

Exit code is `1` if any row landed in `errors` or `skipped`, and `0` only when every row applied.

## Next steps

Run `moneybin transactions categorize stats` to see your coverage, then work the uncategorized rows through [a typical session](#a-typical-session).

- [`docs/guides/data-import.md`](data-import.md) — where imports + refresh fit together
- [`docs/guides/cli-reference.md`](cli-reference.md) — full CLI command list
- [`docs/guides/mcp-server.md`](mcp-server.md) — the MCP tool surface
