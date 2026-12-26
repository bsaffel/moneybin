<!-- Last reviewed: 2026-12-26 -->
# Account matching

MoneyBin collapses the many records of one real-world account into **one canonical account**, so balances and transactions don't double-count. It adopts an account silently only on a near-certain signal, and asks you when a match is weak.

One account shows up as many records: a QFX statement this month, a CSV export the next, a Plaid feed later. The same account can also come from two banks' tools. This page explains:

- how MoneyBin decides two records are the same account;
- **what information it uses and where each piece comes from per file format**;
- the moments it stops to ask you.

To get files in, start with [Data Import](../guides/data-import.md). This page is the "how does it actually decide?" companion.

## The canonical account

Every account gets an **opaque, minted `account_id`** — a 12-character handle
like `fc238e82f883`, never your bank's account number. It is:

- **Stable** — it doesn't change when you rename the account or when a new
  source for it arrives.
- **Safe to share** — no PII, so it's fine in logs, scripts, and agent prompts.
- **The key everything joins on** — reports, `core.fct_transactions`, and the
  MCP tools all reference the canonical id; your real account number is *never*
  the key.

Each source record binds to the canonical account through a per-source link.
Re-importing the same source reuses the same id rather than creating a twin.

## How a source record resolves to an account

On every import and sync, MoneyBin runs a resolution ladder. The rungs run from the most reliable signal to the least, and it stops at the first one that fires:

```mermaid
flowchart TD
    A[New source account record] --> B{You named an account?<br/>--account / --new-account / binding}
    B -->|Yes| ADOPT[Adopt that account]
    B -->|No| C{Strong key already bound?<br/>same-source key · persistent token · scoped full number}
    C -->|Yes| AUTO[Auto-adopt silently]
    C -->|No| D{Weak match?<br/>same last 4 · fuzzy name}
    D -->|Yes| REVIEW[Propose - you confirm<br/>never an auto-merge]
    D -->|No| F{Did the file name an account?}
    F -->|Yes| MINT[Create it, and say so<br/>in the import result]
    F -->|No| E[Show your accounts as a pick-list<br/>choose one, or mint new]
```

| Rung | Signal | What MoneyBin does |
|---|---|---|
| 1 | Explicit binding | Adopts the account you named |
| 2 | Strong key already bound | Adopts silently |
| 3 | Weak match | Proposes, and waits for you |
| 4 | No match, but the file named an account | Creates it, and names it in the import result |
| 5 | No match, and the file named nothing | Shows a pick-list |

### Rung 1: explicit binding

You pinned the identity, and that is adopted above all detection. The ways to pin it are `--account`, `--new-account`, `import_confirm(preview_id=..., account_bindings=...)`, or "import into account X".

### Rung 2: strong key

A strong key is a stable, upstream-assigned key that's already bound to an account. These are near-certain, so MoneyBin adopts silently. There are three:

- **The source's own account key**, on a same-source re-import. This includes Plaid's `account_id`, scoped to that connection.
- **Plaid's `persistent_account_id`**, where the institution supplies one. This is the key that survives a relink, when `account_id` does not.
- **A full account number** scoped by its routing/bank id.

### Rung 3: weak match

A weak match always asks you to confirm. **MoneyBin never merges two accounts on a weak signal.** It *proposes* and waits. Weak signals collide: two Wells Fargo accounts can both end in `1212`.

There are two weak signals:

- **Shared last 4 digits.** A shared **institution** corroborates the match when both sides name one. The match is dropped outright when they name two different ones.
- **A fuzzy name match.**

### Rung 4: the file named a new account

The file states an identity, and nothing in your book resembles it. Examples are an OFX `<ACCTID>`, a statement's issuer and last four, or an account column in a spreadsheet.

There is no second answer to give. MoneyBin creates the account and **names it in the import result** rather than stopping to ask. See [Accounts created by an import](#accounts-created-by-an-import).

### Rung 5: the file named nothing

MoneyBin shows a **pick-list of your existing accounts** to choose from (or "new"). A bare Date/Description/Amount CSV lands here. The only name available is the filename, and a guess is a question.

### Why some rungs ask and others don't

The governing rule is **"magic stays visible".** MoneyBin acts silently only on a near-certain signal. It surfaces a confirm exactly where its inference could be wrong.

A wrong account *merge* is hard to notice and undo, so the bar for acting without asking is deliberately high. A new account is the cheap mistake by comparison. It shows up in `moneybin accounts` and corrects with a rename or a merge, so rung 4 reports instead of asking.

## Accounts created by an import

Each created account is listed by name and id when the import finishes, together with its recoveries:

```console
$ moneybin import files statement.ofx
✓ Import complete
Files:        1 of 1 imported
Saved:        statement.ofx — 3 rows loaded (import 559f5441-ae3d-470c-980e-6d583890213e)
Derived data: Core tables rebuilt
! Created account: Example Bank checking …4321 (f6d00a3b4665)
   Rename with 'moneybin accounts set <account_id> --account-name <name>'; if it duplicates an account you already have, 'moneybin accounts links run' proposes the merge — and if that proposes nothing, the pair shares no signal, so name it yourself with 'moneybin accounts links run <account_id> <candidate_account_id>'.
```

Two lines are trimmed from that transcript: the pandas `FutureWarning` SQLMesh emits while rebuilding.

### How the new account is named

The name is the one `moneybin accounts` will show for that account. MoneyBin derives it at mint time by the same rules the accounts table is built from, so the two never disagree.

**If your file named the account itself**, that name is used. The name can come from a spreadsheet's Account column, `--new-account`, or the name your bank shows in its own app.

- Any account number in the name is masked, and the last four is added beside it (`Vacation Fund …1111`). Two accounts sharing a name stay distinguishable.
- A name that already shows four digits of its own keeps them unchanged.

**Otherwise MoneyBin assembles a name** from the institution and account-type registries, as in the OFX example above. It reports `Unnamed account` when it has nothing to assemble from.

Rename any of them with the command above.

### The same fields in JSON and MCP

The same two fields reach every other surface as `accounts_created`:

- on the `--output json` per-file rows;
- on the `import_files` MCP result;
- on `import_confirm`.

It carries the id and the name only, never the file's own account key. An OFX key can be an account number; a PDF key is an opaque document digest.

## What information is used, per format

What MoneyBin can match on depends entirely on what the file carries:

- The **strong key** is the only thing that auto-adopts.
- **Last 4** corroborates and makes a candidate recognizable but is never a key on its own.
- **Institution** and **name** feed the weak-match and pick-list rungs.

| Source | Strong key (auto-adopts) | Last 4 (corroborating) | Institution | Name |
|---|---|---|---|---|
| **OFX / QFX / QBO** | `<ACCTID>` scoped by `<BANKID>` | `RIGHT(<ACCTID>, 4)` | `<FID>` lookup, else `<ORG>`, else filename | account type / label |
| **Plaid** | `account_id` (same connection only) | `mask` | `institution_name` | official account name |
| **Tabular — aggregator export** (Tiller, Monarch, …, with account info) | *none* — labels are mutable | parsed from the account-label / `Account #` column | a per-row `Institution` column, or parsed from the label | the account label |
| **Tabular — bare bank export** (Date / Description / Amount only) | *none* | *none* | filename heuristic, or unknown | filename stem (a placeholder) |
| **PDF statement** | identifier proven complete and scoped by a validated routing number; exact document bytes for re-import only | captured suffix or mask | statement issuer / routing number | labelled account/product name when present |

The sections below qualify the table.

### Full account numbers

Full numbers stay encrypted and scoped. A complete identifier from OFX or PDF may be retained only as a validated-routing-scoped `full_number` account link inside the encrypted database. It never enters the canonical account dimension, raw source key, logs, or responses.

Partial values remain last-four evidence and never auto-adopt.

### Bare bank CSVs

A bare bank CSV carries no identity. Date/Description/Amount alone can't tell MoneyBin which account it is, so binding is always explicit. That is why the pick-list (rung 5) exists.

### Plaid across connections

Plaid's strong key crosses connections where the institution supplies one. Re-authenticating the same bank through Plaid Link issues fresh `account_id` tokens. The connection-scoped key therefore cannot recognize a returning account. Plaid's `persistent_account_id` survives that boundary, and MoneyBin adopts on it directly (rung 2).

- **Who has it.** Plaid populates it for depository accounts at the three institutions that use tokenized account numbers: Chase, PNC, and US Bank.
- **Who does not.** Every credit card, and every account at the other institutions. These resolve through the weak-match rungs (institution + last 4) like any other cross-source twin.
- **Older accounts.** Accounts synced before MoneyBin captured the field hold no value for it until their next sync.

### Institution and exporter

The institution is not the exporter:

- The *exporter* (Tiller, Monarch, a bank's web export) decides how the file is parsed.
- The *institution* is a property of the account and comes from row data: an `Institution` column, OFX `<ORG>`, or Plaid `institution_name`.

MoneyBin never treats the tool name as the institution.

### How institutions are compared

Every source resolves to one registry slug before comparison. Both sides of every institution comparison go through `seeds.institutions` first. Case- and punctuation-stripped text is matched against the registry's slug *and* its display name. An unregistered institution keeps its own text, which still compares consistently.

**Why the spellings are not compared directly.** Sources spell an institution differently: a `<FID>`, a sheet's hand-typed `U.S. Bank`, a filename heuristic's `us_bank`. Comparing those directly splits a bank from itself, because the registry's slug is curated rather than derived. `U.S. Bank` slugifies to `u-s-bank`, never `us_bank`.

**When several sources merge into one account**, a slug the registry resolved outranks unresolved text no matter which arrived most recently. Otherwise one unrecognized spelling in a later spreadsheet would overwrite the canonical slug. That account would then stop matching itself on the next import.

**OFX matching reads `<FID>` before `<ORG>`.** `<ORG>` is a routing code for some issuers: Chase publishes `B1`, Wells Fargo `WF`. Matching resolves the institution from the exact `<FID>` against `seeds.institutions`. It falls back to `<ORG>` only for an unregistered FID.

The import-time slug recorded on each transaction keeps the older `<ORG>`-first order. Changing it would re-key every transaction already imported.

## When MoneyBin asks you: the import gate

An import **pauses without loading any rows** and returns an account confirmation in two cases:

- It is about to adopt an account you already have on a weak signal.
- The file names no account at all.

You see the proposed account(s) plus a pick-list of your existing accounts. Bind it in one command:

```bash
# Adopt an existing account, or mint a distinct new one:
moneybin import confirm <file> --accept --account-binding @0=<account_id|new>

# Or name a brand-new account directly:
moneybin import confirm <file> --accept --new-account "WF Business Checking"
```

Supply a binding for **every** account the file contains in that one command. The gate is all-or-nothing.

`@0` is the first account the confirmation listed, `@1` the second. The gate prints the label beside each one. The `.pending.yml` sidecar carries it when the file came through the inbox. That account's own `source_account_key` works in the same position.

### Use `import confirm` for every file type

`import confirm` answers the account gate on every file type. OFX and PDF have no column mapping to ratify, so `--accept` is a formality there. It satisfies the command's require-an-action guard.

Use this command rather than re-running `import files`. Only `import confirm` archives a file out of the inbox's `pending/` bucket. A pending file answered any other way is offered again on the next sync.

### Answer over MCP

| Situation | Answer with |
|---|---|
| `import_files` asks only about account identity | Retry the pending files with [`account_bindings_by_path`](../guides/data-import.md#answering-account-questions-over-mcp) |
| One file | `account_bindings` also works |
| A staged preview | `import_confirm(preview_id=..., account_bindings=...)` |

Key each answer by `proposal_ref`. The first source account in **each** file is `@0`. Two masked `source_account_key` values can look identical even when the accounts are different.

### The same gate for humans and agents

Both are gated: rows don't land until the account is bound, and neither self-accepts a weak match. An agent-driven import used to pass through instead, minting a provisional account and filing weak matches for later review. It now stops where you would.

### What the gate does not ask

A file that names an account nothing in your book resembles has one possible answer. It loads and reports the account it created (rung 4). Stopping there charged one confirm per file on a first import, each with a single legal answer.

## Cross-source twins found later: the review queue

**You decide every merge.** MoneyBin won't combine two accounts on a weak signal on its own. When the same account arrives from a second source and only matches *weakly* (institution + last 4), it files a proposal instead of merging:

```bash
moneybin accounts links pending                    # see proposals: provisional account, candidate, signal, last4
moneybin accounts links set <decision_id> --into <account_id>   # accept the merge (asks first)
moneybin accounts links set <decision_id> --into <account_id> --yes  # answer the prompt in advance
moneybin accounts links set <decision_id> --standalone           # keep it as its own account
moneybin accounts links run                        # re-scan existing accounts for twins
```

`moneybin review --type account-links --status` shows the pending count across queues.

### Decide over MCP

1. List the proposals with `reviews(kind="account_links", status="pending")`.
2. Accept or reject each one:
    - Accept with `identity_links_decide(decisions=[{"kind":"account_link","decision_id":"<id>","decision":"accept","target_id":"<account_id>"}])`.
    - Reject with `identity_links_decide(decisions=[{"kind":"account_link","decision_id":"<id>","decision":"reject"}])`.
3. Run `refresh_run(steps=["identity"])`.

## What happens after a match

**Duplicates collapse.** Bind a CSV to the same account as its OFX twin and the overlapping transactions deduplicate. `core.fct_transactions` keeps one row per transaction with `source_count = 2` (both sources contributed). There is no double-counting, and the contributing sources stay recorded for provenance.

**Your work survives.** Categorizations, notes, tags, and splits persist across re-imports. Transaction identity is derived from the source row's content, not from the (mutable) account id. Re-binding an account therefore never orphans them.

## Re-imports and what's remembered

- **Same source, re-imported → silent.** The source's own account key (or a
  remembered binding) adopts the same account with no prompt. Re-running the exact
  same bare file is matched on its content and adopts without re-asking.
- **A confirmed binding is remembered.** Once you bind a source account, the next
  import of that same account adopts it automatically rather than gating again.
- **A genuinely new file still asks.** A different bare file, or a source whose
  account can't be matched, surfaces the gate again rather than guessing.

## See also

- [Data Import](../guides/data-import.md) — how to import each format, step by step.
- [Data Sources](data-sources.md) — per-source identifiers, formats, and sign conventions.
