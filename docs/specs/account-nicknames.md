# Feature: Account Nicknames and Handles

## Status

`draft`

## Goal

Make an account something a person recognizes and can type. Every account gets
a **nickname** a human chose (or the source supplied) and a short, stable
**handle** for commands and agent calls. The last four digits become a detail
of the account rather than part of its name, because they change whenever a
card is reissued. When no source supplies a name, MoneyBin asks the user
whether they want to give it one.

## Background

- [`account-management.md`](account-management.md) — owns `app.account_settings`
  and the `display_name` resolution chain (Requirement 8). Today the user
  override is optional and the fallback chain is built mostly from
  `institution + subtype + …last_four`, so an account the user never named is
  known by its last four.
- [`account-identity-resolution.md`](account-identity-resolution.md) — the
  opaque canonical `account_id` and the `institution_reissue` link signal. A
  replacement card is already linked back to the account it replaces; what it
  is *called* still changes, because the name carries the old last four.
- [`document-account-binding.md`](document-account-binding.md) §Out of Scope
  names "the account-vocabulary work — `nickname`, the `--account-name`
  decomposition, and the `reports.*.account_name` rename" as separate,
  public-contract work. This spec takes the `nickname` part. The
  `--account-name` decomposition and the report column rename stay out of
  scope (see below).
- `src/moneybin/services/entity_reference.py` — `resolve_entity_reference`
  already resolves an id, then exact text, then normalized text, against an
  `EntityCandidate` that carries `aliases`. Handles and retired handles fit that
  shape with no new resolver.

### What is wrong today

1. **Two selector patterns.** Some surfaces accept an account by name
   (`transactions list --account`, the coarse MCP tools that take `account`,
   the `investments` tools), others only by `account_id`
   (`accounts set <account_id>`, `transactions create --account`,
   `accounts balance --account`, and most `accounts_*` MCP tools, whose
   parameter is `account_id` / `account_ids`). A user has to copy an opaque id
   to change an account's own settings.
2. **Generated names carry the last four.** "Bank Credit …1234" is the name of
   an unnamed card. After a reissue the account keeps its history but its name
   changes, so the person no longer recognizes it, and anything that matched
   the old name stops matching.
3. **Nobody is asked.** New-account capture at import accepts a
   `display_name`, but nothing prompts for one, and sync never asks. An account
   from an OFX file, which carries no name at all, stays on its generated name
   forever unless the user discovers `accounts set --display-name`.

## Vocabulary

Add to `CONTEXT.md`:

- **Nickname**: the human name of an Account, chosen by the user or taken from
  a source field a person wrote (a Plaid or SimpleFIN account name, a
  spreadsheet's Account column, a statement's "Account Nickname" line). Free
  text, unique among the profile's accounts by its normalized form
  (`normalize_reference`). _Avoid_: display name (that is
  the rendered result, which may be generated), label, alias.
- **Handle**: the short, lowercase, typeable name of an Account
  (`joint-checking`), used to select it in commands and tool calls. Stable:
  renaming the nickname does not change it. _Avoid_: slug (internal word),
  key, id.

`account_id` stays the canonical key. It is no longer something a person is
expected to read or type.

## Requirements

### Names

1. **Every account has exactly one current handle** once the refresh that
   first produces it in `core.dim_accounts` completes; an account created by
   import or sync has one from the moment it is created. The handle matches
   `^[a-z0-9]+(-[a-z0-9]+)*$`, is 2–40 characters, and is unique among every
   current *and retired* handle in the profile. A handle may not be twelve
   lowercase hex characters, the shape of a minted `account_id`, so no handle
   can ever be mistaken for an id or shadow one.
2. **A handle is minted when the account is created**, from the first of:
   the nickname the user gave at the confirm step; a human-authored source
   name (the rungs `display_name_is_user_set` already treats as human-authored);
   a generated descriptor of `institution + subtype` with **no last four**
   (`bank-credit-card`). Any run of four or more digits is dropped from the
   minted base, so a number typed into a source name never becomes part of a
   handle. A collision takes the next free numeric suffix
   (`bank-credit-card-2`), and the base is truncated by the suffix's actual
   length, so a suffixed handle never exceeds 40 characters. A generated handle
   is marked as generated.
3. **A handle never follows a rename on its own.** Changing the nickname
   leaves the handle alone. The user changes it explicitly
   (`accounts set --handle`). The old handle is **retired, not freed**: it keeps
   resolving to the same account and can never be given to another account, so
   a saved report, a script, or an agent's memory never silently points at a
   different account.
4. **The display name drops the last four.** The `display_name` chain becomes
   nickname → an unadopted source name (Requirement 12) → `institution +
   subtype` → `institution` → `subtype` →
   `Unnamed account`. The one exception: when an unnamed account's name (an
   unadopted source name or a generated one) would render the same as another
   current, unarchived account's name, every unnamed account in that clash adds
   its last four as a disambiguator and stays in the naming queue
   (Requirement 9) until it is named. A nickname never carries a last four
   that MoneyBin added.
5. **The last four is a detail with a history.** `core.dim_accounts.last_four`
   is the most recently observed value across the account's linked sources
   (user override first). Earlier values stay on record and searchable, so
   "the card ending 1234" still finds the account after a reissue. Rendered as
   a separate `ending` column, never inside the name.

### Selecting an account

6. **One resolver, everywhere.** Every CLI argument or option that names an
   account, and every MCP parameter that does, accepts a handle, a retired
   handle, a nickname, or an `account_id`, through one
   `resolve_account_reference` built on `resolve_entity_reference`. The rungs,
   first match wins: `account_id` (exact) → current handle → retired handle →
   nickname (exact, then normalized) → generated display name (normalized).
   The first three are unique by construction (Requirement 1), so they never
   resolve ambiguously. Nicknames are unique by normalized form. Handles and
   nicknames also share one namespace across accounts, checked in both
   directions: a nickname write that normalizes onto another account's current
   or retired handle is refused, and a handle write (minted or
   `accounts set --handle`) that normalizes onto another account's nickname is
   refused, with minting taking the next suffix instead. So a reference never
   resolves at the handle rung to one account while naming another one rung
   below, whichever was assigned first. Account ids join the same namespace:
   a nickname or handle write that normalizes onto any existing `account_id`,
   or that has the twelve-hex shape of a minted one, is refused, so the id
   rung can never capture a name meant for another account. (An account with
   no accepted link can still carry a source-native key as its id, which is
   why the check compares against existing ids and not only the shape.) Only
   the generated-name rung can match several accounts, plus the
   nickname rung for duplicates that predate this spec (Requirement 15);
   that is an error listing the candidates by handle and nickname, never by
   id. The reserved literal `Unnamed account` keeps its current refusal.
7. **MCP parameters are renamed to say so.** `account_id: str` becomes
   `account: str`, and `account_ids: list[str]` becomes `accounts: list[str]`,
   on every tool. This folds the two patterns in "What is wrong today" into
   one. Pre-launch posture: rename outright, no deprecated alias.
8. **Output leads with the human name.** CLI tables show the nickname (or
   generated name) and the handle; `account_id` moves behind `--wide` and
   `--output json`. MCP payloads that carry an account add `account_handle`
   beside the existing `account_id` and name, and tool descriptions tell the
   agent to pass the handle back.

### Asking for a nickname

9. **An account without a human-authored nickname is in the naming queue.**
   a new `account_names` kind on the MCP `reviews` tool and `moneybin accounts name` on the
   CLI list them, each with a suggested nickname (the generated name, without
   digits) and the evidence behind the suggestion (institution, subtype,
   ending, date range, transaction count). The user accepts the suggestion,
   types a nickname, or declines. Interactive `accounts name` walks the queue
   one account at a time.
10. **Declining is remembered and harmless.** Declining sets
    `nickname_declined_at`; the account leaves the queue and is never asked
    about again unless the user runs `accounts name --all`. A declined account
    keeps its generated handle and name. Nothing blocks on a nickname.
11. **Import asks at the moment it can.** When the import account-confirm
    outcome is "new account", the confirmation facet carries a nickname field,
    pre-filled from the source name or the generated suggestion. The CLI
    prompts for it; the MCP envelope presents it, and an agent shows the user
    the proposed nickname rather than accepting a generated one silently
    (`design-principles.md` → "Magic stays visible"). Leaving it blank keeps
    the account in the queue.
12. **Sync asks once per new account.** A sync that creates an account whose
    provider supplied a usable name adopts it as the nickname. One that did not
    reports the account in its result as needing a name and points at the
    queue. A source name is adopted only if it passes the same uniqueness and
    namespace checks as a user nickname (Requirement 6). When it collides, for
    example two accounts a provider labels with the same name, the first
    account adopts it and the second is left unnamed: its source name is kept
    as the queue suggestion and as the base of its generated name, and it
    enters the naming queue. The sync never fails or blocks on a collision. The
    same rule applies to source names from tabular and PDF imports.
13. **Doctor nudges, never fails.** `system doctor` reports the count of
    accounts in the naming queue as `info`.

### Merges

14. **Handles follow an accepted merge.** The survivor keeps its current
    handle; the absorbed account's handles become retired handles of the
    survivor. Nicknames follow the existing "survivor wins, duplicate fills
    gaps" rule. Every re-pointed handle row is written with an
    `app.audit_log` entry under the merge's operation, carrying its prior
    `account_id`, `is_current` and `retired_at`, the same way settings that
    follow a merge are audited today. Undo replays those entries: each handle
    returns to the absorbed account in its prior state. Handles minted on the
    survivor after the merge stay with the survivor. If the survivor made one
    of the absorbed handles current after the merge, undo still returns it to
    the absorbed account, and the survivor's most recently retired handle of
    its own becomes current again, so both accounts end with exactly one.

15. **Duplicate nicknames that predate this spec are surfaced, not rewritten.**
    Today two accounts may hold user overrides that normalize to the same text,
    and the column rename carries both into `nickname`. MoneyBin does not pick
    a winner or edit either value. Until the user resolves it, a reference to
    that nickname is an ambiguity error listing both accounts by handle (never
    a silent pick), both accounts enter the naming queue with the clash named
    as the reason, and `system doctor` reports the clash as `warn`. Every write
    after the migration enforces uniqueness, so the set can only shrink.

## Data Model

```sql
-- New: one row per handle, current or retired.
CREATE TABLE app.account_handles (
    handle        VARCHAR PRIMARY KEY,     -- ^[a-z0-9]+(-[a-z0-9]+)*$, 2-40 chars
    account_id    VARCHAR NOT NULL,        -- canonical account id
    is_current    BOOLEAN NOT NULL,        -- exactly one TRUE per account (repo-enforced)
    origin        VARCHAR NOT NULL,        -- 'user' | 'source' | 'generated'
    created_at    TIMESTAMPTZ NOT NULL,
    retired_at    TIMESTAMPTZ              -- NULL while current
);
```

`app.account_settings`:

- `display_name` → renamed `nickname` (pre-launch public-contract change; the
  CLI flag becomes `--nickname`, the MCP field `nickname`).
- add `nickname_declined_at TIMESTAMPTZ`.

`core.dim_accounts` gains `nickname` (human-authored, nullable), `handle`, and
`is_named` (`nickname IS NOT NULL`), and keeps `display_name` as the rendered,
never-null name per Requirement 4. `is_named` sits beside
`display_name_is_user_set`, which keeps its current meaning: the rendered name
is human-authored, whether a nickname or a source name, adopted or not. The two
answer different questions. `is_named` drives the naming queue and doctor;
`display_name_is_user_set` stays the provenance signal `AccountResolver` reads
for the weak name merge signal and its veto (`account_resolver.py`), so a
source name left unadopted by a collision (Requirement 12) still counts as name
evidence. Its definition gains the nickname arm in place of the
`app.account_settings.display_name` arm; `privacy/payloads/accounts.py` and
`doctor_service.py` move from `display_name` to `nickname` where they read the
user override. Last-four history comes from the linked sources already unioned in
`int_accounts__merged`; whether it needs its own `app.*` table or can be a
view is decided at implementation, after checking what that model retains.

One post-baseline migration (V083 or the next free number) is DDL only: create
`app.account_handles`, rename the column, add the column. It mints nothing,
because the accounts to mint for live in `core.dim_accounts`, which SQLMesh
builds after migrations run. Minting happens in two places, both through an
`AccountHandlesRepo` with audited writes: the account-creation path at import
and sync, and a step at the end of refresh that mints a handle for every
`core.dim_accounts` row without one (the backfill for accounts that predate
this spec, and a safety net). `handle` joins in the `dim_accounts` view layer,
not the materialized base, so the refresh-end write needs no restatement under
`materialization-freshness-contract.md`.

Audit replay across the rename: every `app.audit_log` before/after image
captured before the migration carries `display_name`, and
`BaseRepo._restore_row` builds its `UPDATE` from the captured keys, so undoing
any pre-migration settings change would name a column that no longer exists.
`AccountSettingsRepo._restore_row` and `_insert_row` therefore rename a
captured `display_name` key to `nickname` in both images, in place, before
delegating. That follows the existing legacy-capture pattern there for
`archived_at` (V063): mutating in place means the audit row `undo_event` emits
for the undo already has the new shape, so undo-of-undo works. A capture
carrying both keys keeps `nickname`.

## Implementation Plan

Phased so each step ships on its own:

1. **Handles and the resolver** — table, repo, migration, minting on account
   creation, `resolve_account_reference`, and the MCP and CLI parameter
   unification (Requirements 1–3, 6–8, 14).
2. **Names without digits** — the new `display_name` chain, the collision
   exception, and last-four history (Requirements 4–5).
3. **Asking** — the naming queue, `accounts name`, the import facet, the sync
   result, and the doctor line (Requirements 9–13).

### Key Decisions

- **Handle and nickname are two things.** One field could not be both
  readable ("Joint Checking") and safe to type and keep stable
  (`joint-checking`). The cost is a second name per account; retired handles
  are what make renames safe for scripts and agents.
- **Handles are minted for every account, named or not.** A generated handle
  is still better than an id, and minting at creation means a handle exists
  before anything can save a reference to it.
- **Last four disambiguates only on collision.** Dropping it everywhere would
  make two unnamed checking accounts at one bank indistinguishable; keeping it
  everywhere is the problem this spec exists to fix.

## Identifiers and privacy

Add the handle and nickname to `docs/reference/account-identifiers.md`:

- **Handle** — human-chosen or derived from a nickname, a source name or an
  institution and subtype. Minting drops runs of four or more digits
  (Requirement 2), so a minted handle cannot carry an account number or a last
  four. A user-typed handle is validated by the same pattern, which permits
  digits, so `accounts set --handle` also refuses a run of four or more
  digits. With that rule the handle is not a Critical identifier and is not
  masked at the AI boundary; it is the value agents are meant to pass.
- **Nickname** — free text, like a merchant name or a note. Per
  `privacy-and-ai-trust.md` it is not masked for a number someone might have
  typed into it. Minting a handle from it applies the digit-run rule above.

Neither is logged by value: log lines name the account by `account_id`, as
today.

## Observability

New metrics in `src/moneybin/metrics/registry.py`. Every label is a closed
enum, validated at the recording helper the way `set_fx_accounting_rows`
validates its labels; no label carries a handle, nickname or account id.

| Metric | Type | Labels | Recorded at |
|---|---|---|---|
| `moneybin_account_handles_minted_total` | Counter | `origin` (`user`/`source`/`generated`), `site` (`create`/`backfill`) | `AccountHandlesRepo` mint, from the creation path and the refresh-end backfill |
| `moneybin_account_name_writes_refused_total` | Counter | `kind` (`handle`/`nickname`), `reason` (`taken`/`retired`/`id_collision`/`namespace_collision`/`invalid`) | handle and nickname write validation; `id_collision` covers an existing id and the minted-id shape; a digit run is `invalid` |
| `moneybin_account_reference_resolutions_total` | Counter | `rung` (`id`/`handle`/`retired_handle`/`nickname`/`generated_name`/`ambiguous`/`missing`), `surface` (`cli`/`mcp`) | `resolve_account_reference` |
| `moneybin_account_naming_decisions_total` | Counter | `decision` (`accepted_suggestion`/`custom`/`declined`), `site` (`queue`/`import`/`sync`) | naming-queue, import-confirm and sync write paths |
| `moneybin_accounts_unnamed` | Gauge | none | refresh end, beside the backfill; the same count `system doctor` reports |

`retired_handle` resolutions show how often renames would have broken a saved
reference; a rising `ambiguous` share says generated names are colliding and
the queue is not draining. Verification: one test per helper asserts the
counter moves for each label value and that an unknown label raises.

## CLI Interface

```
moneybin accounts list                     # name, handle, type, ending, included, last activity
moneybin accounts get <account>            # handle, nickname, or id
moneybin accounts set <account> [--nickname TEXT] [--handle HANDLE] ...
moneybin accounts name [--all]             # walk the naming queue
moneybin transactions list --account <account>
```

Every `--account` option and `<account>` argument uses the shared resolver.

## MCP Interface

- Rename `account_id` → `account` and `account_ids` → `accounts` on every tool
  listed by `grep -rn "account_ids\?:" src/moneybin/mcp/tools`.
- `accounts_set` gains `nickname` (replacing `display_name`) and `handle`.
- A new `account_names` kind on `reviews` lists the naming queue; decisions go through
  `accounts_set` (nickname) or a `decline_nickname` flag on it. No new tool.
- Account-bearing payloads add `account_handle`.

## Testing Strategy

- Handle minting: from nickname, from source name, generated; collision
  suffixes; generated handle never contains digits from a last four.
- Handle shape: a typed handle with a run of four or more digits is refused;
  a suffix never pushes a handle past 40 characters.
- Merge undo: absorbed handles return to the absorbed account in their prior
  state, including one the survivor made current after the merge.
- Handle stability: nickname rename leaves the handle; `--handle` retires the
  old one; a retired handle still resolves and cannot be reassigned.
- Resolver: rung order (id, handle, retired handle, nickname, generated
  name); an ambiguous generated name lists handles; a twelve-hex handle and a
  nickname normalizing onto another account's handle are refused, and so is a
  handle normalizing onto another account's nickname (both assignment orders;
  minting suffixes instead);
  `Unnamed account` refused.
- Backfill: an account that predates the migration gets a handle at the end of
  its next refresh, and a second refresh mints nothing.
- Display name: no last four on a named account or a unique generated one;
  last four added to both sides of a generated collision only.
- Reissue: after an `institution_reissue` merge the account keeps its nickname
  and handle, `last_four` is the new value, and the old one still finds it.
- Id collisions: a nickname or handle equal to another account's id, or
  twelve-hex in shape, is refused.
- Replay across the rename: undo and undo-of-undo of a settings change
  captured before the migration (both the update and the first-write delete
  shapes) succeed and restore the nickname.
- Pre-existing duplicates: a profile with two overrides normalizing to the
  same text migrates without error; the nickname resolves as ambiguous, both
  accounts are queued, doctor warns; renaming one clears all three.
- Source-name collision: two synced accounts with the same provider name; the
  first adopts it, the second is unnamed, queued with that name as its
  suggestion, and displays it with its last four; the sync succeeds.
- Queue: an OFX-only account enters it; declining removes it for good; a
  Plaid account with a provider name never enters it.
- MCP contract tests updated for the renamed parameters.
- Metrics: each recording helper moves its counter for every label value and
  rejects an unknown one (see Observability).

## Synthetic Data Requirements

A persona with two same-institution checking accounts from OFX (no names), one
credit card reissued mid-history (two last fours, one account), and one synced
account with a provider name.

## Dependencies

No new packages. Builds on `account-management.md` and
`account-identity-resolution.md`, both implemented.

## Out of Scope

- The `--account-name` import flag decomposition and the
  `reports.*.account_name` column rename (the rest of the account-vocabulary
  work).
- Nicknames for other entities (merchants, securities, connections).
- Pushing a nickname back to the provider.
