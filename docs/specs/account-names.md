# Feature: Account Names and Handles

## Status

`implemented` — built in phases:

1. **Stored names** (Requirements 1–9, 16, 18, 21–23): done.
2. **One resolver** and the `account` parameter (Requirements 10–15): done.
3. **Asking for a name** (Requirements 17, 19, 20): done.
4. **Cleanup**, the migration that drops `app.account_settings.display_name`: done.

## Goal

Let a person or an agent refer to an account by a name they recognize, on every
surface, with one rule. Each account has one stored `account_name` and a handle
computed from it (`Joint Checking` → `joint-checking`). `account_id` stays the
permanent key and nobody has to type it. No name MoneyBin writes carries a last
four or a longer piece of an account number.

## Background

- [`account-management.md`](account-management.md) — owns `app.account_settings`
  and the `display_name` resolution chain (Requirement 8), which this spec
  replaces.
- [`account-identity-resolution.md`](account-identity-resolution.md) — how a
  source account is linked to a canonical `account_id`, and what an accepted
  merge does.
- [`document-account-binding.md`](document-account-binding.md) — leaves the
  account-vocabulary work to a separate spec. This is that spec.
- `.claude/rules/identifiers.md` → "Account identifiers". `account_id` in
  `prep`, `core` and `app` is MoneyBin's own opaque id: staging leaves out any
  account without an accepted link.

### What is wrong today

1. **The name is worked out on every read.** `core.dim_accounts.display_name`
   picks the first of a user override, a source label or a generated
   description. The three mean different things, so a second column,
   `display_name_is_user_set`, has to say which one won, and `AccountResolver`
   depends on it.
2. **The name changes by itself.** Most rungs end in the last four, so a
   reissued card renames the account. A source that renames its label does too.
3. **Each surface resolves a reference its own way.** `accounts get`,
   `accounts set`, `accounts balance` and `transactions create` take only an
   id. `AccountService.resolve_strict` takes an id or an exact name and skips
   archived accounts. The MCP ladder also matches on institution, type and
   subtype.
4. **Names are not unique.** Two accounts can show the same name, so a name is
   not a dependable selector.
5. **Nobody is asked.** An account from a source with no label keeps its
   generated description unless the user finds `accounts set --display-name`.

## The model

| | Example | What it is | Changes |
|---|---|---|---|
| `account_id` | `3f9a1c07be42` | Opaque permanent key, used for joins, stored references and JSON | Never |
| `account_name` | `Joint Checking` | The account's one name | Only when a person changes it |
| handle | `joint-checking` | The typeable form of the name, computed from it | With the name |

A stored reference to an account (a rule, a saved filter, an audit row) holds
`account_id`. Names and handles are for input and display.

## Requirements

### The name

1. **Every account has exactly one current `account_name`, stored.** It is
   written in the same transaction that mints the `account_id`. Reads never
   derive it.
2. **The first name comes from the first of these that is available:**
   1. the name given at the import confirmation;
   2. the source's own label, when `written_label` leaves something of it;
   3. a suggestion built from institution and subtype (`Northbank Checking`),
      falling back to whichever of the two is known, then to `Account`. The bare
      types `depository` and `other` say nothing to a person and are left out.
3. **A name MoneyBin writes never carries four digits together.** For rungs 2
   and 3, masked fragments are removed, and so is anything that holds four or more
   decimal digits (`\p{Nd}`) in one word, in one stretch of text with no letter
   in it, or in a run of words that each hold a digit. Words without a digit
   join such a run only where no space separates them (`AB12-CD-34`). Neither
   separators nor letters hide a number: `Acct 12-34-56`, `Savings 123 456`,
   `Brokerage 12AB34CD56` and `Checking AB123-CD456` become `Acct`, `Savings`,
   `Brokerage` and `Checking`, while `401k Plan` is untouched. A label left without a letter is not usable. The
   rule also drops a year (`CD 2024`); the user can put it back, because a name
   a person types is stored as typed. Digits split across words count together,
   so a few real labels such as `401k 2k` lose words too. Up to three digits
   together can remain, which is less than the last four that MoneyBin already
   shows.
4. **Only a person's action changes a name.** A later import, sync, reissue or
   upstream rename does not. "A person's action" includes an agent acting for
   the user through `accounts_set`. Every change is audited and can be undone.
5. **`display_name_is_user_set` is removed.** So is the display-name chain in
   `dim_accounts.sql` and its Python mirror, `derive_display_name`.

### The handle

6. **The handle is a pure function of the name.** One Python function,
   `account_handle(name)`: NFKC, casefold, drop apostrophes, replace every other
   run of non-alphanumeric characters with `-`, trim `-`. Letters and digits of
   any script are kept. There is no command or parameter that sets a handle.
7. **A name is accepted only if its handle is valid and free.** The handle must
   contain a letter, must not be `unnamed-account` or `new`, must not have the shape of
   an `account_id` (twelve lowercase hex characters) or equal an existing one,
   and must not belong to another account, now or in the past. The refusal says
   which rule failed and suggests a free name. Name length stays 1–80
   characters.
8. **A name MoneyBin writes avoids a collision instead of failing.** It takes
   the next free number (`Northbank Checking 2`), shortening the base if needed
   to stay within 80 characters. An import or sync never fails over a name.
9. **Former names keep working.** After a rename, the old handle still resolves
   to the same account and is never given to another one. Renaming back to a
   former name makes it current again. A change that leaves the handle the same
   (`Joint checking` → `Joint Checking`) updates the name in place.

### Selecting an account

10. **One resolver.** `AccountService.resolve_account(reference)` replaces
    `resolve_strict` and the per-tool account ladders:
    1. an exact `account_id`;
    2. otherwise, `account_handle(reference)` against all current and former
       handles.

    A handle belongs to one account and never looks like an id, so a reference
    matches one account or none. `Joint Checking`, `joint checking` and
    `joint-checking` are the same reference. Institution, type and last four
    are not selectors; the fuzzy `accounts resolve` command stays as a search.
11. **Archived accounts resolve.** An operation that does not allow one says the
    account is archived, instead of "not found".
12. **A miss lists the current handles**, capped at 25. A match on a former name succeeds, and the response gives
    the current name.
13. **The parameter is `account` everywhere.**

    | Surface | Today | Becomes |
    |---|---|---|
    | CLI arguments and `--account` | some take only an id | the resolver |
    | `transactions categorize rules --account-id` | id | `--account` |
    | `import` and `gsheet` `--account-id` | id of an existing account | `--account` |
    | `import` and `gsheet` `--account-name` | label for the account | `--new-account` |
    | MCP `accounts_set`, `gsheet_connect`, `import_confirm` | `account_id` | `account` |
    | MCP `gsheet_connect`, `import_confirm` | `account_name` | `new_account` |
    | MCP `accounts_links_run` | `account_id`, `candidate_account_id` | `account`, `candidate_account` |
    | MCP `accounts`, `accounts_balances` | `reference` | `account` |
    | `categorize assist` and `export-uncategorized` `--account-filter` | ids | `--account`, repeatable |
    | MCP `transactions_categorize_assist` | `account_filter` ids | `accounts` |

    Nested inputs that name an existing account follow the same rule. Renames
    are outright, with no deprecated alias, under the pre-launch posture in
    `design-principles.md`. `--new-account` names an account that does not exist
    yet; a value that already resolves is refused with a pointer to
    `--account`. An inbox folder is a label rather than a chosen name, so a
    folder that matches an account still asks before using it. Recording an
    investment, connecting a sheet and the `balance_drift` report refuse an
    archived account; every other operation accepts one.
    `--account-binding REF=...` accepts any account reference after the `=`,
    and `new` stays reserved there, so `new` is also refused as a name.

### Showing an account

14. **People see the name.** CLI tables show `account_name`. `accounts list`
    adds the handle and an `ending` column. `account_id` moves behind `--wide`.
    JSON always carries it.
15. **Agents get the name and the id.** Account payloads carry `account_id`,
    `account_name` and `handle`. Every other payload keeps its account name
    field, and that name is itself a valid `account` value, so no other surface
    needs a handle column. `reports.*.account_name` keeps its column name.
16. **The last four is a detail, never part of a name.** `last_four` keeps its
    own column and its current masking (`****1234`).

### Asking for a name

17. **Import asks before it loads.** The new-account confirmation shows the
    suggested name in an editable field. Accepting it, or typing another,
    settles the name and opens no review.
18. **Otherwise MoneyBin asks once, afterwards.** When an account is created
    without a confirmation, such as by sync, a name review opens if the name was
    a suggestion, or if a source label had to be changed under Requirement 3 or
    8. A label used as it came opens nothing. The review row is written with
    the name, when the reason is known.
19. **Name reviews join the existing review list.** They are a new
    `account_names` kind on the `reviews` tool and appear in the CLI review
    flow. Each shows the current name, institution, subtype, ending, date range
    and transaction count. The user keeps the name or renames the account, and
    either closes the review for good. An account with a pending link proposal
    is held back until that is decided, because a merge may make the question
    moot.
20. **A name review never blocks anything.** The account is usable under its
    suggested name throughout. `system doctor` does not report open name
    reviews.

### Matching and merging

21. **Duplicate detection compares evidence, not the rendered name.** The
    resolver's name rung compares the incoming source label with each existing
    account's source label and its current and former names. A source with no
    label contributes no name evidence. `SourceAccount.account_name_is_user_set`
    is removed: the field becomes `source_label`, empty when the source has
    none. The last-four veto and the reissue signal are unchanged.

    The cost is that a source label can now match a name MoneyBin suggested,
    which may add a merge question. Name matches are always reviewed and never
    merge on their own, so a coincidence cannot combine two accounts.
22. **A merge keeps both sets of names.** The confirmation shows both current
    names, with the surviving account's selected, and lets the user pick the
    other (`--keep-name`, or `keep_name` on the merge tools). All of the absorbed
    account's names move to the survivor, so
    references to either account keep working. The name not picked becomes a
    former name, so the survivor still has exactly one current name and the
    absorbed account has none. An open name review on the absorbed account
    closes as `merged`.
23. **Undoing a merge restores both accounts' names.** The merge audits every
    name row it moves or changes, and the undo puts those rows back. If one
    of those names was changed again after the merge, the undo is refused until
    the later change is undone, like every other undo in MoneyBin.

## Data Model

```sql
-- Every name an account has had. The current one is its account_name.
CREATE TABLE app.account_names (
    handle       VARCHAR PRIMARY KEY,   -- account_handle(account_name)
    account_id   VARCHAR NOT NULL,      -- canonical account id
    account_name VARCHAR NOT NULL,      -- the name as shown, 1-80 characters
    is_current   BOOLEAN NOT NULL,      -- exactly one TRUE per account
    created_at   TIMESTAMPTZ NOT NULL,
    replaced_at  TIMESTAMPTZ,           -- NULL while current
    updated_at   TIMESTAMPTZ NOT NULL   -- last change of any kind
);

-- One row per account whose name MoneyBin asked about.
CREATE TABLE app.account_name_reviews (
    account_id   VARCHAR PRIMARY KEY,
    status       VARCHAR NOT NULL,      -- 'pending' | 'kept' | 'renamed' | 'merged'
    opened_at    TIMESTAMPTZ NOT NULL,
    decided_at   TIMESTAMPTZ,           -- NULL while pending
    decided_by   VARCHAR                -- NULL while pending
);
```

The handle is stored beside the name it is computed from so that the primary key
enforces uniqueness and SQL can read it. `AccountNamesRepo` is the only writer
and always computes it. The repo also enforces one current row per account,
which DuckDB cannot declare as a partial unique index.

`core.dim_accounts`:

- `account_name` reads the current `app.account_names` row. `Unnamed account`
  remains only as the value for an account that has no row, which `system
  doctor` reports as a failure.
- `handle` is added, and `display_name_is_user_set` is removed.
- Both join in the view layer, not in `prep.int_accounts__merged`, so a rename
  shows on the next read and restates nothing. `app.account_names` is
  `READ_THROUGH` in
  [`materialization-freshness-contract.md`](materialization-freshness-contract.md).

`app.account_settings.display_name` is gone. The field is `account_name`
on every account surface: the columns here and on
`app.account_link_decisions`, the `account_name` input and output fields of the
MCP tools, and `accounts set --account-name`. Reports already used that word.
Both inputs write through `AccountNamesRepo`. Raw and Google Sheets columns also
called `account_name` hold what the source wrote, which can include an account
number, so they keep their stricter privacy class. Clearing a name is no longer
an operation, because an account always has one: `--clear-display-name` and its
MCP equivalent are removed.

### Existing profiles

1. **V084, in Python.** Copy each `app.account_settings.display_name` into
   `app.account_names`, with an audit row for each. The schema files create the
   tables. The step is Python because the handle function is. It reads only
   `app.*`, so it does not depend on a built warehouse.
2. **A naming step after each successful transform.** Every account in
   `prep.int_accounts__merged` (which keeps the source label) with no name gets
   one under Requirement 2, oldest account first, and a name review under
   Requirement 18. On a profile with every account named it writes
   nothing.
3. **V085 renames the columns phase 1 shipped as `display_name`.** They are
   `app.account_names.display_name` and the two frozen names on
   `app.account_link_decisions`. Undo translates the old key in earlier audit
   images, so changes made before V085 can still be undone.
4. **V086 drops `app.account_settings.display_name`.** Dropping it in step 1
   would have broken the already-built `dim_accounts` view, which selected it,
   until the next `transform apply`. A profile that skips straight from before
   V084 to V086 needs that `transform apply` before it can read accounts; the
   schema check already asks for it, because the old view has no `handle`.

A copied override that Requirement 7 would refuse is made valid instead: a
collision takes the next free number, in `account_id` order, and anything else
falls back to the suggestion at step 2. Both open a name review. No override is
discarded silently.

**Undo across the change.** Audit images of `account_settings` from before the
migration carry a `display_name` key. `AccountSettingsRepo.undo_event` removes
that key before restoring, so undoing an old change to another field still
works. Undoing an old event that changed the name is refused, with the
`accounts set --account-name` command that restores the earlier name.

## Privacy

| Value | Can it hold account digits? | Shown to agents |
|---|---|---|
| `account_id` | No, it is minted | As is |
| Name or handle MoneyBin wrote | At most three together (Requirement 3) | As is |
| Name a person typed, and its handle | Only if they typed them | As is |
| `last_four` | Yes | Masked |

- `account_name` stays `USER_NOTE`, and `handle` takes the same class because it
  is computed from it. A typed name is free text, which
  [`privacy-and-ai-trust.md`](privacy-and-ai-trust.md#what-moneybin-guarantees-when-data-leaves-the-machine)
  does not mask.
- Logs identify an account by `account_id`, never by name or handle. A
  not-found message that lists handles is a user-facing answer; the logged form
  carries the count only.
- `docs/reference/account-identifiers.md` gains entries for both.

## Observability

Labels are closed enums. None carries a name, handle or id.

| Metric | Type | Labels |
|---|---|---|
| `moneybin_account_names_written_total` | Counter | `origin` (`confirmed`, `source_label`, `suggested`, `renamed`) |
| `moneybin_account_references_total` | Counter | `outcome` (`id`, `current_name`, `former_name`, `missing`), `surface` (`cli`, `mcp`) |
| `moneybin_account_name_reviews_pending` | Gauge | none |

The first is recorded in `AccountNamesRepo`, the second in `resolve_account`,
and the third at the end of refresh and after each review decision.

## Implementation Plan

Each phase ships on its own:

1. **Stored names.** Both tables, `account_handle`, `AccountNamesRepo`, V083,
   naming at mint and at the end of refresh, the review rows, the
   `dim_accounts` change, and the matching and merge rules (Requirements 1–9,
   16, 18, 21–23). Every
   `SourceAccount` builder supplies the source label, institution and subtype
   that naming needs.
2. **One way to select.** `resolve_account`, the parameter renames, the
   output changes (Requirements 10–15), and `display_name` becoming `account_name`.
3. **Asking.** The import confirmation field and name reviews (Requirements
   17–20). Phase 1 already writes the pending review rows, so this phase only
   adds the surfaces that show and decide them.
4. **Cleanup.** Drop `app.account_settings.display_name`, with the undo rule.

Phase 1 changes the files that hold the chain or read the flag:
`dim_accounts.sql`, `extractors/account_identity.py`, `account_resolver.py`,
`account_links_service.py`, `import_service.py`, `doctor_service.py`,
`EXPECTED_CORE_COLUMNS` in `database.py`, and `privacy/taxonomy.py`.

### Key Decisions

- **Store the name instead of deriving it.** Deriving it is what made the name
  change by itself and what made the flag necessary. The cost is a one-time
  naming step for existing profiles.
- **Compute the handle instead of letting the user set it.** Two editable names
  can drift apart (`Vacation Fund` answering to `joint-checking`) and need rules
  for which one wins. Former names give the stability that a separately stored
  handle would have.
- **"Needs a name" is a review, not a property of the account.** It is a
  question MoneyBin asked, with an answer and a date, like a pending link.
  Nothing else reads it.
- **A name is not a stored reference.** Rules and filters save the
  `account_id` they resolved to, so a rename cannot change what they apply to.

## CLI Interface

```
moneybin accounts list                                   # name, handle, institution, type, ending
moneybin accounts get joint-checking
moneybin accounts set joint-checking --account-name "Household Checking"
moneybin accounts get joint-checking                     # still works, shows Household Checking
moneybin transactions list --account "Household Checking"
```

## MCP Interface

- Parameter renames as listed in Requirement 13. No new tool.
- Account payloads add `handle`.
- `reviews` gains the `account_names` kind. A decision goes through
  `accounts_set`: a new `account_name` renames the account, and sending the
  current one keeps it. Both close the review.

## Testing Strategy

- **Handle function:** case, spacing, punctuation, apostrophes, full-width and
  non-Latin input; the same result for a name and for its own handle.
- **First name:** each rung of Requirement 2; a label with an embedded, masked or
  non-ASCII account number, with or without separators, keeps no four digits
  together; collisions take a number
  and stay within 80 characters.
- **Stability:** a re-import, a sync with a renamed label and a reissued card
  all leave the name alone.
- **Rename:** the former name resolves, cannot be taken by another account, and
  can be restored; undo restores the previous name.
- **Validation:** each refusal in Requirement 7, for a user-typed name.
- **Resolver:** the same reference gives the same account on every CLI command
  and MCP tool that takes one; archived accounts resolve; a miss lists handles.
- **Reviews:** which creation paths open one; keep, rename and merge close it; an
  account with a pending link proposal is held back.
- **Matching:** a source label matches another source's label and a user's name;
  a source without a label proposes nothing by name.
- **Merge and undo:** both names resolve after a merge; undo restores each
  account's names, including when the survivor took the absorbed name.
- **Upgrade:** a profile with overrides, colliding overrides and unnamed accounts
  ends with every account named; a second refresh writes nothing; undo of
  pre-migration settings events follows the rule above.
- **Contracts:** a guard fails when a CLI option or MCP parameter that selects an
  existing account is not named `account`.

## Synthetic Data Requirements

A persona with two unlabeled checking accounts at one institution, two synced
accounts sharing one provider label, a card reissued mid-history, and a
spreadsheet whose Account column embeds an account number.

## Dependencies

No new packages. Builds on `account-management.md` and
`account-identity-resolution.md`, both implemented.

## Out of Scope

- Names and handles for merchants, securities and connections.
- Sending a name back to a provider.
- A history of past last-four values.
