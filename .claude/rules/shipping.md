---
description: "Post-implementation checklist: CHANGELOG, roadmap, features, README updates, pre-push /code-review pass"
paths: ["CHANGELOG.md", "changelog.d/**", "README.md", "docs/roadmap.md", "docs/features.md", "docs/specs/INDEX.md"]
---

# Shipping & Public Documentation

## When a Feature Ships

An `implemented` spec stays where it is, and its type decides whether it is still edited: Feature and Umbrella specs freeze, Architecture and Framework specs stay current ([`INDEX.md`](../../docs/specs/INDEX.md) → "After a spec ships"). Record a frozen feature's new behavior in the guides and the changelog, not in its spec. `docs/specs/archived/` is only for specs that were superseded or abandoned — shipping is not a reason to archive one, and moving it there hides the design record for a feature that now exists.

After marking a spec as `implemented` (in both the spec file and `INDEX.md`), update public-facing documentation in this order:

### 1. Changelog fragment (user-visible changes)

If the change is user-visible, add a unique fragment as described in
[`changelog.d/README.md`](../../changelog.d/README.md). Feature PRs leave
`CHANGELOG.md` to release preparation. Choose the appropriate category:

- **Added** — new features, new commands, new tools, new import formats
- **Changed** — behavior changes users will notice (default flag changes, schema changes, breaking changes)
- **Deprecated** — features marked for future removal
- **Removed** — features removed in this version
- **Fixed** — bug fixes (only those that affect user behavior)
- **Security** — security-relevant fixes

Cite PR numbers when known. Keep entries to one or two sentences each.

**What does NOT need a CHANGELOG entry:**

- Internal refactors with no behavior change (`/simplify` cleanup passes)
- CI tweaks
- Code-style changes (formatting, lint rules)
- Test-only PRs (unless they unblock something)
- ADR additions (the ADR itself is the durable artifact)
- Private knowledge or internal coordination changes

When in doubt: if a user reading the changelog would benefit from knowing about
it, add a fragment. For internal-only work, explain the exemption in the PR
description and apply `skip-changelog` for review. The one exemption that needs
no per-PR reason is the standing one for Dependabot's dependency updates,
recorded in `changelog.d/README.md`.

### 2. docs/roadmap.md (milestone status)

Move the feature row from `📐 designed` (or `🗓️ planned`) to `✅ shipped` in the milestone table. If the milestone itself just closed (e.g., M2A or M3B), update the milestone status. The roadmap is the canonical source of milestone state.

### 3. docs/features.md (capability snapshot)

If the feature adds a user-facing capability (CLI command, MCP tool, import format, etc.), add or update the relevant entry in `docs/features.md`. Link to the per-feature guide if one exists.

### 4. README.md (status callout only)

The README is a storefront — it points to `docs/roadmap.md` rather than carrying the milestone matrix itself. Only update the README if:

- The status callout near the top needs to reflect a milestone closing (e.g., M2A → in flight → shipped).
- The Why-MoneyBin bullets need a small adjustment because a previously-promised feature now exists.

**Do not** re-add an in-README roadmap matrix. **Do not** re-add a detailed "What Works Today" feature table. Those live in `docs/`.

Read the README before editing it, and check its length after: 200 lines is the ceiling. Growth past that means content that belongs in `docs/` is accumulating in the shopfront window.

See `docs/specs/user-facing-doc-polish.md` for the README structure rationale.

### 5. Per-feature guides

For shipped features that warrant a user-facing how-to, add a guide in `docs/guides/`:

- **New import format**: extend the existing data-import guide; show a CLI example.
- **New CLI command group**: representative commands in the CLI reference or a dedicated guide.
- **New MCP domain**: add to the MCP server guide with a one-line description.
- **Infrastructure** (encryption, migrations): a sentence or two in the relevant existing guide.

The goal is that someone reading the docs gets an accurate picture of what MoneyBin can do *today*, without digging through specs.

### 6. Milestone address registration

`docs/roadmap.md` is the sole canonical list of milestone addresses. Do not
maintain a second address list in private plans, working notes, or Linear.
Private knowledge may explain a roadmap decision, and Linear issues may link to
the public roadmap row, but neither duplicates the roadmap.

Before assigning an address, search `docs/roadmap.md` for the work and the
candidate address. Reuse the existing address when the work already has one;
if the candidate is absent, also search the file's Git history for that exact
address. A historical assignment is retired even when its row was later moved
or removed. Otherwise append the next genuinely free letter or work-item
number. Do not re-mint a retired address. If complete history is unavailable,
leave the draft unaddressed in session scratch and hand the candidate address to
the user or a fully fetched checkout for verification; never infer that it is
free.

## When a New Spec Is Written

- Give the spec an **address** — the next free increment letter under its milestone (e.g. `M2F`), per `.claude/references/design-principles-depth.md` → "Milestone addressing." Don't invent a new numbering scheme.
- Add a 📐 entry in the matching milestone row of `docs/roadmap.md`.
- Add the spec to `docs/specs/INDEX.md` with status `draft` or `ready`.
- Confirm the new address has one canonical registration in `docs/roadmap.md`.

## When a Feature Is Planned (No Spec Yet)

- Attach it to a milestone/increment per the address scheme (`.claude/references/design-principles-depth.md` → "Milestone addressing") — append the next free increment letter; don't fork a parallel sequence.
- Add a 🗓️ entry under that milestone in `docs/roadmap.md` (or the Post-launch section if genuinely beyond M3).
- No `INDEX.md` entry until a spec exists.
- Confirm the new address has one canonical registration in `docs/roadmap.md`.

## When a Milestone Closes

When all sub-milestones in a tier close (e.g., M2A + M2B + M2C + M2D + M2E all ship → M2 closes; M3A through M3E all close → launch):

1. If preparing a versioned release, assemble fragments using
   [`changelog.d/README.md`](../../changelog.d/README.md), including its
   first-release legacy reconciliation. Milestone-only updates leave fragments
   for release preparation.
2. Update `docs/roadmap.md` milestone status row.
3. Update README status callout.
4. Tag the commit (`git tag M2A` or similar) for cross-reference.

## Test Layer Check

Before marking a spec as `implemented`, verify the feature has tests at every applicable layer (see testing.md "Test Coverage by Layer"). Unit tests alone are not sufficient for features that add CLI commands or cross subsystem boundaries.

## Deferral Check

Before marking a spec as `implemented`, evaluate every item its "Out of scope" / "Deferred" / "resolve in M__" text hands to a future milestone. File items that pass the public-issue admission gate in `documentation.md`. For an item that does not pass, record the failed admission criteria and report the non-admission to the user; that explicit disposition completes this check without inventing a tracker entry. Trackers hold admitted work; specs hold design, and nothing crosses that boundary without a visible disposition — a spec marked `implemented` reads as closed, and no planning sweep re-reads spec bodies.

Two traps when checking whether a handoff is already tracked:

- **Grep the work, not the address.** Search the function, table, column, or a distinctive phrase. The milestone address itself is usually mentioned somewhere already, so grepping it returns a hit and the check passes while the item stays unfiled.
- **Re-read conditional deferrals.** Text like "for v1 this doesn't matter", "when X ships", or "if any merchant exceeds N" states a condition that expires silently. The spec keeps reading as though it still holds.

## Pre-Push Review Pass

After implementation is complete and documentation is updated, run `/code-review medium --fix` **before the final commit and push**. At `medium` effort this surfaces high-confidence findings — correctness bugs and broken CLAUDE.md rules — and applies the fixes. The goal is to catch missing validations and other defects that accumulate during implementation before they land on `main`.

Keep this pass at `medium`: it stays in the high-confidence band, so auto-applying its fixes unattended is safe. Broader, lower-confidence review (`high`/`max`, or `/code-review ultra` for a deep cloud sweep) belongs **post-push**, where findings are triaged rather than blindly applied.

## Principle

The user-facing surface — README, CHANGELOG, roadmap, features — must stay **honest** (never claim shipped status for designed-only features) and **current** (a shipped feature with no doc trail is invisible to users). The README defers to `docs/` for detail; `docs/` defers to per-feature guides for depth. Each layer's job is to point downstream, not to carry every detail.
