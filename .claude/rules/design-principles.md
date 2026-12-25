---
description: "Durable path selection: one-way doors, public contracts, coherence, UTC instants and business dates"
---

# Design Principles: Durable Path Selection

Companion to AGENTS.md's "Guiding Principle." Defines what "durable" means
concretely and when the protocol applies. Depth — evolving a locked contract,
milestone addressing, what it does NOT mean, the worked example, and the ADR bar:
[`.claude/references/design-principles-depth.md`](../references/design-principles-depth.md).

## The primary lens: reversibility

AGENTS.md establishes the one-way / two-way door classifier. This file
fills in: which surfaces are which, and what "durable" means for one-way
doors. When in doubt, treat as one-way and invoke the protocol.

### The protocol (one-way doors)

Surface both paths, name each cost concretely, recommend the durable path
and state what it costs; wait for explicit override before taking the fast
path. With no user (subagent / autonomous), default to durable and document
the choice.

## Public contracts vs internal abstractions

The two categories require different defaults.

### Public contracts (one-way doors) — the trigger list

Observable from outside the repo. Breaking them breaks users or
downstream agents.

- Schemas in `core` and `app` — column names, types, semantics
- MCP tool names, parameter shapes, response envelopes
- CLI command names, subcommand structure, output formats
- On-disk formats — database files, exports, config files
- Encryption parameters and key-derivation choices
- Critical-path dependency choices that leak into public types

**Pre-launch posture (current):** iterate aggressively to find
the right shape. This is the cheapest moment to fix mistakes. Don't
prematurely freeze a surface before you know it's right.

**Post-launch posture:** lock hard. Treat changes as breaking. Require
an explicit migration or deprecation path; record the rationale in an
ADR if it meets the bar in
[`.claude/references/design-principles-depth.md`](../references/design-principles-depth.md).

**Launch trigger.** Lock at Early Access. Public Beta testers accept
breaking changes, so a Beta tag does not lock a contract, even one a
non-author has adopted. Release definitions: `CONTEXT.md` → Releases.

### Internal abstractions (two-way doors)

Only the team sees them. Refactoring is a mechanical change verified by
types and tests.

- Module boundaries, factory functions, helper classes
- Internal naming, file layout, import structure
- Implementation choices behind a stable public contract

Apply Simplicity First. Don't invoke the protocol. Refactor freely when
the right shape becomes obvious.

## What "durable" means for one-way doors

- **Public contracts outlive the code.** Pay the rename cost now, not
  later.
- **Security and privacy are non-negotiable.** Finance + AI = zero trust
  budget. Never trade a security property for a week of schedule.
- **Boring dependencies, fewer of them.** Each dep on the critical path
  is a multi-year bet. Preference order: stdlib → DuckDB / SQLMesh /
  Pydantic ecosystem → well-known PyPA-blessed libraries. Avoid pre-1.0,
  single-maintainer, or rapidly-churning packages on the critical path.
- **Abstractions remove ambiguity; they don't add flexibility.**
  `TableRef`, `SecretStore`, `Database`, `ResponseEnvelope` make wrong
  code hard to write — that compounds. Plugin systems and config-driven
  toggles add surface without removing ambiguity — they rot.

## Magic stays visible

Automation that acts without showing its work erodes the trust the
durable path is built on. **Every increment of "magic" — detection,
auto-matching, silent defaulting, agent self-accept — must be matched by
a visible, dismissible confirm**, targeted at the moment the inference
could be wrong. The bar is **better-targeted confirmation, not less of it
than the competition**: tools that bind explicitly (you pick the account,
you write the rule) never surprise the user, so a detection-first tool
earns that trust only by surfacing a confirm exactly where its inference
is uncertain — and staying silent only where it is genuinely certain.

Two rules fall out:

- **Calibrate visibility to certainty.** Silent action is allowed only on
  a strong, near-certain signal (exact id, remembered binding). A weak or
  ambiguous inference always surfaces — and is never eligible for agent
  self-accept, regardless of confidence score.
- **Weigh the cost of a wrong silent action.** The harder a wrong
  inference is to notice and undo (a silent account *merge*, a silent
  destructive write), the higher the bar for acting without a confirm.
  Cheap, self-evident mistakes (a column guess visible in the result) can
  lean more automatic.

A confirm/review surface is therefore part of a feature's durable design,
not a nicety bolted on later. Operational home for the confirm pattern
itself (the `_confirm` verb, propose→review→confirm): `surface-design.md`.
Origin: the account-identity work (`account-identity-resolution.md`),
where a column-mapping confirm that *existed* went unseen because the
agent path self-accepted it silently.

## Privacy: guard what leaves the machine

MoneyBin runs for one person on their own machine, so showing them their own
data is not a leak. Privacy work protects data that leaves: to the AI host and
its model provider, into logs and bug reports, or into public text. At the AI
boundary the guarantee is narrow and absolute: Critical identifiers (account
and routing numbers, and fields that can carry one) never reach the AI host in
the clear. Free text, headers, names, messages and local CLI output are not
masked for a number someone might have typed into them.

Before adding a mask, name the egress it blocks and what it costs the normal
case. A mask that guards an edge case and makes every ordinary use worse is a
cost with no privacy return. Canonical statement and decision test:
[`privacy-and-ai-trust.md` → "What MoneyBin guarantees when data leaves the
machine"](../../docs/specs/privacy-and-ai-trust.md#what-moneybin-guarantees-when-data-leaves-the-machine).

## Coherence: one way to do each thing

Coherence makes the foundation feel consistent from outside: every part
of the codebase looks designed by the same hand. Applies to every
change, not just one-way doors.

**Operational test: when you add new X, does it look like existing X?**

- A new MCP tool uses the same response envelope, sensitivity tier, and
  error shape as every other tool.
- A new CLI command follows the existing taxonomy and argument
  conventions before introducing new ones.
- A new schema table uses the same naming, sign conventions, and dedup
  pattern as existing tables.
- A new module lands in an existing layer (`extractors/`, `services/`,
  `mcp/`) instead of inventing a new location.

If the existing pattern is wrong, **fix it everywhere** — don't
introduce a second pattern beside it. Two patterns for the same job is
the single largest source of codebase rot. When the migration can't
land in one PR, the introducing PR must mark the old pattern with a
grep-able deprecation comment (`# DEPRECATED: pattern-name`) and link
the removal plan or tracking issue gated to a milestone.

This is NOT a license to gold-plate. "Elegant" and "architecturally
pure" are not goals — they are post-hoc descriptions of code that is
coherent and durable.

## Time: UTC instants, business dates

Apply this contract when changing timestamp schemas, ingestion, Python/SQL
clocks, migrations, freshness, audit replay, pagination, exports or reporting:

- **Store instants as `TIMESTAMPTZ`, with UTC database sessions and aware UTC
  Python datetimes.** Normalize explicit offsets on ingestion; emit UTC with
  `YYYY-MM-DDTHH:MM:SS.ffffffZ` on machine-facing surfaces. Preserve original
  source evidence. A naive value needs a documented source timezone/default
  before conversion; labeling an unknown wall time UTC invents an instant.
- **Keep business dates as `DATE`.** Posting, statement and valuation dates
  retain their source meaning. A provider's midnight placeholder does not
  establish time-of-day precision; do not shift it into another business day
  through display-timezone conversion.
- **Convert at reporting and presentation boundaries.** Resolve local calendar
  periods and grouping in the selected reporting timezone before aggregation;
  translate interval boundaries to UTC for filtering. The host timezone must
  not change stored values, freshness comparisons or pagination order.
- **Migrate the entire maintained timestamp contract as a pre-v1 breaking
  change.** Update existing columns, writers, transformations and consumers
  together, including audit replay, cursors and snapshots. Expect fresh profiles
  after the V082 SQL baseline; any required conversion belongs in separately
  prepared one-time offline maintenance, with explicit data-operation approval.
  Resolve historical timezone provenance explicitly; breaking-change
  permission does not justify guessing missing offsets or losing evidence.

The implementation and retained-history boundary are specified in
[`warehouse-utc.md`](../../docs/specs/warehouse-utc.md). Retained profiles require
fresh profiles or separately arranged offline maintenance with accepted
historical provenance; no permanent converter ships. Verify temporal changes
across UTC and non-UTC zones, DST boundaries, date-only inputs and strict
provenance-aware replay.

## Durable data semantics

For ingestion or warehouse changes, read the relevant source spec and
[database](database.md), [identity](identifiers.md), and [report](reports.md)
rules. Warehouse contracts define
[grain and aggregation](../../docs/specs/architecture-shared-primitives.md#grain-keys-joins-and-aggregation)
and [clock selection](../../docs/specs/core-updated-at-convention.md#distinct-clocks).

## Depth

Evolving a locked public contract, milestone addressing (`M{phase}{letter}.{n}`), what it does NOT mean, the worked example, and the ADR bar:
[`.claude/references/design-principles-depth.md`](../references/design-principles-depth.md).
