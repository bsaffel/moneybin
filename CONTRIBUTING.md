<!-- Last reviewed: 2026-12-26 -->
# Contributing to MoneyBin

This page takes you from a clone to a landed change without a reading detour.
It covers setup, an eight-step workflow, and the rules a pull request has to meet.
Thanks for helping out. For project conventions and the bigger picture, see [`AGENTS.md`](AGENTS.md).

MoneyBin is pre-v1. Three public surfaces may rename or break between merges:

- CLI commands
- MCP tools (Model Context Protocol, the protocol your AI assistant speaks to
  local tools)
- the DuckDB schema

The `CHANGELOG.md` records every rename. If you're touching one of those
surfaces, expect a review turnaround on the order of days, not hours.

## Quick start

Requires Python 3.12+ and [`uv`](https://docs.astral.sh/uv/).
If you don't have write access to the repository, fork it on GitHub first and
clone your fork instead. `origin` is then a remote you can push to.

```bash
git clone https://github.com/bsaffel/moneybin.git
cd moneybin
make setup        # venv + lockfile sync + pre-commit hooks
make check test   # format, lint, type-check, unit tests
```

If `make test` is green, your environment is good.

**No external accounts required for the dev loop.** `make test` runs without
Plaid credentials, without an unlocked profile keychain, and without network
access. It uses synthetic fixtures and a per-worker `MONEYBIN_HOME` tempdir
(see `tests/conftest.py`).

`make test-all` adds the integration, e2e, and scenario tiers. They spin up
real DuckDB + SQLMesh against synthetic data but still need no external
services.

## Try main on a Mac

One command installs the newest commit on `main` as the ordinary `moneybin`
command, outside any checkout. Run it again to update. It includes the programs
that remote access needs.

1. Install the tools it uses, on an Apple silicon Mac:

   ```bash
   brew install git uv go
   ```

2. Back up each profile you want to keep, if you already have MoneyBin data. A
   newer build can migrate a database, and older versions can't open it
   afterwards:

   ```bash
   moneybin --profile <name> db backup
   ```

3. Install or update:

   ```bash
   curl -fsSL https://raw.githubusercontent.com/bsaffel/moneybin/main/scripts/install_main.sh | bash
   ```

4. Restart your AI apps. `moneybin --version` shows the commit you have.

The first install takes a few minutes, because it compiles Tailscale and Caddy.

- **Claude Desktop bundle:** end the command with `bash -s -- --bundle` to also
  write the `.mcpb` file to `~/Downloads`.
- **An open pull request:** end it with `bash -s -- pull/<number>/head`.
- **Data location:** the installed command keeps data in `~/.moneybin`. Inside a
  MoneyBin checkout it uses that checkout's `.moneybin` instead, so run it from
  another folder.
- **Remove it:** run `uv tool uninstall moneybin-finance`. Your data stays.

## Project shape

MoneyBin is a Python + DuckDB + SQLMesh + Typer + MCP application. Code lives
under `src/moneybin/`; SQL transformations under `src/moneybin/sqlmesh/`; tests under
`tests/`. Read these as you need them:

- [`AGENTS.md`](AGENTS.md) — critical rules, key abstractions, code standards.
- [`CONTEXT.md`](CONTEXT.md) — the glossary: the canonical word for each concept.
- [`docs/architecture.md`](docs/architecture.md) — system shape and data layers.
- [`docs/specs/INDEX.md`](docs/specs/INDEX.md) — every feature spec and its status.
- [`.claude/rules/`](.claude/rules/) — 16 per-domain rule files: security,
  database, MCP, services, CLI, testing, data-extraction, identifiers, documentation,
  reports, shipping, surface-design, column-ordering, design-principles,
  branching, agent-experience.

## Workflow

Every change follows the same eight steps: branch, spec if needed, write, test,
gate, docs, pull request, review.

### 1. Branch

Use the prefix that matches your change. See [`.claude/rules/branching.md`](.claude/rules/branching.md)
for the full table; the prefix becomes the PR label.

```
feat/   fix/   docs/   refactor/   chore/
deps/   ci/    security/  test/   perf/
```

Example: `feat/plaid-incremental-sync`.

### 2. Decide whether you need a spec

If your change **adds or renames a CLI command, MCP tool, or schema column**,
write a one-page spec first:

1. Write it under `docs/specs/<name>.md`. Existing specs in `docs/specs/` are
   the format reference; one page is enough for most cases.
2. Register it in [`docs/specs/INDEX.md`](docs/specs/INDEX.md) as `draft`.
3. Link it from the PR description.

Bug fixes, internal refactors, doc updates, and test additions don't need a
spec. Open the PR directly.

### 3. Write the change

Find the rule file for the domain you're touching and follow it:

| Touching... | Read |
|---|---|
| MCP tools or resources | [`.claude/rules/mcp.md`](.claude/rules/mcp.md) |
| Typer commands | [`.claude/rules/cli.md`](.claude/rules/cli.md) |
| DuckDB / SQL / schemas | [`.claude/rules/database.md`](.claude/rules/database.md) |
| Loaders, extractors, sync | [`.claude/rules/data-extraction.md`](.claude/rules/data-extraction.md) |
| IDs, hashes, slugs | [`.claude/rules/identifiers.md`](.claude/rules/identifiers.md) |
| Anything that touches user data | [`.claude/rules/security.md`](.claude/rules/security.md) |
| Tests | [`.claude/rules/testing.md`](.claude/rules/testing.md) |
| Service layer | [`.claude/rules/services.md`](.claude/rules/services.md) |
| Reports | [`.claude/rules/reports.md`](.claude/rules/reports.md) |
| Public docs | [`.claude/rules/documentation.md`](.claude/rules/documentation.md) and [`.claude/rules/doc-readability.md`](.claude/rules/doc-readability.md) |

#### Adding a new MCP tool

The shape is the same for every tool — pick an existing one in the same
domain and match it.

1. **Pick a domain file.** `src/moneybin/mcp/tools/<domain>.py`. Read an
   existing tool in that file to match the shape; create a new file only if
   no domain fits.
2. **Build the service first.** Put the business logic in
   `src/moneybin/services/` returning a typed dataclass. The tool is a thin
   wrapper around the service. See
   [`.claude/rules/services.md`](.claude/rules/services.md).
3. **Decorate the tool.** Start with
   `@mcp_tool(domain="<domain>", read_only=<bool>)`. The full contract is in
   [`.claude/rules/mcp.md`](.claude/rules/mcp.md).
    - **Sensitivity.** This is the privacy tier of the data the tool returns:
      `low`, `medium`, `high`, or `critical`. The
      [tier table](.claude/rules/mcp.md#sensitivity-tiers) defines each one.
    - **Static or dynamic.** Static sensitivity is derived from the typed
      response payload. Use `dynamic_classification=True` with
      `maximum_sensitivity=<tier>` only when the returned projection (the
      fields in the response) varies by request.
    - **Admission.** A new registered name also needs admission against the
      bounded registry, its governing spec, and the frozen surface snapshot.
      The registry is `STANDARD_TOOL_NAMES` in `src/moneybin/mcp/surface.py`.
    - **Admission record.** The governing spec is
      [`mcp-tool-surface-scaling.md`](docs/specs/mcp-tool-surface-scaling.md).
      Your PR answers every question of the record under
      [Surface change discipline](.claude/rules/mcp.md#surface-change-discipline).
4. **Return a `ResponseEnvelope`.** Use the helpers in
   `src/moneybin/protocol/envelope.py`. Never return a bare dict.
5. **Add a CLI peer.** Every MCP tool needs a CLI command that produces the
   same data with `--output json`. See `src/moneybin/cli/commands/` and
   [`.claude/rules/cli.md`](.claude/rules/cli.md).
6. **Tests:** unit test on the service; integration test on the MCP tool;
   E2E test on the CLI peer including a `--output json` parity check. See
   the "Mock Boundaries" and "Test Coverage by Layer" sections of
   [`.claude/rules/testing.md`](.claude/rules/testing.md).
7. **Hand-test against your IDE.** Run `moneybin mcp serve` and connect from
   Claude Desktop / Cursor via `moneybin mcp install --client <name>`.
    - **From a source checkout,** type `uv run moneybin` in place of `moneybin`.
    - **Once installed,** the client launches its own server.
      [Configure MCP clients](docs/guides/mcp-clients.md) lists the `--client`
      values.
    - **To test without real finances,** add `--profile <name>` with a profile of
      [synthetic data](docs/guides/synthetic-data.md).

#### Adding a new CLI command

Match the group you add to: its naming, its flags and exit codes, and its test
layers.

1. **Pick a command group.** `src/moneybin/cli/commands/<group>/`. Match the
   naming convention in [`.claude/rules/cli.md`](.claude/rules/cli.md) —
   subgroup commands are `<group>_<verb>`.
2. **Use the standard flags and exit codes.** Use `--output [text|json]` for
   any command that returns data. The JSON envelope contract is the same one
   MCP tools use.
3. **Tests:** unit test argument parsing and exit codes; E2E subprocess test
   in the appropriate tier file (see [`.claude/rules/testing.md`](.claude/rules/testing.md)
   "E2E Test Coverage Requirement"). Every CLI command needs an E2E test
   unless it's interactive-only (`db shell`, `db ui`).

### 4. Test

Run the test files that cover your change, using the single-file command below.
Leave the broad targets to CI, which runs every tier on each push to a pull
request. [`.claude/rules/testing.md`](.claude/rules/testing.md) says which test
layers a change needs, under "Test Coverage by Layer".

```bash
make test                                       # unit tier
uv run pytest tests/path/to/test_file.py -v    # single file
make test-all                                   # unit + integration + e2e
make test-scenarios                             # whole-pipeline scenarios
```

**Scenario tests.** Scenario expectations must be derived from the fixture, persona config, or
hand-authored ground truth — never observe-and-paste from program output.
The full rule is in [`.claude/rules/testing.md`](.claude/rules/testing.md).

### 5. Pre-commit gate

Size the gate to what the change can reach. The full rule is under
"Pre-commit gate" in [`AGENTS.md`](AGENTS.md).

A `.py` diff runs:

```bash
make check
uv run pytest <tests for the changed code and what imports it>
```

That covers Ruff format, Ruff lint, Pyright, and the tests closest to the
change. To find those tests, search `tests/` for the changed module's import
path or the model name.

Other diffs run their own gate:

- **A `.sql` diff** runs `make format-sql` and the tests that read the changed
  model.
- **Any other diff** runs its layer's gate instead. Docs and agent instructions
  take `uv run pytest tests/test_documentation_policy.py`.

On top of its gate, a diff that changes a CLI command, an MCP tool description,
or a setting also runs `make generate-docs`. Commit the rewritten pages under
`docs/reference/`. That same policy test fails while they are stale.

CI runs every tier (unit, integration, e2e, and scenarios) on each push to a
pull request. Open the PR and let it run them rather than running the broad
`make test-*` targets locally. The AI review runs alongside CI, except on pull
requests from forks.

Open a draft only for work that is visibly incomplete, since a draft skips the
AI review until you mark it ready.

### 6. Update the docs and changelog

If the change is user-visible, update the docs surface in the same pull request,
per [`.claude/rules/shipping.md`](.claude/rules/shipping.md):

- Add a unique [changelog fragment](changelog.d/README.md). New MCP tools and
  CLI commands use `added`; renames and behavior changes use `changed`.
  `CHANGELOG.md` is assembled during release preparation.
- Move the spec to `implemented` in both the spec file and
  [`docs/specs/INDEX.md`](docs/specs/INDEX.md).
- Update [`docs/roadmap.md`](docs/roadmap.md) and
  [`docs/features.md`](docs/features.md) if the capability surface changed.
- Add or update a guide under `docs/guides/` for new user-facing features.

Internal refactors, CI tweaks, and code-style changes may use the documented
`skip-changelog` exemption with a reason in the PR description.

### 7. Commit and PR

Imperative-mood subject under 72 chars; body explains *why*, not which files
changed. No `Co-Authored-By: Claude` or similar AI-attribution trailers —
see [`.claude/rules/branching.md`](.claude/rules/branching.md).

```bash
git add <specific files>     # prefer over `git add -A`
git commit
git push -u origin <branch>
gh pr create                 # CI runs every tier
```

CI must pass before merge. Every pull request is squash merged, so it lands on
`main` as one commit. Force-pushes during review are fine for fixups.

### 8. Respond to the AI review

Address 🔴 MUST FIX findings before merge, and use the tier to decide the rest.
After you open a PR from a branch in this repository, the `AI Code Review`
workflow posts inline comments and a summary. It doesn't run by itself on pull
requests from forks, because GitHub doesn't give them the key it needs. A maintainer reviews
those instead. Every finding starts with one of three tier markers. The tier
signals what gates merge vs what's worth doing vs what's polish:

| Tier | Covers | What to do |
|---|---|---|
| 🔴 **MUST FIX** | Correctness bugs, security findings, breaking changes, missing tests for new code paths, violations of explicit project rules | Address before merge |
| 🟡 **CONSIDER** | Substantive quality within [the review limits](REVIEW.md): a design problem or a realistic, unconfirmed bug | Your call per finding |
| 🔵 **NIT** | Small consistency issues: docstring formatting, naming drift, minor style | Worth fixing on early iterations to keep the codebase coherent |

- **Deferring a MUST FIX.** If you genuinely need to defer one, file a followup
  and call out the override in the PR description.
- **Resolving a CONSIDER.** Fix it in this PR when bounded. When fixing would
  meaningfully expand scope, defer it as a follow-up noted in the PR. Either
  resolution closes the PR cleanly.
- **Late nits.** On later iterations, after main feedback is addressed, the
  `fix-review` skill auto-defers nits to followups. The loop then doesn't churn
  rewording docstrings after the substance is done.

Re-running the reviewer (`@claude` in a PR comment) re-evaluates against
the current code and auto-resolves threads whose issues are now fixed.

To skip the automated review on a specific push, put `[skip-review]` (or
`[skip review]`) in that commit's message. An example is the final nit-fix
commit on an already-approved PR you're about to merge. Only that push is
skipped. Later pushes are reviewed normally, and `@claude` always re-summons a
review on demand.

## Specs and roadmap

Feature work is tracked in [`docs/specs/`](docs/specs/) with statuses
`draft` → `ready` → `in-progress` → `implemented`.
[`docs/specs/INDEX.md`](docs/specs/INDEX.md) is the single source of truth —
check it before writing a new spec. Once a feature ships, its spec is a frozen
record; Architecture and Framework specs stay current. Milestone status lives in
[`docs/roadmap.md`](docs/roadmap.md).

## Licensing, commits, and dependency updates

These conventions cover contribution terms, history, and automated updates:

- **Licensing.** MoneyBin is AGPL-3.0; your contributions are licensed under
  AGPL-3.0 by submission. No CLA, no DCO. See [`LICENSE`](LICENSE) and
  [`docs/licensing.md`](docs/licensing.md).
- **Pull requests are squash merged.** Each one becomes a single commit on
  `main`, so keep it to one change.
- **Dependabot.** Grouped PRs weekly; a human reviews and merges. Its
  dependency updates carry a standing changelog exemption, recognized from the
  PR's diff, and release preparation records them once per release. See
  [`changelog.d/README.md`](changelog.d/README.md).

## What we don't accept in a pull request

Keep unread AI output, bypassed hooks, and secrets out of your change:

- **No pre-merge AI-generated test bodies you haven't read.** AI assistance is
  fine; landing code or tests you don't understand is not.
- **No skipping hooks.** If a hook fails, fix the cause; don't pass
  `--no-verify`.
- **No secrets in commits.** Never stage `.env`, credentials, or local DBs.

## Getting help

Open an issue if you're stuck on setup or scope. For background, read:

- [`README.md`](README.md) — what MoneyBin is and what it does today.
- [`AGENTS.md`](AGENTS.md) — project conventions, key abstractions, full rule
  index.
- [`.claude/rules/`](.claude/rules/) — per-domain detail when a rule file is
  referenced above.
