# Review limits

What counts as a finding in MoneyBin. Every AI reviewer follows this file: the
GitHub reviewer, Codex, `/code-review`, and `/security-review`. Severity markers
and approval rules for the GitHub reviewer live in
`.github/ai-review-protocol.md`.

## Raise a finding only when it is real

- Name a realistic way a user hits it: what they do, and what goes wrong. If you
  can't, drop the finding. Do not defer it, file it, or mention it "just in case".
- A broken rule from `AGENTS.md` or `.claude/rules/` counts without that. Cite
  the rule.
- Report at most three minor notes per review. Pick the most useful, and do not
  count or list the rest.

## Keep the fix inside the pull request

- A fix stays inside the pull request's goal. Suggest the smallest change that
  removes the problem.
- Code that handles a case with no evidence is itself a finding: ask for its
  removal, citing `AGENTS.md` → "Evidence Before Code".
- Extra hardening needs the maintainer's own approval. Do not ask for it in a
  review, and do not add it while answering one.

## The limits of this project

Treat these as facts, not assumptions to hedge against:

- **One user, one computer, one process per profile** (ADR-010). No concurrent
  writers, no second process racing for a file, no tenants to keep apart.
- **An embedded DuckDB file** holding thousands to tens of thousands of rows.
  No networked database or file system.
- **Before launch.** Public contracts (`core` and `app` schemas, MCP tool names,
  CLI commands) still change, so consistency across them matters, but no outside
  user breaks yet.

So never raise, at any severity:

- Races, locking, or atomicity gaps that need two processes or threads
  contending for one resource.
- Multi-user threats, or an attacker with access to the user's own files. That
  person owns the data. Security findings name data leaving the machine (to the
  AI host, logs, or public text) or untrusted input doing harm.
- Paging, indexing, or query cost at row counts personal finance never reaches.
- Breakage after some future refactor that nobody has planned.
- Checks for input that no current caller can produce. The one exception is a
  failure that would silently corrupt data: raise it, and say that no caller
  reaches it today. That exception does not cover file layouts or provider data.
- A file layout, notation, or provider response nobody has seen, even if it would
  import wrong data. Raise it only with the evidence `AGENTS.md` → "Evidence
  Before Code" asks for.

**Remote access is the exception.** It is optional and off by default, but once
on, strangers on the network can send it requests. Review its sign-in,
permissions, and concurrent requests as an exposed service
(`docs/specs/authenticated-remote-mcp.md`).

If you believe one of these does apply, show the evidence that the path is
reachable.
