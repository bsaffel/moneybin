# Roadmap: AI Client Compatibility & Distribution

## Status

draft

## Address

M3B (packaging work items) · M3D (remote MCP + auth) · **M3O (new increment:
first-party directory listings)** · Phase-0 corrections carry no milestone
(routine doc/CLI fixes). M3O and the new M3B/M3D work items are registered in
[`roadmap.md`](../roadmap.md) in this PR (📐 M3O row + M3B/M3D notes), per
`.claude/rules/shipping.md`'s new-spec checklist — not deferred to `ready`
promotion.

## Goal

MoneyBin's MCP server should reach users through the **vendor-blessed install
path of every AI client worth supporting** — as close to one-click as each
client allows. A client is supported when its transport, installation, tool
surface, and security constraints can be tested and documented concretely. This
spec fixes the support matrix (which clients, at which tier, via which
mechanism), corrects stale install guidance, and sequences the build plan onto
the milestone grid.

Findings are grounded in a July 2026 review of vendor primary docs
(code.claude.com, support.claude.com, claude.com/docs/connectors,
developers.openai.com, learn.chatgpt.com, cursor.com, code.visualstudio.com,
docs.windsurf.com, zed.dev, jetbrains.com, geminicli.com,
modelcontextprotocol.io, docs.docker.com), with decision-critical claims
adversarially verified. The ecosystem churns monthly; re-verify gating claims
before executing later phases.

## The landscape in one paragraph

Every serious agentic client speaks MCP as of July 2026, but they bifurcate
hard on transport. **Local stdio** is first-class in the developer/desktop
tools (Claude Code, Claude Desktop, Codex, Cursor, VS Code Copilot, Windsurf,
Gemini CLI, Zed, JetBrains, and the long tail — plus the **ChatGPT desktop
app**, which takes a local stdio server via the shared Codex host). **Remote
streamable-HTTP + OAuth** is the only way into the consumer cloud surfaces
(claude.ai web/mobile, ChatGPT **web/mobile**, remote Cowork sessions) — and SSE
is deprecated
ecosystem-wide (still accepted only in legacy corners). Discovery is
consolidating into first-party channels: `.mcpb` one-click bundles and plugin
marketplaces on the Anthropic side, the Apps SDK directory on the OpenAI side,
GitHub's registry for VS Code, and per-client marketplaces (Cursor deep links,
Windsurf, Cline). The official MCP Registry is a preview-stage metadata
backbone that aggregators consume — publish to it, but don't build on it.

MoneyBin exposes one current 50-tool standard registry with a hard 50-tool
project limit. Reports extend the single catalog runner and consume no tool
slots. Windsurf's separate 100-tool cap applies across all connected servers,
so the remaining capacity belongs to the user's combined MCP configuration.

## Support matrix

**Tier definitions.**
- **T1 — Supported**: install automation (`mcp install` or packaged artifact),
  documented, smoke-tested each release. Breakage is a bug.
- **T2 — Documented**: config snippet in the clients guide, `mcp install
  --print` template where trivial. Not release-gated; community-reported
  breakage triaged best-effort.
- **T3 — Remote-gated**: requires M3D (authenticated remote MCP). Supported
  posture-gated (see Egress posture) once the transport ships.
- **✗ — Intentionally unsupported**: with a named revisit trigger.

| Client | Transports (Jul 2026) | Blessed install path | Tier | Notes |
|---|---|---|---|---|
| Claude Code (CLI + IDE ext) | stdio, HTTP (SSE deprecated) | `claude mcp add`; **plugin via marketplace repo**; `.mcpb` also accepted | **T1** | Plugin bundles server + skills; self-hosted marketplace needs no Anthropic approval |
| Claude Desktop (Chat) | stdio (`.mcpb` blessed; config JSON legacy), remote connectors | **`.mcpb` Desktop Extension** (Settings → Extensions); config file still supported | **T1** | Python via `server.type="uv"`. Extension blocklists + MDM flags exist on managed orgs |
| Cowork (local session) | inherits Desktop local MCP | same as Desktop | T1 (inherited) | **Remote/cloud Cowork sessions cannot reach local MCP by design** — docs: "Local MCP servers don't run in remote sessions" |
| Codex (CLI/IDE; the standalone desktop app merged into the ChatGPT desktop app in July 2026) | **stdio + streamable HTTP** | `codex mcp add` / `~/.codex/config.toml` | **T1** | Set `startup_timeout_sec` > default 10s (uvx cold start 3–15s); per-server tool allow/deny useful for our surface |
| Cursor | stdio, SSE, streamable HTTP | `~/.cursor/mcp.json`; **`cursor://` install deep link** ("Add to Cursor" badge) | **T1** | Deep-link badge in README is near-zero cost |
| VS Code (Copilot agent) | stdio, http | `.vscode/mcp.json`; **`vscode:mcp/install` deep link**; GitHub MCP Registry one-click | **T1** | Org allowlist governance exists (registry-only policies) |
| Gemini CLI | stdio, SSE, streamable HTTP + OAuth | `~/.gemini/settings.json`; `gemini extensions install <repo>` | **T1** | Extension gallery is un-vetted/community by design. **Sunsetting into Antigravity CLI** — Antigravity carries the forward "Google agent surface" T1 slot. **Deliberately kept T1 (founder decision 2026-07-11), not demoted:** the sunset is a transition, not a hard cut — existing installs still run our stdio server; revisit when Antigravity CLI fully supersedes it |
| Antigravity (Google) | stdio, SSE, streamable HTTP | desktop app + `antigravity` CLI MCP config; Python SDK `skills_paths` | **T1** | Google's first-party agent surface — **peer to Codex (OpenAI) / Claude Code (Anthropic)**; its CLI is the Gemini-CLI successor. Surfaces in flux (desktop primary; Nov-2025 IDE on a deprecation track) → target desktop + CLI, re-verify the config path each release |
| Zed | stdio (`context_servers`); remote unconfirmed | `settings.json` or packaged Zed extension | T2 | Extension packaging is a later nicety, not required |
| JetBrains AI Assistant / Junie | stdio, streamable HTTP, SSE | IDE Settings → MCP; Junie `.junie/mcp/mcp.json` | T2 | |
| Cline | stdio | in-app MCP Marketplace (one-click) | T2 | Marketplace submission is free/community — cheap reach when wanted |
| Goose | stdio | `config.yaml` / in-app Add Extension | T2 | |
| Continue.dev | stdio | `config.json` / workspace YAML | T2 | Agent-mode only |
| LibreChat | stdio, sse, streamable-http | `librechat.yaml` / in-app panel | T2 | |
| Warp | stdio, SSE URL | UI add; auto-detects `.warp/.mcp.json` + reads Claude Code/Codex config | T2 | Often works with zero MoneyBin effort via config pickup |
| Open WebUI | streamable-http (native ≥0.6.31); stdio via `mcpo` | admin config | T2 | Localhost streamable-http intersects our `--insecure` gate — document carefully |
| Windsurf | stdio, streamable HTTP, SSE (OAuth on all) | `mcp_config.json`; in-app marketplace | **T2** | Works via stdio. Its 100-active-tool global cap accommodates all 50 MoneyBin tools and leaves 50 tool slots for other servers. Document only; revisit if momentum warrants release-gated support |
| claude.ai web + mobile (custom connectors) | remote MCP (OAuth optional platform-side) | Settings → Connectors (Free capped at 1) | **T3** | M3D. Available on all plans incl. Free |
| ChatGPT desktop app (Codex host) | **stdio + streamable HTTP** | Settings → MCP servers → Add (STDIO); shares `~/.codex/config.toml`; `mcp install --client chatgpt-desktop` writes it | **T1** | Same local host as Codex — configure once, use in ChatGPT desktop + Codex CLI + IDE extension |
| ChatGPT web (Developer Mode) | **remote-only** (HTTPS `/mcp`; SSE+streamable) | Developer Mode → add connector | **T3** | Web doesn't read local Codex config. **Mobile MCP support undocumented** (Jul 2026). Plus/Pro/Business/Enterprise/Edu; Free excluded. Write-tiering ambiguous — re-verify at M3D |
| Cowork remote sessions | remote MCP via connectors | claude.ai connectors | **T3** | Same M3D unlock |
| Claude Connectors Directory / ChatGPT Apps SDK (→ "Plugins") | hosted remote + review | vendor submission portals | **T3 (M3O)** | Both require org accounts + human review; see M3O |
| Gemini Code Assist | MCP in Private Preview | account-team request | **✗** | Revisit: GA announcement |
| Consumer Gemini app | no custom MCP (3 built-in Spark connectors) | — | **✗** | Revisit: Google opens Spark/MCP to third parties |
| Raycast | community extension-mediated | community `mcp-config.json` | **✗** | Revisit: first-party built-in MCP client ships |
| GitHub Copilot cloud coding agent | no OAuth remote MCP | — | **✗** | Revisit: OAuth support lands |
| SSE / WebSocket transports | deprecated / no-OAuth niche | — | **✗** | We ship `--transport sse` today: deprecate the flag at M3D, remove per the CLI deprecation policy |

## Tiering rationale (support review, 2026-07-11)

Nearly every serious client speaks **local stdio MCP**, so the marginal cost of
*coverage* is near zero — one MoneyBin server + a documented config snippet
reaches most of the field. The real cost is the **per-client tax**: install
automation we smoke-test every release (T1) plus quirks like tool caps. So the
tier line is drawn on *momentum × tax*, not on whether a client technically
works.

- **T1 = stable first-party paths we can release-gate.** Codex, Claude Code,
  Antigravity, Cursor, VS Code/Copilot, Claude Desktop, and Gemini CLI have a
  concrete installation path and a client surface we will smoke-test each
  release. Gemini CLI remains T1 through its transition to Antigravity CLI.
- **Windsurf → T2.** Its 100-active-tool global cap accommodates all 50
MoneyBin tools and leaves 50 tool slots for other servers. Stdio
configuration remains documented; the tier reflects product momentum and
release-gating cost, not a current compatibility defect.
- **Antigravity → T1.** It supports the transports MoneyBin needs and provides
  a first-party desktop and CLI path. Its configuration is still evolving, so
  each release verifies the supported path before publishing it.

Sources: vendor documentation for each client, verified during the support
review. Recheck client capabilities before implementing a later milestone.

## Blessed-path corrections (Phase 0 — immediate)

Stale guidance found during the review; all are routine fixes:

1. **`docs/guides/mcp-clients.md` Claude Desktop section** presents config-file
   JSON as the primary path. Vendor docs now bless `.mcpb` extensions and frame
   manual JSON as legacy (still supported). Rewrite the section; add the
   Cowork caveat (remote sessions never see local MCP; local sessions do) and
   the managed-org flags (`isLocalDevMcpEnabled`, `isDesktopExtensionEnabled`).
2. **`mcp install --client chatgpt-desktop` writes the shared Codex TOML
   config.** The ChatGPT desktop app hosts Codex
   and reads `~/.codex/config.toml` — the same file `mcp install --client codex`
   writes — so it takes an ordinary local stdio server (Settings → MCP servers →
   Add → STDIO). This support shipped in **PR #315**. Only ChatGPT
   **web/mobile** is remote-only (needs M3D). *(Corrects an earlier draft of this
   spec that wrongly called all ChatGPT surfaces remote-only — its evidence was
   the Apps SDK / Developer Mode "apps in ChatGPT" path, a different feature from
   the desktop app's Codex-host MCP-servers setting.)*
3. **Snippet hardening** in `mcp install`: emit the absolute `uv` path (macOS
   GUI-launched clients drop shell PATH — documented recurring failure);
   include `startup_timeout_sec` for Codex (uvx cold start 3–15s vs 10s
   default); note Gemini CLI trust settings.
4. **File the upstream Claude Desktop bug**: connector toggle ON in Chat with
   tools never reaching the model (observed 2026-07-10) contradicts Anthropic's
   documented behavior — file with logs against claude-ai-mcp.
5. **Keep Windsurf headroom current.** The full 50-tool standard registry is
   visible at connect. Cascade's hard 100-active-tool global ceiling therefore
   leaves 50 tool slots for every other connected server. Derive the MoneyBin
   count from `STANDARD_TOOL_NAMES` and the rendered standard snapshot; do not
   preserve a second compatibility count in install code or prose.
6. **`docs/features.md` and `docs/specs/user-facing-doc-polish.md` are CORRECT
   about ChatGPT Desktop — do not "fix" them.** Both say the ChatGPT desktop app
   takes a local stdio server, and item 17 keeps a Desktop-vs-web/mobile split;
   that is right (desktop = Codex host + `~/.codex/config.toml`, stdio;
   web/mobile = remote-only). An earlier draft of this spec wrongly flagged them
   as stale — recorded here so the error is not reintroduced.

## Packaging ladder (what we ship, in order)

**The ladder splits on one line: does the channel require a human-review
workflow?** Self-serve channels (rungs 1–4) are
**tester-distribution-eligible now** — they put MoneyBin in testers' hands with
no external gatekeeper. The human-reviewed app directories (rung 7) are **held
until the first public release is validated** (founder directive 2026-07-11;
`docs/roadmap.md`'s pre-v1 bar): no officially-reviewed public listing ships
before the product is tested.
Shipping the `.mcpb` *file* to testers (rung 2) is self-serve and needs no review.

| Rung | Artifact | Reaches | Review gate | Address |
|---|---|---|---|---|
| 1 | **Homebrew formula** in a MoneyBin-owned tap, installing files from the GitHub Release (repo-checkout `uv run` stays the dev path) | every stdio client on Apple silicon macOS and Linux | none (self-hosted tap) | M3B — **tester-eligible** |
| 2 | **`.mcpb` bundle** via `server.type="uv"` (manifest 0.4 with privacy metadata) | Claude Desktop one-click; Claude Code; MCP for Windows | none (self-install) | M3B — **tester-eligible** |
| 3 | **Claude Code plugin + self-hosted marketplace** (`.claude-plugin/marketplace.json` in a MoneyBin repo; bundles the MCP server now, skills later) | all Claude Code users, `/plugin install` | none (self-hosted marketplace needs no Anthropic approval) | M3B — **tester-eligible** |
| 4 | **Official MCP Registry publish** (`server.json`, `mcpb` registryType pointing at the released bundle, namespace via GitHub OIDC or DNS) → aggregators (Smithery, Glama) pick it up; **install deep-link badges** (Cursor, VS Code) in README | discovery everywhere | none (self-serve namespace verification) | M3B — **tester-eligible** |
| 5 | **Docker image**; Docker MCP Catalog when demand justifies (Gateway is invite-only — catalog listing alone is fine) | self-host crowd; Docker Desktop users | catalog submission is reviewed → treat as gated | M3B (later) / gated |
| 6 | **Hosted remote MCP + OAuth** | claude.ai, ChatGPT web/mobile, Cowork remote, mobile | n/a (our own infra) | **M3D** |
| 7 | **Directory listings** (Claude Connectors Directory; ChatGPT Apps SDK → "Plugins") | ordinary consumer users | **human review** | **M3O — gated on the first public release** |

### Rung 1 (Homebrew) — build state and durable decisions

The release machinery has **merged but not yet published**. A version tag builds
the files once, tests them, and drafts a GitHub Release; a maintainer publishes
the draft. Rung 1 stays **in progress** until the first release is published and
the tap carries its formula.

**GitHub Releases is the main channel** (2026-12-26). Homebrew and
the `.mcpb` bundle come from it. Each release holds the wheel, the sdist, a
hash-locked dependency list, the Homebrew formula, the `.mcpb` bundle,
`SHA256SUMS`, and a build provenance attestation. Dependencies download from
PyPI, each pinned by hash.

**PyPI is an extra channel, named `moneybin-finance`** (2026-12-26). The
`moneybin` name there belongs to an unrelated party. Publishing the GitHub
Release starts `post-release.yml`, which installs the public files, then
uploads the same wheel and sdist through Trusted Publishing. PyPI never accepts
a version twice, so the upload comes last. If the `moneybin` name becomes
available, moving to it is a separate decision.

**The formula installs prebuilt dependency wheels from a self-hosted tap.**

| Approach | Why it was or wasn't chosen |
|---|---|
| Formula that installs the locked wheels (chosen) | One dependency graph, the one CI tests; installs in minutes |
| Formula with one source `resource` per dependency | homebrew/core requires it, but it compiles DuckDB, Arrow, and Polars on the user's machine |
| Cask with a self-contained binary | Needs Apple signing and notarization, and a second build of MoneyBin |

- The formula supports Apple silicon macOS and Linux. Locked dependencies
  publish no Intel macOS wheels.
- `scripts/smoke_homebrew.sh` is the acceptance test: install, first run, demo,
  MCP config, scheduled-sync launcher, and uninstall. CI runs it on macOS and
  Linux when packaging changes, and every release runs it before drafting and
  again after publishing.
- `mcp install` writes Homebrew's `bin/moneybin` link and `sync schedule` binds
  its `opt/moneybin` link. Both survive an upgrade; the versioned Cellar path
  does not.

Two earlier one-way-door decisions were locked getting the wheel installable. Both apply
existing patterns, so they live here rather than in a new spec:

- **The SQLMesh project ships inside the package** (`src/moneybin/sqlmesh/`), not
  at the repo root. A repo-root project located by walking up from the module
  (`parents[2]`) resolves from a source checkout but cannot resolve inside an
  installed wheel, where there is no repo above the package. Relocating it into
  the package gives one resolution rule that holds in both layouts; a
  source-vs-wheel fallback branch would leave two rules to keep in sync.
- **The emitted MCP config launches the installed executable** (the absolute
  path of `moneybin` on `PATH`) when `mcp install` runs outside a repo checkout.
  MoneyBin runs forward-only schema migrations when it opens an encrypted
  database, so a config that resolves the latest release would let a new version
  install itself on the client's next restart and migrate the user's ledger with
  no action from them. The installed executable changes only when the user
  upgrades it. The config never resolves a PyPI requirement: the `moneybin` name
  on PyPI belongs to an unrelated party, so a `uv tool run --from moneybin==X.Y.Z`
  entry would run whatever that party uploads against the user's financial data.
  Install refuses when no `moneybin` is on `PATH` rather than fall back. **Deferred
  follow-up:** a startup version-check nudge that surfaces when a newer MoneyBin
  is available, so pinning doesn't silently strand a user on an old version.

### Rung 2 (`.mcpb`) — build state and durable decisions

`scripts/build_mcpb.py` builds the bundle from `packaging/mcpb/`, and the release
workflow attaches it to the GitHub Release. Rung 2 stays **in progress** until a
release carries it and a clean-machine install in Claude Desktop is recorded.

- **The wheel travels inside the bundle.** No package index is asked for MoneyBin,
  so nobody else's package can be installed in its place. A `uv.lock` holds every
  dependency to a hash and to the version this repository tests. A client restart
  therefore cannot change what runs.
- **Manifest 0.4.** `server.type="uv"` first exists in that version, and the
  schema still marks it experimental.
- **macOS on Apple silicon only.** `cryptography` and `argon2-cffi-bindings` ship
  no Intel macOS wheels. The lock names its supported platforms, so uv refuses an
  Intel Mac with a reason instead of failing in a source build.
- **Data stays outside the extension.** The bundle's project is not named after
  MoneyBin's distribution, because `get_base_dir()` can keep data inside a
  directory that looks like a checkout. `scripts/smoke_mcpb.py` removes and
  reinstalls the extension to prove the ledger outlives it.

Anthropic's docs say the Connectors Directory
[no longer accepts `.mcpb` submissions](https://claude.com/docs/connectors/building/mcpb)
(checked December 2026), so rung 7 can no longer include this file.

Existing strengths this plan builds on (do not regress): per-tool
`readOnlyHint`/`destructiveHint`/`idempotentHint`/`openWorldHint` annotations
already ship (`src/moneybin/mcp/_registration.py`) — a hard requirement for
both directories and the input to ChatGPT's read-vs-write confirmation UX;
portable `[A-Za-z0-9_-]` tool names; the response envelope; `mcp install`
config-writing, which remains a fully current pattern (Anthropic's
`claude mcp add` and FastMCP's `fastmcp install` do the same).

The public contract is the distribution ladder above. Its release sequencing and
implementation breakdown are intentionally not part of this document.

## M3D — remote MCP + auth (design inputs sharpened)

The existing M3D row stands ("identity via Auth0/OIDC, MoneyBin-owned
authorization/consent"). This review sharpens the shape:

- **Spec floor:** OAuth 2.1 + PKCE, RFC 9728 protected-resource metadata (PRM),
  RFC 8414 AS metadata, RFC 8707 resource indicators. **Dynamic Client
  Registration (DCR) is a SHOULD** with ~4% real-world AS support; the **Client
  ID Metadata Document (CIMD)** approach (spec 2025-11-25) is the practical
  alternative both Claude and ChatGPT prefer. Track the 2026-07-28 spec
  release's six auth-hardening SEPs.
- **Provider decision (one-way door).** Two viable paths: (a) **Auth0 via
  FastMCP `OAuthProxy`** — Auth0 lacks native DCR, the proxy bridges it; keeps
  one identity stack across MoneyBin surfaces (sync broker already validates
  Auth0-minted OIDC JWTs). (b) **WorkOS AuthKit via FastMCP
  `RemoteAuthProvider`** — the most MCP-spec-complete turnkey IdP
  (DCR + PKCE + resource indicators + PRM + CIMD) but a second identity
  system. **Recommendation: (a)** — identity-stack coherence is worth more
  than spec-surface completeness, and FastMCP's proxy is the documented
  pattern for exactly this. Cost: the proxy layer is one more moving part, and
  CIMD support should be verified against Auth0 + FastMCP before commit.
- **Client-validation work items:** claude.ai custom connector (all plans,
  Free capped at 1 — a real trial channel) and ChatGPT Developer Mode
  (re-verify the read-vs-write plan tiering, which vendor docs state
  inconsistently as of July 2026).
- **Consent gate is a prerequisite, not a follow-up** (see Egress posture).
- **Deprecate `--transport sse`** when authenticated HTTP ships (CLI
  deprecation policy: alias + warning one minor release).

## M3O — first-party directory listings (new increment)

The only channels that reach ordinary consumer users. All require a **human
review** workflow, so per the 2026-07-11 founder directive M3O is **gated on
the first public release being validated** — no officially-reviewed public
listing before the product is tested — *and* on M3D (authenticated remote) plus
organizational prerequisites. Sequenced last, deliberately.

- **Claude Connectors Directory:** submission requires a **Team/Enterprise
  claude.ai org** (owner-submitted), HTTPS remote server (streamable HTTP or
  SSE), OAuth 2.0 for authenticated services, per-tool annotations
  (✅ shipped — readOnly/destructive/idempotent/openWorld hints; per-tool `title`
  not yet wired), privacy policy (instant rejection if missing), human
  review with self-test attestation.
- **ChatGPT (Apps SDK → "Plugins"):** developers submit via the **Apps SDK**
  (Python/FastMCP is a blessed SDK); end users install and browse it as a
  **"Plugin" in ChatGPT Work**. Manual review, privacy policy + verified website
  + screenshots;
  regional exclusions (EEA/CH/UK at launch) may affect reach.
- Prerequisite to name in roadmap: the submitting org account is a dedicated
  MoneyBin organization (provisional default; finalized at M3O — see Decisions);
  acquiring/holding it is a
  real cost, not a formality.

## Egress posture

Per the privacy framework: **cloud clients get remote MCP only behind
authentication plus the sensitivity consent gate** (shipped:
[`remote-consent-gate.md`](remote-consent-gate.md); authenticated transport
supplies its verified caller). Local-first remains the headline; remote is
opt-in with visible consent. The unauthenticated transports stay behind
`--insecure` until removed. No tunnel-based workaround (ngrok/Cloudflare to a
live profile) is ever documented as a recommended path — dev-only, ephemeral,
demo data.

## Distribution target

Local installation should require no manual server process management after the
initial package install. The supported paths should cover one-click client
bundles where available, plugin and registry discovery, deterministic
configuration for generic clients, and an authenticated remote path only after
the required consent and security controls exist. Each rung must be testable on
a clean machine and documented without implying support for an unverified
client or transport.

## Out of scope

- The first-run wizard / in-product onboarding (M3A, M3N — already specced).
- MCP Apps interactive UI (M3M — paused on upstream host rendering).
- REST API surface (future, `.claude/rules/surface-design.md` §REST).

## Decisions (resolved 2026-07-11)

The initial review's open questions (OQ1–OQ6) are resolved by the **founder directive of
2026-07-11** — a momentum review plus three calls (Antigravity → T1; ship the
Claude Code distribution plugin; gate officially-reviewed distribution on the
first public release). Content decisions:

- **Antigravity → T1** (was OQ3). It is Google's first-party agent surface — the
  peer to Codex and Claude Code — supports stdio MCP, and its CLI succeeds the
  sunsetting Gemini CLI. T1 targets the stable desktop + CLI surfaces and
  re-verifies the config path each release while the surfaces settle.
- **Windsurf → T2** (was OQ1). Its 100-active-tool global cap accommodates all
  50 MoneyBin tools and leaves 50 tool slots for other servers. The client
  remains documented rather than release-gated because its momentum does not
  justify the recurring validation cost. Revisit on a momentum change.
- **Ship the Claude Code distribution plugin in M3B** (was OQ6). It is a
  server-distribution vector (`/plugin install moneybin` via a self-hosted
  marketplace, no review) — distinct from, and additive to, the M3I
  contributor/authoring plugin. Cheap, high-leverage for the most-loved client,
  and needs no human-review workflow, so it fits tester distribution. Milestone
  ordering is not immutable: it lands with the launch packaging set (rung 3), not
  deferred to M3I.

Deferred with a named trigger (deliberately not pre-resolved):

- **ChatGPT read-vs-write plan tiering** (was OQ2) — verify at M3D execution;
  vendor docs conflict and may change by then. Gates nothing now.
- **Which org account submits to the directories** (was OQ4) — resolved at M3O;
  provisionally a dedicated MoneyBin organization account (cleaner than personal for a public
  listing). Holding the org account is a real prerequisite, named not costed.
- **`.mcpb` clean-machine cold-start budget** (was OQ5) — `scripts/smoke_mcpb.py`
  prints the time from an empty cache on every run. The figure inside Claude
  Desktop, on a machine with no uv, is still to be measured.
