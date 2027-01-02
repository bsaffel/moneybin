# Localhost setup wizard

> Type: Feature
> Status: in-progress
> Companions: [First-run setup](mcp-first-run-setup.md), [Capabilities](moneybin-capabilities.md), [Privacy and AI trust](privacy-and-ai-trust.md), [Export](export.md), [Observability](observability.md).

## Pairing with an enabled profile

The [Mac launcher](../guides/mcp-clients.md#pair-an-assistant-with-an-enabled-remote-profile)
offers live pairing only with `--live`. The flag adds a choice. It cannot
publish, start the service or grant permission. Desktop and export choices
never contact the worker. The default launcher retains its original contract.

The trusted launcher binds the configured deployment to the guided adapter.
It checks the selected profile and current worker before pairing. Configuration
does not prove enrollment. A fresh sign-in must verify the owner and the
paired exchange must verify the selected assistant. The browser never selects
a deployment or requests a broader permission set.

`guided_openapi(configured=True)` describes this surface. It omits preparation
and publication. The session, pairing, decision, unlock and verification
requests follow the same rules as the offline workflow below. The server
supplies the verified review terms for one connection shared by chat and AI Data.
Allow remembers financial report access and permission to create or reactivate
categories until revoked. A prior reports-only approval cannot gain these
operations without a fresh review. Decline provides only time-limited Low
aggregate reports and no writes. Neither choice unlocks the service.
An existing unlock can make the new permission usable immediately.

After a separate Resume or timed unlock, the operator checks authenticated
client activity for that connection and generation. Finish repeats the check
against current approval and lease evidence. This verifies neither client
compatibility in the field nor dashboard support.

## Milestone 1

The first milestone guides local installation and snapshot export review.
It keeps live access disabled. Its read-only inspection checks registration
of the profile selected by the launcher. A missing profile or a directory
without registration requires first-run setup. Inspection never creates or
repairs a profile, opens its database or contacts an assistant.

| Assistant | Local installation target | Snapshot | Live |
|---|---|---|---|
| Claude | `claude-desktop` | Export review only | Disabled |
| ChatGPT | `chatgpt-desktop` | Export review only | Disabled |

`inspect_setup` takes an explicit profile name, assistant, goal and launch
context (`cli` or `harness`). It returns the normalized profile name, the
selection, bounded checks and an optional handoff. Each check records its
result, evidence source and any remedy. A handoff identifies the next step.
It proves neither installation nor account eligibility. Capture and harness
compatibility remain unknown. No snapshot is created or uploaded during
inspection.

### Temporary browser launch

`launch_setup` owns one IPv4 loopback listener. It asks the trusted local
opener to open the browser once, after the listener accepts connections.
The caller supplies the opener and the profile-bound routes. The transport
returns only `completed`, `cancelled`, `expired` or `blocked`. It adds no CLI
entry point and starts no remote runtime.

The page removes the URL fragment from history before displaying a status.
Within 60 seconds it exchanges that fragment in the `X-MoneyBin-Launch`
header of `POST /bootstrap`. A second exchange fails. Every workflow request
requires both the per-launch HttpOnly, SameSite=Strict cookie and the
`X-MoneyBin-Proof` value held in the tab's memory. The proof also protects
mutations against CSRF. The server checks the exact host and port, checks
any supplied origin and requires the matching origin on mutations.

`DELETE /bootstrap` cancels the launch. Closing the owner or reaching either
deadline also shuts down the listener. After exchange, only successful
workflow mutations reset the 10-minute idle deadline. The absolute limit
is 30 minutes from launch. Reloading discards the proof and requires a new
launch.

### Browser workflow

The [operator command](../guides/mcp-clients.md#review-assistant-setup-on-a-mac)
checks registration before launching. After bootstrap, the page reads the
profile and launch context from authenticated `GET /context`. This read
requires the cookie and proof and leaves the idle deadline unchanged.
The assistant and goal remain editable until the first check creates a
session. Changing the selection afterward requires a fresh launch.

Pass `setup_routes(profile=..., launch_context=...)` to `launch_setup` once
per invocation. The [local OpenAPI contract](../reference/localhost-setup.openapi.json)
covers the five browser operations under `/api/v1/admin/setup-sessions`.
The launcher fixes the profile and context. The browser sends only
`assistant` and `mode` (`local` or `snapshot`) as JSON on creation. All other
requests have empty bodies. Query parameters are rejected.

Create returns 201 with a location and quoted revision. Read returns the
current state without inspecting the profile. Post to `/checks` to inspect
registration again. A blocked check includes a remedy. A ready check offers
the selected handoff. Post to `/finish` to acknowledge that handoff, or
delete the session to cancel. Both close the launch. Installation and
export stay with their existing CLI commands. The browser cannot install,
export, publish, approve or unlock anything.

Send the current ETag in `If-Match` on every change to an existing session.
Each POST requires its own `Idempotency-Key`. Repeating a validated request
with the same key returns its original result without extending the idle
deadline. Each launch keeps up to 128 POST results in memory, including
cached error responses. At that limit, cancel and start again. Closing the
launch discards the results and browser authority.

If `/checks` returns 503 (`unavailable`), the session revision stays unchanged.
When `next_action` is `retry`, send a new POST to `/checks` with a fresh
`Idempotency-Key` and the current ETag in `If-Match`. Repeating the original
request with the same key only replays the 503.

### Offline connection checks

Tests can inject either an asynchronous `connection_check` or a
`guided_setup` dependency into `setup_routes`. Only injected routes accept
`mode: live`. The default launcher supplies neither dependency. Its
[OpenAPI contract](../reference/localhost-setup.openapi.json) stays unchanged.
`connection_openapi()` describes the checker alone.

Creation starts a pending session. Only a POST to `/checks` calls the
checker. It receives the profile, assistant, launch context and a private
attempt value. A successful check replaces the previous observation.
The session waits for a runtime or connection until it sees one active
connection for that attempt and runtime generation. Multiple matches
produce `ambiguous`. No observation grants access or allows finish.

The check reserves its key and one of the 128 receipt slots before waiting.
Concurrent checks return 409 (`check_in_progress`). Cancellation remains
available. The server stops waiting after 5 seconds and returns 503. A late
result cannot change the revision. A checker still stopping holds the slot
for active work until it exits.

Two authenticated reads return the last checked revision and its ETag.
Both return 404 before the first successful check. Neither runs a check or
resets the idle deadline.

- GET `/api/v1/remote-access/status` reports availability and lock state.
- GET `/api/v1/connections` returns up to 5 matching summaries. Set `limit`
  from 1 to 5. Pass `next_cursor` as `after` for the next page. A null cursor
  ends the list. Browser IDs and cursors expire on the next successful check.

### Offline guided setup

`guided_openapi()` describes the simulated workflow. It starts with an
explicit POST to `/checks`. The response identifies the environment and
reports profile registration, helpers, private storage, the owner session
and local communication. A blocked or unknown prerequisite stops preparation.
Checking from the command line leaves the assistant environment unverified.

POST to `/preparations` for private identity setup. Reuse verified settings.
Pocket ID configuration and a registered passkey require separate evidence.
POST to `/publication-requests` only after review, with the exact `profile`
and `address` from the current revision. Both operations recheck configuration
under ownership and return 202 with the session location. Ownership ends
before waiting for the separate runtime. Only a new check can observe that
runtime at the reviewed address.

After readiness, the wizard opens an empty local form in a separate tab.
POST to `/pairings` rechecks the runtime and returns a proof once. Replaying
the key returns 409. The handoff document uses `strict-origin` and pins
`form-action` to the reviewed origin's `/setup/pair`. The main page keeps
`no-referrer` and disallows form submission. Browser tests intercept the
[top-level form POST](authenticated-remote-mcp.md#automatic-browser-handoff-to-the-localhost-wizard)
and block unexpected destinations.

The wizard keeps the attempt and generation private. Cancellation, expiry
and owner shutdown request cancellation of only that pairing. A 204,
redirect or catalog match leaves the exchange unverified. Ambiguity requires
a new launch.

### Offline review and Mac-session access

This section describes the existing reports-only simulation. The live
connection design below requires a new review before adding any writes.
The default launcher keeps live access disabled.

After pairing, POST to `/checks` to ask the injected deployment for the exact
exchange through the `ConnectionReview.from_pairing` contract. The server
supplies the attempt, generation, expected assistant and current launch
deadline. A pending exchange returns no review. The passkey identifies the
owner. ChatGPT requires a signed exchange to verify the assistant.

Only after `review()` verifies the recipient does the browser show the
profile, purpose, report operation, data classes, disclosure, remembered
permission, duration for each choice and review expiry. GET reads this revision without consuming
another receipt. The local server keeps the review and connection private.

POST the review `revision` and one `choice` to `/decisions`. The
[remote consent gate](remote-consent-gate.md) defines both choices.

- `allow` remembers this verified report connection and sharing
  permission for this assistant on this local profile until revoked.
- `decline` limits this connection to Low aggregate reports if otherwise
  permitted. It preserves any existing sharing permission.

Neither choice enables SQL, writes or an unlock. Cancelling before submission
closes the review without deciding. An unavailable review requires a fresh
launch. After an unconfirmed decision, POST to `/checks` to inspect connection
approval and remembered permission on that same review. Neither observation
authorizes another decision or an unlock.

Only a confirmed choice permits a separate POST to `/unlocks`. Send
`session_bound: true` for Resume or a positive integer `duration_seconds`
within the effective profile limit. Never infer Resume from an omitted
duration. Mac lock, sleep, session switch, logout, monitor loss or worker
exit ends access. Returning to the Mac requires a local Resume. The unlock
applies to the whole running service for that profile, including other
approved connections. It replaces any existing lease and never renews
automatically. Before unlocking, the server checks that the same connection
is still the only active match for this attempt and generation and remains
approved. The server requires an unlocked, available acknowledgement
from the same generation with explicit session binding or a bounded expiry. A lost reply proves nothing.
Successful decision and unlock requests reject replay with 409.

### Offline verification and recovery

Only the injected guided workflow accepts POST to `/verifications`.
Send an empty body with the current ETag in `If-Match` and a new
`Idempotency-Key`. A successful POST rejects replay with 409. The default
wizard keeps Live disabled and exposes no verification route.

The simulation checks for an authenticated, nonfinancial client request
observed after unlock. It rechecks the profile, assistant, attempt, runtime
generation, verified recipient and lease. The current report approval must
match the reviewed operation, purpose, classes and expiry. Allow also needs
current sharing permission. Decline verifies only Low aggregates. Neither
path reads financial rows or establishes dashboard support.

Missing evidence leaves `verification_pending`. A match returns `verified`
with the observation time. POST to `/finish` rechecks the same requirements.
Only `completed` closes a successful simulation. A changed runtime or an
unavailable verification dependency ends the attempt with 403. Start again
with a new launch. A read after approval or unlock expiry clears verification
and returns a new revision. An expired approval can leave the service unlocked.

Closing setup drops browser authority and cancels only its pending work.
It preserves prior configuration, approvals and the separate runtime.
Interrupted identity preparation can reopen the existing setup journal only
for the exact profile, endpoints and state directory. It contains intended
owner and client IDs. It grants no access. A fresh launch rechecks the
configuration, enrollment and runtime without repeating an unlock.

The local operator can inspect `moneybin mcp remote status` and
`moneybin mcp remote connections` for the selected profile. Use `lock` to end
the lease, confirm `revoke --grant ID` to withdraw one grant, or use
`disable` to stop service across restarts. Closing the owner ends access.

## Proposed workflow

The sections below describe the full design. Live provisioning and publication
remain deferred. Pairing with an enabled profile is described above.

## Outcome and ownership

An owner connects one existing self-hosted profile to an assistant from a
temporary page on their Mac. They can tell who receives what, what remains
available after quitting, and how to stop access. The wizard guides setup and
verifies outcomes. The remote MCP runtime owns HTTPS, identity, authorization,
profile isolation and shutdown. [AI Data integration](claude-dashboard-integration.md) owns capture,
persistence and refresh. A successful connection proves neither dashboard
creation nor refresh.

The entry point is `moneybin mcp remote setup --profile NAME`.
Use the existing profile resolver. If no profile is registered, explain how
to complete first-run setup and exit without creating one. Show the resolved
profile before any change. Changing profiles requires a fresh invocation.
Open the default browser once from a trusted local process. Offer a local
terminal fallback if opening fails. An assistant may explain how to start
setup. It never receives a setup link, approves access or initiates publication.

The wizard requires no MoneyBin Cloud login. It adds no login item, menu bar,
permanent API listener, shared gateway or new MCP tool. Its lifetime is
independent of the owning MCP session. Finishing the wizard cannot leave a
wizard-owned remote server running.

## Owner journey

Use the MoneyBin wordmark, shared color and typography tokens, labeled controls,
visible focus and vault status bar. Follow the system theme, respect reduced
motion and serve assets locally. Keep profile, step, current exposure and next
action visible. Announce progress to assistive technology without moving focus.
Use plain language first, with redacted technical details on demand.

1. **Choose an assistant and goal.** Offer Claude and ChatGPT according to
   verified capabilities. Explain disabled choices. An installed desktop app
   does not establish account eligibility. Local assistant setup hands off to
   existing client installation. Snapshot hands off to a scoped export review,
   explains that a cloud copy survives disconnect and requires no tunnel or
   identity enrollment. Never upload automatically. If capture is unverified,
   offer export only. Only live access continues through remote provisioning.
2. **Check this Mac.** Check the selected profile, supported helpers, private
   storage, available owner session and required local communication. Show
   which environment was tested. A CLI pass leaves harness compatibility
   unknown until observed there. Explain the smallest verified permission and
   recovery steps. Never change sandbox policy or suggest unrestricted access.
3. **Secure the connection.** Explain that the address is public and protected
   operations require approval. Show the intended profile and provider before
   enrollment. Reuse valid configuration. Guide the owner through Tailscale,
   any required administrator approval and private Pocket ID passkey enrollment.
   Offer backup enrollment. Keep provider and system prompts authentic.
   Observe results automatically. No secrets, client IDs or shell commands
   need to be copied between providers. Require explicit approval before public
   exposure. Do not count an identity receipt as proof of passkey enrollment.
4. **Connect the assistant.** Release provisioning ownership before asking
   the owner to start or reconnect their configured desktop client or foreground
   CLI. Wait for the selected runtime to report verified readiness. If running
   already, observe it without taking over. Offer one copy button for the
   verified public MCP URL and host-specific guidance. Keep this page open
   through OAuth. Verify the resulting connection against this attempt,
   profile and expected client. If attribution is ambiguous, stop and explain.
5. **Review access.** Show the verified assistant, named profile, purpose,
   data shared, supported changes that persist, exclusions and duration.
   Explain that chat and Data share the connection. A dashboard refresh uses
   reads, but the credential can also authorize changes. Show only capabilities
   the backend supports. Use one Allow or Decline decision without permission
   toggles or a second approval step. Never upgrade an existing report grant
   silently. Decline retains time-limited Low aggregate reads and no writes.
   Keep local Resume separate. Offer this Mac session or a shorter limit.
   Retain confirmation for individual high-impact actions. Never auto-renew.
6. **Verify and finish.** Distinguish configured, reachable, signed in,
   approved, unlocked and verified. Confirm a harmless authenticated probe
   from the intended client and evaluate current permissions without fetching
   financial rows. If the host requires a manual test, supply a short prompt
   and wait for observed evidence. Offer a starter prompt for supported
   dashboards. Explain how to lock, revoke and disable. Stopping the owning
   session ends live access. A later session needs a fresh unlock.

Example recovery copy: “Personal is configured. Open your desktop assistant
on this Mac, then choose Check again.” If the cause is unknown, say what
could not be verified. Never imply that a saved snapshot has refreshed.

## Backend contracts

These are proposed interfaces. All adapters call typed application services
with an explicit caller, profile and authorization context. No CLI scraping,
MCP loopback calls or direct database access from web handlers. Domain
decisions stay in services. HTTP status, browser state and display strings stay
in adapters. Services must not import MCP internals.

| Proposed capability | Input and result | Existing seam or gap |
|---|---|---|
| `setup.inspect` | Selected profile, host, goal and launch context → bounded checks with pass, blocked or unknown, evidence source and remedy code | Reuse ProfileService registration checks. Add a read-only capability evaluator and host support matrix. |
| `setup.prepare` | Confirmed intent and expected configuration revision → current phase, pending owner action or verified receipt | Adapt remote work in progress through create_identity_setup, resume_identity_setup and provision_private_identity. Add orchestration for ingress, enrollment verification and configuration readback. |
| `connections.status` | Bound profile and expected deployment → runtime generation, availability, lock state, expiry and sanitized connection summaries | Adapt StatusRequest and ConnectionsRequest. Add correlation between the expected client, observed connection and current attempt. |
| `connections.review` | Paired exchange → verified recipient, terms and review revision | Retain the same ConnectionReview through the decision and any inspection of an unconfirmed write. |
| `setup.verify` | Attempt, generation and expected connection → probe result, current gate decisions and timestamp | Add nonfinancial client evidence. Separate transport success from permission to read data. |
| `setup.close` | Finish, cancel or timeout → cleanup receipt and remaining actions | Release temporary resources, preserve durable enrollment, and report partial completion. Existing disable and withdrawal operations remain separate. |

The local operator retains ApproveRequest and UnlockRequest. Never proxy the
control socket through a generic HTTP route. Revalidate effective settings,
owner identity, deployment generation, grant revision and expiry before each
privileged action. If anything changes, invalidate the review and ask again.

## First HTTP surface

Use the repository's versioned resource conventions. All routes below are
loopback-only in this feature. The first two are candidates for reuse in a
future authenticated REST API. Access from other clients requires its own
authentication, authorization and exposure review.

| Method and path | Contract |
|---|---|
| GET `/api/v1/remote-access/status` | Read the bound profile's sanitized runtime status. Never start it. |
| GET `/api/v1/connections` | Return bounded, paginated summaries for this profile. Omit tokens, upstream IDs, unrelated profiles and financial values. |
| POST `/api/v1/admin/setup-sessions` | Create a workflow for an allowed assistant and mode. Return 201, Location and the initial representation. No publication. |
| GET `/api/v1/admin/setup-sessions/{id}` | Read the current representation, ETag and suggested poll interval. Polling never triggers a transition or extends the idle deadline. |
| POST `/api/v1/admin/setup-sessions/{id}/checks` | Run bounded checks and record the context tested. |
| POST `/api/v1/admin/setup-sessions/{id}/preparations` | Start or reconcile only the reviewed preparation. Return 202 and a status location while pending. |
| POST `/api/v1/admin/setup-sessions/{id}/publication-requests` | Prompt the owner to confirm the exact profile and address in the trusted local review. Return 202. Only the owner may enable that configuration. The owning runtime controls exposure. |
| POST `/api/v1/admin/setup-sessions/{id}/decisions` | Submit one Allow or Decline decision against the displayed review revision. |
| POST `/api/v1/admin/setup-sessions/{id}/unlocks` | Resume for this Mac session or a shorter time after a confirmed decision. |
| POST `/api/v1/admin/setup-sessions/{id}/verifications` | Check evidence after an external action. Never infer success from a browser redirect. |
| POST `/api/v1/admin/setup-sessions/{id}/finish` | Confirm the branch-specific result and close the wizard after acknowledgement. |
| DELETE `/api/v1/admin/setup-sessions/{id}` | Cancel this attempt. Preserve existing connections, grants, profile and runtime. |

Example live response while waiting for the owning client:

```json
{
  "id": "example-attempt",
  "revision": 4,
  "assistant": "claude",
  "mode": "live",
  "phase": "waiting_for_runtime",
  "next_action": "open_desktop",
  "checks": [{"code": "harness_socket", "result": "unknown"}],
  "access": {"connected": false, "approved": false, "unlocked": false},
  "retry_after_seconds": 2
}
```

The server derives the profile from the trusted launcher. Reject unknown
fields, arbitrary paths, redirect destinations, commands and client-provided
approval flags. Bind opaque IDs to the authenticated browser session. Require
If-Match for changes to an existing workflow and an idempotency key for POST.
Replay the same request with the original outcome while valid. Reject a key
reused with different input. Reconcile uncertain provider outcomes before
retrying. Return stable error codes and a safe next action. Use 400 for
invalid input, 401 for missing browser authentication, 403 for denied action,
404 for unrelated resources, 409 for conflicting ownership, 410 for expired
attempts, 412 for stale revisions and 503 for unavailable dependencies.

Publish a tested OpenAPI description alongside the implementation. Share
status, pagination, error and revision schemas across future HTTP consumers.
Test common capability outcomes against CLI and MCP where supported. Keep
operator-only exclusions explicit. This issue adds no financial REST routes
or general REST server.

## Local boundary and recovery

- Bind exclusively to an ephemeral IPv4 loopback port before opening the
  browser. Reject unexpected Host and Origin values. Require anti-CSRF
  proof on mutations. Disable cross-origin access, framing, remote assets,
  caching and referrer disclosure. GET never changes configuration.
- Exchange a short-lived, single-use launch capability for a session bound
  to the initiating browser. Keep it out of query strings, logs, history
  after bootstrap, analytics and MCP output. Remove any bootstrap fragment
  before rendering. Use an HttpOnly, SameSite=Strict session cookie with a
  per-launch name and an independent in-memory request proof. Cookies alone
  cannot isolate localhost ports. Require a fresh launch after expiry.
- Proposed defaults are 60 seconds for bootstrap, 10 minutes idle and
  30 minutes absolute. Bound retries and polling. A lost tab eventually
  expires. Cancel, owner-process exit and timeout close the listener and
  stop only wizard-owned work. Never rely on a browser unload event.
- Serialize changes per profile using existing ownership order. Keep no
  configuration lock while waiting for a person. Reacquire and compare
  revisions before commit. Reopen the existing setup journal only for an
  exact binding. On resume recheck provider, configuration and runtime
  evidence. Never persist browser authority or resume an unlock.
- If previously approved changes survived interruption, list them and offer
  the existing disable or recovery path. Never claim rollback without proof.
  A blocked browser launch or loopback bind leaves local stdio available.
- Record bounded local counters for started, completed, cancelled, expired,
  blocked and resumed workflows, plus duration by phase and fixed error
  category. Exclude identifiers, URLs, financial data and secrets. No
  telemetry export. Keep access decisions in the existing privacy audit.

## Acceptance

1. Exercise both assistants against all three goals with synthetic profiles.
   Unsupported combinations explain the limitation without provisioning.
   Local and export-only routes never start remote services.
2. Complete a keyboard-only run with a screen reader, including an external
   approval, retry and return to the correct step. Verify dark and light
   themes, reduced motion and accessible status changes.
3. Demonstrate rejection of a second browser, replay, foreign origin, wrong
   host, stale review, profile substitution and expired session. Verify that
   public ingress cannot serve any wizard page or API.
4. Interrupt each durable step and resume. Double-submit, race two tabs,
   change the configuration and stop the owner during verification. Prove
   no duplicate credentials, implicit grants, leaked listeners or cross-profile
   effects. A different profile continues independently.
5. Test missing consent, denied unlock, lost callbacks, expired leases and
   unavailable hosts. A connection alone never earns a ready state. Confirm
   finish preserves the owning runtime and quitting that runtime ends access.
6. Validate HTTP examples and errors against OpenAPI and compare status and
   policy decisions with the trusted CLI. Document minimum verified host
   permissions, manual recovery and a no-browser path before claiming support.
