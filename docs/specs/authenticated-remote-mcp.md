# Authenticated remote MCP

> Type: Feature
> Status: in-progress
> Address: M3D — authenticated remote MCP.
> Companions: [MCP architecture](mcp-architecture.md),
> [MoneyBin MCP](moneybin-mcp.md), [AI client compatibility](ai-client-compatibility.md),
> [Privacy and AI trust](privacy-and-ai-trust.md),
> [Data protection](privacy-data-protection.md),
> [Client-owned encryption and recovery](../decisions/017-client-owned-encryption-and-recovery.md),
> [AI Data integration](claude-dashboard-integration.md).

## Outcome

An owner can connect a cloud MCP client to MoneyBin running on their own machine
over authenticated HTTPS Streamable HTTP. Self-hosting requires no MoneyBin Cloud
account or Auth0 tenant. Connect each verified assistant once per profile.
Chat, analysis and dashboards share that connection. The owner reviews what
the assistant can see and change in one decision. Database keys stay local.

The self-hosted target is Public Beta. MoneyBin-hosted service is Early Access
and uses Auth0. This spec defines the self-hosted runtime and the authorization
contract a hosted runtime must preserve; it does not select hosted compute or
database custody. Local stdio remains the default transport.

**Implementation boundary.** Guided setup defaults to report reads. A trusted
launcher that displays the broader terms can offer one decision covering
reports and persistent category creation or reactivation. This excludes
merchant browsing, deactivation, deletion and SQL. A remembered category
change requires current sharing consent on the write connection even when
the receipt is Low. Decline permits only
time-limited Low aggregate reports. Existing report approvals never acquire
writes automatically. Production wizard activation and real client acceptance
are still required.

## Scope and ownership

This component owns transport security, identity integration, owner/profile
binding, authorization, disclosure enforcement, confirmation binding, remote
access lifecycle, abuse controls, and supported self-host operation. It must
work with both a real Claude custom connector and ChatGPT web Developer Mode.

[AI Data integration](claude-dashboard-integration.md) owns native client
compatibility, snapshot persistence, refresh and presentation. Remote MCP
can ship independently. It has no renderer, artifact store or separate Data endpoint.

General sensitivity enforcement is a shared privacy dependency. The remote
adapter supplies verified request identity and enforces the gate on every egress
path; it does not implement a second classification or consent engine.

Out of scope: multi-user tenancy, household roles, billing, directory submissions,
a REST data API, new MCP tool identities, a hosted snapshot store, and general
headless/NAS deployment support. Existing local tools retain their current
semantics unless an explicit remote security restriction below applies.

## Current foundations and gaps

| Foundation | Reuse and required change |
| --- | --- |
| `mcp/server.py`, `cli/commands/mcp.py` | Preserve standard registration and stdio; add authenticated construction/startup without opening an unauthenticated fallback. |
| `config.py`, `database.py` | Current profile, settings, and encryption-key cache are process-global. Pin one profile per remote process. |
| `mcp/decorator.py`, `privacy/` | Preserve classification, dynamic SQL lineage, Critical masking, and audit. Add enforced remote disclosure authorization. |
| `services/consent_service.py` | Reuse consent ownership; most categories are currently record-only, so a recorded grant alone is not proof of enforcement. |
| `mcp/confirmation.py` | Reuse single-use, expiring, argument-bound confirmations with a verified remote authorization context. |
| `mcp/_registration.py` | Preserve canonical JSON text and equivalent structured content. Authorization must protect both. |
| `secrets.py`, `metrics/registry.py` | Use existing secret-storage and instrumentation boundaries. |

## 1. Identity and protocol

### Provider decision

The proposed self-host reference uses local Pocket ID for OIDC login, with
FastMCP's maintained OIDC/OAuth proxy handling the MCP-facing OAuth flow. Native
macOS packaging and SQLite fit the single-owner deployment without a container
runtime or separate database server. Selection remains conditional on protocol,
client, recovery, and lifecycle acceptance. Keycloak with the same proxy is a
fallback candidate, not a second required Beta deployment.

Each profile owns a separate Pocket ID companion process and identity database.
The proxy can run within that profile's MoneyBin worker. This avoids implementing
an identity server but still requires
durable identity state, encrypted authentication storage, patching, backup, and
recovery. Native provider MCP support does not replace the proxy until its exact
resource, client-registration, and PKCE behavior passes the client matrix.

Hosted identity uses Auth0. Current FastMCP supports a native Auth0 MCP provider;
the older assumption that hosted Auth0 necessarily requires an OAuth proxy is
not a constraint. Both adapters must produce the same MoneyBin authorization
context. Adding another hosted identity system is outside this scope.

### Required protocol behavior

- HTTPS Streamable HTTP with OAuth 2.1 authorization-code flow and PKCE S256.
- RFC 9728 protected-resource metadata, authorization-server discovery, and
  RFC 8707 resource binding for the exact configured MCP resource.
- Verified client identification and the CIMD/DCR or preregistered-client path
  required by each supported client. Registration never grants data access.
- Exact redirect-URI matching, state/browser binding, bounded authorization
  transactions, and prevention of redirect or authorization-code reuse.
- Validation of issuer, audience/resource, signature algorithm/key, expiry,
  permitted scopes, and the associated MoneyBin grant on every protected request.
- Safe metadata retrieval: no client-selected local/private-network fetches,
  unbounded redirects, arbitrary issuers, or unvalidated resource audiences.

The initial HTTP transport uses stateless JSON responses. Standalone GET
streams, event replay, data-bearing progress, and server elicitation remain
disabled. Each message carries its own verified connection and request lifetime
through the final HTTP send. This avoids relying on a framework session whose
identity comparison does not include the MoneyBin connection ID. Clients must
pass acceptance against this transport before being listed as supported.

Schema discovery remains withheld remotely until its source classifications
cover imported aliases, filename-derived view names, headers, and catalog
comments. Its existing aggregate label does not establish that runtime metadata
is public. Tool discovery remains unchanged; local schema behavior is preserved.

The optional `remote` dependency extra selects FastMCP 4.2.11. Remote startup
refuses untested FastMCP versions; local stdio retains its existing dependency
contract. The OAuth adapter inherits the maintained provider's protocol methods
and configures a bounded HTTP client with environment proxies and redirects
disabled. Dependency upgrades must repeat the protocol and egress checks.

The proxy's upstream OIDC session and downstream MCP tokens are distinct trust
boundaries. Configure and test both. Upstream tokens and client secrets never
appear in MCP results or artifacts. Do not disable library consent or browser
binding to simplify client connection.

Build the remote authorization context from the verified downstream client and
resource together with the verified upstream issuer and subject. The proxy's
returned upstream application ID is not the downstream MCP client identity.
Library token expiry or upstream logout alone does not implement MoneyBin's
immediate grant-revocation boundary.

Authentication failures follow MCP/OAuth HTTP semantics, including the metadata
challenge. Classified tool refusals preserve the existing `status="error"`
envelope. Admission or final-publication denial may return a content-free HTTP
refusal; after response headers have entered send, the connection closes rather
than publishing a replacement result. Error details must not expose profile
existence, financial values, token contents, or internal filesystem paths to
unauthorized callers.

## 2. Owner and profile binding

Self-hosting supports one owner managing multiple profiles. Local setup pins
the owner's verified `(issuer, subject)`; being any authenticated identity-provider user,
matching an email address, or presenting a claimed client name is insufficient.
Self-registration is disabled. Owner enrollment and replacement require the
local operator, not a request arriving through the public endpoint.

The Claude use case assumes one Claude account per macOS user. OAuth does not
attest that relationship. An OAuth client ID may identify an application shared
by many people, not a Claude account or conversation. Audit and consent must
describe the connection MoneyBin actually authenticated, without inventing a
verified cloud-account identity.

Each enabled profile has its own process, configured resource URL, and approved
client connection. Endpoint identifiers are opaque; private profile names are
not required in public URLs. There is no request-time switching of global
profile/settings/key state. The extra per-profile connection setup is accepted
to keep identity, keys, and the selected dataset unambiguous.

Process separation prevents accidental state mixing; processes running as the
same OS user are not a security boundary against local compromise. Multiple
concurrent requests within a profile still require request-bound authorization
and database coordination.

## 3. Authorization contract

OAuth proves identity and delegation. MoneyBin decides what that delegation
permits. The effective request context contains:

| Field | Meaning |
| --- | --- |
| Owner identity | Pinned issuer and subject. |
| Client and grant identity | Verified OAuth client and a server-owned connection/grant identifier. |
| Resource and profile | Exact protected resource and the one profile bound to its process. |
| Operation permission | Read access, or explicitly approved mutation operations; no implicit elevation. |
| Disclosure permission | Approved recipient, categories/classes, purpose/scope, and consent-policy version. |
| Lifetime | Remembered approval or grant expiry, revocation revision, and current unlock-lease identity. |

These are semantic requirements, not a new public table or token format.
Transport middleware builds the context from validated evidence. Tool arguments,
`clientInfo`, session IDs, forwarded user headers, and agent statements cannot
create or broaden it.

### Operation policy

| Operation | Remote rule |
| --- | --- |
| Financial/profile reads, reports, safe SQL | Require read permission plus output disclosure authorization. |
| Business mutations | Denied by default. Require an explicitly approved operation set and every existing domain safeguard. |
| Destructive or confirmation-required mutations | Also require one current, single-use confirmation for the exact operation. |
| Owner enrollment, remote grants, key/unlock administration, profile creation/switching | Local operator only. |
| Credential management, arbitrary filesystem access, imports/exports using caller-chosen paths or destinations | Not admitted by a general read/write grant. Remain denied unless separately specified and reviewed. |
| Prompts, resources, errors, progress, elicitation, downloads | Any data they disclose is subject to the same identity and egress policy. |

The standard registry remains the discovery surface. An advertised tool or a
`readOnlyHint` is not authorization. Multi-operation tools must authorize the
selected operation and its arguments, not merely the tool's top-level name.
Unknown or newly registered operations are denied remotely until classified by
the operation policy. This prevents future registry growth from widening access.

### One assistant connection per profile

Use the same profile resource, OAuth connection and server-held grant across chat and
AI Data. Verify the assistant and owner independently. A client-supplied label,
prompt or UI mode cannot select permissions. Never transfer approval to another
client, connection or profile. Credential refresh preserves the original limits.

Extend the [report consent flow](remote-consent-gate.md) to financial operations.
Show the verified assistant, profile, disclosures and supported changes before
Allow. A disclosure record alone never permits a mutation. Recheck the operation,
current grant and disclosure at their enforcement points. Require fresh review
for wider terms. Sharing a connector with AI Data adds no authority.

Reporting tools and dashboard refresh queries stay read-only. A shared
credential can also invoke separately classified write tools within its grant.
MoneyBin cannot guarantee that a host artifact will only request reads.
Explain this at approval. Never infer permission from presentation alone.

### Financial writes and parity

For self-hosted Public Beta, prove a report read and a representative financial
write through the normal owner flow in both supported web clients. For example,
create a category in a synthetic profile, verify the saved result and audit
record, then prove revocation blocks a second change. A test-injected grant
does not establish owner consent.

Full parity is a separate follow-up. Compare each financial operation and
argument variant with local MCP, including transactions, accounts, investments,
reconciliation, refresh and undo. Reuse domain validation, audit, disclosure,
confirmation and retry rules. Deny unclassified operations. Keep credentials,
access administration and arbitrary host paths outside the assistant grant.
Preserve exact human confirmation for high-impact changes. If the client cannot
obtain it, refuse the operation and give the owner a local path.

Use [database writer coordination](database-writer-coordination.md) for local
DuckDB. Open reads in read mode and coordinate mutations through the same
services as local MCP. Transport does not determine whether a financial
operation can write. A future service using MotherDuck must preserve these
authorization rules. No storage migration is required for this contract.

## 4. Consent and data release

Before Medium/High data leaves, the owner sees the recipient, profile, data
categories, intended scope/purpose, duration, and the fact that the cloud service
can retain results. Critical fields remain masked. Authentication and a generic
"connect" approval do not substitute for this disclosure decision.

The local browser remembers Allow for the exact verified connection and
reviewed terms until revoked. A new connection requires its own approval.
Existing timed grants keep their expiry. Calls within a grant need no fresh
prompt each time. An agent cannot create a remembered grant by reporting that
the owner agreed. Scope expansion or an incompatible consent-policy change
requires renewed owner approval. Revocation is available locally at all times.

Apply the gate before execution when the operation has a known disclosure floor,
and before emission using the actual classified output. Cover dynamic SQL,
report parameters and lineage, partial-error payloads, and values in elicitation
text. Validate every serialization/egress route; a filtered `structuredContent`
alongside unfiltered text is a disclosure failure.

Without permission, return a content-free refusal with a safe path for the owner
to authorize access. A documented, independently useful lower-sensitivity result
may be returned only when it remains truthful and explicitly indicates its
reduced scope. Do not silently substitute synthetic financial values or call
rounded amounts a complete report. Unclassifiable output fails closed.

Both live and snapshot ingestion can send data to a cloud service. Revoking
access prevents later disclosures; it cannot recall already delivered data.
Existing local stdio consent behavior is not silently changed by this remote
contract. Shared policy changes must state and test their local effect.

## 5. Unlock, revocation, and confirmation lifecycle

Identity login does not decrypt the database. The local operator unlocks the
profile and chooses Resume for the monitored Mac session. An optional
time limit can end access earlier. Lock, sleep, logout, user switch, loss
of the session monitor or worker exit ends access. Returning to the Mac
requires a fresh local Resume. The assistant approval survives this pause.
A cached key or
an available OS secret store does not itself authorize a remote request.

| State/event | Required behavior |
| --- | --- |
| Remote access disabled | No protected operations; local stdio remains usable. |
| Auth configured, profile locked | Discovery/login may operate; no profile data or mutations. |
| Active grant and unlock lease | Only their intersecting permissions apply. |
| Grant or lease expires | Refuse further data release and mutation; no automatic renewal by an agent. |
| Revoke grant | Invalidate future calls, associated refresh authority, and pending confirmations. |
| Lock, disable, or process restart | Invalidate the unlock lease; a local owner action is required to resume. |
| Identity/state recovery | Re-enrollment may be required; never silently rebind the owner or restore revoked authority. |

Check current policy before dispatch, before output release, and at the mutation
commit boundary. Serialize revocation with these boundaries: after revocation
acknowledges completion, no affected operation may newly commit or release data.
An already committed operation remains committed, and already transmitted bytes
cannot be recalled. Cancellation/timeouts must not allow a background writer to
commit after its authorization has been withdrawn.

Bind confirmations to owner, client/grant, profile, unlock/authorization revision,
operation, exact arguments, resolved targets, and blast radius. Existing timeout
and replay protections remain. A confirmation from another connection, profile,
or earlier unlock cannot authorize a mutation. Approval occurs outside an open
database transaction. Unsupported client approval flows refuse safely.

The initial JSON transport refuses confirmation-required mutations before
requesting approval or issuing/redeeming a confirmation token. Approved category
creation and activation changes can proceed; category deletion that requires
human confirmation remains a local operation until a reviewed remote approval
flow is available.

Stop the profile worker when dropping its in-process key/connection references
is necessary. Do not promise reliable zeroization of Python-managed memory or
introduce new plaintext key persistence. Preserve the accepted recovery design.

## 6. Deployment and operator contract

The supported self-host path runs MoneyBin under the local owner's OS account,
preserving filesystem and secret-store access. The proposed Pocket ID companion
uses a native executable with durable identity storage separate from financial
data and other profiles' authentication state. Each configured profile has its
own identity enrollment, issuer, client credentials, signing/storage keys, token
store, and recovery/backup scope. Reuse installed executable files, not live
identity processes or mutable authentication databases. One-time setup per
profile establishes the stable HTTPS identity origin before
passkey enrollment, the pinned owner, backup authentication/recovery, and the
proxy callback. Complete bootstrap privately before publishing login routes.
Production setup must not use demo credentials or auto-approved device login.

Before Pocket ID first starts, confirm the saved private Tailscale routes and
node identity. Store the node ID and Pocket ID encryption key together in the
profile’s versioned `remote-mcp:enrollment` SecretStore entry. Bind it to the
deployment digest and upstream client ID. Keep the OAuth credential separate.
Only a newly created setup journal permits a single enrollment write, followed
by exact readback. Resume and ordinary startup only read this record. Missing,
changed or inaccessible enrollment requires local recovery. Never replace the
key automatically or read it from an environment variable.

### Guided setup and first connection

Provide one guided setup per profile. The owner selects the profile, explicitly
enables remote access, completes the chosen HTTPS/ingress setup, enrolls the
profile's identity, and connects the resulting MCP URL in Claude. MoneyBin
installs/configures the tested identity dependency, generates and stores secrets,
registers the OAuth application/callback, and validates endpoint ownership.
The normal workflow must not require copying client secrets between admin screens
or manually starting Pocket ID. Use supported provisioning interfaces; do not
replace the identity provider's enrollment or authentication implementation.

Public reachability remains an explicit setup dependency. The wizard must explain
the chosen hostname/tunnel account requirements and verify the stable identity
origin before enrollment. Keep first-owner bootstrap private at that origin;
ordinary local MCP use does not authorize publishing a listener. A failed or
interrupted setup must be safe to resume without duplicating accounts or losing
existing profile data, and must not leave an open public enrollment surface.

#### Automatic browser handoff to the localhost wizard

MB-397 owns the authenticated loopback session, anti-CSRF checks and review UI.
The trusted launcher generates a fresh server-only `secrets.token_urlsafe(32)`
attempt and calls `RemoteOperatorClient.begin_pairing` with that attempt, the
current worker generation and the wizard's exact `http://127.0.0.1:<port>`
origin. A worker accepts one pending attempt. Only the returned one-use proof
goes in a top-level form POST to the configured MCP origin's `/setup/pair`.
Send exactly `proof=<value>` as `application/x-www-form-urlencoded` within 60
seconds or the shorter authorization deadline. Keep all proofs out of URLs,
logs, persistent storage and MCP. Use a dedicated local handoff document with
`strict-origin` referrer policy and restrict form-action to that endpoint.
The [Fetch origin algorithm](https://fetch.spec.whatwg.org/#append-a-request-origin-header)
can send a null Origin for form submissions under `no-referrer`. Reject missing,
null, duplicate and foreign origins. The ordinary wizard keeps its own stricter
policy. Do not enable CORS or redirect the submission.

A successful POST returns 204 with a short-lived Secure, HttpOnly, SameSite=Lax
`__Host-` cookie and no response data. Use the same browser for the subsequent
top-level OAuth navigation. A competing authorization in that browser invalidates
pairing. Bind at authorization creation, verify continuity through SDK consent
and callback, and correlate the exact code with the verified exchange. The
launcher polls `take_review_connection` privately and consumes the receipt once.
On abandonment use `cancel_pairing`. On expiry, ambiguity or a lost receipt,
restart pairing without selecting a catalog entry. No pairing step grants
financial access or unlocks a profile. Keep the single owner sharing decision
inside connection setup. Verify browser form, cookie and provider behavior on
the target system before claiming live compatibility.

Show the verified recipient, profile, data classes, supported changes,
exclusions and duration together. One Allow or Decline covers connection
review and sharing. Avoid permission checklists and a second MoneyBin approval.
Keep provider OAuth consent, local Resume and transaction-specific confirmations
distinct. Require a new review before expanding existing terms.

Harness and foreground CLI entry points use the same profile deployment
lifecycle. Identity enrollment, endpoint configuration, and saved client
connections persist between sessions. Execution and local unlock authority do
not. Later sessions skip provisioning and connector setup, but still require
current grants and an explicit local unlock lease.

### Passkeys, Touch ID, and recovery

Use Pocket ID's supported passkey login rather than introducing a MoneyBin login
password. Require authenticator user verification. On compatible hardware and
browsers, macOS can verify passkey use with Touch ID; other supported choices
include a security key or password-manager authenticator. Native OS verification
may require a device PIN or system password, so do not promise that every login
uses a fingerprint or that no password prompt can appear.

Pocket ID stores the public credential; the authenticator controls the private
key. Apple-managed passkeys may sync through iCloud Keychain. Describe this as
the owner's credential-storage choice, not a guarantee that all authentication
material stays on this Mac. Each profile requires its own enrollment even when
the owner uses the same authenticator. Encourage a backup authenticator and
document the tested local operator recovery procedure without exposing recovery
codes or links through chat, MCP results, or logs.

Passkey authentication does not release a database encryption key or create a
remote unlock lease. Existing OS Keychain storage is not evidence that key
retrieval requires Touch ID. Mandatory biometric key release would be a separate
macOS integration and needs its own reviewed recovery and custody contract.
The setup experience may guide login, disclosure approval, and local unlock in
sequence, but must not equate them or promise a single biometric gesture for all
three. Cancellation or failure at any gate leaves financial access denied.

### First-time Claude Desktop connection flow

This proposed flow assumes MoneyBin is installed and the profile is registered
with Claude Desktop. Initial installation may require reloading or restarting
Desktop. The local stdio connection and the account's remote connector are
separate mechanisms: remote connector requests originate in Anthropic's cloud,
including when the user is working in Desktop. A successful connection does not
establish native Claude Data compatibility; the companion spec owns that gate.

```mermaid
flowchart TD
    A["Claude Desktop is open"] --> B["Desktop starts MoneyBin MCP<br/>for the configured profile"]
    B --> C{"What does the user need?"}
    C -->|"Local MCP tools only"| L["Use local stdio connection<br/>No Pocket ID or public endpoint<br/>Local permissions still apply"]
    C -->|"Live analysis in Claude Data or cloud connector"| D{"Remote access configured<br/>for this profile?"}

    subgraph Setup["One-time setup for this profile"]
        E["User opens trusted local setup<br/>and enables remote access"]
        F["Choose and configure stable HTTPS addresses<br/>Complete tunnel or domain setup"]
        G["MoneyBin prepares this profile's<br/>HTTP server, Pocket ID, and private auth storage"]
        H["Browser opens protected owner enrollment<br/>User creates account and passkey"]
        I["Approve passkey creation with Touch ID<br/>or another supported authenticator<br/>Offer backup authenticator enrollment"]
        J["MoneyBin binds the owner and OAuth application<br/>Checks configuration, then enables public endpoints"]
        E --> F --> G --> H --> I --> J
    end

    D -->|"No"| E
    D -->|"Yes"| K["Start or continue this profile's<br/>independent deployment"]
    J --> K

    subgraph Connect["Connect Claude once"]
        M["User adds the profile's MCP URL<br/>in Claude custom connectors"]
        N["Claude starts OAuth authorization<br/>Browser opens this profile's Pocket ID"]
        O["Sign in with passkey / Touch ID<br/>Existing valid login may be reused"]
        P["Complete OAuth consent and MoneyBin approval<br/>Review profile, disclosures, changes and duration"]
        Q["Local owner resumes access<br/>for this Mac session or a shorter time"]
        M --> N --> O --> P --> Q
    end

    K --> R{"Claude connector already saved?"}
    R -->|"No"| M
    R -->|"Yes"| S["Reconnect and reauthorize if needed<br/>Obtain a current local unlock lease"]
    S --> T["Claude cloud sends authenticated HTTPS requests"]
    Q --> T
    T --> U["MoneyBin checks identity, profile, grant,<br/>disclosure policy, and unlock lease"]
    U -->|"Allowed"| V["Return approved data<br/>Claude Data can query or refresh<br/>once native compatibility is verified"]
    U -->|"Denied"| Z["No financial data or mutation<br/>Show safe owner action"]
    V --> W["Owning MoneyBin MCP session ends"]
    W --> X["Stop only this profile's deployment<br/>Invalidate unlock lease<br/>Saved snapshots remain usable"]
```

Session shutdown applies at every stage, including setup, refusal, and locked
states. The final diagram edge illustrates the successful path, not a condition
that cleanup waits for a successful query. Foreground CLI launch replaces the
Desktop startup nodes; enrollment, cloud connection, and authorization remain
the same with Desktop closed.

### Branding and native authentication UI

Apply the [MoneyBin design system](../../design-system/readme.md) to MoneyBin-owned
setup, disclosure-consent, and unlock screens. Configure Pocket ID through its
supported branding surfaces: application name, light/dark logo assets, favicon,
and an approved accent color. Provision those assets/settings automatically per
profile; users should not need to theme each installation manually.

Pocket ID's single accent setting does not reproduce MoneyBin's separate brass,
gilt, and verdigris roles. Verify its actual use for buttons, links, focus, and
contrast in both themes before choosing the mapped token. Do not introduce
decorative background imagery. The current documented branding controls do not
establish support for custom fonts, component geometry, or arbitrary layouts;
do not claim full design-system conformity for the provider-owned screens.

Keep the upstream Pocket ID frontend. No frontend fork, reverse-proxy CSS/HTML
injection, or replacement passkey implementation is part of this feature. A full
theme would require a separately evaluated upstream-supported extension. Browser
and OS passkey/Touch ID dialogs retain their native appearance; never imitate
them in MoneyBin UI or conceal the authenticating origin.

### Session-owned lifecycle and launch modes

Remote availability follows the running MoneyBin MCP session. Support two launch
modes with the same profile, authentication, consent, and shutdown contract:

- **Harness launch:** a local harness, including Claude Desktop, starts MoneyBin
  MCP. After explicit local setup enables remote access for that profile, startup
  starts its profile-owned companions and publishes its authenticated endpoint. No
  separately running terminal is required.
- **CLI launch:** the owner explicitly starts foreground authenticated serving
  with `moneybin mcp remote serve`. The command starts the profile's companions,
  reports the stable HTTPS MCP URL and access/lock state, and remains
  running while Claude web connects. Claude Desktop and a local stdio client are
  not required. Ctrl-C or process termination ends that session's remote access.

The macOS lifecycle adapter uses the maintained PyObjC Cocoa bridge for
workspace sleep, wake, and session changes. Screen-lock invalidation uses the
distributed notification also used by Electron; that notification is an
undocumented Apple interface. Support requires version-specific acceptance
tests for actual screen lock, sleep/wake, observer failure, and both launch
modes. Session switching or synthetic notification delivery alone is not proof
of screen-lock detection. Unlock, wake, or session activation never restores a
remote lease; the owner must approve a new one locally.

Neither mode requires an independently enabled always-on MoneyBin service.
Local-only stdio startup remains the default and does not publish remote access.
The authenticated command rejects `--insecure`. It reports readiness only after
the guardian verifies the locked worker and profile-specific HTTPS ingress.

Startup does not renew an unlock lease or grant approval. On harness disconnect
or stdio EOF in harness mode, or process exit or explicit stop in either mode,
that session loses remote authority, its endpoint stops serving protected
operations, and its unlock lease and pending
confirmations are invalidated. Orphaned workers must not retain authority after
their owning session dies. Crash detection has a finite, tested liveness bound;
expiry must enforce the same dispatch/output/commit barriers as revocation.
Starting a new session requires the existing local owner-controlled unlock flow.

Harness and CLI sessions running different profiles must work concurrently,
including mixed launch modes. Each profile owns a separate MoneyBin HTTP server,
listener, Pocket ID process, and HTTPS endpoint configuration. There is no shared
MoneyBin HTTP gateway, cross-profile request router, or first-session/last-session
service coordinator. Each session starts and stops only its own deployment.
The cost is additional processes and separate identity enrollment/recovery per
profile; the benefit is independent lifecycle and application failure handling.

For macOS, supply verified, unmodified upstream Tailscale executables through
MoneyBin's distribution. MoneyBin owns signing, security updates, and rollback;
Homebrew is not a prerequisite. Each profile runs its own helper with private
state and sockets, independently of a personal Tailscale installation. Final
artifact verification and native acceptance gate distribution.

Both entry points use the same guardian bundled in the Mac release. Verify
`mcp/remote/native/moneybin-guardian` against the SHA-256 digest embedded in
the release before requesting a one-shot user job. Never search PATH or use
a digest supplied by profile settings. A missing pin or executable disables
remote startup. Local stdio remains usable. A sandbox that denies the private
Unix socket or per-user job manager cannot run the remote session. Verify both
in the target launcher before claiming support. No general sandbox exception
is assumed.

The isolated guardian verifies the release digests of Pocket ID, Caddy and
both Tailscale executables before reading the enrollment. The release also
supplies the allowed Pocket ID static assets. Pocket ID’s embedded actor needs
a loopback UDP port. Verify the actual binding and concurrent profile isolation
on each supported Mac runtime before release.

`scripts/build_mac_wheel.py build` adds the programs to a finished
platform-independent wheel and writes a second one tagged for Apple silicon and
macOS 13 or later. The Python in both is identical. It compiles Tailscale and
Caddy from their tagged Go modules, because Tailscale publishes no standalone
Mac programs, and downloads Pocket ID's own signed release file. It refuses any
program whose digest differs from `mcp/remote/release_pins.py`. To change a
version, edit it in the script and run `scripts/build_mac_wheel.py pin`, which
checks Pocket ID's build attestation and regenerates the digests and asset list.
The guardian is a short launcher for the installed environment's interpreter.

Homebrew on macOS, the Claude Desktop bundle and the release files all carry
this wheel. Linux installs the platform-independent one. `scripts/install_main.sh`
builds the same wheel from `main` for testing before a release.

Run `python -I scripts/check_remote_bundle.py` with the interpreter containing
the candidate MoneyBin package and its remote dependencies. The check reads
the installed package, compares all five binaries with the embedded digests
and validates the static asset paths. It never launches a helper or reads a
profile. A source build without the Mac payload should fail this check.
Release provenance, code signing, asset completeness against the Pocket ID
build and native lifecycle acceptance require separate evidence.

Each profile retains stable, opaque public resource and identity URLs across
restarts, with distinct HTTPS origins between profile deployments. The ingress
recipe must establish supported hostnames or explicit ports; differing paths
on a shared MoneyBin HTTP server do not satisfy this deployment contract.
Local ports or sockets are allocated without collisions and remain distinct
from the saved public identity. Discovery, challenges, callbacks, and audience
validation must work for the chosen URL layout. A token or identity session for
one profile cannot authorize another, even when the operator uses the same
authenticator for separate enrollments. Endpoint identifiers are not secrets.

The Pocket ID reference requires a distinct identity hostname per profile.
Its host-scoped session cookies use fixed names and the root path; different
ports on one hostname do not isolate browser cookies. A port-based ingress
recipe must demonstrate separate identity hostnames rather than treating
distinct origins as sufficient cookie isolation. See
[HTTP cookie isolation](https://httpwg.org/specs/rfc6265.html#weak-confidentiality).

Endpoint reservation and any ingress publication/removal must be atomic and
owned by a specific live session. An old session cannot remove a replacement's
binding, and stale ingress cannot forward to another process after a local port
is reused. A second publisher for an already-owned profile resource must report
an ownership conflict rather than replace the active binding; its local stdio
use need not be disabled. Do not silently select a new public URL on conflict.

When a session ends, its MoneyBin-owned HTTP/identity/ingress processes stop;
durable profile identity and configuration remain for the next launch. Crash
cleanup must cover orphaned companions as well as the worker. Stopping, failing,
or recovering one profile's identity service must not change another profile's
authentication state or process lifecycle. A common OS, network connection, or
operator-managed tunnel service can still be a shared failure dependency; this
does not promise isolation from local compromise or machine-wide failure. Never
stop the user's Tailscale daemon or modify unrelated ingress configuration.

### Exposure and operation

Expose only required MCP/OAuth/login routes through a restricted HTTPS ingress.
Keep identity administration/management, operator controls, metrics, files, and
logs private. Bind backends to loopback or private service networking; validate
canonical hosts, issuers, redirects, browser origins, and trusted-proxy headers.
First-run profile creation must not be reachable through the public listener.
This includes companion internal listeners: configure Pocket ID's actor
listener independently for each profile and keep it private, even when its
HTTP listener uses a private Unix socket.

Tailscale Funnel is the selected optional self-host ingress recipe. It supplies public reachability,
not owner identity. Tailscale Serve can support private operator access but cannot
be the sole path for cloud MCP clients. Ordinary public HTTPS reverse-proxy
deployment must also work. Never expose the existing sync-server local
auto-approval flow through either path.

Any supported ingress recipe must preserve independent profile HTTP deployments
and document its concurrent-profile limit. Funnel currently restricts public
listeners to ports 443, 8443, and 10000 and tailnet DNS names; its macOS variant
and multi-profile endpoint configuration require validation. Do not reintroduce
a shared application gateway to work around those limits. If a recipe cannot
meet this contract, keep it unsupported and document a tested alternative.

The standard recipe uses an independent ordinary-user `tailscaled` process for
each profile, with userspace networking, durable node identity, an explicit
profile LocalAPI socket, and separate provider state. One node exposes MCP and
identity on distinct allowed HTTPS ports; different profiles use different node
DNS names. Pocket ID administration remains private. MoneyBin never addresses
the default system Tailscale socket.

During explicit setup, the owner authorizes administrator CLI commands against
that profile's daemon to persist forwarding to fixed private Unix sockets. This
does not grant ongoing sudo access or install a root MoneyBin service. Routine
launches read and validate the saved node identity and exact forwarding map;
they do not rewrite it. The custom `tsnet` companion is not part of this recipe.
Actual administrator setup and end-to-end native acceptance remain release
gates, separate from source inspection and synthetic tests.

Private backend readiness precedes daemon startup because persisted forwarding
can resume as soon as the node comes online. Profile ownership covers startup,
child lifetime, reaping, and inode-checked socket cleanup. Surviving companions
retain the ownership lock; an unsafe orphan prevents replacement startup rather
than allowing another deployment to reuse its sockets. Owner-pipe expiry denies
authority and stops the session; neither a heartbeat nor process restart
creates a new unlock lease.

After a crash, a leftover control socket can block startup. Stop the owning
session and check that its helpers have exited. If startup still fails, keep
remote access off and request recovery help. Deleting a socket by name can
disconnect a different running session.

Local privacy revocation withdraws every remote grant for the selected profile
when `mcp-data-sharing` is revoked, regardless of the named legacy AI backend.
The ledger update remains backend-specific. Revoke-all confirms withdrawal
before opening the database, then retains its exact selected-grant confirmation.
Remote withdrawal stays effective if the ledger is locked, fails, or is later
cancelled. Local MCP first uses human elicitation for this database-independent
withdrawal, then retains exact ledger confirmation; clients without elicitation
are directed to the local privacy CLI. Private control checks the immutable
deployment identity before mutation and in its durable acknowledgment.

All tunable configuration belongs under `MoneyBinSettings`; secrets use
`SecretStore`. Startup must validate the profile, owner binding, public resource
URL, provider metadata, encrypted auth-state storage, and enforced limits before
accepting protected requests. An incomplete configuration fails closed. The
authenticated path must not fall back to `--insecure` or accept that flag as a
policy bypass. Stdio remains available without installing/running Pocket ID.

The operator must be able to inspect effective profile/resource binding, grant
state, lock state, and exposure; enable/disable access; revoke one/all grants;
and rotate/recover authentication state. Reuse the existing `mcp`/`privacy`
operator namespaces rather than exposing new MCP administration tools. Exact
command spelling belongs in the reviewed surface contract before implementation.

`moneybin mcp remote disable` stops the selected profile deployment and persists
`mcp.remote.enabled: false`. Serialize settings writers and startup using the
same profile configuration lock. Reject effective configuration overrides that
force enablement before sending STOP. A STOP acknowledgement proves intent;
exclusive deployment ownership proves that the previous processes exited.
Use a stable lifetime lock under the profile's canonical parent directory in
addition to the configurable state-directory lock. Every owned child inherits
the lifetime descriptor, so changing configuration or recreating a profile
directory cannot hide a surviving deployment. Acquire configuration ownership,
then profile lifetime ownership, then state-directory ownership.
Save atomically, synchronize the file and its directory, and verify both the
saved value and fresh effective settings while ownership remains held.

Startup checks the saved disable setting under the same ownership before any
companion, worker, or ingress starts. An explicitly saved `false` vetoes remote
startup even when a later process supplies a positive environment override;
reenablement requires an explicit settings change. Disable preserves grants,
identity, local stdio, and financial data. Report unverified shutdown separately
from a stopped deployment whose durable disable could not be verified. A failed
durability check must not report success or restore enablement.

Each profile stores grants and OAuth records in one owner-only
`authority/authority.fernet` file. MoneyBin bounds the encrypted file before
reading it and authenticates it with Fernet before parsing JSON. Updates sync
the temporary file, atomically replace the document, sync the directory and
verify the result against the revision in the secure store. Interrupted writes
leave remote access blocked until recovery. OAuth expiry survives restart.

**Earlier test connections require fresh remote setup.** MoneyBin refuses
legacy cache directories without opening, migrating or deleting their contents.
Use a fresh remote deployment and reconnect clients. No financial database
reset is needed.

Protect proxy signing keys, OIDC client secrets, stored tokens, and browser/session
state with maintained encrypted storage. Keep authentication recovery separate
from financial-data recovery. Restore must invalidate grants unless current
revocation state is demonstrably preserved; restoring an old backup cannot revive
a revoked token. Document tested versions, startup/reboot, backup/restore,
rotation, and clean removal without deleting profile data.

## 7. Abuse resistance, audit, and observability

Bound authentication/registration attempts, request bodies, result bytes, request
rate, concurrency, authorization-transaction storage, and query duration. Use
finite validated settings and test every boundary. Preserve the current database
locking and cancellation contract; a busy database produces actionable refusal,
not an unencrypted mirror or lock bypass. Do not trust proxy source addresses as
the sole rate-limit key or authentication evidence.

Audit grant/consent decisions, denial reasons, operation IDs, safe client/profile
IDs, sensitivity classes, counts, timestamps, and revocation events. Application,
ingress, and identity-service logs must exclude secrets, authorization codes,
token-bearing URLs, result values, SQL literals, and sensitive labels.

Repeated identical denial events are coalesced for 60 seconds within each
profile process, using only the closed reason/operation vocabulary. Metrics
count every refusal. Grant decisions and completed revocations are not
coalesced; denial floods cannot require one audit append per rejected request.

Use `metrics/registry.py` for authorization and consent denials, locked-profile
denials, revocation, rate limiting, request duration, and in-flight request counts.
Use bounded reason/operation labels; never financial data, tokens, user-defined
text, or per-user/profile/grant IDs as metric labels. Keep metrics access private.

## Threats and acceptance criteria

| Threat or failure | Required evidence |
| --- | --- |
| Internet caller reaches local service | Unauthenticated requests cannot discover profile data or invoke operations; HTTP challenge/discovery works. |
| Valid identity, wrong owner/client/resource/profile | Every mismatch is denied, including concurrent requests to two enabled profiles. |
| Stolen/replayed authorization or confirmation | PKCE/state/redirect tests, token audience checks, replay rejection, and revocation tests pass. |
| Agent expands its own authority | Grant/owner/key/profile administration and argument-based privilege escalation are denied. |
| Data bypasses consent | Static/dynamic outputs, text/structured results, resources, errors, prompts, and any file delivery are covered. |
| Revocation races query or write | No new release/commit after acknowledged revocation; already committed outcomes remain auditable. |
| Machine sleeps, locks, restarts, or identity state is restored | Access fails closed and resumes only under the documented owner-controlled lifecycle. |
| Harness owns remote availability | Desktop-started MCP needs no separate terminal; EOF, normal exit, kill, and orphan expiry remove remote authority without reviving an unlock lease on restart. |
| CLI owns remote availability | With Desktop closed and no stdio client, foreground serving supports a real Claude web connection; Ctrl-C/termination removes its remote authority and restart requires a current local unlock lease. |
| Concurrent sessions publish different profiles | Two harnesses, two CLI sessions, and mixed launches succeed with distinct stable resources and backend bindings; cross-resource tokens fail; stopping either leaves the other's login, refresh, and queries working. |
| Independent profile deployments | Verify separate HTTP listeners, identity processes/databases, secrets, and public origins; stopping, crashing, or recovering profile A leaves profile B's login, refresh, queries, and state unaffected. |
| Profile-owned companion cleanup | Every session exit, including a crash, stops or reaps only its own companions; no shared-service reference count or unrelated tunnel shutdown is required. |
| Guided setup and repeat use | A clean profile completes private bootstrap, passkey enrollment, callback registration, and cloud connection without manual client-secret copying; interrupted setup resumes safely and later sessions reuse configuration without renewing unlock authority. |
| Passkey verification and recovery | Verify required user verification, supported Touch ID/alternative-authenticator flows, backup enrollment, and local recovery; identity recovery cannot unlock the database or revive revoked grants. |
| Login and unlock remain distinct | Successful passkey login with a locked profile returns no financial data; cancelled consent or unlock cannot become a grant or lease. |
| Supported branding | Provision name, light/dark logos, favicon, and accent through supported interfaces; check contrast, focus, and visible origin without changing native authentication dialogs or provider frontend code. |
| Endpoint collision or stale cleanup | Duplicate resource ownership, delayed cleanup, crash/restart, and local-port reuse never replace or expose another profile; saved resource URLs remain stable. |
| Malicious client metadata or oversized input | SSRF/redirect attacks and configured resource limits are rejected without sensitive logs. |
| Cloud client lacks an approval capability | Safe refusal; no agent-asserted approval fallback for remembered grants. |
| Disable/rollback | Local operator stops remote access and proves local stdio/profile data remain usable. |

Release additionally requires a clean self-host setup without a MoneyBin Cloud
account, real Claude and ChatGPT web read and consented-write trials using only
synthetic profiles, and representative operation tests against the existing
service/repository audit boundaries. Passing a token-verifier unit test alone
does not establish client interoperability or safe remote access.

## Spec readiness and related contracts

Before this draft becomes `ready`, review the operator command/configuration
surface, the initial admitted mutation-operation set, grant persistence and
recovery semantics, and the tested provider/client registration configuration.
Specify the per-profile public URL/discovery/callback layout, companion
supervision, atomic endpoint ownership, and finite crash-detection bound before readiness. Test
the actual ingress recipe with two profiles; distinct local ports alone do not
establish collision-free remote access.
These are spec refinements; implementation tasks and file-by-file plans are not
part of this document. Numeric abuse/lifetime defaults must be recorded with
their rationale before release. Remembered report approval never extends
OAuth credentials or substitutes for an active local session.

This spec replaces the older hosted-only/provider-proxy recommendation and
blanket live-local tunnel prohibition in [AI client compatibility](ai-client-compatibility.md).
It does not claim the current unauthenticated transport is safe to expose.
Native AI Data behavior and any snapshot transfer extension are owned by the
companion integration spec and cannot hold up the generic transport contract.

## Protocol references

- [FastMCP OIDC proxy](https://gofastmcp.com/servers/auth/oidc-proxy) and
  [OAuth proxy](https://gofastmcp.com/servers/auth/oauth-proxy).
- [Keycloak MCP support](https://www.keycloak.org/securing-apps/mcp-authz-server).
- [Pocket ID installation](https://pocket-id.org/docs/setup/installation) and
  [configuration](https://pocket-id.org/docs/configuration/environment-variables).
- [Pocket ID sign-in methods](https://pocket-id.org/docs/guides/sign-in-methods),
  [account recovery](https://pocket-id.org/docs/troubleshooting/account-recovery),
  and [branding/provisioning API](https://pocket-id.org/docs/api/endpoints).
- [Apple passkeys on Mac](https://support.apple.com/en-gb/guide/passwords/mchl4af65d1a/mac).
- [FastMCP Auth0 integration](https://gofastmcp.com/integrations/auth0).
- [Claude custom connectors](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp).
- [OpenAI MCP authentication](https://developers.openai.com/plugins/build/auth).
- [Tailscale Serve identity](https://tailscale.com/docs/features/tailscale-serve#identity-headers)
  and [Funnel](https://tailscale.com/docs/features/tailscale-funnel).

Provider behavior was checked on 2026-10-30. Revalidate the supported versions
and complete client flow when accepting the concrete integration configuration.
