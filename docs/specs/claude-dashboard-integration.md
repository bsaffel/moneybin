# Claude Dashboard integration

> Type: Feature
> Status: draft
> Address: M3P — native Claude Dashboard integration.
> Companions: [Authenticated remote MCP](authenticated-remote-mcp.md),
> [Export bundles and report delivery](export.md),
> [Dynamic reports](reports-dynamic.md),
> [Agent visualization](agent-visualization.md),
> [Privacy and AI trust](privacy-and-ai-trust.md).

## Outcome

An owner can use MoneyBin data in native Claude Dashboards in two modes:

| Mode | Where data is read | Connection to MoneyBin |
| --- | --- | --- |
| Live | The owner's running MoneyBin profile, through authenticated remote MCP | Required for new queries/refreshes. |
| Snapshot | An approved dataset persisted in the private cloud Artifact | Required only if the chosen capture/refresh route uses a connector; never required for subsequent use of captured data. |

A snapshot remains viewable and usable when the owner's Mac is off. It still
requires access to Claude's cloud service; "disconnected" does not mean browser
offline. It contains data, not just saved SQL, a chart image, an expiring link, or
a pointer to a running MoneyBin snapshot-query server.

This contract targets native Dashboards-template artifacts. A custom HTML/React
artifact or MCP App is a different surface and cannot silently replace it.
Native compatibility for either mode remains unverified. The acceptance probes
below decide whether the platform can meet the contract.

## Component boundary

This component owns native Dashboard ingestion, mode/freshness semantics,
snapshot completeness and persistence, refresh behavior, source traceability,
and supported presentation workflows. It owns the Claude-specific compatibility
evidence and user guide.

Remote MCP owns identity, transport, profile binding, scopes/operation permission,
disclosure consent, unlock/revocation, and general remote operation. Live mode
depends on that component. Snapshot mode must have an independently evaluated
local export/file-import route and must not acquire an unnecessary identity-service,
tunnel, or MoneyBin Cloud dependency.

MoneyBin prepares classified financial data. Claude stores, executes, displays,
and shares its Artifact. MCP has no general "save this Claude Artifact" operation.
Do not promise server-enforced Artifact persistence, sharing, or deletion where
MoneyBin has no control.

No new authentication system, report registry, financial schema, MCP tool pack,
REST API, cloud query engine, scheduled refresh service, or general frontend is
part of this feature. The standard MCP registry and envelope remain canonical.

## 1. Supported user workflows

### Snapshot from a local export

The owner selects a report or bounded canonical dataset, creates a local export,
and deliberately uploads the selected data to Claude. The Dashboard stores the
complete approved dataset privately. Reopening and using its supported filters
or calculations does not contact MoneyBin or require the uploaded file to remain
on the owner's disk.

This route reuses the [existing export contract](export.md). File format support
and native-template ingestion are compatibility gates; there is no claim that
any current export format is already accepted by the template. The verified
format and exact import procedure must be documented before marking support.

MoneyBin can disclose what its local export contains, but cannot govern an
owner's subsequent upload or sharing of that file. This route is not protected
by remote-connector grant enforcement. Deleting the local file does not delete
the cloud copy.

### Snapshot through a connector

If native Claude can persist complete data delivered through existing MoneyBin
tools, the owner may capture through the authenticated connector. It requires
the remote consent and unlock contract during capture. The resulting snapshot
must then pass the same disconnected tests as the file-import route.

Treat connector-assisted capture as an optional convenience until proven.
`export_run` currently returns a local/Sheets receipt; its filesystem path is
not downloadable by Claude. Do not expose local directories or add a public
blob endpoint to turn that receipt into file transfer. Any required new transfer
surface needs an explicit amendment with its data, auth, size, and expiry contract.

### Live queries

The owner enables the profile's read-only authenticated connection and asks
Claude for a native Dashboard. Claude queries MoneyBin through its cloud
connector. MoneyBin's process and ingress must be available, and both the
connection grant and local unlock lease must be valid.

The [first-time connection flow](authenticated-remote-mcp.md#first-time-claude-desktop-connection-flow)
and guided profile setup belong to remote MCP. Use its read-only Dashboard grant
preset; passkey login does not substitute for disclosure approval or local
unlock. This integration adds no separate identity enrollment or login UI.

Remote availability follows that profile's running MoneyBin MCP session. The
owner can launch it through Desktop, without a separate terminal after setup,
or explicitly serve it through the foreground CLI and connect from Claude web
with Desktop closed. Both modes use the same authenticated endpoint and policy.
Closing the owning session removes live access to that profile; another harness
or CLI session running a different profile keeps its own HTTP server, identity
service, endpoint, and access. The cloud
connector does not fall back to another running profile or to Desktop's stdio
transport. Reopening the session preserves the saved endpoint but requires a
current local unlock lease. Previously captured snapshots remain independent.

The connection exposes existing report/query capabilities; this feature adds
no permission to mutate the ledger, refresh imports, manage credentials, or
broaden disclosure. Queries may use the standard catalog or safe SQL surface
within the approved operation and classification policy.

### Mode changes

Moving from live to snapshot is an explicit capture, with its scope shown.
Moving from snapshot to live requires an authorized connection and a successful
query. An unavailable live source does not silently change the mode. Opening a
snapshot does not query MoneyBin, even when a connector happens to be available.

The mode may be expressed through a documented Claude workflow; this spec does
not assume the platform exposes a programmable mode-toggle control. Visible
behavior, not a particular button, is the acceptance contract.

## 2. Data capture and completeness

One snapshot belongs to one MoneyBin profile and one explicit capture scope.
Scope identifies the report/datasets, filters, date coverage, dimensions,
measures, grain, and permitted interactions. Prefer the smallest complete report
dataset that supports the requested use, rather than uploading an entire ledger
by default.

Reuse `ExportService`, `PreparedExport`, and the existing version-2 export
manifest/dictionary. Related tables must come from one consistent prepared
capture. Independent chart queries at different times must not be described as
a single point-in-time database snapshot.

The captured representation must preserve:

- Capture/export identity, UTC capture time, and source freshness separately.
- An owner-approved profile label and the selected report/dataset scope.
- Complete row counts and checksums for transferred data, with schema/type
  information and sufficient data-dictionary/provenance context.
- Currency and units, accounting sign convention, business dates/reporting
  calendar, missingness, partial-coverage indicators, and applied conversion
  evidence when present in the source result.
- The redaction policy and the data classes actually disclosed.

Manifest fields, labels, SQL literals, and parameters may themselves be sensitive.
Include only approved metadata; a "receipt" is not automatically safe to disclose.
Checksums establish transfer integrity, not the truthfulness of arbitrary
Artifact code or subsequent edits.

Interactive result limits are not export completeness. A capped `reports` or
`sql_query` response cannot become a "complete snapshot" merely by saving it.
Use complete export data, or a proven capture path that detects and accounts for
every page without mixing database revisions. Explicit aggregates may be complete
at their declared grain; they do not support uncaptured transaction drill-down.

On size overflow, missing pages, inconsistent capture, or failed verification,
refuse completion and retain the previous good snapshot. Offer a smaller date
range, fewer dimensions, or an aggregate report. Do not silently drop rows or
introduce another cloud datastore.

## 3. Persistence, refresh, and failure behavior

Snapshot storage is private and self-contained. It holds every dataset needed
for promised interactions without connector requests, external data URLs,
MoneyBin credentials, or source-file paths. The currently documented Artifact
storage limit is 20 MB of text; verify the effective supported mechanism and
budget before selecting a serialization. This is a platform constraint, not a
new MoneyBin export-format constant.

Refresh explicitly captures and imports a new version. Publish a replacement
only after its data and metadata are complete and validated. On failure, the
last good version remains usable with its original capture time. Budget any
temporary replacement storage or use a separate replacement Artifact if that
is the verified platform mechanism. Do not promise atomic updates without
evidence from the actual persistence route.

| Condition | User-visible behavior |
| --- | --- |
| Snapshot opened with MoneyBin off | Captured charts and supported interactions work; capture/source times stay visible. |
| New question needs absent data | Explain the missing scope and require explicit recapture; do not invent rows or silently reconnect. |
| Snapshot refresh cannot reach source | Preserve the old snapshot; report refresh failure without advancing freshness. |
| Live source unavailable/locked | Report unavailable/locked access; any retained chart values remain labeled with their last successful data time. |
| Grant revoked or disclosure denied | No new source data; explain the owner action needed without self-granting. |
| Empty or incomplete source result | Preserve empty/unknown/partial semantics; do not render unknown amounts as zero. |
| A newer source exists | A snapshot remains its captured version until the owner refreshes. |

Captured data survives source disconnection, connector revocation, token expiry,
and local file removal. Revocation cannot retract data already sent to Claude.
MoneyBin must not imply it can delete the Artifact or other retained cloud copies.

## 4. Financial and presentation correctness

Deterministic code owns the numbers. Claude may compose queries, visualizations,
and explanations; the model is not an arithmetic engine or a source of ledger
truth. Live charts must expose the executed query/report and source freshness.
Snapshots retain the capture provenance and explicitly label derived calculations.

Preserve exact decimal representations through transfer and deterministic
calculation; do not silently round-trip financial totals through imprecise
floating-point arithmetic. Do not sum unlike currencies or recompute conversion
rates from model knowledge. Preserve transfer treatment, expense/income signs,
nulls, dates, and source-defined coverage caveats.

Supported filtering and aggregation must be tested against known MoneyBin
results. Snapshot calculations use only captured evidence; balances, cost basis,
FX, or other domain derivations needing unavailable history require a new
MoneyBin result. An AI-authored explanation cites the results it summarizes.

Use MoneyBin's [design system](../../design-system/readme.md) for any supplied
template or authored chart guidance. General chart-ready response improvements
belong to [Agent visualization](agent-visualization.md); this integration does
not require that entire feature or alter shared output contracts without evidence.
No platform-owned rendering capability is assumed controllable by MoneyBin.

## 5. Privacy and permissions

Both modes can disclose financial data to Claude. "Local-first" means MoneyBin
keeps and operates the source database locally; it does not imply cloud queries
or stored snapshots remain local.

Critical fields remain masked. Redacted exports can still contain exact amounts,
dates, descriptions, and other Medium/High data. Connector ingestion uses the
remote consent gate; manual upload is the owner's separate disclosure action.
Grant expansion and snapshot recapture with a broader scope require the
appropriate fresh approval.

Artifacts start private. Never publish or enable shared storage to make a
snapshot persist. Sharing is an explicit owner action in Claude, subject to
Claude's controls. No database key, passphrase, recovery secret, OAuth token,
refresh token, or reusable credential may be embedded in an Artifact.

Native Artifact tools that require approval for every action are documented as
unavailable. A live read grant therefore authorizes its bounded reads ahead of
time. Do not bypass MoneyBin consent or embed destructive/write actions to make
Dashboard refresh work. Snapshot capture/refresh may occur through an explicit
owner-driven chat or file workflow rather than an in-Artifact connector button.

## 6. Native compatibility acceptance

Use synthetic data only. Record the observed Claude surface/plan/version or
date, input format, connector method, dataset size, and retained limitations.
The two modes are evaluated independently.

| Probe | Pass condition |
| --- | --- |
| Native identity | Result uses the native Dashboards template, not an alternative custom artifact or MCP App. |
| File ingestion | A current MoneyBin export plus approved metadata can become a complete private snapshot without remote MCP. |
| Durable snapshot | Close/reopen in a fresh browser session, with MoneyBin stopped and source access removed; charts and promised filters/calculations still work. |
| No hidden source dependency | Where a connector was used, request evidence shows zero MoneyBin calls during snapshot use; no live fetch is needed to reconstruct captured data. |
| Snapshot scope | An uncaptured-data question requests recapture rather than guessing or fetching automatically. |
| Snapshot replacement | Successful refresh installs complete new data; failed refresh preserves the previous capture and time. |
| Native custom-MCP live path | The native template issues a query through the authenticated custom connector and refreshes after a controlled synthetic source change. |
| Availability and revocation | Locked, stopped, expired, and revoked source states fail honestly; stale chart values cannot masquerade as a current successful refresh. |
| CLI-only live source | Foreground CLI serving supports native live queries from Claude web with Desktop closed; stopping the CLI ends live access but preserves saved snapshots. |
| Concurrent profile sessions | Independent HTTP/identity deployments expose distinct profiles in harness and CLI modes; stopping or failing one makes only its live Dashboard unavailable, while the other's refresh and both saved snapshots remain usable. |
| Numerical correctness | Known decimal totals, mixed currencies, transfers, null/partial results, and date boundaries agree with deterministic source expectations. |
| Data size and privacy | Near-limit/over-limit data has explicit outcomes; no silent truncation, public publication, shared-storage workaround, or embedded credentials. |

General Artifact storage documentation and a successful MCP tool call are not
evidence that these native-template probes pass. If the platform cannot meet a
mode's requirements, keep that mode unsupported and bring the exact limitation
back for a scope decision. Do not replace it with a hosted dataset service,
static screenshot, or generic interactive Artifact without explicit approval.

## 7. Observability and completion

Reuse export run/duration/failure metrics for local capture and remote MCP
request/authorization metrics for live access. If an admitted capture adapter is
needed, add capture bytes, rows, completeness failures, and replacement outcomes
through `metrics/registry.py`, using bounded labels and no payload values.

MoneyBin does not observe disconnected Artifact viewing or every cloud refresh
outcome. Do not add telemetry to make it do so, or label bytes sent as proof the
Artifact persisted them. Record only operations MoneyBin can actually observe;
native acceptance establishes the end-user persistence behavior.

The component is complete when both mode contracts pass, the verified import
and live-connection workflows are documented, supported limits are explicit,
and financial/privacy/failure acceptance is reproducible. Snapshot evidence
does not depend on finishing remote MCP when the file route works. Live-mode
release depends on the remote component's security and real-client gates.

## Spec readiness

This draft becomes `ready` only after native compatibility determines the
supported import/persistence mechanism, refresh/replacement procedure, exact
supported interaction scope, and effective data-size budget. Those findings
refine this spec before implementation planning. They do not authorize a new
data-transfer API or a different presentation product by default.

This feature has a separate issue and implementation PR boundary. It is a consumer
of remote MCP, not a requirement that remote MCP become Claude-specific. A spec
does not mandate one large implementation PR; each component can be delivered
through bounded, independently reviewed changes.

## Platform references

- [Claude Dashboards](https://support.claude.com/en/articles/17454700-get-started-with-claude-dashboards): native query-backed template and saved artifacts.
- [Claude Artifacts](https://support.claude.com/en/articles/17153992-what-are-artifacts-and-how-do-i-use-them): storage, sharing, and connector restrictions.
- [Claude custom connectors](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp): cloud-originated connection requirements.

Documentation checked 2026-10-30. These references establish platform inputs;
they do not substitute for the native acceptance evidence above.
