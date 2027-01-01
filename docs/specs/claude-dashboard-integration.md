# AI Data integration

> Type: Feature
> Status: draft
> Address: M3P — AI Data integration.
> Companions: [Authenticated remote MCP](authenticated-remote-mcp.md),
> [Export bundles and report delivery](export.md),
> [Dynamic reports](reports-dynamic.md),
> [Agent visualization](agent-visualization.md),
> [Privacy and AI trust](privacy-and-ai-trust.md).

## Outcome

Target Claude Data (formerly Claude Dashboards), the OpenAI Data plugin in
ChatGPT Work and Codex, and future compatible clients. Owners can ask
questions, build reports and create dashboards in two modes. Verify each
client and mode before claiming support.

| Mode | Where data is read | Connection to MoneyBin |
| --- | --- | --- |
| Live | The owner's running MoneyBin profile, through authenticated remote MCP | Required for new queries/refreshes. |
| Snapshot | An approved dataset persisted in a private, self-contained artifact saved by the client | Required only if the chosen capture/refresh route uses a connector; never required for subsequent use of captured data. |

A snapshot remains usable with MoneyBin stopped, including when the source
Mac is off for a cloud artifact. The owner still needs access to the saved
artifact and its host. A query, image, expiring link or pointer to MoneyBin
cannot stand in for the approved dataset.

Verify each native Data workflow. Record where results persist and who can
reopen them. A generic MCP App, chat tool call or screenshot proves neither
native integration nor disconnected use. A host without durable private
storage cannot qualify for snapshot mode through that route.

## Component boundary

This component owns native data ingestion, mode/freshness semantics,
snapshot completeness and persistence, refresh behavior, source traceability,
and supported presentation workflows. It owns per-client compatibility
evidence and user guide.

Remote MCP owns identity, transport, profile binding, scopes/operation permission,
disclosure consent, unlock/revocation, and general remote operation. Live mode
depends on that component. Snapshot mode must have an independently evaluated
local export/file-import route and must not acquire an unnecessary identity-service,
tunnel, or MoneyBin Cloud dependency.

MoneyBin prepares classified financial data. The host controls how an
artifact is stored, executed, displayed and shared. Verify those capabilities
independently. MoneyBin cannot guarantee deletion of copies held by a client.

No new authentication system, report registry, financial schema, MCP tool pack,
REST API, cloud query engine, scheduled refresh service, or general frontend is
part of this feature. The standard MCP registry and envelope remain canonical.

## 1. Supported user workflows

### Snapshot from a local export

The owner selects a report or bounded canonical dataset, creates a local export,
and deliberately uploads the selected data to the client. The artifact stores the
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

If the client can persist complete data delivered through existing MoneyBin
tools, the owner may capture through the authenticated connector. It requires
the remote consent and unlock contract during capture. The resulting snapshot
must then pass the same disconnected tests as the file-import route.

Treat connector-assisted capture as an optional convenience until proven.
`export_run` currently returns a local/Sheets receipt; its filesystem path is
not downloadable by a cloud client. Do not expose local directories or add a public
blob endpoint to turn that receipt into file transfer. Any required new transfer
surface needs an explicit amendment with its data, auth, size, and expiry contract.

### Live queries

Use the [existing authenticated connection](authenticated-remote-mcp.md)
for the verified assistant and selected profile. Chat and Data share one
MCP resource and one trust decision. There is no separate dashboard connector, second
OAuth enrollment or separate read-only grant. A different assistant or profile
needs its own approval. Verify that the Data surface can actually use the
approved connection before offering live mode.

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

Build analysis and refresh workflows from read-only reporting operations.
A refresh must never import transactions, change the ledger or alter consent.
This is a rule for the workflow. The shared credential can invoke any tool
allowed by the owner's current grant. MoneyBin cannot distinguish an artifact
from chat by its name or guarantee that an artifact cannot request writes.
For analysis without ongoing access, offer an explicit snapshot export.

### Mode changes

Moving from live to snapshot is an explicit capture, with its scope shown.
Moving from snapshot to live requires an authorized connection and a successful
query. An unavailable live source does not silently change the mode. Opening a
snapshot does not query MoneyBin, even when a connector happens to be available.

The mode may be expressed through a documented client workflow; this spec does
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
MoneyBin credentials, or source-file paths. Verify each host's effective storage and
replacement limits before selecting a serialization. Never assume a common
size budget across clients.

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
and local file removal. Revocation cannot retract data already sent to the client.
MoneyBin must not imply it can delete the Artifact or other retained cloud copies.

## 4. Financial and presentation correctness

Deterministic code owns the numbers. The assistant may compose queries, visualizations,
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

Both modes can disclose financial data to the host. "Local-first" means MoneyBin
keeps and operates the source database locally; it does not imply cloud queries
or stored snapshots remain local.

Critical fields remain masked. Redacted exports can still contain exact amounts,
dates, descriptions, and other Medium/High data. Connector ingestion uses the
remote consent gate; manual upload is the owner's separate disclosure action.
Grant expansion and snapshot recapture with a broader scope require the
appropriate fresh approval.

Artifacts start private. Never publish or enable shared storage to make a
snapshot persist. Sharing is an explicit owner action in the host, subject to
the host’s controls. No database key, passphrase, recovery secret, OAuth token,
refresh token, or reusable credential may be embedded in an Artifact.

Check the host's tool approval and sharing behavior. Do not embed credentials,
bypass confirmation or publish data to enable refresh. Review the full query
result before sharing, including data absent from the visible chart. Verify
whose permissions shared queries use. Document unsupported workflows.

## 6. Native compatibility acceptance

Use synthetic data only. Record the observed client surface/plan/version or
date, input format, connector method, dataset size, and retained limitations.
Record separate results for Claude Data, OpenAI Data in ChatGPT Work and
OpenAI Data in Codex. Test live and snapshot independently in each. Mark
untested combinations unverified and failed combinations unsupported.

| Probe | Pass condition |
| --- | --- |
| Native identity | Use the named client's native Data workflow. Record the artifact type and storage location. |
| File ingestion | A current MoneyBin export plus approved metadata can become a complete private snapshot without remote MCP. |
| Durable snapshot | Close/reopen in a fresh browser session, with MoneyBin stopped and source access removed; charts and promised filters/calculations still work. |
| No hidden source dependency | Where a connector was used, request evidence shows zero MoneyBin calls during snapshot use; no live fetch is needed to reconstruct captured data. |
| Snapshot scope | An uncaptured-data question requests recapture rather than guessing or fetching automatically. |
| Snapshot replacement | Successful refresh installs complete new data; failed refresh preserves the previous capture and time. |
| Native custom-MCP live path | Use the same approved connection as chat. Change synthetic source data and verify refresh updates the result without a second enrollment. |
| Read-only workflow | Inspect calls during analysis and refresh. Verify no mutations and test refusal outside the grant. |
| Availability and revocation | Locked, stopped, expired, and revoked source states fail honestly; stale chart values cannot masquerade as a current successful refresh. |
| CLI-only live source | Foreground CLI serving supports native live queries from each supported web client with Desktop closed; stopping the CLI ends live access but preserves saved snapshots. |
| Concurrent profile sessions | Independent HTTP/identity deployments expose distinct profiles in harness and CLI modes; stopping or failing one makes only its live analysis unavailable, while the other's refresh and both saved snapshots remain usable. |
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

A client is complete when both mode contracts pass, the verified import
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
of remote MCP, not a requirement that remote MCP become client-specific. A spec
does not mandate one large implementation PR; each component can be delivered
through bounded, independently reviewed changes.

## Platform references

- [Claude Data](https://support.claude.com/en/articles/17454700-get-started-with-claude-data) covers native dashboards, query refresh and live sharing.
- [OpenAI Data](https://help.openai.com/en/articles/20001518-using-the-data-plugin-in-chatgpt-work-and-codex) explains connected sources, permissions and publication.
- [Claude Artifacts](https://support.claude.com/en/articles/17153992-what-are-artifacts-and-how-do-i-use-them): storage, sharing, and connector restrictions.
- [Claude custom connectors](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp): cloud-originated connection requirements.

Documentation checked 2026-10-30. These references establish platform inputs;
they do not substitute for the native acceptance evidence above.
