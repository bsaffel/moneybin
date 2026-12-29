# Client-owned sync encryption

> Status: in-progress — wire models and synthetic fixtures. Encrypted import and production cutover remain pending.
> Last updated: 2026-12-20
> Parent: [Sync overview](sync-overview.md)
> Decision: [Client-owned encryption, device authorization, and recovery](../decisions/017-client-owned-encryption-and-recovery.md)

This document specifies the target behavior. The current client still uses
the existing sync path. The encrypted protocol is disabled by default and
limited to synthetic verification. Rotation and hosted rollout are separate
work. Existing SimpleFIN provider batches retain their own contract.

## Outcome and boundary

MoneyBin's broker receives readable financial records from an aggregator,
performs the processing required for delivery, and encrypts them to a
client-generated public key before any durable storage. The client alone
holds usable decryption material. The broker retains encrypted deliveries
only until acknowledgment or expiry.

This is **client-owned encryption of stored sync payloads**. It is not
bank-to-client end-to-end encryption or a zero-knowledge ingestion service.
The broker operator can observe live processing and use retained provider
credentials to request available records again. Banks, aggregators, user
devices, and any AI services the user authorizes remain separate trust
boundaries.

The client continues to communicate only with moneybin-sync. This contract
covers bank ingestion and delivery, including recovery of the delivery key.
It does not introduce warehouse backup, bidirectional multi-device data
replication, household sharing, server-side financial analysis, or remote MCP.
Local imports and the existing database-encryption contract remain unchanged.

## Current implementation and required change

The existing Plaid client parses JSON from `GET /sync/data`. The broker decrypts
provider credentials, builds a complete readable result, and can encrypt
that result in Postgres using its own AES key. The broker can decrypt retained
results. Its one-hour result expiry is checked on reads; it is not a scheduled
physical purge. These facts describe the baseline, not this feature.

The material changes are recipient-key registration, a bounded encrypted
delivery format, separate handling of cursor state, client decryption, and
active retention enforcement. Implement both repositories together against
one versioned contract; do not change the accounting or source-native Raw
semantics while adding encryption.

## Keys and identity

| Material | Created by | Usable by | Purpose |
|---|---|---|---|
| Sync recipient private key | Client | Authorized client devices | Decrypt deliveries |
| Sync recipient public key | Client | Broker and client | Encrypt deliveries and identify their recipient |
| Recovery secret | Client | User and recovering client | Unlock an encrypted private-key backup |
| Provider credentials and their storage key | Provider / broker | Broker | Retrieve records and maintain connections |
| Local database key | Existing client key management | Local MoneyBin | Encrypt the warehouse |

Use one active sync recipient per authenticated broker profile identity.
Bind every key lookup, registration, delivery, and acknowledgment to the
authenticated subject; a client-supplied profile name is not authorization.
Keep this key independent of database keys and authentication tokens. Use
`SecretStore` with an explicit broker-identity namespace. A locked or
unavailable keychain stops decryption; no plaintext file fallback is added.

Client first use explicitly trusts the configured broker's authenticated
`GET /sync/keys/readiness` issuer and subject over HTTPS (or supported loopback
development HTTP). Access tokens remain opaque. The client pins that exact
owner tuple and the exact selected normalized server URL, including any API
prefix, in profile-scoped sync `SecretStore`. This is broker trust, not
independent client verification of IdP claims, and does not protect against a
compromised broker's initial assertion. Later owner or selected URL changes
refuse before private-key use or lifecycle mutation; login and refresh do not
replace the pin. Fresh authenticated readiness revalidates ownership after
credential refresh before any key request is retried. Status never creates a
first pin. Denied or malformed secure storage fails closed.
Each checked request captures one bearer for both owner verification and the
subsequent operation, so a concurrent login cannot swap its account after the
check. Refresh and ownership revalidation have one bounded retry.

`sync key setup`, `recover`, and `rotate` require an interactive local text
terminal before generation, remote mutation, or secret entry. Recovery secrets
are displayed once, entered hidden, verified locally before upload, and never
persisted. A bounded versioned secure pending record retains the original
registration, generation, ciphertext backup, verification state, action, and
exact activation bytes. Compare-and-set writes use the profile lock with
readback verification; network operations occur outside that lock. Retries
reuse the retained tuple and send an ambiguous activation's original bytes
before obtaining fresh authority. Explicit action restart preserves the stage,
backup, recipient, generation, stage expiry, and attempts, and reads the current
action-scoped possession challenge. An authenticated browser session alone is
not confirmation: activation requires confirmed authenticated broker status.
Current readiness is reconciled after a historical activation receipt.
An unfinished setup or rotation defaults to resuming its original tuple. Before
activation bytes have been published, explicit local confirmation may abandon
that unfinished operation and generate a new recovery secret/proposal, retaining
the pin and every generation key. This choice does not revoke or change the
active server key or grant authority: a fresh tuple requires full backup
verification and fresh authorization. Locked CAS clearing races against the
mandatory CAS publication of activation bytes; whichever wins prevents the
other path from sending activation. Cancellation preserves state. Once
activation bytes exist, exact replay is mandatory and no abandon choice is
offered. No server-expiry inference is made from a generic refusal or local clock.

If an exact retained activation replay refuses after its receipt is unavailable,
fresh authenticated readiness may establish current usable custody only when
the pinned owner, current generation, and entire active generation/recipient/
backup-digest tuple match the retained proposal, and the local native identity
matches. The client may then CAS-clear pending state and report current
readiness; it does not claim an original activation receipt or gain new mutation
authority. A different/superseded head or never-committed expired activation
remains preserved and blocked pending stronger evidence. Storage failures do
not trigger or get swallowed by this reconciliation.

Normal rotation retains previous local generation keys. Compromise replacement
requires explicit local confirmation that pending deliveries may be lost and
reports separate session-revocation status; ordinary access remains blocked
while revocation is pending, unavailable, or failed. No session target,
automatic account adoption, global logout, or successful reopening is selected.
Key responses stream under bounded byte limits, reject compression and
redirects, and suppress response bodies and validation inputs in errors.
`moneybin_sync_key_outcomes_total` uses only fixed operation
(`enroll`, `recover`, `rotate`, `replace_compromised`) and outcome
(`pending`, `activated`, `ready`, `refused`) labels, with no owner or key material.
Hosted deployment and release acceptance remain separate gates.

Select age v1 with an X25519 recipient, using the maintained `pyrage` bindings
to Rust's age implementation. age already provides random per-file keys,
recipient wrapping, and authenticated payload encryption. Use its format
without implementing a new delivery cryptographic primitive. Recovery uses the
separate reviewed AES-256-GCM wrapper below, with no password KDF. Limit accepted
recipients to this one suite; the wire version leaves room for a separately
reviewed upgrade, not a plugin system.

The published library exposes byte-buffer encryption. Encrypt bounded
fragments with that API; do not claim that this Python binding can stream
arbitrary provider responses. Exact dependency versions and supported-platform
wheels must pass the implementation gate before they enter the lockfiles.

### Enrollment and recovery

1. After authenticated setup, generate a fresh recipient key locally and
   persist and read back the private key through `SecretStore`.
2. Generate an independent random 256-bit recovery secret. Encrypt a versioned
   backup containing the private key and its broker/profile binding locally
   with the direct AES-256-GCM MBKR-v1 wrapper below. Create the immutable backup
   once and resend its exact bytes on network retry. The secret is never an
   account password and is never sent to the broker.
3. Guide the user to save the recovery secret outside the device, then verify
   recovery by decrypting the backup locally before activating the recipient.
   Retain this encrypted backup on the broker for authenticated recovery.
   Stage it immutably against the subject, generation, and public-key
   fingerprint, then verify a read-back ciphertext digest. It must never offer
   a server-side decrypt or secret-validation endpoint.
4. Register the public key, suite, and opaque generation ID. Activate it only
   after proof of possession: the client decrypts a short-lived random
   challenge encrypted to that recipient and returns the challenge response
   over authenticated TLS. Challenges are single-use and bound to subject,
   proposed key, and the expected current generation. Atomically activate the
   recipient and its verified recovery-backup reference as one tuple; preserve
   the previous active tuple on failure or a conflicting registration.
5. A replacement client authenticates, downloads the encrypted backup, and
   decrypts it locally with the recovery secret and independently obtained
   expected context. Verify its digest, every recovered binding and the derived
   age recipient against the authenticated registration before storing it.

Key-changing operations require recent interactive authentication, explicit
human confirmation, and compare-and-swap against the current generation.
Ordinary background refresh tokens do not authorize recipient replacement.
In a self-hosted deployment the local server administrator explicitly
authorizes enrollment and sensitive key changes without Cloud. The approval
must bind the same immutable action, authenticated owner, generation, expiry
and revocation state as the hosted flow. Check it and consume it once with
the mutation. A local client login, a profile name or access to the normal
sync API alone grants no administrative authority.

After [device pairing](sync-overview.md#phase-1-authenticate), the broker
returns `authorization_method: local_admin` for a local key action. A Cloud
action carries an HTTPS `authorization_url` instead. The client refuses mixed
or missing instructions. On the broker, run
`moneybin-sync approve-key-action <action-uuid> <action-digest>` with the
full values from `moneybin sync key setup`. Verify the profile, device,
operation and recipient before approving.

Resume setup on the initiating device. The client checks authenticated
status against the retained UUID, digest and expiry. A confirmed action
still requires proof of possession. A pending action cannot activate a key.
Use `moneybin sync key setup --restart` for an expired or canceled action.
The new UUID and digest require fresh approval. Recovery decrypts the
backup locally and requires no browser or Cloud call on a paired installation.

For hosted deployments use standard Auth0 OIDC authentication plus authenticated Cloud
completion of the immutable broker action. Keep `reauth_proof` as an opaque
action reference: the broker retrieves confirmed completion from its fixed
Cloud HTTPS endpoint through scoped service authentication. An ID token, login
callback, ordinary bearer or background refresh alone cannot authorize a key
action. Bind the unique unpredictable nonce, action digest, owner, operation,
registration, expected/proposed or revoked generations, recipient fingerprint,
backup digest, revocation epoch and expiry in durable trusted state. Cloud uses
a dedicated confidential code + PKCE S256 flow and an explicit CSRF-protected
confirmation POST. Broker authorization lasts at most five minutes and never
beyond authentication/ceremony expiry; recheck current generation/revocation
state and atomically consume the action with the mutation. No new Cloud signing
key or custom action JWT is required. Actual Auth0 configuration, freshness,
connection policy, browser isolation and session revocation remain runtime gates.

An account-password reset cannot decrypt an existing backup. If every copy
of the private key and recovery secret is lost, stop delivery and explain
that pending encrypted deliveries are unreadable. An explicitly confirmed
replacement identity starts a new key generation and re-requests only data
still available upstream. It cannot promise recovery of unavailable history.
Existing local warehouse data is unaffected.

An additional device using the recovered key is another copy of that secret,
not an independently revocable cryptographic recipient. Lost-device response
requires authentication-session revocation plus recipient rotation on a clean
device. This feature does not promise multi-device warehouse convergence.

### Native age delivery acceptance

Delivery and possession-challenge encryption remains binary age v1 with one
native X25519 recipient (`age-x25519-v1`); recovery uses the separate wrapper
below. Before invoking the age binding, bound the entire ciphertext by its
existing message limit and structurally preflight the header. Require the
exact `age-encryption.org/v1\n` magic and a complete HMAC footer line within
4,096 bytes, counting the whole header through that footer including its
line terminator. Require at most 32 total recipient stanzas, exactly one
`X25519` stanza, and allow other stanza tags only when ending `-grease`.
Native upstream encryption emits GREASE, so that output remains accepted.
Refuse armor, scrypt, SSH, plugins, unknown tags, missing/oversized headers,
and malformed structural delimiters before calling the binding.

This is bounded structural preflight for the application profile, not a
replacement crypto parser. The maintained library owns stanza/key validity,
checksums, header HMAC and whole-payload authentication. Construct only concrete
native X25519 recipient/identity objects and fresh built-in Python lists
internally; callers cannot supply arbitrary objects, sequences, file/stream
APIs, generic identity files or other recipient classes. Never invoke
passphrase, SSH or plugin APIs. Recheck plaintext/schema limits after complete
authenticated decryption. These limits and fixtures do not pin a dependency,
clear bundled advisories, establish a hard interruption/memory bound, or prove
runtime enforcement; independent native-path/platform review remains a gate.

### Recovery wrapper: MBKR-v1

Recovery uses direct AES-256-GCM (`aes-256-gcm-v1`), independently of the
`age-x25519-v1` recipient/delivery suite. Each newly created immutable backup
uses exactly 32 fresh independent random bytes directly as its AES key and a
fresh 12-byte cryptographically random nonce. A new generation or recreated
registration attempt creates a new backup and recovery secret. Save and verify
that new secret before activation; an old secret cannot unlock the new backup.
An HTTP retry resends the exact original ciphertext and digest with the same
secret. Multiple devices recover the same immutable backup with that secret.
Never reuse the key for another backup, database, delivery, or authentication.
No password, KDF, salt, subprocess, passphrase-age fallback, or algorithm
auto-detection belongs to this format.

Export the key as exactly 43 ASCII base64url characters without padding.
Require length 43 and alphabet `[A-Za-z0-9_-]` before decoding, supply exactly
one internal `=`, require 32 decoded bytes, then re-encode without padding and
compare exactly to reject alternate encodings/nonzero padding bits. Do not
trim, case-fold, normalize, or accept the standard base64 alphabet. This local
secret never appears in an API or MCP argument/result.

Binary bytes are exactly `b"MBKR\x01" || nonce[12] || ciphertext_and_tag`, using
high-level `AESGCM.encrypt`/`AESGCM.decrypt` and the complete 16-byte tag.
The structural minimum is 33 bytes; the inclusive total envelope maximum is
65,536 bytes, checked before crypto. The plaintext maximum is 65,503 bytes,
checked before encryption. Empty/invalid recovered JSON still fails. Reject
unknown headers/versions, truncation, oversize input, and trailing modification.
The registration carrier remains canonical standard **padded** base64, limited
to 87,384 encoded ASCII characters before allocation/decoding and independently
to 65,536 decoded bytes. Raw download routes return the exact binary envelope.
The secret and HTTP carrier deliberately use different alphabets/padding.

Expected recovery context is an explicit caller input obtained independently
of backup bytes: trusted configured broker origin; the authenticated broker's
issuer and subject, checked against the local pin; and the active registration's generation,
recipient and backup digest. A replacement device authenticates and reads this
metadata before recovery; no offline discovery is provided. Enrollment instead
uses the locally proposed tuple and immutable staged readback. Verify SHA-256
of the exact binary backup against that trusted expected digest. Never build
expected context from decrypted backup fields.

Define broker origin once from trusted configured scheme, host and effective
port: lowercase `http`/`https` scheme and ASCII host, bracket an IPv6 host,
omit a default port (80/443), otherwise append `:port`; include no userinfo,
path, query, fragment or trailing slash. Use that same origin representation
throughout enrollment and recovery. Changed origins refuse recovery. Issuer
and subject compare exactly, with no normalization/case-folding; an issuer's
trailing slash remains significant. Existing binding strings are bounded to
1–2,048 characters and must contain only valid Unicode scalar values.

AAD is exactly `b"moneybin-sync-recovery\x00" + b"MBKR\x01" + J`. `J` is the
ASCII encoding of this exact flat object, using Python JSON serialization
`sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False`:

```json
{"broker_origin":"<expected origin>","generation":"<expected UUID>","issuer":"<verified issuer>","recovery_suite":"aes-256-gcm-v1","recipient_suite":"age-x25519-v1","subject":"<verified subject>","version":1}
```

This restricted serialization contract accepts only those keys and exact
types, with integer version 1 (never boolean), strings for every other field,
and the existing UUID/binding limits. It rejects extensions, floats, nulls,
nonstandard constants and invalid Unicode scalar values; it is not a general
JSON canonicalization standard. `recovery-byte-vectors.json` freezes complete
AAD and envelope bytes, including quotes, backslashes, controls, non-ASCII,
a supplementary character and distinct composed/decomposed Unicode. Its
public deterministic test keys and intentionally invalid age private-key
checksum are synthetic interoperability inputs, never operational credentials.
`recovery.schema.json` freezes local expected-context/AAD/secret shapes and
adds no broker request/response fields.

After authenticated decryption, parse strict UTF-8 JSON, reject duplicate
keys, unknown fields and nonstandard constants, and validate the exact backup
plaintext `{version,suite,broker_origin,subject,generation,recipient,private_key}`.
Its `suite:age-x25519-v1` describes the recovered recipient, separately from
the wrapper suite. Compare every binding with independent expected context.
Parse the private key with the maintained age library, derive its recipient,
and require equality to both the plaintext recipient and trusted expected
recipient. Regex matching does not prove age checksums or correspondence.
Release usable key material only after every check, then store and read it
back through the existing identity-scoped `SecretStore`. Failure never replaces
a working key or falls back to a plaintext file.

Wrong secret, altered ciphertext, wrong context/digest, invalid recovered JSON,
invalid key and recipient mismatch share one sanitized recovery-failed result.
Never include supplied values, crypto exception messages, validation details
or chained traceback in logs/results. This does not claim identical timing,
constant-time parsing, memory zeroization, absence of swap/core dumps, or
runtime enforcement. An authenticated broker tuple is the broker's currently
reported state; AEAD/digests do not prove freshness against a malicious or
rolled-back broker. Existing durable generation/revocation/restore gates remain.

### Rotation

Rotation prepares a new key and recovery backup locally, verifies recovery,
then activates the new generation atomically. New jobs use the new recipient;
an in-flight job remains bound to its original generation. Retain old local
keys until their pending deliveries are acknowledged or expire.

For suspected compromise, stop and discard old-generation pending jobs,
leave their cursors unadvanced, revoke affected authentication sessions, and
re-request available data under the new key. A successful response to key
rotation must not imply that previously copied ciphertext or keys were erased.
The broker cannot re-encrypt old deliveries for a new key by itself.

Record compromised-generation revocation durably before cleanup. Publication
of each fragment and the final manifest, plus acknowledgment, must check
generation and job state under a transactionally enforced fence. A canceled
worker cannot publish after revocation; an acknowledgment cannot advance a
checkpoint after its generation was revoked. An acknowledgment committed
before revocation retains its already-earned checkpoint. Cleanup removes any
unpublished fragments without relying on worker cancellation alone.

## Processing and delivery

Direct publication by a short-lived worker is limited to a verifiably
single-owner self-hosted server. Retain separate, authenticated identities
for the owner's personal profiles. Self-hosted mode alone cannot establish
sole ownership. Shared servers, including those used by friends or family,
require a verified isolated supervisor to publish ciphertext. That path is
deferred. Block shared or unverified deployments before retrieval without
falling back to direct publication or readable delivery.

```mermaid
flowchart LR
    A[Aggregator] -->|TLS| W[Bounded broker worker]
    K[Client public key] --> W
    W -->|age ciphertext only| S[Delivery store]
    S -->|Authenticated TLS| C[Client decrypts in memory]
    C --> D[Encrypted local database]
    D -->|Durable import acknowledgment| S
```

The single-owner worker needs access to the delivery store in addition to
the job's provider credential and recipient. Encrypt each completed provider page or bounded response fragment
before requesting the next page. Keep provider-native values and deletion
semantics intact. Do not accumulate a whole institution's history in broker
memory and encrypt only at the end. Supervise the worker with a deadline
and a lease. Fence writes by current lease, job state, generation and
expiry. After interruption discard unpublished state and restart from
acknowledged checkpoints. Never advance them merely because a page arrived.

An aggregator that returns one large JSON document sets a different boundary:
enforce a byte cap while reading, before parsing, then split and encrypt in
bounded batches. Do not silently truncate or advance its checkpoint on a
size-limit failure. Record provider-specific limits in settings and test their
worst-case memory use. Short-lived job workers, disabled core dumps and body
tracing, and bounded job concurrency limit exposure. Verify that the hosting
environment disables swap, hibernation, and memory snapshots for these workers
before claiming plaintext stays off disk; container settings alone do not
establish that host property. Python object release does not establish
cryptographic memory erasure.

Each age-encrypted fragment contains a versioned envelope with subject/profile
binding, job ID, recipient generation, sequence number, payload kind, and
provider-native records. Finish with an encrypted manifest listing the ordered
fragment ciphertext digests, connection map, terminal checkpoint-domain outcomes, and schema
version. An authenticated manifest and complete fragment set are required
before the client imports or acknowledges a job. Public-key encryption
protects content but does not authenticate a sender; authenticated TLS and
job ownership remain required, and a malicious broker can fabricate data.

Only ciphertext is passed to storage, retry queues, or delivery caches.
Store checkpoints separately under the broker's credential-encryption
boundary; they are required to continue upstream retrieval and must contain
no financial records. A schema allowlist must prevent a provider object from
being stored as operational metadata by accident.

The client verifies the manifest, decrypts and authenticates every fragment,
checks its expected subject/job/generation/sequence, and reconstructs the
existing provider-shaped input for local ingestion. Enforce ciphertext,
plaintext, fragment-count, and schema limits. Keep plaintext in memory and
write records only through the encrypted local database. Existing idempotent
ingestion absorbs redelivery after interruption.

`GET /sync/data` remains the entry point for a versioned encrypted-delivery
descriptor with authorized fragment retrieval. `POST /sync/trigger` selects
the active registered generation; callers cannot supply an arbitrary
recipient. `POST /sync/ack` confirms the exact job and manifest digest only
after all successful checkpoint-domain payloads are durably imported. Preserve
the existing separation of cash cursors from investment watermarks: a cash
success may advance while investment retrieval fails. Holdings and investment
transactions remain one complete snapshot for investment advancement.
Checkpoint advancement for successful domains and delivery deletion form one
recoverable server transaction; failed domains never advance. Reading a
delivery never advances a checkpoint. Return only bounded status codes for
provider failures outside ciphertext.

Freeze the endpoint schemas in the broker's API contract before coding either
side. This spec defines the security invariants; that contract owns exact
request and response fields, pagination, and error codes.

## Version-1 contract implementation boundary

### Negotiated transport requirements

Encrypted delivery uses exactly one `MoneyBin-Delivery-Version: 1` request
header on admission, status, descriptor, manifest, fragment, and acknowledgment.
Missing headers preserve legacy delivery only for never-enrolled owners.
Retained enrolled heads require v1 even after revocation or capability rollback;
staging alone does not enroll an owner. Authenticated unsupported, malformed,
empty, or duplicate version values return the safe `upgrade_required` (`426`)
envelope. Explicit v1 without a usable recipient, or with the existing
false-by-default capability disabled, returns `encryption_not_ready` (`409`).
The durable compromise block continues to fence ordinary operations.
Headerless malformed JSON keeps the legacy parser's `422` refusal before
provider/store work; otherwise processable enrolled requests receive `426`.

Client transport methods require an explicit trusted `Subject` from their
lifecycle/import caller. They reuse captured-bearer owner verification and one
refresh path; they never decode tokens or infer ownership from delivery bodies.
They preserve the selected broker API prefix, require HTTPS (supported loopback
development HTTP excepted), refuse redirects and encoded/transformed content,
and bound streaming bytes before JSON parsing. Control envelopes reject
duplicate fields and nonfinite constants. Manifest/fragment reads use fixed
same-origin paths, exact lengths and octet-stream/no-store responses under
their independent existing limits. Parsing failure never falls back to readable
data. Digest-bound acknowledgment retains the established client response type;
legacy acknowledgment is available only with neither digest nor expected owner.

The broker persists generation-pinned queued intent under its owner/head lock,
checks connection ownership and one active job per owner, and commits before
admission succeeds. Resetting retrieval is starting-position intent only.
Admission never invokes the legacy engine. Normal rotation preserves consumed
old-generation job authority through acknowledgment/expiry; backup invalidation
does not mean generation revocation. New live acknowledgments recheck block,
generation and expiry under the lock, advance eligible domains, delete ciphertext,
and commit before success. Exact unexpired receipts remain read-only replayable
after revocation or rollback; changed/expired receipts refuse without fallthrough.

Local ingestion, deployment migration acceptance and hosted enablement remain
separate gates. The production capability remains off.

The [Server API Contract](../reference/server-api-contract.md#planned-encrypted-delivery-v1)
defines the planned envelopes and routes. Synthetic JSON Schema fixtures in
`tests/fixtures/sync_encryption/` and runtime model tests verify examples.
The wire and plaintext schema versions are `1`. The suite is `age-x25519-v1`.
Identity binds both validated issuer and subject.

Only the encrypted manifest carries the `connections` map. Each row binds a
broker connection UUID to a unique Plaid item and nullable institution name.
Preserve the exact nonblank item identifier. Both strings are limited to 255
characters. Require one cash and one investment outcome per connection, even
for empty domains. Reject duplicate, missing or surplus rows. Check ordered,
contiguous fragment sequences starting at zero. Every entry must match a
delivered outcome by connection, provider and domain.

Per-connection cash/investment outcomes are complete, partial_resumable, failed, or not_requested. Only cash permits partial_resumable for a delivered page prefix. Failed/unrequested domains contribute no manifest-listed payload; discard and remove their partially encrypted fragments. Investment completion requires the entire holdings/transactions snapshot, with an explicit empty outcome preserving zero-position semantics. Native provider records retain extensions and value shapes; strict extra-field refusal applies to broker envelopes.

The contract fixes 1 MiB fragment plaintext, 2 MiB fragment ciphertext, 16 MiB provider response before parsing, 256 fragments/job, 128 MiB total fragment plaintext/job, 1 MiB manifest ciphertext, 64 KiB total MBKR recovery envelope (33-byte minimum), 65,503-byte recovery plaintext, a 15-minute deadline, 60-minute expiry from admission, a five-minute sweep, one active job/owner and four workers/deployment. Actual byte, temporal, custody, relational and checkpoint enforcement remains runtime work.

Staged registrations expire 15 minutes from initial acceptance, challenges five minutes from issue bounded by stage expiry, and expired/invalidated staged copies are removed within five minutes. Immutable retry never extends expiry; expired/conflicted/superseded stages cannot activate. Successful activation promotes the exact backup into the active lifecycle, protected from stage cleanup. Ack and activation receipts retain metadata only for at least 24 hours from their respective commits. Exact authenticated activation replay returns the original historical committed result without a new mutation; current readiness is fetched separately. Receipt ownership/request-digest equality, single-use mutation authorization and expiry/cleanup remain runtime gates.

Before release, verify native age dependency and platform support, recovery
memory handling and custody, and the authorization path for each deployment.
Run regression checks against the existing [SimpleFIN contract](sync-simplefin.md).

## Retention and remaining metadata

| Data | Retention and access |
|---|---|
| Plaintext records | Active bounded worker only; never persisted to disk, swap, logs, traces, caches, queues, or crash reports |
| Encrypted delivery fragments and manifest | Delete on durable acknowledgment; expire after 60 minutes; sweep at least every 5 minutes, including abandoned partial jobs |
| Encrypted recovery backup and public recipient | Until replacement or account deletion; authenticated owner access only |
| Provider credentials and checkpoints | While connection remains authorized; server-readable; revoke and remove on disconnect |
| Operational metadata | Opaque ownership/job IDs, generation, sequence, sizes, timestamps, bounded status/counts; no transaction descriptions, balances, account numbers, or provider response bodies |

The TTL and sweep interval are named configuration values. Physical primary
storage deletion is expected within TTL plus one sweep under normal operation;
measure and alert on missed sweeps. Expired records are never served even if
cleanup fails. Delete partial fragments on job failure and use expiry as a
backstop. Use `Cache-Control: no-store` for delivery and recovery responses.

Exclude delivery payloads from logical backups. WAL, physical snapshots, and
provider-managed backups may retain deleted ciphertext: the proposed hosted
limit is seven days for these residual copies, with access restricted and
expiry verified. A deployment unable to meet that bound cannot claim it.
Restores must purge expired/revoked deliveries before serving traffic and must
not reactivate removed recipients or credentials. Preserve revocation state
across restores. Do not claim immediate erasure from backups or remote copies.

Connection labels and provider identifiers used by existing connection-health
screens remain operator-visible metadata and must be disclosed. Do not widen
that inventory while introducing encrypted delivery. Cloud identity, IP
addresses, request timing, payload sizes, and record counts can disclose
activity even when financial content is encrypted.

## User and agent behavior

Normal `sync pull` keeps its existing shape after one-time key setup. Status
reports encryption readiness, recipient generation, pending deliveries, and
recovery readiness without exposing secrets. Missing keys, failed recovery,
corruption, and unsupported versions produce actionable refusals before load
or acknowledgment.

Secret entry and recovery export use a local trusted user surface, never MCP
tool arguments/results, process arguments, URLs, logs, or chat. Agents can
inspect readiness and initiate a user action without receiving key material.
No new general-purpose MCP key-management tools are admitted by this spec.
Client plaintext returned to an AI host remains a separate disclosure; this
feature does not provide an AI-egress gate.

## Cutover and failure behavior

Require encrypted delivery for the upgraded broker profile. The client rejects
plain financial JSON, unrecognized suites, wrong recipients, altered manifests,
missing fragments, and unsupported versions. No content-type-based silent
downgrade is permitted. Old clients receive an upgrade-required refusal.

Before enabling the new contract, drain or explicitly expire legacy
server-decryptable deliveries without advancing unacknowledged cursors. Purge
their stored copies and account for legacy backups separately. Release notes
must distinguish newly encrypted deliveries from older retained copies.
Rollback may pause sync; it must not restore readable delivery automatically.

Provider tokens remain separately encrypted under server-managed keys. Use
least-privilege access, rotation and revocation, audited administrative access,
and restricted enrollment. HTTPS, cross-user authorization, rate limiting,
bounded concurrency, log/trace review, and identity-key rotation remain release
gates even though client-owned payload encryption is present.

## Observability and verification

Add client encryption outcomes and durations to `moneybin.metrics.registry`.
The broker records encryption failures, fragment sizes, active jobs, retained
ciphertext bytes, oldest-expired age, purge outcomes, and recipient lifecycle
events in its existing observability surface. Metric labels are bounded
operation/outcome/suite values, never identities, account labels, amounts,
recovery secrets, private keys, or payload-derived hashes. Administrative audit
records may carry opaque actor/job/generation IDs, but no payload contents.

Before the design can support a production claim, verify:

1. A broker database plus all configured server secrets cannot decrypt saved
   delivery fixtures or recovery backups. Test this offline so re-fetching
   from the aggregator is not confused with decrypting an existing copy.
2. Synthetic plaintext markers appear in none of the database, filesystem,
   temporary storage, logs, traces, error reports, or backup fixtures. Inject
   failures before encryption, mid-page, at store, at import, and at ack.
3. Cross-user access, recipient substitution, stale key registration,
   replay/reordering/truncation, schema/version downgrade, and malformed or
   oversized ciphertext all refuse safely. Encryption alone is not an
   authorization test.
4. Interrupted and partial syncs preserve provider checkpoints; retry after
   import-before-ack does not lose or duplicate financial events. Existing
   transaction, balance, investment, and SimpleFIN contracts remain intact.
5. A fresh client recovers with the saved secret; an account-password reset
   alone cannot recover it. Exercise wrong secrets, keychain failures, lost
   keys, interrupted backup upload, concurrent enrollment, rotation, and
   compromised-device replacement. Race revocation against publication and
   acknowledgment; no revoked job may publish or advance a checkpoint.
6. Scheduled cleanup removes unread expired and partial jobs; ack deletion,
   backup expiry, restore-time purge, credential revocation, and deployment
   logging settings, and host swap/hibernation/memory-snapshot controls are
   demonstrated, not inferred from unit tests.
7. Independent security review covers the final protocol, library versions,
   recovery flow, implementation, and deployed configuration before real-data
   hosted availability. Record unresolved findings and their disposition.

Run the required client and broker gates for the affected layers, including
cross-repository contract fixtures and an independently operated sandbox
canary. Local passing tests do not establish deployment safety.

## Decisions and alternatives

Client-owned recipient encryption permits background retrieval without sending
a decryption secret to the broker. Server-key encryption leaves retained
payloads readable to the operator; making all retrieval client-direct would
replace the established broker boundary and provider credential model. Neither
meets this scoped outcome as well.

Using an encrypted recovery backup adds setup and lifecycle work, but permits
device replacement without server custody of a usable private key. A generated
recovery secret avoids password-strength assumptions and account-password
coupling. Automatic server recovery and silent key replacement are excluded.

The durable commitments are client custody, transient processing, encrypted
durability, explicit recovery, bounded retention, and honest claims. This
approved design guides implementation planning; exact endpoint schemas and
deployment evidence remain implementation gates. Post-quantum suites and
hardware enclaves are separate designs; neither fixes excessive retention or
server-held data keys.

## Primary references

- [age format specification](https://c2sp.org/age@v1.1.0)
- [pyrage API and key generation](https://github.com/woodruffw/pyrage)
- [Rust age implementation](https://docs.rs/age/latest/age/)
- [cryptography AESGCM API](https://cryptography.io/en/50.0.1/hazmat/primitives/aead/#cryptography.hazmat.primitives.ciphers.aead.AESGCM)
- [RFC 4648 base64url and canonical padding bits](https://www.rfc-editor.org/rfc/rfc4648.html)
- [Security tradeoffs](../decisions/005-security-tradeoffs.md)
- [Local key management](../decisions/009-encryption-key-management.md)
