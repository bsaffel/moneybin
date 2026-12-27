<!-- Last reviewed: 2026-12-26 -->
# Server API Contract

This page specifies the HTTP contract the MoneyBin client expects from
`moneybin-sync` for Plaid: endpoints, request and response shapes, errors, and
failure handling. Read it if you run or audit that server. To connect a bank,
start with
[Choosing a bank connection](../guides/choosing-a-bank-connection.md).

`moneybin-sync` brokers connections to upstream aggregators, services such as
Plaid that retrieve your records from banks. SimpleFIN also connects through this
server, with its own batch contract. See the
[SimpleFIN specification](../specs/sync-simplefin.md) for provider batches and
current status.

The [endpoint catalog](#endpoint-catalog) describes the current client. The
[planned encrypted-delivery contract](#planned-encrypted-delivery-v1) describes
the wire models in `src/moneybin/connectors/sync_encryption_models.py` and the
requirements for future cutover. See [Versioning](#versioning) for the
pre-launch posture.

## Design philosophy

Three properties drive the shape of this contract: the client is offline-first,
raw credentials never touch the server, and the server is replaceable.

**The client is offline-first.** The encrypted DuckDB profile holds your data.
The server is invoked only when you connect a new bank or pull a sync. It is a
broker, not a system of record.

**Raw credentials never touch the server.** The Plaid Link flow runs in your
browser against Plaid's hosted UI.

- The server sees the short-lived `public_token` that Plaid returns *after* the user authorizes. It does not see the bank password.
- The server exchanges that token for Plaid's long-lived `access_token`, which lets it pull data from Plaid on your behalf.
- The client never sees the long-lived Plaid `access_token` either. The server holds it encrypted on the user's behalf.

**The server is replaceable.** A self-hoster can run `moneybin-sync` with their
own Plaid credentials. The client validates broker responses. The planned
encrypted protocol adds binary ciphertext reads to the JSON routes.

## Local-only mode

This entire surface is optional. MoneyBin runs end-to-end without ever
contacting `moneybin-sync` when you use file-based imports. OFX, QFX, QBO, CSV,
and PDF paths never touch the network and never read `sync.server_url`.

When `sync.server_url` is unset (the default), every `moneybin sync ...` command
fails fast with a configuration error pointing at `MONEYBIN_SYNC__SERVER_URL`.
Nothing else in the client probes the sync surface. Startup, transforms,
imports, and reports all proceed normally.

To set the address, pass it on the first login:

```bash
moneybin sync login --server https://sync.example.com
```

The address is saved to the active profile once the server answers. See the
[`moneybin sync login` reference](cli/sync.md#moneybin-sync-login).

Bank-direct sync via `moneybin-sync` is an additive capability for users who
want automated pulls. Skip it entirely and you skip every concern on this page.

## Identity and auth

The client authenticates to `moneybin-sync` with a per-user OAuth2 access token.
This MoneyBin token is separate from the Plaid `access_token`, which the client
never sees.
The token is acquired through the **Device Authorization Grant** (RFC 8628) so
that headless CLI environments work without a callback URL.

| Concern | Behavior |
|---|---|
| Auth flow | Device Authorization Grant (RFC 8628). `moneybin sync login` prints a user code + verification URL; the user opens it in any browser and approves. |
| Identity provider | The server is presumed to delegate to an external identity provider (IdP), Auth0 in the reference deployment. The client never talks to the IdP directly. |
| Token type | `Bearer` JWT — passed via `Authorization: Bearer <token>` on every authed request. |
| Refresh | Rotating refresh tokens. On a 401, the client calls `POST /auth/refresh` once and retries. A second 401 clears both tokens and prompts re-login. |
| Token storage (client) | Client implementation detail; see `src/moneybin/connectors/sync_client.py`. Not part of the contract. |
| Token storage (server) | Out of scope of this contract. The client treats stored Plaid `access_token`s as the server's problem. |

During login, the user's browser opens the verification URL. The MoneyBin client
calls only the server.

## Endpoint catalog

Every endpoint below is exercised by `SyncClient`. Paths and methods are taken directly from the client's call sites — if the server names something differently, the client won't reach it.

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `POST` | `/auth/device/code` | none | Begin device authorization. Returns `device_code`, `user_code`, verification URL, polling interval. |
| `POST` | `/auth/device/token` | none | Poll for the device-flow result. Returns tokens once the user approves; `202 pending` / `202 slow_down` while waiting. |
| `POST` | `/auth/refresh` | refresh token | Exchange a refresh token for a new access token (with a rotated refresh token). |
| `GET` | `/institutions` | bearer | List the user's connected institutions across providers. |
| `DELETE` | `/institutions/{id}` | bearer | Disconnect an institution by its internal connection ID. |
| `POST` | `/sync/link/initiate` | bearer | Start a link session (Plaid Link today). Returns a hosted `link_url` for the user to open. |
| `GET` | `/sync/link/status` | bearer | Read the current state of a link session (`pending` / `linked` / `failed`). |
| `POST` | `/sync/trigger` | bearer | Run a sync. Synchronous from the client's perspective — blocks until the server completes the pull. |
| `GET` | `/sync/data` | bearer | Re-readable fetch of the most recent sync payload by `job_id`. The server holds the payload until the client acks or its TTL lapses. |
| `POST` | `/sync/ack` | bearer | Confirm a durable local load of `job_id`'s payload. The server advances its per-institution cursors and frees the held payload. Idempotent. |

These properties hold across the catalog:

- **Auth.** Bearer-token auth everywhere except the device-flow bootstrap and `/auth/refresh`, which takes the refresh token in its body. No cookies, no sessions.
- **Bodies.** JSON request and response bodies (errors included).
- **Synchronous semantics.** `POST /sync/trigger` blocks until the server-side pull completes, then `GET /sync/data` returns the payload.
- **No webhooks.** After login, polling exists only for the link flow, where the user takes the wheel. Device login polls `POST /auth/device/token`.

## Sync sequence (canonical)

A new pull runs in this order: trigger the job, read its data, load it locally,
then acknowledge it. Cursors advance only at the acknowledgment.

1. Client calls `POST /sync/trigger`.
2. Server runs the upstream provider pull synchronously (may take up to ~120 seconds for multi-institution syncs).
3. Server stores the result in a held cache keyed by `job_id`, with cursors not yet advanced.
4. Server returns `200` with a sync summary (`job_id`, `status`, `transaction_count`).
5. Client calls `GET /sync/data?job_id=<id>` and loads the payload into its local DuckDB profile. This read does not advance cursors — a repeated `GET /sync/data` with the same `job_id` re-serves the same payload.
6. Once the load is durable, client calls `POST /sync/ack` with `job_id`. The server advances its per-institution cursors and frees the held payload.

The client can crash, or the ack call can fail, after step 5 but before step 6.
The next `POST /sync/trigger` then re-pulls the same unacked window. The loader's
dedup on `transaction_id` makes the re-load loss-free.

The trigger blocks because the contract avoids a job-queue/webhook protocol. The
client has no inbound port, and the CLI/MCP host is already waiting on the call.

## Request and response shapes

The Pydantic models the client validates against — names match `src/moneybin/connectors/sync_models.py`.

### `POST /auth/device/code`

Begins device authorization and returns the codes the user needs to approve the login.

**Request:** empty body.

**Response (200):**

```json
{
  "device_code": "Ag_EE...",
  "user_code": "ABCD-EFGH",
  "verification_uri_complete": "https://idp.example.com/activate?user_code=ABCD-EFGH",
  "interval": 5
}
```

The client reads these fields and ignores any additional fields the server may
return:

- `user_code`: display.
- `verification_uri_complete`: open in browser.
- `device_code`: pass to the poll endpoint.
- `interval`: polling cadence in seconds, default 5.

### `POST /auth/device/token`

Polls for the device-flow result. Returns tokens once the user approves.

**Request:**

```json
{ "device_code": "Ag_EE...", "profile_id": "ab12cd34ef56" }
```

`profile_id` is optional — an opaque, stable per-profile identifier the client
sends so each local profile maps to a distinct broker identity. Omit it for the
legacy single-identity behavior. When present it must match
`^[A-Za-z0-9_-]{1,64}$`; the broker namespaces the minted token's subject by it.

**Response (200, approved):** `AuthToken`

```json
{
  "access_token": "eyJ...",
  "refresh_token": "v1.M...",
  "expires_in": 86400,
  "token_type": "Bearer"
}
```

**Response (202, pending):**

```json
{ "status": "pending" }
```

**Response (202, slow_down):**

```json
{ "status": "slow_down" }
```

The client acts on each result:

- **`slow_down`.** Per RFC 8628 §3.5, the client increases its polling interval by 5 seconds and continues polling.
- **`200`.** The client persists both tokens and returns.
- **`403`.** The client surfaces "user denied device authorization".
- **`400`.** The client surfaces "device code expired or invalid; restart login."

### `POST /auth/refresh`

Exchanges a refresh token for a new access token and a rotated refresh token.

**Request:**

```json
{ "refresh_token": "v1.M..." }
```

**Response (200):** Same `AuthToken` shape as the device-token endpoint. Refresh tokens rotate — the response always includes a new `refresh_token` that supersedes the one used.

Any non-200 response clears both tokens on the client and requires re-login.

### `GET /institutions`

Lists the user's connected institutions across providers.

**Response (200):** JSON array of `ConnectedInstitution`:

```json
[
  {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "provider_item_id": "item_abc123...",
    "provider": "plaid",
    "institution_name": "Chase",
    "status": "active",
    "last_sync": "2026-05-15T14:22:10Z",
    "created_at": "2026-03-15T08:30:00Z",
    "error_code": null
  }
]
```

| Field | Type | Notes |
|---|---|---|
| `id` | string | Server-internal connection ID. The value to pass to `DELETE /institutions/{id}`. |
| `provider_item_id` | string | The provider's own item identifier (Plaid `item_id`). Stable across the connection's lifetime. |
| `provider` | string | Provider name. Today: `"plaid"`. |
| `institution_name` | string \| null | Human-readable institution name. |
| `status` | enum | `"active"` \| `"error"` \| `"revoked"`. |
| `last_sync` | ISO 8601 \| null | Timestamp of last successful sync, server-side. |
| `created_at` | ISO 8601 | When the connection was established. |
| `error_code` | string \| null | Provider error code (e.g., `ITEM_LOGIN_REQUIRED`). Advisory only; treat absence as `null`. |

**Why two IDs?** They are not interchangeable.

- `id` is the server's UUID for the connection (the disconnect handle). The client uses it when disconnecting.
- `provider_item_id` is the upstream provider's identifier (what shows up in sync payloads and per-institution results). The client uses it when targeting a sync at a specific connection.

### `DELETE /institutions/{id}`

Disconnects an institution and revokes the server's upstream access token for it.

**Path parameter:** `id` — the server-internal UUID from `GET /institutions`.

**Response (204):** No content. The server revokes the upstream access token and removes the connection from its records.

**Errors:** `404` if the connection does not exist or belongs to another user.

### `POST /sync/link/initiate`

Begin a link session. The response includes a hosted URL the user opens in a browser; the user completes provider-side flows there (Plaid Link, in today's deployment).

**Request:**

```json
{
  "provider": "plaid",
  "provider_item_id": null,
  "return_to": null
}
```

| Field | Type | Required | Purpose |
|---|---|---|---|
| `provider` | string | yes | Defaults to `"plaid"` client-side. Reserved for multi-provider future. |
| `provider_item_id` | string \| null | no | If set, opens an **update-mode** Link session for an existing connection (e.g., to resolve `ITEM_LOGIN_REQUIRED`). |
| `return_to` | string \| null | no | Where the hosted UI should send the user after completion. Server-defined semantics. |

**Response (200):** `LinkInitiateResponse`

```json
{
  "session_id": "sess_abc123",
  "link_url": "https://link.example.com/sessions/sess_abc123",
  "link_type": "widget_flow",
  "expiration": "2026-05-17T15:00:00Z"
}
```

| Field | Notes |
|---|---|
| `session_id` | Opaque token; the client passes it to `GET /sync/link/status`. |
| `link_url` | Hosted URL the client opens in the user's browser. |
| `link_type` | `"widget_flow"` (Plaid Link in a hosted browser) or `"token_paste"` (manual token entry, reserved for headless flows). |
| `expiration` | After this timestamp, the session can no longer transition to `linked`. |

### `GET /sync/link/status`

Reads the current state of a link session.

**Query parameter:** `session_id` from `/sync/link/initiate`.

**Response (200):** `LinkStatusResponse`

```json
{
  "session_id": "sess_abc123",
  "status": "linked",
  "provider_item_id": "item_abc123...",
  "institution_name": "Chase",
  "error": null,
  "expiration": "2026-05-17T15:00:00Z"
}
```

| Field | Type | Notes |
|---|---|---|
| `status` | enum | `"pending"` \| `"linked"` \| `"failed"`. |
| `provider_item_id` | string \| null | Populated once `status == "linked"`. |
| `institution_name` | string \| null | Populated once `status == "linked"`. |
| `error` | string \| null | Populated when `status == "failed"`. |

`pending` → keep polling. `linked` → success. `failed` → surface `error` to the user. Polling cadence and overall deadline are client-side policy, not part of the contract.

### `POST /sync/trigger`

Runs a sync and blocks until the server completes the pull. The planned protocol
[queues the job instead](#trigger-a-job-and-read-its-status-planned-v1).

**Request:**

```json
{
  "provider_item_id": null,
  "reset_cursor": false
}
```

| Field | Type | Required | Purpose |
|---|---|---|---|
| `provider_item_id` | string \| null | no | If set, syncs only that connection. If omitted, syncs all of the user's active connections. |
| `reset_cursor` | bool | no | If `true`, the server discards its cursor and re-pulls full available history. Default `false` — incremental from the last cursor. |

**Response (200):** `SyncTriggerResponse`

```json
{
  "job_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "completed",
  "transaction_count": 142
}
```

`status` is expected to be `"completed"`: the server completes the pull
synchronously before responding. The client's model also accepts `"pending"`,
`"running"`, and `"failed"` for forward-compatible parsing. It treats any value
other than `"completed"` as a contract violation. It raises before calling
`GET /sync/data` rather than proceeding against a job that may not have produced
a payload.

`transaction_count` is the total across all institutions in the job.

A client-side timeout does not mean the server-side job failed. Cursor-based sync
makes retry safe.

### `GET /sync/data`

Returns the sync payload for one job, without advancing cursors. The planned
protocol [returns a descriptor instead](#read-the-delivery-planned-v1).

**Query parameter:** `job_id` from the trigger response.

**Response (200):** `SyncDataResponse`

```json
{
  "accounts": [
    {
      "account_id": "acc_001",
      "account_type": "depository",
      "account_subtype": "checking",
      "institution_name": "Chase",
      "official_name": "Total Checking",
      "mask": "1234"
    }
  ],
  "transactions": [
    {
      "transaction_id": "txn_001",
      "account_id": "acc_001",
      "transaction_date": "2026-05-12",
      "amount": "42.50",
      "description": "COFFEE SHOP",
      "merchant_name": "Best Coffee",
      "category": "FOOD_AND_DRINK",
      "pending": false
    }
  ],
  "balances": [
    {
      "account_id": "acc_001",
      "balance_date": "2026-05-13",
      "current_balance": "1234.56",
      "available_balance": "1200.00"
    }
  ],
  "removed_transactions": [{ "transaction_id": "txn_old_001" }],
  "securities": [
    {
      "security_id": "sec_plaid_1",
      "provider_item_id": "item_abc",
      "ticker_symbol": "AAPL",
      "name": "Apple Inc.",
      "type": "equity",
      "close_price": "214.55",
      "close_price_as_of": "2026-05-12",
      "iso_currency_code": "USD"
    }
  ],
  "investment_transactions": [
    {
      "investment_transaction_id": "itx_1",
      "account_id": "acc_inv_001",
      "provider_item_id": "item_abc",
      "security_id": "sec_plaid_1",
      "date": "2026-05-12",
      "name": "BUY AAPL",
      "quantity": "10.0",
      "amount": "2145.50",
      "price": "214.55",
      "type": "buy",
      "subtype": "buy"
    }
  ],
  "investment_holdings": [
    {
      "account_id": "acc_inv_001",
      "provider_item_id": "item_abc",
      "security_id": "sec_plaid_1",
      "quantity": "10.0",
      "cost_basis": "1980.00",
      "iso_currency_code": "USD",
      "tax_lots": []
    }
  ],
  "metadata": {
    "job_id": "550e8400-e29b-41d4-a716-446655440000",
    "synced_at": "2026-05-13T12:00:00Z",
    "institutions": [
      {
        "provider_item_id": "item_abc",
        "institution_name": "Chase",
        "status": "completed",
        "transaction_count": 142,
        "error": null,
        "error_code": null,
        "transactions_window_start": "2026-02-12"
      }
    ]
  }
}
```

Presence guarantees differ by field:

- `accounts[]`, `transactions[]`, `balances[]`, and `removed_transactions[]` are guaranteed to be present (possibly empty).
- `securities[]`, `investment_transactions[]`, and `investment_holdings[]` default to an empty list when the field is absent from the response. A broker predating investments support still validates.
- `metadata` is always present.

This endpoint is re-readable until the client acks or the payload expires. The
legacy Postgres store, which holds today's payloads, checks a one-hour expiry on
reads. See [Failure semantics](#failure-semantics) for retry and ack behavior,
and the [Error model](#error-model) for how the client handles an error status.

#### `accounts[]`

One entry per provider account.

| Field | Type | Notes |
|---|---|---|
| `account_id` | string | Provider account ID. Stable across syncs. |
| `account_type` | string \| null | Provider account type (e.g., `depository`, `credit`, `loan`, `investment`, `other`). |
| `account_subtype` | string \| null | Provider subtype (e.g., `checking`, `savings`, `credit card`). |
| `institution_name` | string \| null | Human-readable institution name. |
| `official_name` | string \| null | Account name as the institution reports it. |
| `mask` | string \| null | Last few digits of the account number (≤ 8 chars). |

#### `transactions[]`

One entry per provider transaction.

| Field | Type | Notes |
|---|---|---|
| `transaction_id` | string | Provider transaction ID. Unique and stable across syncs. |
| `account_id` | string | Provider account ID. |
| `transaction_date` | `YYYY-MM-DD` | Date the transaction posted (or the pending date). |
| `amount` | decimal | **Provider sign convention.** Plaid emits positive for expense, negative for income. The MoneyBin staging layer flips this before data reaches `core`. See [Sign convention](#sign-convention). |
| `description` | string \| null | Raw description from the institution. |
| `merchant_name` | string \| null | Provider's normalized merchant name (`null` when unknown). |
| `category` | string \| null | Provider's primary category. For Plaid this is `personal_finance_category.primary`. |
| `pending` | bool | `true` if not yet posted; may transition to `false` (with the same `transaction_id`) in a later sync. |
| `original_description` | string \| null | Institution's unprocessed description text, when distinct from `description`. |
| `iso_currency_code` | string \| null | ISO 4217 code the amount is denominated in; a blank string is normalized to `null`. |
| `authorized_date` | `YYYY-MM-DD` \| null | Date the transaction was authorized, when the institution reports it separately from `transaction_date`. |
| `pending_transaction_id` | string \| null | The `transaction_id` of the pending predecessor, once this transaction has posted. |
| `payment_channel` | string \| null | Provider's channel classification (e.g., `online`, `in store`). |
| `check_number` | string \| null | Check number, when the transaction is a paper check. |
| `merchant_entity_id` | string \| null | Provider's stable identifier for the resolved merchant entity, distinct from `merchant_name`. |
| `location_address`, `location_city`, `location_region`, `location_postal_code`, `location_country` | string \| null | Provider-reported merchant location, when available. |
| `location_latitude`, `location_longitude` | float \| null | Provider-reported merchant coordinates, when available. |
| `category_detailed` | string \| null | Provider's most granular category value. For Plaid this is `personal_finance_category.detailed`. |
| `category_confidence` | string \| null | Provider's confidence label for the category assignment (e.g., Plaid's `personal_finance_category.confidence_level`). |

Every field after `pending` is optional — a broker predating extended-field capture still validates.

#### `balances[]`

One entry per account balance snapshot.

| Field | Type | Notes |
|---|---|---|
| `account_id` | string | Provider account ID. |
| `balance_date` | `YYYY-MM-DD` | Date the snapshot was captured. |
| `current_balance` | decimal \| null | Current balance including pending. |
| `available_balance` | decimal \| null | Available balance after holds; often `null` for credit accounts. |
| `iso_currency_code` | string \| null | ISO 4217 code the balance is denominated in; a blank string is normalized to `null`. |
| `unofficial_currency_code` | string \| null | Provider-defined code for currencies without an ISO 4217 assignment (e.g., some cryptocurrencies); a blank string is normalized to `null`. |

#### `removed_transactions[]`

Transactions the provider has retracted (reversal, dedup, error correction). The client deletes these rows from `raw.plaid_transactions`.

| Field | Type | Notes |
|---|---|---|
| `transaction_id` | string | Provider transaction ID to delete. |
| `account_id` | string \| null | Optional provider account ID. When supplied, only a transaction belonging to this account can be removed. |

A bare `transaction_id` string is accepted in place of a record, so a server
predating the record shape still validates. A record missing `transaction_id`
fails validation for the entire response rather than skipping that element. A
retraction the client cannot identify is never silently dropped.

Every removal is constrained to the batch's reported Plaid items. Records without an account ID retain transaction-and-item matching. Counts reflect rows actually deleted; unmatched and repeated removals count as zero.

#### `securities[]`

One entry per security referenced by this job's investment transactions or holdings. Item-scoped — the same underlying security re-appears per connected institution that holds it.

| Field | Type | Notes |
|---|---|---|
| `security_id` | string | Provider security ID. |
| `provider_item_id` | string | Which connection this security was reported under. |
| `institution_security_id` | string \| null | Institution's own identifier for the security, when distinct from `security_id`. |
| `institution_id` | string \| null | Provider's identifier for the institution, when the security carries one directly. |
| `ticker_symbol` | string \| null | Trading symbol, when the security has one. |
| `market_identifier_code` | string \| null | ISO 10383 market identifier code (MIC) for the listing venue. |
| `name` | string \| null | Security name (e.g., `"Apple Inc."`). |
| `type` | string \| null | Provider's security type (e.g., `equity`, `etf`, `cash`). |
| `close_price` | decimal \| null | Most recent close price the provider returned. |
| `close_price_as_of` | `YYYY-MM-DD` \| null | Date `close_price` was captured. |
| `iso_currency_code`, `unofficial_currency_code` | string \| null | Same normalization as `balances[]`. |
| `cusip`, `isin` | string \| null | Standard security identifiers, when the provider supplies them. |
| `is_cash_equivalent` | bool \| null | `true` for cash and cash-equivalent positions (e.g., money market sweep). |

#### `investment_transactions[]`

One entry per investment ledger event (buy, sell, dividend, transfer, fee).

| Field | Type | Notes |
|---|---|---|
| `investment_transaction_id` | string | Provider investment-transaction ID. |
| `account_id` | string | Provider account ID. |
| `provider_item_id` | string | Which connection this entry was reported under. |
| `security_id` | string \| null | Resolves against `securities[]`; `null` for cash-only events. |
| `date` | `YYYY-MM-DD` | Transaction date. |
| `transaction_datetime` | ISO 8601 \| null | Timestamped variant of `date`, when the provider reports intraday timing. Unlike `date`/`name`/`type`/`subtype`, this field has no separate wire alias. |
| `name` | string \| null | Provider's description of the event (e.g., `"BUY AAPL"`). |
| `quantity` | decimal \| null | Signed unit quantity, when the event moves units. |
| `amount` | decimal | **Provider sign convention.** Positive for cash leaving the account, negative for cash entering it. See the note below. |
| `price` | decimal \| null | Per-unit price at execution. |
| `fees` | decimal \| null | Fees charged on the transaction. |
| `iso_currency_code`, `unofficial_currency_code` | string \| null | Same normalization as `balances[]`. |
| `type` | string \| null | Provider's transaction type (e.g., `buy`, `sell`, `cash`, `fee`). |
| `subtype` | string \| null | Provider's transaction subtype (e.g., `dividend`, `transfer`). |

For `amount`, Plaid emits positive for cash leaving the account (buys, fees) and
negative for cash entering it (sells, dividends). The staging flip mirrors
`transactions[]`; see [Sign convention](#sign-convention).

#### `investment_holdings[]`

One entry per security position, as of the sync. A holdings snapshot, not a ledger — it replaces the prior snapshot for the same `(account_id, security_id)` rather than accumulating.

| Field | Type | Notes |
|---|---|---|
| `account_id` | string | Provider account ID. |
| `provider_item_id` | string | Which connection this holding was reported under. |
| `security_id` | string | Resolves against `securities[]`. |
| `institution_price` | decimal \| null | Per-unit price the institution used to value the position. |
| `institution_price_as_of` | `YYYY-MM-DD` \| null | Date `institution_price` was captured. |
| `institution_value` | decimal \| null | Total position value the institution reports. |
| `cost_basis` | decimal \| null | Aggregate cost basis for the position, when the institution reports one. |
| `quantity` | decimal \| null | Units held. |
| `iso_currency_code`, `unofficial_currency_code` | string \| null | Same normalization as `balances[]`. |
| `vested_quantity`, `vested_value` | decimal \| null | Vested subset of `quantity`/`institution_value`, for equity-compensation positions. |
| `tax_lots` | array | Per-lot detail; see below. Empty array when the provider does not report lots. |

Each entry of `investment_holdings[].tax_lots[]`:

| Field | Type | Notes |
|---|---|---|
| `institution_lot_id` | string \| null | Institution's identifier for the lot. |
| `original_purchase_datetime` | ISO 8601 \| null | When the lot was acquired. |
| `quantity` | decimal \| null | Units in this lot. |
| `purchase_price` | decimal \| null | Per-unit price at acquisition. |
| `cost_basis` | decimal \| null | Cost basis for this lot. |
| `current_value` | decimal \| null | Current value of this lot. |
| `position_type` | string \| null | e.g., `long`, `short`. |

#### `metadata`

Identifies the job and reports the outcome for each institution in it.

| Field | Type | Notes |
|---|---|---|
| `job_id` | string (UUID) | Echoes the trigger response. |
| `synced_at` | ISO 8601 | When the server pulled this batch from the provider. Used as `extracted_at` in `raw.plaid_*`. |
| `institutions[]` | array | Per-institution outcomes for this job. |

Each entry of `metadata.institutions[]`:

| Field | Type | Notes |
|---|---|---|
| `provider_item_id` | string | Which connection this entry is for. |
| `institution_name` | string \| null | Human-readable name. |
| `status` | enum | `"completed"` \| `"failed"`. |
| `transaction_count` | int \| null | Transactions in this batch from this institution. |
| `error` | string \| null | Error message when `status == "failed"`. |
| `error_code` | string \| null | Provider error code (e.g., `ITEM_LOGIN_REQUIRED`). |
| `transactions_window_start` | `YYYY-MM-DD` \| null | The start boundary the server used for this item's investment-transaction pull. See [below](#when-transactions_window_start-is-required) for when it is null. |

##### When `transactions_window_start` is required

`transactions_window_start` is non-null whenever the item's investments flow
completed, **including when it returned zero holdings**. It is `null` only for a
cash-only item or `status == "failed"`.

**It is the only wire signal that an item's investments flow ran**, so its
presence is load-bearing rather than informational. The client treats an item as
having reported iff `status == "completed"` and this field is non-null. It writes
a holdings-snapshot receipt for that item, `holdings_count` of zero included.

Omitting the field has two effects, depending on what the item returned:

- **The item legitimately returned no holdings.** The client skips that receipt, and the previous non-empty snapshot keeps reading as current.
- **The item *did* return holdings.** Omission is a hard contract violation. The client rejects the pull with a `ValueError` rather than guessing a window.

In the first case, a fully-liquidated brokerage account reports its old positions
indefinitely. That is the largest overstatement the sync path can produce.

##### How the client uses `institutions[]`

The client carries `institutions[]` into its pull result (per-institution status,
counts, and error codes). It increments a failed-institution metric keyed by
`error_code`.

It keeps no local connection-state table. `sync status` calls
`GET /institutions` on every invocation and attaches re-auth guidance to that
live response, so the server stays the system of record.

### `POST /sync/ack`

Confirms a durable local load so the broker advances its per-institution cursors and frees the held payload. The client calls this unconditionally once `get_data`'s payload has been loaded, immediately before the pull is reported as successful.

**Request:**

```json
{ "job_id": "550e8400-e29b-41d4-a716-446655440000" }
```

**Response (200):** `SyncAckResponse`

```json
{ "job_id": "550e8400-e29b-41d4-a716-446655440000", "status": "acked" }
```

Idempotent: re-acking an already-acked `job_id` is a no-op `200`.

The planned protocol also
[requires a manifest digest](#acknowledge-the-delivery-planned-v1).

The client treats an ack failure (network error, server 5xx) as best-effort. The
load is already durable locally, so a failed ack does not fail the pull. The
broker's cursor for that job stays un-advanced, and the next `POST /sync/trigger`
re-pulls the same window. The loader's `transaction_id` dedup makes the re-load
loss-free.

## Sign convention

Plaid and MoneyBin use opposite sign conventions. This contract preserves the **provider** convention. The flip to MoneyBin convention happens once, in SQLMesh staging — never in the client transport, never in the server, never in the raw loader.

| Layer | Expense | Income |
|---|---|---|
| `/sync/data` response (this contract) | Positive | Negative |
| `raw.plaid_transactions` | Positive (faithful to source) | Negative |
| `prep.stg_plaid__transactions` and downstream `core.*` | Negative | Positive |

`investment_transactions[].amount` carries the same provider convention, read as
cash flow rather than expense/income:

- Positive for cash leaving the account (buys, fees).
- Negative for cash entering it (sells, dividends).

The flip happens once, in `prep.stg_plaid__investment_transactions`: same rule,
same layer boundary.

If a future provider arrives with a different native convention, the same rule holds: raw preserves the source; staging flips to MoneyBin convention.

## Error model

Most failures surface to the user as a message. A `401` on an authed call is first
retried once, after a token refresh. The table shows what the server returns and
how the client classifies it:

| Server signal | Client behavior |
|---|---|
| `401` on an authed call | Refresh once, retry. A second `401` clears tokens and prompts re-login. |
| `403` on `/auth/device/token` | Treated as "user denied authorization." Re-login required. |
| `400` on `/auth/device/token` | Treated as "device code expired." Re-login required. |
| Link session `status == "failed"` | Surfaces the server's `error` string verbatim to the user. |
| Any other `>= 400` | Surfaces `<METHOD> <path> returned <status>: <truncated body>` to the user. |
| Connection refused / DNS failure / TLS error | Surfaces "sync server unreachable at &lt;url&gt;". |
| Client deadline elapsed (connect poll, trigger long timeout) | Surfaces a timeout message; the server-side job may still complete. |

The client wraps each of these into one of `SyncAuthError`, `SyncLinkError`,
`SyncTimeoutError`, or `SyncAPIError`. The precise subclass hierarchy is a client
implementation detail, defined in `src/moneybin/connectors/sync_errors.py`.

The contract does **not** mandate a uniform error envelope. The client treats any
`>= 400` status with an unstructured body as a generic API error.

A future revision may tighten this to a structured
`{ "error": { "code": "...", "message": "..." } }` shape. Until then, the client
relies on Pydantic validation to catch malformed success responses. It relies on
HTTP status to gate refresh-and-retry behavior.

### Provider error codes inside `metadata.institutions[]`

Per-institution failures inside an otherwise-successful sync do **not** raise.
They appear in `metadata.institutions[].error_code` (Plaid error codes, passed
through verbatim), and the client maps them to user-facing guidance.

The mapping is a client-side policy detail. It decides which codes prompt
re-auth, which trigger automatic retry, and which suggest "try again later". See
`src/moneybin/connectors/sync_errors.py` for the current set.

## Webhooks

**None.** The contract is strictly request/response. The server does not push
events to the client; the client never opens an inbound port. Provider webhooks
are a server-side concern.

If a future revision adds push semantics, it will be a server-sent stream over
the same authed channel, not an inbound listener on the client.

## Privacy boundary

The server sees your bank transaction data and Plaid tokens. It never sees your
bank password, your DuckDB encryption key, or your file imports. The table shows
what stays on the client, what crosses to the server, and what never appears on
either:

| Data | Client (your machine) | `moneybin-sync` | Notes |
|---|---|---|---|
| Bank password / online banking credentials | Never | Never | Entered into Plaid's hosted UI in your browser; goes directly from your browser to Plaid. |
| Plaid `public_token` | Briefly (in URL fragment during redirect) | Yes — exchanged for `access_token` | Short-lived, single-use. |
| Plaid `access_token` | Never | Yes — encrypted at rest | Long-lived bearer that lets the server pull data from Plaid on your behalf. |
| Bank transaction data (amounts, descriptions, merchants) | Yes — in your encrypted DuckDB profile | Yes — during sync and in retained results decryptable with the server's key | The client acknowledges a durable local load (`POST /sync/ack`). Expiry checks on reads cannot guarantee removal of untouched rows or backup copies. |
| DuckDB encryption key | Yes — OS keychain or passphrase | Never | The server has no way to read your local database. |
| OFX / CSV / PDF imports | Yes | Never | The bank-direct sync server is irrelevant to file-based imports. |

The planned encrypted protocol limits access to retained deliveries. The
broker still sees readable data during retrieval and holds credentials that
allow it to request additional records.

## Self-host overview

`moneybin-sync` is a separate project in the same GitHub organization as MoneyBin. Setup, configuration, conformance checklist, and the server-side threat model live in its own repository — consult its README directly.

A self-hosted deployment needs, at a high level:

- A reachable HTTPS endpoint.
- Plaid (or future-provider) credentials, scoped to your own account.
- An OAuth2 IdP that issues the bearer JWTs the client expects. Auth0 is the reference IdP; any IdP speaking the Device Authorization Grant + JWT bearer pattern will do.
- A database for the server's own state — connected institutions, encrypted upstream access tokens, sync cursors.

For what self-hosting changes about trust, see
[Self-hosted moneybin-sync trust delta](../guides/threat-model.md#self-hosted-moneybin-sync-trust-delta).

The client points at it via `MoneyBinSettings.sync.server_url` (env var `MONEYBIN_SYNC__SERVER_URL`) and cares only that the deployment honors the contract on this page.

## Operational expectations

The client applies its own timeouts. The contract guarantees no latency and
specifies no rate-limit response. The table lists what the client assumes about
the transport.

| Concern | Behavior |
|---|---|
| TLS | HTTPS required. Client uses `httpx` defaults — system CA bundle via `certifi`; no certificate pinning; `SSL_CERT_FILE` / `SSL_CERT_DIR` env vars honored. |
| Connection reuse | One persistent `httpx.Client` per `SyncClient`. Connect timeout 10 s; read timeout 15 s for most calls, 120 s for `/sync/trigger` and connect polling. |
| Server-side rate limits | No specified `429` / `Retry-After` shape. The client does not handle `429` specially. It surfaces as a generic `SyncAPIError`. |
| Server retention | See [Server retention](#server-retention). |
| Telemetry / egress | The contract requires nothing of the server beyond these endpoints. Any phone-home behavior is documented by the deployment, not by this contract. |
| SLO / latency | None. The 120-second client timeout on `/sync/trigger` is client-side defense, not a server guarantee. |
| Correlation IDs | Not implemented today — no request-ID header sent or parsed. A future revision may add `X-Request-Id` or similar. |

A future revision should pin down the `429` / `Retry-After` shape.

### Server retention

- **Access tokens.** `access_token`s persist until `DELETE /institutions/{id}`.
- **Cursors.** Cursors advance only on acknowledgment, which removes the held delivery.
- **Held payloads.** The legacy Postgres store checks its one-hour expiry on reads.
- **Audit-log and metrics.** Retention depends on server policy.

## Failure semantics

If a sync stops before its acknowledgment, calling `POST /sync/trigger` again is
the safe recovery. The sections below say what the contract guarantees when things
partially fail, and what it leaves undefined.

### Loss-free recovery around `/sync/data` and `/sync/ack`

A client that crashes mid-load, or whose `POST /sync/ack` call fails, simply has
an unacked job. **The safe recovery is to call `POST /sync/trigger` again.** The
broker's cursor for that item never advanced, so the retrigger re-pulls the same
window. The loader's `transaction_id` dedup makes the re-load idempotent.

`GET /sync/data` is re-readable and does not advance cursors on its own.

Acking is unconditional and best-effort on the client's side (see
[`POST /sync/ack`](#post-syncack)). A failed ack degrades to a redundant re-pull
next sync, never data loss.

### Concurrent `/sync/trigger` calls

No `Idempotency-Key` header, no specified lock or queue model. The client never
issues concurrent triggers. Treat concurrent triggers as undefined behavior in
any other client until the contract pins this down.

### Link session reuse

Opening `link_url` twice is provider-side behavior (Plaid Link manages its own
session). The client treats whatever terminal state `/sync/link/status` reports
as authoritative.

### Payload size for `/sync/data`

Single JSON body, no chunking, no documented maximum. Initial syncs with
multi-year history can be large; the client validates the whole payload in
memory. Servers emitting payloads above a few hundred MB will cause client-side
memory pressure, a known sharp edge.

## Versioning

The contract is pre-launch and can still change. There is no `/v1/` URL prefix or general `MoneyBin-API-Version` header.
Planned encrypted delivery negotiates `MoneyBin-Delivery-Version: 1` separately
from provider batch versions. The remaining contract evolves with the client.

The post-launch versioning mechanism (header? path prefix? content-type?) is
genuinely TBD. The intent stated in
[`docs/architecture.md`](../architecture.md#key-sql-models-youll-actually-query) is additive changes
preferred, with deprecate-then-remove across two releases for anything breaking.
The wire-level handle for signalling a break hasn't been picked.

Pydantic validation at the boundary is the only contract-drift signal the client
offers today:

- Extra fields pass silently.
- Missing or renamed required fields surface as `SyncAPIError` on the next call.

## Planned encrypted-delivery v1

This section specifies a disabled-by-default protocol under development.
The synthetic fixtures in `tests/fixtures/sync_encryption/` exercise wire
shapes. They establish no deployment or client import support. The contract
below applies to Plaid. Existing SimpleFIN batches keep their own contract.

The client gives the broker a public key, and the broker encrypts each delivery to
it:

1. The client [enrolls and activates](#enrollment-and-activation) a key with an encrypted recovery backup.
2. The client [triggers a job](#trigger-a-job-and-read-its-status-planned-v1) and reads its status.
3. The client [reads the descriptor, manifest and fragments](#read-the-delivery-planned-v1).
4. After a durable import, the client [acknowledges the delivery](#acknowledge-the-delivery-planned-v1).

These terms recur:

- **Owner:** the authenticated broker identity, an issuer and subject pair.
- **Recipient:** the client's public key, in the [age format](https://age-encryption.org/v1). Deliveries are encrypted to it.
- **Generation:** the UUID that identifies one enrolled key.
- **Stage:** a registration the broker has accepted but not activated.
- **Descriptor:** the planned `GET /sync/data` response, which gives the manifest's digest and size.
- **Manifest:** the encrypted list of a delivery's connections, fragments and outcomes.
- **Fragment:** one encrypted set of records for a single connection.
- **Receipt:** a metadata-only record that lets a committed activation or acknowledgment be replayed exactly.
- **Legacy:** the current contract, described in the sections above.
- **`SecretStore`:** the client's secure storage for keys and tokens.

### Enrollment and activation

The client enrolls an age X25519 recipient (`version:1`, `suite:age-x25519-v1`)
with an encrypted recovery backup. The recipient takes effect only at activation,
which requires a challenge response and an authorized key action.

#### Read readiness

`GET /sync/keys/readiness` reports readiness, the durable `current_generation`,
and the active generation, public recipient and backup digest. The head survives
revocation. Null means no prior enrollment.

#### Stage a registration

`POST /sync/keys/registrations` stages
`{version,suite,expected_generation,generation,recipient,backup_ciphertext,backup_digest,operation}`.
The protocol reserves `enroll`, `rotate` and `replace_compromised`. Rotation has a
separate delivery schedule. The response carries an encrypted single-use
challenge, `challenge_expires_at` and `registration_expires_at`.

Lifetimes are bounded:

- Stages expire 15 minutes after acceptance.
- Challenges last at most five minutes and expire with the stage.
- Immutable retries never extend either lifetime.
- Expired stages refuse readback and activation.
- Cleanup follows within five minutes and excludes promoted backups.

Restart conflicted or superseded stages against the current head.

#### Activate the registration

Activation makes the staged recipient and its backup the active ones.

The authenticated owner reads raw [MBKR-v1](#recovery-wrapper-mbkr-v1) ciphertext at
`GET /sync/keys/backup?registration_id={id}`. Verify the digest and local
recovery before `POST /sync/keys/activate` with
`{challenge_id,challenge_response,reauth_proof}`.

Activation compares the expected head, consumes a confirmed action and installs
the recipient and backup in one transaction. The action binds:

- owner and broker
- operation and registration
- generations
- recipient fingerprint and backup digest
- revocation epoch
- nonce and expiry

Recheck generation and revocation at commit.

#### Authorize key changes

Self-hosted enrollment and sensitive key changes require explicit local
server administrator authorization without Cloud. Hosted actions require
authenticated Cloud confirmation. An ordinary bearer, token refresh or login
callback alone cannot authorize an action. Cloud is the hosted service where the
user confirms a key action. See the
[authorization requirements](../specs/sync-client-encryption.md#enrollment-and-recovery).

#### Replay an activation receipt

Activation and exact committed retries return
`{version,suite,subject,registration_id,expected_generation,generation,recipient,backup_digest,committed_at,receipt_expires_at}`.

Retain a metadata-only receipt for at least 24 hours. Replay requires current
ordinary authentication and an exact original request digest. It returns the
historical result, even if readiness changed. Refresh current readiness
separately. Never persist raw proofs, challenge responses or secrets in receipts.

#### Retrieve the active backup

`GET /sync/keys/backup` retrieves the active encrypted backup.

#### Revoke a key generation

`POST /sync/keys/revoke` takes `{action_id}` without a replacement registration.
Revocation durably fences old-generation publication and ack before cleanup.

#### Rules for all key routes and recovery

All routes use existing broker authorization. Backups and deliveries set
`Cache-Control:no-store`. Recovery secret and private key never enter HTTP
requests, logs, process arguments, URLs, chat, or MCP.

Backup plaintext binds version/suite, configured broker origin, validated
issuer+subject, generation, recipient and private key.

Recovery takes independent expected origin/identity/generation/recipient/digest.
Before `SecretStore` storage, recovery:

- verifies the exact binary digest and every recovered binding
- derives the age public recipient for equality with both plaintext and trusted recipient

It cannot infer expected context from the backup or discover registration
offline.

### Native age delivery acceptance

Delivery and possession-challenge encryption remains binary age v1 with one
native X25519 recipient (`age-x25519-v1`). Recovery uses the separate wrapper
below.

Before invoking the age binding, bound the entire ciphertext by its existing
message limit and structurally preflight the header:

- Require the exact `age-encryption.org/v1\n` magic.
- Require a complete HMAC footer line within 4,096 bytes. Count the whole header through that footer, including its line terminator.
- Require at most 32 total recipient stanzas.
- Require exactly one `X25519` stanza.
- Allow other stanza tags only when ending `-grease`. Native upstream encryption emits GREASE, so that output remains accepted.

Refuse armor, scrypt, SSH, plugins, unknown tags, missing/oversized headers,
and malformed structural delimiters before calling the binding.

This is bounded structural preflight for the application profile, not a
replacement crypto parser. The maintained library owns stanza/key validity,
checksums, header HMAC and whole-payload authentication.

Construct only concrete native X25519 recipient/identity objects and fresh
built-in Python lists internally. Callers cannot supply arbitrary objects,
sequences, file/stream APIs, generic identity files or other recipient classes.
Never invoke passphrase, SSH or plugin APIs. Recheck plaintext/schema limits
after complete authenticated decryption.

These limits and fixtures do not:

- pin a dependency
- clear bundled advisories
- establish a hard interruption/memory bound
- prove runtime enforcement

Independent native-path/platform review remains a gate.

### Broker identity and hosted action routes

The client pins the broker identity it trusts before it uses a private key. Hosted
deployments add routes for confirming key changes in a browser.

#### Pin the broker identity

On first local setup or recovery, the client explicitly trusts the configured
broker's authenticated readiness issuer and subject over HTTPS. Supported
loopback development HTTP is permitted. The client pins that exact tuple and
selected normalized server URL, including the API prefix, in profile-scoped
secure storage. Status does not create a first pin.

Tokens are opaque. Local pinning is not independent IdP verification and cannot
protect against a compromised broker's initial assertion.

Changed owners or selected URLs, denied storage, redirects and compressed
responses refuse before private-key use or key mutation. Each checked request
captures one bearer for both authenticated owner verification and its subsequent
operation, including after a bounded refresh.

The bare scheme/host/effective-port origin used in the
[additional authenticated data](#additional-authenticated-data) (AAD) is derived
explicitly without changing the selected API base path.

#### Hosted action routes

Hosted action routes use the following browser-based flow. Local approval
does not depend on a hosted authorization URL.

| Method and path | Request / response |
| --- | --- |
| `POST /sync/keys/actions` | `{operation,registration_id,revoked_generation}` with both references present and one null; `{version,action_id,action_digest,authorization_url,expires_at}` |
| `GET /sync/keys/actions/{id}` | `{version,action_id,action_digest,state,expires_at,session_revocation:{state,final_cutoff},ordinary_access_blocked}` |
| `POST /sync/keys/actions/{id}/restart` | No binding claims; same start projection, preserving staged tuple and original stage expiry |
| `GET /sync/keys/actions/{id}/challenge` | Current action-scoped `RegistrationChallenge` |
| `POST /sync/keys/actions/{id}/session_revocations` | Explicit reconciliation; `{version,action_id,session_revocation:{state,final_cutoff},ordinary_access_blocked}` |

Only the broker-confirmed action UUID is `reauth_proof`. Authentication alone,
a browser callback or client JSON cannot authorize a mutation.

Hosted browser URLs must be canonical HTTPS with exactly
`/auth/key_actions/{action_id}` and no userinfo, query or fragment. No bearer or
recovery material goes to that URL.

An expired/canceled action requires explicit restart. Ordinary retries cannot
extend authority or replace its stage. Exact committed activation receipt replay
precedes authority freshness and is followed by fresh readiness reconciliation.

Compromise activation remains distinct from session revocation. It never claims
ordinary access has reopened when revocation is pending, unavailable or failed.

### Recovery wrapper: MBKR-v1

MBKR-v1 is the encrypted backup format that lets a client restore its private key.
Recovery uses direct AES-256-GCM (`aes-256-gcm-v1`), independently of the
`age-x25519-v1` recipient/delivery suite.

#### Key and nonce

Each newly created immutable backup uses exactly 32 fresh independent random
bytes directly as its AES key and a fresh 12-byte cryptographically random nonce.

A new generation or recreated registration attempt creates a new backup and
recovery secret. Save and verify that new secret before activation; an old secret
cannot unlock the new backup.

An HTTP retry resends the exact original ciphertext and digest with the same
secret. Multiple devices recover the same immutable backup with that secret.
Never reuse the key for another backup, database, delivery, or authentication.

No password, KDF, salt, subprocess, passphrase-age fallback, or algorithm
auto-detection belongs to this format.

#### Recovery secret encoding

Export the key as exactly 43 ASCII base64url characters without padding. To
decode it:

1. Require length 43 and alphabet `[A-Za-z0-9_-]` before decoding.
2. Supply exactly one internal `=`.
3. Require 32 decoded bytes.
4. Re-encode without padding and compare exactly to reject alternate encodings/nonzero padding bits.

Do not trim, case-fold, normalize, or accept the standard base64 alphabet. This
local secret never appears in an API or MCP argument/result.

#### Envelope bytes

Binary bytes are exactly `b"MBKR\x01" || nonce[12] || ciphertext_and_tag`, using
high-level `AESGCM.encrypt`/`AESGCM.decrypt` and the complete 16-byte tag.

- **Envelope size.** The structural minimum is 33 bytes. The inclusive total envelope maximum is 65,536 bytes, checked before crypto.
- **Plaintext size.** The maximum is 65,503 bytes, checked before encryption. Empty/invalid recovered JSON still fails.
- **Refusals.** Reject unknown headers/versions, truncation, oversize input, and trailing modification.

The registration carrier remains canonical standard **padded** base64. It is
limited to 87,384 encoded ASCII characters before allocation/decoding and
independently to 65,536 decoded bytes. Raw download routes return the exact
binary envelope. The secret and HTTP carrier deliberately use different
alphabets/padding.

#### Expected recovery context

Expected recovery context is an explicit caller input obtained independently
of backup bytes. It contains:

- the trusted configured broker origin
- the authenticated broker's issuer and subject, checked against the local pin
- the active registration's generation, recipient and backup digest

A replacement device authenticates and reads this metadata before recovery; no
offline discovery is provided. Enrollment instead uses the locally proposed
tuple and immutable staged readback.

Verify SHA-256 of the exact binary backup against that trusted expected digest.
Never build expected context from decrypted backup fields.

#### Broker origin and binding strings

Broker origin, issuer and subject bind a backup to one broker and owner, so each
is compared in one exact form.

Define broker origin once from trusted configured scheme, host and effective
port:

- Use a lowercase `http`/`https` scheme and ASCII host.
- Bracket an IPv6 host.
- Omit a default port (80/443), otherwise append `:port`.
- Include no userinfo, path, query, fragment or trailing slash.

Use that same origin representation throughout enrollment and recovery. Changed
origins refuse recovery.

Issuer and subject compare exactly, with no normalization/case-folding. An
issuer's trailing slash remains significant. Existing binding strings are
bounded to 1–2,048 characters and must contain only valid Unicode scalar values.

#### Additional authenticated data

AAD is exactly `b"moneybin-sync-recovery\x00" + b"MBKR\x01" + J`. `J` is the
ASCII encoding of this exact flat object, using Python JSON serialization
`sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False`:

```json
{"broker_origin":"<expected origin>","generation":"<expected UUID>","issuer":"<verified issuer>","recovery_suite":"aes-256-gcm-v1","recipient_suite":"age-x25519-v1","subject":"<verified subject>","version":1}
```

This restricted serialization contract accepts only those keys and exact types:

- integer version 1 (never boolean)
- strings for every other field
- the existing UUID/binding limits

It rejects extensions, floats, nulls, nonstandard constants and invalid Unicode
scalar values. It is not a general JSON canonicalization standard.

`recovery-byte-vectors.json` freezes complete AAD and envelope bytes, including
quotes, backslashes, controls, non-ASCII, a supplementary character and distinct
composed/decomposed Unicode. Its public deterministic test keys and
intentionally invalid age private-key checksum are synthetic interoperability
inputs, never operational credentials.

`recovery.schema.json` freezes local expected-context/AAD/secret shapes and
adds no broker request/response fields.

#### Checks after decryption

The client accepts a recovered key only if every check below passes. After
authenticated decryption:

1. Parse strict UTF-8 JSON. Reject duplicate keys, unknown fields and nonstandard constants.
2. Validate the exact backup plaintext `{version,suite,broker_origin,subject,generation,recipient,private_key}`. Its `suite:age-x25519-v1` describes the recovered recipient, separately from the wrapper suite.
3. Compare every binding with independent expected context.
4. Parse the private key with the maintained age library and derive its recipient. Require equality to both the plaintext recipient and trusted expected recipient. Regex matching does not prove age checksums or correspondence.
5. Release usable key material only after every check.
6. Store and read it back through the existing identity-scoped `SecretStore`.

Failure never replaces a working key or falls back to a plaintext file.

#### Recovery failure and its limits

Wrong secret, altered ciphertext, wrong context/digest, invalid recovered JSON,
invalid key and recipient mismatch share one sanitized recovery-failed result.
Never include supplied values, crypto exception messages, validation details
or chained traceback in logs/results.

This does not claim identical timing, constant-time parsing, memory zeroization,
absence of swap/core dumps, or runtime enforcement.

An authenticated broker tuple is the broker's currently reported state.
Authenticated encryption (AEAD) and digests do not prove freshness against a malicious or rolled-back broker.
Existing durable generation/revocation/restore gates remain.

### Delivery version negotiation

Encrypted trigger, status, descriptor, raw manifest/fragment reads and ACK send
exactly one `MoneyBin-Delivery-Version: 1` header. Raw paths always require the
header.

Authentication precedes safe `upgrade_required` (`426`) refusal for unsupported,
empty, malformed or duplicate values.

Handling of a missing header depends on the owner and the request:

- **Never-enrolled owners.** Missing headers use legacy delivery only for these owners.
- **Staged-only owners.** These owners retain legacy admission.
- **Retained enrollment.** This requires v1 even after revocation or capability rollback.
- **Headerless malformed JSON.** This retains native legacy `422` parsing precedence, without provider/store work or data delivery.
- **Otherwise processable headerless requests.** Those from enrolled owners receive `426`.

Explicit v1 without a usable active recipient, or with capability disabled,
returns `encryption_not_ready` (`409`). Compromise blocks remain effective.

#### Client transport checks

Client encrypted methods require independently trusted `expected: Subject`. They
verify the authenticated owner using the same captured bearer as the operation.
They repeat that check after their single refresh attempt.

Remote HTTPS and the selected API prefix are preserved. Fixed manifest/fragment
paths accept only canonical job UUIDs and bounded integer sequences.

The client refuses each of these with safe errors:

- redirects
- content encoding
- arbitrary descriptor URLs
- ambiguous JSON/lengths
- oversized streamed responses

Ciphertext is octet-stream with exact Content-Length and no-store, under
separate manifest/fragment limits.

#### Encrypted and legacy ACK

Encrypted ACK requires `{job_id,manifest_digest}` and returns the existing
`{job_id,status:acked}` shape after commit.

An exact unexpired owner-bound receipt may replay read-only after revocation,
compromise blocking or capability rollback. Changed/expired receipts refuse with
`delivery_invalid` (`422`), without live-operation fallthrough.

Legacy ACK explicitly omits both digest and expected owner. Half-specified
encrypted arguments fail before HTTP. No upgraded client method falls back to
readable parsing.

### Delivery and acknowledgment

The client triggers a job, reads its encrypted manifest and fragments, and
acknowledges them after a durable import.

#### Trigger a job and read its status (planned v1)

The planned trigger queues a job. The [current trigger](#post-synctrigger) blocks
until the pull completes and returns `200`.

`POST /sync/trigger` selects only the active generation and accepts no recipient
override. It returns `202` with
`{version,suite,job_id,generation,status:queued,expires_at}`. Existing optional
provider-item/reset inputs remain.

`GET /sync/status?job_id=...` returns
`{version,suite,job_id,generation,status,expires_at,error}` with
queued/running/complete/failed status. Provider progress and connection outcomes
stay encrypted.

A second active job for the owner refuses with `busy`. Terminal unacknowledged
deliveries remain re-readable until superseded or expired.

#### Read the delivery (planned v1)

The planned read returns a descriptor, then ciphertext from two further routes.
The [current read](#get-syncdata) returns the whole payload as JSON.

`GET /sync/data?job_id=...` returns exactly
`{version,suite,job_id,generation,manifest_digest,manifest_bytes,expires_at}`.

Two owner-scoped routes return raw age bytes (`application/octet-stream`, no HTTP
transformation):

- `GET /sync/data/{job_id}/manifest`
- `GET /sync/data/{job_id}/fragments/{sequence}`

Digests are lowercase SHA-256 hex of exact ciphertext bytes. UUIDs identify
jobs/generations/connections. Expiry is UTC with terminal `Z`. Contiguous
sequence starts at zero.

#### Manifest

The encrypted manifest contains exactly
`{version,suite,schema_version,subject,job_id,generation,fetched_at,connections,fragments,outcomes}`.

Each item in `connections` contains exactly
`{connection_id,provider,provider_item_id,institution_name}`:

- Each connection UUID maps to one distinct Plaid item. Preserve its exact, nonblank item ID (1–255 characters).
- The institution name is required and may be null or a string of at most 255 characters.
- Every connection must have outcomes, including when there are no records.
- Reject duplicate, missing and surplus mappings.

Keep the map inside the encrypted manifest, off the status and descriptor routes.

#### Fragments

Each ordered entry contains
`{sequence,connection_id,provider,domain,kind,ciphertext_digest,ciphertext_bytes}`.
Each decrypted fragment contains
`{version,suite,subject,job_id,generation,sequence,connection_id,provider,domain,kind,records}`.

The validated `{issuer,subject}` identifies the owner. Compare every binding
before import. Reject unknown envelope fields. Preserve native fields, decimal
strings, signs, currencies, nulls, identifiers and deletions. Keep cursors on
the server.

#### Cash and investments outcomes

Each selected connection has cash and investments outcomes, with
complete/partial_resumable/failed/not_requested states.

- **Cash.** Only cash supports partial_resumable (a complete delivered prefix at the provider-page cap). Complete cash outcomes retain provider progress.
- **Investments.** These require a complete holdings/transactions snapshot. Complete with zero holdings explicitly clears only that connection's old snapshot. Complete investment outcomes retain their per-connection transactions window.
- **Failed/unrequested domains.** These have no importable fragments or checkpoint advancement.

Connections and domains are bound on every fragment to prevent cross-connection
reconstruction.

#### Acknowledge the delivery (planned v1)

The planned ack requires a manifest digest. The [current ack](#post-syncack) does
not take one.

`POST /sync/ack` accepts only `{job_id,manifest_digest}`, after every
manifest-listed successful/resumable domain is durably imported.

Same-owner committed exact replay is idempotent for at least 24 hours from ack
commit, including after delivery expiry/deletion or revocation. Wrong digest
never succeeds. The receipt contains owner/job/manifest digest and commit/expiry
metadata only, never payloads or checkpoints.

The server atomically checks the generation fence, advances eligible held
checkpoints, and deletes ciphertext recoverably. A revoked job cannot earn new
checkpoints.

#### Size and time limits

The size and count limits in this table are inclusive.

| Unit | Limit |
|---|---|
| Fragment plaintext | 1 MiB |
| Fragment ciphertext | 2 MiB |
| Provider response before parsing | 16 MiB |
| Fragments/job | 256 |
| Total fragment plaintext/job | 128 MiB |
| Manifest ciphertext | 1 MiB |
| Total recovery envelope | 64 KiB (minimum 33 bytes) |
| Recovery plaintext | 65,503 bytes |

Jobs have a 15-minute deadline. Deliveries expire 60 minutes from admission and
sweep at most every five minutes. Admission permits one active job/owner and four
active workers/deployment. Limit failure never silently truncates or advances an
affected checkpoint.

Schema validation covers shapes and declared sizes. Before load or ack, runtime
must check:

- actual bytes and digests
- ownership
- sequence completeness
- expiry
- recipient validity
- cross-envelope correspondence

#### Protocol errors

Safe protocol errors reuse `{error:"Sync request refused",details:{code}}`:

| Code | Status |
|---|---|
| upgrade_required | 426 |
| encryption_not_ready | 409 |
| step_up_required | 403 |
| step_up_unavailable | 503 |
| generation_conflict | 409 |
| delivery_expired | 410 |
| delivery_invalid | 422 |
| payload_limit_exceeded | 413 |
| busy | 409 |

No provider-response excerpts or input-bearing validation details are returned.
Missing keys, recovery failure, corruption, unsupported versions, and expired
deliveries refuse before import or acknowledgment.

Dependency suitability, identity authorization, host custody/deletion, provider
regression and independent deployment acceptance remain implementation gates.

## Next steps

- [Live banking sync](../guides/data-import.md#live-banking-sync-plaid): log in to a server, link a bank and pull data.
- [Client-owned sync encryption](../specs/sync-client-encryption.md): the design and remaining work behind the planned protocol.
