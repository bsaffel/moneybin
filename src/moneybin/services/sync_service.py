"""Business logic for sync operations.

CLI and MCP layers are thin wrappers around this service. Owns:
- pull() orchestration (trigger → fetch → load)
- link() with optional auto-pull
- list_connections() with error-code → user-guidance mapping
- disconnect() with institution name → connection_id resolution

State source: server. No local connection-state mirror. See design Section 4.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from hashlib import sha256
from uuid import UUID

import duckdb
from pydantic import TypeAdapter, ValidationError

from moneybin import error_codes
from moneybin.connectors.sync_client import SyncClient
from moneybin.connectors.sync_errors import SyncAPIError, SyncError
from moneybin.connectors.sync_models import (
    ConnectedInstitution,
    LinkInitiateResponse,
    LinkResult,
    NativeScope,
    PlaidItemScope,
    PlaidSource,
    PlaidSyncDataResponse,
    ProviderSourceResult,
    PullResult,
    ScopeOutcome,
    SimpleFINHistorySnapshot,
    SimpleFINSource,
    SimpleFINSourceResult,
    SimpleFINV1OrgScope,
    SyncAckV2Response,
    SyncConnectionView,
    SyncDisconnectResponse,
    SyncDisconnectResult,
    SyncHistoryAccountView,
    SyncHistoryView,
    SyncJobDetails,
    SyncJobSource,
    SyncScopeView,
    SyncSourceView,
)
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.extractors.account_identity import AccountNameFacts, SourceAccount
from moneybin.extractors.plaid import PlaidExtractor
from moneybin.extractors.simplefin.extractor import (
    SimpleFINExtractor,
    SimpleFINJobContext,
)
from moneybin.extractors.simplefin.identity import source_origin
from moneybin.investments.source_overlap import investment_source_overlap
from moneybin.matching.reconciliation import record_pending_retirements
from moneybin.metrics.observations import MetricObservations
from moneybin.metrics.registry import (
    ACCOUNT_LINK_OUTCOMES_TOTAL,
    SYNC_INSTITUTION_ERRORS_TOTAL,
    SYNC_PULL_DURATION_SECONDS,
    SYNC_PULL_OUTCOMES_TOTAL,
)
from moneybin.orchestration.refresh import refresh as _refresh
from moneybin.orchestration.refresh import step_outcome as _step_outcome
from moneybin.progress import ProgressEvent
from moneybin.repositories.account_link_decisions_repo import (
    AccountLinkDecisionsRepo,
)
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.sync_job_state_repo import SyncJobState, SyncJobStateRepo
from moneybin.secrets import SecretStore
from moneybin.services.account_resolver import (
    AccountResolver,
    fetch_account_name,
    fetch_account_names,
)
from moneybin.services.matching_service import MatchingService
from moneybin.services.security_resolver import SecurityResolver
from moneybin.services.sync_delivery_service import SyncDeliveryService
from moneybin.tables import (
    ACCOUNT_LINK_DECISIONS,
    ACCOUNT_LINKS,
    FCT_INVESTMENT_TRANSACTIONS,
    PLAID_ACCOUNTS,
    PLAID_BALANCES,
    PLAID_INVESTMENT_HOLDING_LOTS,
    PLAID_INVESTMENT_HOLDINGS,
    PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS,
    PLAID_INVESTMENT_TRANSACTION_RECEIPTS,
    PLAID_INVESTMENT_TRANSACTIONS,
    PLAID_SECURITIES,
    PLAID_TRANSACTIONS,
    SECURITY_PRICES,
    SIMPLEFIN_BALANCES,
    SIMPLEFIN_RESPONSES,
    SIMPLEFIN_SYNC_RECEIPTS,
    TableRef,
)
from moneybin.temporal import as_utc

logger = logging.getLogger(__name__)

_PROVIDER = "plaid"
_LOAD_COUNTS = (
    "transactions_loaded",
    "accounts_loaded",
    "balances_loaded",
    "transactions_removed",
    "securities_loaded",
    "investment_transactions_loaded",
    "holdings_loaded",
    "holding_lots_loaded",
    "security_prices_loaded",
)

_SOURCE_RESULT: TypeAdapter[ProviderSourceResult] = TypeAdapter(ProviderSourceResult)
_SOURCE_RESULTS: TypeAdapter[list[ProviderSourceResult]] = TypeAdapter(
    list[ProviderSourceResult]
)

# Every raw table a Plaid item writes, keyed by its provider_item_id in
# source_origin. A purge deletes from each; a table added to the loader has to
# be added here or a purge that says "everything this item pulled" lies.
_PURGE_TABLES = (
    PLAID_ACCOUNTS,
    PLAID_TRANSACTIONS,
    PLAID_BALANCES,
    PLAID_SECURITIES,
    PLAID_INVESTMENT_TRANSACTIONS,
    PLAID_INVESTMENT_TRANSACTION_RECEIPTS,
    PLAID_INVESTMENT_HOLDINGS,
    PLAID_INVESTMENT_HOLDING_LOTS,
    PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS,
)


def _require_one_selector(
    institution: str | None,
    provider_item_id: str | None,
    connection_id: str | None = None,
) -> None:
    """Require one exact target before resolving a disconnect or purge."""
    selectors = sum(
        value is not None for value in (institution, provider_item_id, connection_id)
    )
    if selectors > 1:
        raise UserError(
            "institution, provider_item_id, and connection_id are mutually exclusive — "
            "pass exactly one",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if selectors == 0:
        raise UserError(
            "institution, provider_item_id, or connection_id is required to disconnect — "
            "run `moneybin sync status` to list connected banks",
            code=error_codes.SYNC_INSTITUTION_REQUIRED,
        )


@dataclass(frozen=True)
class SyncPurgePlan:
    """Exact live state a purging disconnect would remove.

    ``connection`` is ``None`` when the sync server no longer lists the item —
    a connection removed server-side before this command existed, or a purge
    whose local half failed after its remote half succeeded. Either way the
    local rows are still owned by ``provider_item_id`` and are what the purge
    is for.
    """

    provider_item_id: str
    connection: ConnectedInstitution | None
    table_counts: tuple[tuple[str, int], ...]
    account_link_ids: tuple[str, ...]
    decision_ids: tuple[str, ...]
    remote_result: SyncDisconnectResponse | None = field(default=None, compare=False)

    @property
    def rows_to_delete(self) -> int:
        """Every raw row the purge removes, summed across the tables it touches."""
        return sum(count for _, count in self.table_counts)

    @property
    def binding(self) -> tuple[object, ...]:
        """Bind the item, exact credential grant and native accounts, and local scope.

        Volatile connection metadata (``last_sync``, ``status``, ``error_code``)
        stays out, so a server-side sync completing while a prompt is open does
        not read as a changed target.
        """
        return (
            self.provider_item_id,
            None if self.connection is None else self.connection.id,
            None if self.connection is None else self.connection.credential_generation,
            ()
            if self.connection is None
            else tuple(
                sorted({account.identity for account in self.connection.accounts})
            ),
            self.table_counts,
            self.account_link_ids,
            self.decision_ids,
        )

    @property
    def blast_radius(self) -> dict[str, int]:
        """Per-table counts plus the app-state the purge flips, for confirmation."""
        radius = dict(self.table_counts)
        radius["total_rows"] = self.rows_to_delete
        radius["institutions"] = int(self.connection is not None)
        radius["account_links_reversed"] = len(self.account_link_ids)
        radius["proposals_withdrawn"] = len(self.decision_ids)
        return radius


_ERROR_GUIDANCE: dict[str, str] = {
    "ITEM_LOGIN_REQUIRED": "{institution} needs re-authentication — run `moneybin sync link --institution {institution}`",
    "ITEM_NOT_FOUND": "{institution} connection was revoked. Run `moneybin sync link` to reconnect.",
    "INSTITUTION_NOT_RESPONDING": "{institution} is temporarily unavailable. Try again later.",
    "INSTITUTION_DOWN": "{institution} is down for maintenance. Try again later.",
    "RATE_LIMIT_EXCEEDED": "Rate limit reached. Sync will resume on the next scheduled run.",
    "PRODUCTS_NOT_READY": "{institution} is still processing initial data. Try again in a few minutes.",
    "PRODUCT_NOT_READY": "{institution} is still processing investment data. Try again in a few minutes.",
    "PRODUCTS_NOT_SUPPORTED": "{institution} doesn't provide investment data through Plaid. Cash accounts still sync normally.",
    "INVALID_PRODUCT": "{institution} was linked before investment access — run `moneybin sync link` to re-consent.",
}


_SIMPLEFIN_ERROR_CODES = frozenset({
    "authorization_revoked",
    "payment_required",
    "rate_limited",
    "upstream_unavailable",
    "unsupported_protocol",
    "invalid_payload",
    "partial_data",
    "claim_outcome_unknown",
    "claim_rejected",
    "request_budget",
    "connection_unavailable",
    "account_absent",
    "provider_error",
    "response_too_large",
    "invalid_account",
    "invalid_amount",
    "invalid_identity",
    "invalid_pending",
    "invalid_timestamp",
    "invalid_transactions",
    "future_timestamp",
    "nonpositive_posted",
    "unsupported_precision",
})


def _safe_error_code(value: str | None) -> str | None:
    """Keep admitted broker codes; arbitrary provider text remains private."""
    if value is None:
        return None
    prefix = value.partition(":")[0]
    return (
        prefix
        if prefix in _SIMPLEFIN_ERROR_CODES or prefix in _ERROR_GUIDANCE
        else "provider_error"
    )


def _validate_history_start(history_start: date | None) -> date | None:
    if history_start is not None and history_start > datetime.now(UTC).date():
        raise UserError(
            "history_start cannot be in the future",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    return history_start


def validate_pull_selectors(
    *,
    institution: str | None = None,
    provider: str | None = None,
    connection_id: str | None = None,
    history_start: str | None = None,
    job_id: str | None = None,
    local_only: bool = False,
    force: bool = False,
) -> date | None:
    """Reject conflicting public pull modes before opening a database or transport."""
    if local_only and job_id is None:
        raise UserError(
            "local_only requires job_id", code=error_codes.MUTATION_INVALID_INPUT
        )
    if job_id is not None and (
        institution or provider or connection_id or history_start or force
    ):
        raise UserError(
            "Job recovery cannot be combined with retrieval selectors",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if institution and connection_id or force and history_start:
        raise UserError(
            "Conflicting sync selectors", code=error_codes.MUTATION_INVALID_INPUT
        )
    if provider not in {None, "plaid", "simplefin"}:
        raise UserError(
            "Choose plaid or simplefin", code=error_codes.MUTATION_INVALID_INPUT
        )
    try:
        if job_id is not None:
            UUID(job_id)
        if connection_id is not None:
            UUID(connection_id)
        return _validate_history_start(
            date.fromisoformat(history_start) if history_start else None
        )
    except ValueError:
        raise UserError(
            "Use a valid job/connection UUID and ISO history date",
            code=error_codes.MUTATION_INVALID_INPUT,
        ) from None


class SyncService:
    """Coordinate provider jobs, durable local phases and grant management."""

    def __init__(
        self,
        *,
        client: SyncClient | None,
        db: Database,
        loader: PlaidExtractor,
        consumer_id: str | None = None,
    ) -> None:
        """Bind the service to a SyncClient, open Database, and PlaidExtractor."""
        self._client = client
        self._consumer_id = consumer_id
        self.db = db
        self.loader = loader

    @property
    def client(self) -> SyncClient:
        """Require transport only for broker operations, never offline repair."""
        if self._client is None:
            raise SyncAPIError("Broker access is unavailable during local-only repair")
        return self._client

    @property
    def consumer_id(self) -> str:
        """Use the active local profile identity without requiring broker authentication."""
        return (
            self._consumer_id
            if self._consumer_id is not None
            else self.client.consumer_id
        )

    # ------------------------------ Pull ------------------------------

    def import_delivery(
        self, job_id: str, *, secrets: SecretStore, refresh: bool = True
    ) -> PullResult:
        """Import a completed encrypted job, or resume its exact durable ACK."""
        if self.consumer_id != self.client.consumer_id:
            raise SyncAPIError("Encrypted delivery profile mismatch.")
        delivery = SyncDeliveryService(self.client, secrets=secrets, loader=self.loader)
        owner = delivery.keys.delivery_owner()
        repo = SyncJobStateRepo(self.db)
        state = repo.get(job_id, self.consumer_id)
        replay = state is not None
        if state is None:
            descriptor = self.client.get_delivery(job_id, expected=owner)
            validated = delivery.validate_and_decrypt(descriptor)
            statuses = {o.state for o in validated.receipt.outcomes}
            result = PullResult(
                job_id=job_id,
                job_status=(
                    "failed"
                    if not statuses & {"complete", "partial_resumable"}
                    else "partial"
                    if statuses & {"failed", "partial_resumable"}
                    else "completed"
                ),
                accounts_loaded=0,
                transactions_loaded=0,
                balances_loaded=0,
                transactions_removed=0,
                institutions=[],
                refresh_state="pending" if refresh else "deferred",
            )
            with self.db.transaction():
                for native in validated.data:
                    institution = native.metadata.institutions[0]
                    result.institutions.append(institution)
                    if institution.status == "failed":
                        continue
                    result.transactions_removed += (
                        self.loader.handle_removed_transactions(
                            native.removed_transactions,
                            provider_item_ids={institution.provider_item_id},
                        )
                    )
                    loaded = self.loader.load(native, job_id, in_outer_txn=True)
                    result.transactions_loaded += loaded.transactions_loaded
                    result.accounts_loaded += loaded.accounts_loaded
                    result.balances_loaded += loaded.balances_loaded
                    result.securities_loaded += loaded.securities_loaded
                    result.investment_transactions_loaded += (
                        loaded.investment_transactions_loaded
                    )
                    result.holdings_loaded += loaded.holdings_loaded
                    result.holding_lots_loaded += loaded.holding_lots_loaded
                    result.security_prices_loaded += loaded.security_prices_loaded
                retired = (
                    MatchingService(self.db).retire_removed()
                    if result.transactions_removed
                    else 0
                )
                repo.ensure(
                    job_id,
                    self.consumer_id,
                    SyncJobDetails(
                        sources=[],
                        result=result,
                        delivery=validated.receipt,
                    ),
                )
            record_pending_retirements(retired)
            state = repo.get(job_id, self.consumer_id)
            if state is None:
                raise RuntimeError("Sync recovery evidence is missing")
        receipt = state.details.delivery
        if (
            receipt is None
            or receipt.server_url != self.client.server_url
            or receipt.descriptor.job_id != job_id
        ):
            raise SyncAPIError("Encrypted delivery receipt mismatch.")
        if state.details.result.ack_state != "confirmed":
            if replay:
                delivery.keys.delivery_identity(
                    receipt.descriptor.generation, committed_recipient=receipt.recipient
                )
            try:
                self.client.ack_delivery(
                    job_id,
                    manifest_digest=receipt.descriptor.manifest_digest,
                    expected=owner,
                )
            except SyncError:
                state.details.result.ack_state = "unknown"
                state.details.result.ack_error_code = "ack_confirmation_unavailable"
            else:
                state.details.result.ack_state = "confirmed"
                state.details.result.ack_error_code = None
            self._save_recovery(repo, state)
        finished = self._finish_job(
            state, refresh=refresh, progress=None, recover=replay, local_only=True
        )

        if replay:
            return finished.model_copy(update=dict.fromkeys(_LOAD_COUNTS, 0))
        return finished

    def pull(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        provider: str | None = None,
        connection_id: str | None = None,
        history_start: date | None = None,
        force: bool = False,
        refresh: bool = True,
        progress: Callable[[ProgressEvent], None] | None = None,
    ) -> PullResult:
        """Load a whole accepted broker job durably before ack, setup and refresh."""
        started = time.monotonic()
        counts = {provider if provider in {"plaid", "simplefin"} else "all": 0}
        try:
            result = self._pull_job(
                institution=institution,
                provider_item_id=provider_item_id,
                provider=provider,
                connection_id=connection_id,
                history_start=history_start,
                force=force,
                refresh=refresh,
                progress=progress,
                counts=counts,
            )
        except Exception:
            for name in counts:
                SYNC_PULL_OUTCOMES_TOTAL.labels(provider=name, status="failed").inc()
            raise
        else:
            for name in counts:
                sources = [
                    source
                    for source in result.source_results
                    if source.provider == name
                ]
                complete = (
                    result.job_status == "completed"
                    and bool(sources)
                    and all(
                        source.outcomes
                        and all(
                            outcome.status == "complete" for outcome in source.outcomes
                        )
                        for source in sources
                    )
                )
                SYNC_PULL_OUTCOMES_TOTAL.labels(
                    provider=name, status="success" if complete else "failed"
                ).inc()
            for institution_result in result.institutions:
                if (
                    institution_result.status == "failed"
                    and institution_result.error_code
                ):
                    SYNC_INSTITUTION_ERRORS_TOTAL.labels(
                        error_code=institution_result.error_code
                    ).inc()
            return result
        finally:
            for name in counts:
                SYNC_PULL_DURATION_SECONDS.labels(provider=name).observe(
                    time.monotonic() - started
                )

    def _pull_job(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        provider: str | None = None,
        connection_id: str | None = None,
        history_start: date | None = None,
        force: bool = False,
        refresh: bool = True,
        progress: Callable[[ProgressEvent], None] | None = None,
        counts: dict[str, int],
    ) -> PullResult:
        """Load a whole accepted broker job durably before ack, setup and refresh."""
        if (
            sum(
                value is not None
                for value in (institution, provider_item_id, connection_id)
            )
            > 1
        ):
            raise UserError(
                "Choose one institution or exact connection selector",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if force and history_start is not None:
            raise UserError(
                "force and history_start are mutually exclusive",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        _validate_history_start(history_start)
        selected_connection = None
        if institution is not None:
            selected_connection = self._find_institution(institution)
        elif connection_id is not None:
            selected_connection = self._find_connection(connection_id)
        expected_provider = provider
        expected_item_id = provider_item_id
        if institution is not None or connection_id is not None:
            if selected_connection is None:
                raise UserError(
                    "Connection not found", code=error_codes.MUTATION_NOT_FOUND
                )
            if provider is not None and provider != selected_connection.provider:
                raise UserError(
                    "Provider does not match the selected connection",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            connection_id = selected_connection.id
            expected_provider = selected_connection.provider
            if selected_connection.provider == "plaid":
                if not selected_connection.provider_item_id:
                    raise SyncAPIError(
                        "Selected Plaid connection lacks native item scope"
                    )
                expected_item_id = selected_connection.provider_item_id
        metric_provider = expected_provider or (
            "plaid" if provider_item_id is not None else None
        )
        if metric_provider is not None and metric_provider in {"plaid", "simplefin"}:
            counts.clear()
            counts[metric_provider] = 0
        if progress is not None:
            progress(ProgressEvent("Syncing institutions"))
        trigger = self.client.trigger_sync(
            provider_item_id=provider_item_id,
            reset_cursor=force,
            provider=provider,
            connection_id=connection_id,
            history_start=history_start,
        )
        job_id = str(trigger.job_id)
        data = self.client.get_data(job_id)
        if data.sources:
            counts.clear()
            counts.update({source.provider: 0 for source in data.sources})
        context = self.client.get_status(job_id)
        if (
            str(context.job_id) != job_id
            or str(data.job_id) != job_id
            or context.status != data.status
            or trigger.status != data.status
            or context.started_at is None
            or context.completed_at is None
        ):
            raise SyncAPIError("Sync job metadata does not match the accepted result")
        job_context = SimpleFINJobContext(
            status=data.status,
            started_at=context.started_at,
            completed_at=context.completed_at,
        )
        expected = [
            _SOURCE_RESULT.validate_python(source.model_dump(exclude={"batches"}))
            for source in data.sources
        ]
        observed = _SOURCE_RESULTS.validate_python(context.results)
        if self._source_evidence(expected) != self._source_evidence(observed):
            raise SyncAPIError(
                "Sync source metadata does not match the accepted result"
            )
        for source in data.sources:
            if (
                connection_id is not None
                and source.connection_id != UUID(connection_id)
                or expected_provider is not None
                and source.provider != expected_provider
                or expected_item_id is not None
                and (
                    not isinstance(source, PlaidSource)
                    or any(
                        isinstance(outcome.native_scope, PlaidItemScope)
                        and outcome.native_scope.provider_item_id != expected_item_id
                        for outcome in source.outcomes
                    )
                )
            ):
                raise SyncAPIError("Sync source is outside the requested scope")
        # Validate provider payload shapes before any mutations; never expose Pydantic input dumps.
        plaid_data: dict[tuple[int, int], PlaidSyncDataResponse] = {}
        plaid_batch_ids: set[UUID] = set()
        plaid_batch_digests: dict[UUID, str] = {}
        plaid_item_ids: set[str] = set()
        plaid_item_overlap = False
        try:
            for source_index, source in enumerate(data.sources):
                if isinstance(source, PlaidSource):
                    for batch_index, batch in enumerate(source.batches):
                        # Plaid snapshot identity contains job and batch, not connection.
                        if batch.batch_id in plaid_batch_ids:
                            raise SyncAPIError(
                                "Sync job contains duplicate Plaid batch IDs"
                            )
                        plaid_batch_ids.add(batch.batch_id)
                        native = PlaidSyncDataResponse.model_validate(batch.payload)
                        if native.metadata.job_id != job_id:
                            raise SyncAPIError(
                                "Sync provider job metadata does not match the accepted result"
                            )
                        reported_items = {
                            inst.provider_item_id
                            for inst in native.metadata.institutions
                        }
                        if plaid_item_ids & reported_items:
                            plaid_item_overlap = True
                        plaid_item_ids.update(reported_items)
                        if native.removed_transactions and not reported_items:
                            raise SyncAPIError(
                                "Sync transaction removals require reported item scope"
                            )
                        if expected_item_id is not None and any(
                            row.provider_item_id != expected_item_id
                            for row in (
                                *native.metadata.institutions,
                                *native.securities,
                                *native.investment_transactions,
                                *native.investment_holdings,
                            )
                        ):
                            raise SyncAPIError(
                                "Sync provider item is outside the requested scope"
                            )
                        if any(
                            security.provider_item_id not in reported_items
                            for security in native.securities
                        ):
                            raise SyncAPIError(
                                "Sync security item scope is not reported by its batch"
                            )
                        plaid_batch_digests[batch.batch_id] = sha256(
                            json.dumps(
                                {
                                    "job_id": job_id,
                                    "connection_id": str(source.connection_id),
                                    "credential_generation": source.credential_generation,
                                    "batch": batch.model_dump(mode="json"),
                                },
                                sort_keys=True,
                                separators=(",", ":"),
                                ensure_ascii=False,
                                allow_nan=False,
                            ).encode()
                        ).hexdigest()
                        plaid_data[source_index, batch_index] = native
        except ValidationError:
            raise SyncAPIError("Sync provider payload validation failed") from None
        result = PullResult(
            job_id=job_id,
            job_status=data.status,
            transactions_loaded=0,
            accounts_loaded=0,
            balances_loaded=0,
            transactions_removed=0,
            institutions=[],
            source_results=expected,
            refresh_state="pending" if refresh else "deferred",
        )
        if progress is not None:
            progress(ProgressEvent("Loading synced data"))
        receipt_writes = 0
        plaid_rows_written = 0
        repo = SyncJobStateRepo(self.db)
        previous = repo.get(job_id, self.consumer_id)
        new_job = previous is None
        if previous is not None:
            if previous.details.delivery is not None:
                raise SyncAPIError(
                    "Cannot replay an encrypted job as a provider batch."
                )
            retained_digests = {
                batch_id: source.batch_digests.get(batch_id)
                for source in previous.details.sources
                if source.source.provider == "plaid"
                for batch_id in source.batch_ids
            }
            if retained_digests != plaid_batch_digests:
                raise SyncAPIError(
                    "Conflicting or unverifiable immutable Plaid batch evidence"
                )
        elif plaid_item_overlap:
            raise SyncAPIError("Sync job contains overlapping Plaid item batches")
        references: list[SyncJobSource] = []
        matches_retired = 0
        with self.db.transaction():
            for source_index, (source, source_result) in enumerate(
                zip(data.sources, expected, strict=True)
            ):
                item_ids: set[str] = set()
                batch_ids = [batch.batch_id for batch in source.batches]
                if isinstance(source, SimpleFINSource):
                    loaded = SimpleFINExtractor(self.db).load(
                        source, job_id=data.job_id, job_context=job_context
                    )
                    batch_ids = loaded.batch_ids
                    receipt_writes += 1
                    result.accounts_loaded += loaded.accounts
                    result.transactions_loaded += loaded.transactions
                    counts[source.provider] += loaded.transactions
                    result.balances_loaded += loaded.balances
                    source_result.outcomes = loaded.outcomes
                else:
                    account_scopes: set[tuple[str, str]] = set()
                    for batch_index, batch in enumerate(source.batches):
                        native = plaid_data[source_index, batch_index]
                        account_items = self.loader.build_account_to_item_map(native)
                        item_ids.update(account_items.values())
                        account_scopes.update(account_items.items())
                        item_ids.update(
                            inst.provider_item_id
                            for inst in native.metadata.institutions
                        )
                        # Reapplying an older committed job would overwrite newer Raw.
                        if not new_job:
                            continue
                        result.transactions_removed += (
                            self.loader.handle_removed_transactions(
                                native.removed_transactions,
                                provider_item_ids={
                                    inst.provider_item_id
                                    for inst in native.metadata.institutions
                                },
                            )
                        )
                        loaded_plaid = self.loader.load(
                            native,
                            job_id,
                            batch_id=batch.batch_id,
                            in_outer_txn=True,
                        )
                        plaid_rows_written += loaded_plaid.rows_written
                        counts[source.provider] += loaded_plaid.transactions_loaded
                        for count_name in (
                            "accounts_loaded",
                            "transactions_loaded",
                            "balances_loaded",
                            "securities_loaded",
                            "investment_transactions_loaded",
                            "holdings_loaded",
                            "holding_lots_loaded",
                            "security_prices_loaded",
                        ):
                            setattr(
                                result,
                                count_name,
                                getattr(result, count_name)
                                + getattr(loaded_plaid, count_name),
                            )
                        result.institutions.extend(
                            inst.model_copy(
                                update={
                                    "error": "Provider retrieval incomplete"
                                    if inst.status == "failed"
                                    else None,
                                    "error_code": inst.error_code
                                    if inst.error_code in _ERROR_GUIDANCE
                                    else "provider_error"
                                    if inst.status == "failed"
                                    else None,
                                }
                            )
                            for inst in native.metadata.institutions
                        )
                    reported_scopes = {
                        (outcome.account_id, outcome.native_scope.provider_item_id)
                        for outcome in source.outcomes
                        if outcome.account_id is not None
                        and isinstance(outcome.native_scope, PlaidItemScope)
                    }
                    source_result.outcomes.extend(
                        ScopeOutcome(
                            account_id=account_id,
                            native_scope=PlaidItemScope(
                                kind="plaid_item", provider_item_id=item_id
                            ),
                            window=None,
                            status="partial",
                            error_code="provider_error",
                        )
                        for account_id, item_id in sorted(
                            account_scopes - reported_scopes
                        )
                    )
                    covered_item_ids = {
                        outcome.native_scope.provider_item_id
                        for outcome in source_result.outcomes
                        if isinstance(outcome.native_scope, PlaidItemScope)
                    }
                    source_result.outcomes.extend(
                        ScopeOutcome(
                            account_id=None,
                            native_scope=PlaidItemScope(
                                kind="plaid_item", provider_item_id=item_id
                            ),
                            window=None,
                            status="partial",
                            error_code="provider_error",
                        )
                        for item_id in sorted(item_ids - covered_item_ids)
                    )
                    # Broker credit cannot substitute for a delivered native scope.
                    source_result.outcomes.extend(
                        outcome.model_copy(
                            update={
                                "status": "partial",
                                "error_code": "provider_error",
                            }
                        )
                        for outcome in source.outcomes
                        if outcome.status == "complete"
                        and isinstance(outcome.native_scope, PlaidItemScope)
                        and (
                            outcome.native_scope.provider_item_id not in item_ids
                            if outcome.account_id is None
                            else (
                                outcome.account_id,
                                outcome.native_scope.provider_item_id,
                            )
                            not in account_scopes
                        )
                    )
                references.append(
                    SyncJobSource(
                        source=_SOURCE_RESULT.validate_python(
                            source.model_dump(exclude={"batches"})
                        ),
                        batch_ids=batch_ids,
                        plaid_item_ids=sorted(item_ids),
                        batch_digests={
                            batch.batch_id: plaid_batch_digests[batch.batch_id]
                            for batch in source.batches
                        }
                        if isinstance(source, PlaidSource)
                        else {},
                    )
                )
            if result.transactions_removed:
                matches_retired = MatchingService(self.db).retire_removed()
            # Unchanged Plaid content still advances raw metadata read by models.
            if (
                not receipt_writes
                and not plaid_rows_written
                and not result.transactions_removed
            ):
                result.refresh_state = "complete"
            repo.ensure(
                job_id,
                self.consumer_id,
                SyncJobDetails(sources=references, result=result),
            )
            state = repo.get(job_id, self.consumer_id)
            if state is None:
                raise RuntimeError("Sync recovery evidence is missing")
        record_pending_retirements(matches_retired)
        finished = self._finish_job(
            state, refresh=refresh, progress=progress, recover=False
        )
        return finished.model_copy(
            update={name: getattr(result, name) for name in _LOAD_COUNTS}
        )

    @staticmethod
    def _source_evidence(
        sources: list[ProviderSourceResult], *, after_ack: bool = False
    ) -> list[dict[str, object]]:
        return [
            source.model_dump(
                # Only SimpleFIN history changes when the broker grants ack credit.
                exclude={"history"}
                if after_ack and isinstance(source, SimpleFINSourceResult)
                else set()
            )
            for source in sorted(
                sources,
                key=lambda source: (
                    source.provider,
                    str(source.connection_id),
                    source.credential_generation,
                    source.protocol_version
                    if isinstance(source, SimpleFINSourceResult)
                    else None,
                ),
            )
        ]

    def recover(
        self,
        job_id: str,
        *,
        refresh: bool = True,
        local_only: bool = False,
        progress: Callable[[ProgressEvent], None] | None = None,
    ) -> PullResult:
        """Resume an ingested job using status and local Raw, never provider retrieval."""
        state = SyncJobStateRepo(self.db).get(job_id, self.consumer_id)
        if state is None:
            raise UserError(
                "No durably ingested sync job matches this profile",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        return self._finish_job(
            state,
            refresh=refresh,
            progress=progress,
            recover=True,
            local_only=local_only,
        )

    def _finish_job(
        self,
        state: SyncJobState,
        *,
        refresh: bool,
        progress: Callable[[ProgressEvent], None] | None,
        recover: bool,
        local_only: bool = False,
    ) -> PullResult:
        repo = SyncJobStateRepo(self.db)
        result = state.details.result
        job_id = str(state.job_id)
        if (
            not local_only
            and state.details.delivery is None
            and result.ack_state not in {"confirmed", "unavailable"}
        ):
            try:
                ack = None
                if recover:
                    status = self.client.get_status(job_id)
                    if status.acked_at is not None:
                        ack = SyncAckV2Response(
                            job_id=status.job_id,
                            contract_version=2,
                            status="acked",
                            acked_at=status.acked_at,
                            results=status.results,
                        )
                if ack is None:
                    ack = SyncAckV2Response.model_validate(
                        self.client.ack(job_id), from_attributes=True
                    )
                if ack.job_id != state.job_id or self._source_evidence(
                    ack.results, after_ack=True
                ) != self._source_evidence(
                    [item.source for item in state.details.sources], after_ack=True
                ):
                    raise ValueError("Mismatched acknowledgement evidence")
                result.ack_state, result.ack_error_code = "confirmed", None
                state.acked_at = ack.acked_at
                state.details.acknowledgement = ack
                self._save_recovery(repo, state)
            except Exception as error:
                unavailable = isinstance(error, SyncAPIError) and error.status_code in {
                    404,
                    410,
                }
                result.ack_state = "unavailable" if unavailable else "unknown"
                result.ack_error_code = (
                    "ack_result_unavailable"
                    if unavailable
                    else "ack_confirmation_unavailable"
                )
                logger.warning(
                    f"Sync acknowledgement confirmation unavailable (job_id={job_id})"
                )
                self._save_recovery(repo, state)
        if result.setup_state != "complete":
            try:
                account_binding_changed = self._repair_accounts(state)
                resolver = SecurityResolver(self.db, actor="system")
                result.security_resolution = resolver.resolve_all()
                result.security_resolution_error = None
                result.setup_state, result.setup_error_code = "complete", None
                # Newly accepted bindings affect derived rows even after a zero-write replay.
                if (
                    resolver.writes or account_binding_changed
                ) and result.refresh_state == "complete":
                    result.refresh_state = "pending"
            except Exception:
                result.setup_state, result.setup_error_code = (
                    "failed",
                    "local_setup_failed",
                )
                logger.warning(f"Sync local setup requires repair (job_id={job_id})")
            self._save_recovery(repo, state)
        if refresh and result.refresh_state != "complete":
            try:
                if progress is not None:
                    progress(ProgressEvent("Refreshing reports"))
                refreshed = _refresh(
                    self.db,
                    steps=[
                        "match",
                        "investment_match",
                        "transform",
                        "categorize",
                        "identity",
                    ]
                    if recover
                    else None,
                    progress=progress,
                )
                result.transforms_applied = refreshed.applied
                result.transforms_duration_seconds = refreshed.duration_seconds
                result.transforms_error = (
                    "Local refresh failed; retry this job locally"
                    if refreshed.error
                    else None
                )
                result.transfers_retired = refreshed.transfers_retired
                result.refresh_steps = _step_outcome(refreshed)
                result.refresh_state = (
                    "failed"
                    if refreshed.error or result.refresh_steps.has_failure
                    else "complete"
                )
            except Exception:
                result.refresh_state = "failed"
                result.transforms_error = "Local refresh failed; retry this job locally"
                logger.warning(f"Sync local refresh requires repair (job_id={job_id})")
            self._save_recovery(repo, state)
        result.inspection_error_code = None
        sources: list[SyncSourceView] = []
        try:
            if result.setup_state == "complete":
                result.investment_source_overlap_accounts = (
                    self._investment_source_overlap()
                )
            if result.refresh_state == "complete":
                result.opening_bootstrap_rows = self._count_bootstrap_rows()
            sources = self._public_sources(state)
        except Exception:
            result.inspection_error_code = "local_inspection_failed"
            logger.warning(f"Sync local inspection requires retry (job_id={job_id})")
        self._save_recovery(repo, state)
        public_result = result.model_copy(deep=True)
        public_result.sources = sources
        acknowledgement = state.details.acknowledgement
        if result.ack_state == "confirmed" and acknowledgement is not None:
            for source in public_result.source_results:
                if not isinstance(source, SimpleFINSourceResult):
                    continue
                for acknowledged in acknowledgement.results:
                    if (
                        isinstance(acknowledged, SimpleFINSourceResult)
                        and acknowledged.connection_id == source.connection_id
                        and acknowledged.credential_generation
                        == source.credential_generation
                        and acknowledged.protocol_version == source.protocol_version
                    ):
                        # Completion needs post-ack native scopes, not merged account IDs.
                        source.history = (
                            acknowledged.history.model_copy(deep=True)
                            if acknowledged.history is not None
                            else None
                        )
                        break
        return public_result

    def _account_reference(
        self, connection_id: UUID, protocol: str, scope: NativeScope, native_id: str
    ) -> tuple[str | None, str]:
        """Reuse native identity and accepted bindings without projecting their inputs."""
        origin = source_origin(
            connection_id,
            protocol,
            scope.org.model_dump(by_alias=True, exclude_none=True)
            if isinstance(scope, SimpleFINV1OrgScope)
            else scope.model_dump(by_alias=True),
        )
        row = self.db.execute(
            f"""SELECT account_id FROM {ACCOUNT_LINKS.full_name}
                WHERE source_type = 'simplefin' AND source_origin = ? AND ref_kind = 'source_native'
                  AND ref_value = ? AND status = 'accepted'""",  # trusted TableRef and parameterized identity
            [origin, native_id],
        ).fetchone()
        if row is None:
            return None, "Unresolved account"
        account_id = str(row[0])
        return account_id, fetch_account_name(self.db, account_id) or "Account"

    def _history_view(
        self,
        snapshot: SimpleFINHistorySnapshot | None,
        connection_id: UUID,
        protocol: str,
    ) -> SyncHistoryView | None:
        if snapshot is None:
            return None
        accounts: list[SyncHistoryAccountView] = []
        for account in snapshot.accounts:
            account_id, name = self._account_reference(
                connection_id, protocol, account.native_scope, account.account_id
            )
            accounts.append(
                SyncHistoryAccountView(
                    account_id=account_id,
                    account_name=name,
                    acknowledged_intervals=account.acknowledged_intervals,
                    history_target=account.history_target,
                )
            )
        return SyncHistoryView(
            observed_at=snapshot.observed_at,
            replay_required=snapshot.replay_required,
            discovery_history_target=snapshot.discovery_history_target,
            accounts=accounts,
        )

    def _public_sources(self, state: SyncJobState) -> list[SyncSourceView]:
        acknowledgement = state.details.acknowledgement
        confirmed = (
            state.details.result.ack_state == "confirmed"
            and acknowledgement is not None
        )
        sources = (
            acknowledgement.results
            if confirmed and acknowledgement is not None
            else [item.source for item in state.details.sources]
        )
        projected: list[SyncSourceView] = []
        for source in sources:
            simplefin = isinstance(source, SimpleFINSourceResult)
            protocol = source.protocol_version if simplefin else None
            history = (
                self._history_view(
                    source.history, source.connection_id, source.protocol_version
                )
                if simplefin
                else None
            )
            outcomes: list[SyncScopeView] = []
            local_source = next(
                (
                    item
                    for item in state.details.result.source_results
                    if item.connection_id == source.connection_id
                ),
                source,
            )
            for outcome in local_source.outcomes:
                account_id, name = (None, "Unresolved account")
                if (
                    simplefin
                    and outcome.account_id is not None
                    and outcome.native_scope is not None
                ):
                    account_id, name = self._account_reference(
                        source.connection_id,
                        source.protocol_version,
                        outcome.native_scope,
                        outcome.account_id,
                    )
                outcomes.append(
                    SyncScopeView(
                        account_id=account_id,
                        account_name=name,
                        scope_kind="account"
                        if outcome.account_id is not None
                        else "connection"
                        if outcome.native_scope is not None
                        else "general",
                        status=outcome.status,
                        error_code=_safe_error_code(outcome.error_code),
                        window=outcome.window,
                        retry_at=outcome.retry_at,
                    )
                )
            projected.append(
                SyncSourceView(
                    provider=source.provider,
                    connection_id=str(source.connection_id),
                    credential_generation=source.credential_generation,
                    protocol_version=protocol,
                    history_phase="unknown"
                    if history is None
                    else "post_ack"
                    if confirmed
                    else "pre_ack",
                    history=history,
                    outcomes=outcomes,
                )
            )
        return projected

    @staticmethod
    def _save_recovery(repo: SyncJobStateRepo, state: SyncJobState) -> None:
        try:
            repo.save(state)
        except Exception:
            # The pending row committed with Raw still identifies the recoverable job.
            logger.warning(
                f"Sync recovery state update unavailable (job_id={state.job_id})"
            )

    def _repair_accounts(self, state: SyncJobState) -> bool:
        """Rebuild resolver inputs from durable native evidence after payload expiry."""
        accounts: list[SourceAccount] = []
        if state.details.delivery is not None:
            accounts.extend(
                self._plaid_accounts([
                    inst.provider_item_id
                    for inst in state.details.result.institutions
                    if inst.status == "completed"
                ])
            )
        for reference in state.details.sources:
            source = reference.source
            if isinstance(source, SimpleFINSourceResult):
                receipt = self.db.execute(
                    f"""SELECT source_metadata, batch_ids FROM {SIMPLEFIN_SYNC_RECEIPTS.full_name}
                        WHERE job_id = ? AND connection_id = ?""",
                    [str(state.job_id), str(source.connection_id)],
                ).fetchone()
                if receipt is None:
                    raise ValueError("Durable SimpleFIN receipt missing")
                rows = self.db.execute(
                    f"""SELECT batch_id, fetched_at, window_start, window_end, original_payload
                        FROM {SIMPLEFIN_RESPONSES.full_name}
                        WHERE batch_id IN (SELECT UNNEST(?::UUID[])) ORDER BY batch_id""",
                    [json.loads(receipt[1])],
                ).fetchall()
                restored = SimpleFINSource.model_validate({
                    **json.loads(receipt[0]),
                    "batches": [
                        {
                            "batch_id": row[0],
                            "fetched_at": as_utc(row[1]),
                            "window": {
                                "start": as_utc(row[2]),
                                "end": as_utc(row[3]),
                            },
                            "payload": json.loads(row[4]),
                        }
                        for row in rows
                    ],
                })
                if len(restored.batches) != len(reference.batch_ids):
                    raise ValueError("Durable SimpleFIN batch evidence missing")
                accounts.extend(SimpleFINExtractor(self.db).source_accounts(restored))
            else:
                accounts.extend(self._plaid_accounts(reference.plaid_item_ids))
        observations = MetricObservations()
        resolver = AccountResolver(self.db, actor="system")
        changed = False
        with self.db.transaction():
            for account in accounts:
                previous = resolver.accepted_native_account_id(account)
                resolved = resolver.resolve(account, in_outer_txn=True)
                observations.counter(
                    ACCOUNT_LINK_OUTCOMES_TOTAL, labels={"result": resolved.outcome}
                )
                changed = changed or previous is None
        observations.flush()
        return changed

    def _plaid_accounts(self, plaid_items: list[str]) -> list[SourceAccount]:
        rows = self.db.execute(
            f"""SELECT source_account_key, source_origin, name, institution_name, mask,
                       persistent_account_id,
                       COALESCE(account_subtype, account_type) FROM {PLAID_ACCOUNTS.full_name}
                WHERE source_origin IN (SELECT UNNEST(?::VARCHAR[])) ORDER BY source_origin, source_account_key""",
            [plaid_items],
        ).fetchall()
        return [
            SourceAccount(
                source_type="plaid",
                source_origin=row[1],
                source_account_key=row[0],
                source_label=row[2],
                last_four=row[4],
                institution=row[3],
                persistent_token=row[5],
                name_facts=AccountNameFacts(institution_name=row[3], category=row[6]),
            )
            for row in rows
        ]

    def _investment_source_overlap(self) -> list[str]:
        """Canonical accounts with manual and Plaid transaction or holdings evidence."""
        try:
            return investment_source_overlap(self.db)
        except duckdb.CatalogException:  # tables may not exist on fresh DBs
            return []

    def _count_bootstrap_rows(self) -> int:
        """Count synthetic opening-lot bootstrap rows (spec: counted in the sync envelope).

        Cumulative across all history, not scoped to this pull — bootstrap
        writes once per (account, source_origin), so a later sync with zero
        new bootstrap activity still reports every lot seeded on any earlier
        pull. The CLI wording must read as a standing count, not a per-pull
        delta (see sync.py's "opening lot(s) seeded" line).
        """
        try:
            row = self.db.execute(
                f"SELECT COUNT(*) FROM {FCT_INVESTMENT_TRANSACTIONS.full_name} "  # TableRef constant
                "WHERE subtype = 'opening_bootstrap'"
            ).fetchone()
        except duckdb.CatalogException:  # core view absent before first transform
            return 0
        return int(row[0]) if row else 0

    # ------------------------------ Link ------------------------------

    def initiate_link(
        self,
        *,
        institution: str | None = None,
        return_to: str | None = None,
        provider: str | None = None,
        connection_id: str | None = None,
    ) -> LinkInitiateResponse:
        """Start a provider-mediated browser link for a new or exact existing grant."""
        validate_pull_selectors(
            institution=institution, provider=provider, connection_id=connection_id
        )
        existing = (
            self._find_connection(connection_id)
            if connection_id
            else self._find_institution(institution)
            if institution
            else None
        )
        if connection_id and existing is None:
            raise UserError("Connection not found", code=error_codes.MUTATION_NOT_FOUND)
        if existing is not None:
            if provider is not None and provider != existing.provider:
                raise UserError(
                    "Provider does not match connection",
                    code=error_codes.MUTATION_INVALID_INPUT,
                )
            provider, connection_id = existing.provider, existing.id
        if (provider or "plaid") == "plaid":
            return self.client.initiate_link(
                provider="plaid",
                provider_item_id=existing.provider_item_id
                if existing is not None
                else None,
                return_to=return_to,
            )
        return self.client.initiate_link(
            provider="simplefin", connection_id=connection_id
        )

    def link(
        self,
        *,
        institution: str | None = None,
        auto_pull: bool = True,
        provider: str | None = None,
        connection_id: str | None = None,
        return_to: str | None = None,
        on_initiate: Callable[[LinkInitiateResponse], None] | None = None,
    ) -> LinkResult:
        """Link new institution OR re-authenticate existing one.

        When `institution` matches an existing connection, runs Plaid update mode
        against that item. When it matches none, falls through to a new-connection
        request (per design Section 8); the server's Link flow handles naming.
        Ambiguous matches (same name on multiple connections) raise.

        `on_initiate` is invoked synchronously with the LinkInitiateResponse before
        the service starts polling. The CLI uses this hook to display `link_url`
        and optionally open the user's browser. Without it, the service blocks on
        polling without surfacing the URL — only safe for callers that surface it
        themselves (MCP returns the URL in its envelope and never enters this path).
        """
        initiate = self.initiate_link(
            institution=institution,
            return_to=return_to,
            provider=provider,
            connection_id=connection_id,
        )
        if on_initiate is not None:
            on_initiate(initiate)
        status = self.client.poll_link_status(initiate.session_id)
        pull_result: PullResult | None = None
        if auto_pull and status.status == "linked":
            try:
                pull_result = (
                    self.pull(provider="simplefin", connection_id=status.connection_id)
                    if status.provider == "simplefin" and status.connection_id
                    else self.pull(provider_item_id=status.provider_item_id)
                )
            except Exception:
                logger.warning("Auto-pull failed after link; inspect sync status")
        return LinkResult(
            status=status.status,
            action=status.action,
            provider=status.provider,
            connection_id=status.connection_id,
            provider_item_id=status.provider_item_id or "",
            institution_name=status.institution_name,
            pull_result=pull_result,
        )

    # ------------------------------ Status and disconnect ------------------------------

    def recovery_jobs(self) -> list[PullResult]:
        """Expose local repair obligations independently of current remote grants."""
        return [
            state.details.result
            for state in SyncJobStateRepo(self.db).for_profile(self.consumer_id)
            if state.details.result.ack_state in {"pending", "unknown"}
            or state.details.result.setup_state != "complete"
            or state.details.result.refresh_state != "complete"
            or state.details.result.inspection_error_code is not None
        ]

    def list_connections(self) -> list[SyncConnectionView]:
        """Keep credential status, provider timestamps, history and local phases separate."""
        states = SyncJobStateRepo(self.db).for_profile(self.consumer_id)
        result: list[SyncConnectionView] = []
        for item in self.client.list_institutions():
            history = (
                self._history_view(item.history, UUID(item.id), item.protocol_version)
                if item.provider == "simplefin" and item.protocol_version is not None
                else None
            )
            phase = next(
                (
                    state.details.result
                    for state in states
                    if any(
                        str(reference.source.connection_id) == item.id
                        and reference.source.credential_generation
                        == item.credential_generation
                        for reference in state.details.sources
                    )
                ),
                None,
            )
            balance_at: datetime | None = None
            if item.history is not None and item.protocol_version is not None:
                for account in item.history.accounts:
                    origin = source_origin(
                        UUID(item.id),
                        item.protocol_version,
                        account.native_scope.org.model_dump(
                            by_alias=True, exclude_none=True
                        )
                        if isinstance(account.native_scope, SimpleFINV1OrgScope)
                        else account.native_scope.model_dump(by_alias=True),
                    )
                    row = self.db.execute(
                        f"""SELECT MAX(balance_at) FROM {SIMPLEFIN_BALANCES.full_name} WHERE source_origin = ? AND source_account_key = ? AND validation_error IS NULL""",
                        [origin, account.account_id],
                    ).fetchone()  # trusted TableRef and bound native identity
                    if row is None or row[0] is None:
                        balance_at = None
                        break
                    if balance_at is None or row[0] < balance_at:
                        balance_at = row[0]
            result.append(
                SyncConnectionView(
                    **item.model_copy(
                        update={"error_code": _safe_error_code(item.error_code)}
                    ).model_dump(),
                    safe_history=history,
                    history_phase="current" if history is not None else "unknown",
                    provider_balance_at=balance_at,
                    setup_state=phase.setup_state if phase else "unknown",
                    refresh_state=phase.refresh_state if phase else "unknown",
                    guidance=self._guidance_for(
                        status=item.status,
                        error_code=item.error_code,
                        connection_id=item.id,
                        provider=item.provider,
                    ),
                )
            )
        return result

    def disconnect(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        connection_id: str | None = None,
    ) -> SyncDisconnectResult:
        """Resolve a target (name or exact item) to a connection and disconnect it."""
        inst = self.plan_disconnect(
            institution=institution,
            provider_item_id=provider_item_id,
            connection_id=connection_id,
        )
        response = self.client.disconnect(
            inst.id,
            credential_generation=inst.credential_generation,
            accounts=inst.accounts,
        )
        return SyncDisconnectResult(
            **inst.model_copy(update={"accounts": response.accounts}).model_dump(),
            remote_revocation=response.remote_revocation,
        )

    def plan_disconnect(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        connection_id: str | None = None,
    ) -> ConnectedInstitution:
        """Resolve the exact live connection that a disconnect targets.

        `provider_item_id` targets one connection exactly — set when an
        institution has more than one (e.g. after a relink), where
        `institution` alone is ambiguous and `_find_institution` refuses it.
        Mutually exclusive with `institution`, mirroring `pull()`'s guard.
        """
        _require_one_selector(institution, provider_item_id, connection_id)
        if connection_id is not None:
            connection = self._find_connection(connection_id)
            if connection is None:
                raise UserError(
                    "Connection not found", code=error_codes.MUTATION_NOT_FOUND
                )
            return connection
        if provider_item_id is not None:
            inst = self._find_institution_by_item(provider_item_id)
            if inst is None:
                raise UserError(
                    f"no connected institution with provider_item_id "
                    f"'{provider_item_id}' — run `moneybin sync status` to "
                    f"list connected banks",
                    code=error_codes.MUTATION_NOT_FOUND,
                )
            return inst
        inst = self._find_institution(institution or "")
        if inst is None:
            raise UserError(
                f"no connected institution matching '{institution}' — "
                f"run `moneybin sync status` to list connected banks",
                code=error_codes.MUTATION_NOT_FOUND,
            )
        return inst

    def disconnect_confirmed(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        connection_id: str | None = None,
        verify: Callable[[ConnectedInstitution], None],
    ) -> SyncDisconnectResult:
        """Verify the live target immediately before deleting the connection."""
        inst = self.plan_disconnect(
            institution=institution,
            provider_item_id=provider_item_id,
            connection_id=connection_id,
        )
        verify(inst)
        response = self.client.disconnect(
            inst.id,
            credential_generation=inst.credential_generation,
            accounts=inst.accounts,
        )
        return SyncDisconnectResult(
            **inst.model_copy(update={"accounts": response.accounts}).model_dump(),
            remote_revocation=response.remote_revocation,
        )

    # ------------------------------ Purge ------------------------------

    def plan_purge(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        connection_id: str | None = None,
    ) -> SyncPurgePlan:
        """Resolve one item and count everything a purging disconnect removes.

        Read-only. ``institution`` resolves through the server exactly as
        ``plan_disconnect`` does. ``provider_item_id`` first tries the server
        and then falls back to the local rows alone, so an item the server
        already dropped — the orphan a plain disconnect leaves behind — is
        still reachable by its id. Both paths ask the server first, so the
        server has to answer even for an item it no longer lists.
        """
        _require_one_selector(institution, provider_item_id, connection_id)
        if connection_id is not None:
            connection = self.plan_disconnect(connection_id=connection_id)
            provider_item_id = connection.provider_item_id
        elif provider_item_id is None:
            connection = self._find_institution(institution or "")
            if connection is None:
                raise UserError(
                    f"no connected institution matching '{institution}' — "
                    f"run `moneybin sync status` to list connected banks",
                    code=error_codes.MUTATION_NOT_FOUND,
                    hint=(
                        "A connection the server no longer lists can still be "
                        "purged by its provider_item_id."
                    ),
                )
            provider_item_id = connection.provider_item_id
        else:
            connection = self._find_institution_by_item(provider_item_id)

        if connection is not None and connection.provider != _PROVIDER:
            raise UserError(
                "SimpleFIN purge is not supported; disconnect preserves imported history.",
                code=error_codes.MUTATION_INVALID_INPUT,
            )
        if provider_item_id is None:
            raise UserError(
                "This connection has no Plaid item to purge",
                code=error_codes.MUTATION_INVALID_INPUT,
            )

        from moneybin.services.investment_membership_service import (
            InvestmentMembershipService,
        )

        InvestmentMembershipService(self.db).require_removable_sources(
            source_type=_PROVIDER, source_origin=provider_item_id
        )
        table_counts = tuple(
            (table.full_name, self._count_item_rows(table, provider_item_id))
            for table in _PURGE_TABLES
        ) + ((SECURITY_PRICES.full_name, self._count_item_prices(provider_item_id)),)
        link_ids = tuple(
            str(row[0])
            for row in self.db.execute(
                f"""
                SELECT link_id
                FROM {ACCOUNT_LINKS.full_name}
                WHERE status = 'accepted'
                  AND source_type = ?
                  AND source_origin = ?
                ORDER BY link_id
                """,  # TableRef + parameterized values
                [_PROVIDER, provider_item_id],
            ).fetchall()
        )
        decision_ids = self._orphaned_proposals(provider_item_id)
        plan = SyncPurgePlan(
            provider_item_id=provider_item_id,
            connection=connection,
            table_counts=table_counts,
            account_link_ids=link_ids,
            decision_ids=decision_ids,
        )
        if connection is None and plan.rows_to_delete == 0 and not link_ids:
            raise UserError(
                f"no connected institution with provider_item_id "
                f"'{provider_item_id}', and no locally pulled rows carry it — "
                f"run `moneybin sync status` to list connected banks",
                code=error_codes.MUTATION_NOT_FOUND,
            )
        return plan

    def purge_confirmed(
        self,
        *,
        institution: str | None = None,
        provider_item_id: str | None = None,
        connection_id: str | None = None,
        verify: Callable[[SyncPurgePlan], None],
        actor: str = "cli",
    ) -> SyncPurgePlan:
        """Re-plan, verify, disconnect on the server, then delete the local rows.

        The server call comes first because it is the half that cannot be rolled
        back: a remote failure leaves everything untouched, while a local failure
        after a remote success leaves exactly the orphan this method accepts by
        ``provider_item_id``, so the purge is re-runnable. The local half runs in
        one transaction: accepted ``app.account_links`` for the item are
        reversed, pending merge proposals that only this item's accounts still
        describe are rejected, and every ``raw.plaid_*`` row the item wrote is
        deleted.
        """
        remote_result = None
        # Set once the server half has landed, which no local rollback undoes.
        disconnected: SyncPurgePlan | None = None
        try:
            with self.db.transaction():
                live = self.plan_purge(
                    institution=institution,
                    provider_item_id=provider_item_id,
                    connection_id=connection_id,
                )
                verify(live)
                if live.connection is not None:
                    remote_result = self.client.disconnect(
                        live.connection.id,
                        credential_generation=live.connection.credential_generation,
                        accounts=live.connection.accounts,
                    )
                    disconnected = live
                self._purge_local(live, actor)
        except BaseException as exc:
            if disconnected is None:
                raise
            logger.warning(
                f"Server connection for sync item {disconnected.provider_item_id} "
                f"was removed but its local purge did not complete; re-run "
                f"sync disconnect --purge with that provider_item_id"
            )
            if not isinstance(exc, Exception):
                raise
            raise UserError(
                f"The server connection was removed, but the local purge of "
                f"provider_item_id '{disconnected.provider_item_id}' failed and was "
                f"rolled back; its locally pulled rows are still here.",
                code=error_codes.SYNC_ERROR,
                hint=(
                    f"Run 'moneybin sync disconnect --provider-item-id "
                    f"{disconnected.provider_item_id} --purge' to finish removing them."
                ),
            ) from exc
        logger.info(
            f"Purged sync item {live.provider_item_id}: {live.rows_to_delete} raw "
            f"rows deleted, {len(live.account_link_ids)} account links reversed, "
            f"{len(live.decision_ids)} proposals withdrawn"
        )
        # Last, so a failed rebuild still leaves the purge counted and logged. A
        # purge that deleted no row and reversed no link changed no model input.
        if live.rows_to_delete or live.account_link_ids:
            from moneybin.services.restate import restate_after_write

            restate_after_write(
                self.db,
                (ACCOUNT_LINKS, *_PURGE_TABLES, SECURITY_PRICES),
                committed_change="purge",
            )
        return replace(live, remote_result=remote_result)

    def _purge_local(self, live: SyncPurgePlan, actor: str) -> None:
        """The local half of a purge, inside the caller's open transaction."""
        from moneybin.investments.dependency_publication import dependency_publication
        from moneybin.services.investment_membership_service import (
            InvestmentMembershipService,
        )

        membership = InvestmentMembershipService(self.db)
        baseline = membership.removal_baseline()
        with dependency_publication(self.db):
            links = AccountLinksRepo(self.db)
            for link_id in live.account_link_ids:
                # A purge is only reachable through a confirmed user action, so
                # the domain actor is "user" whichever surface carried it.
                links.reverse(
                    link_id=link_id,
                    reversed_by="user",
                    actor=actor,
                    in_outer_txn=True,
                )
            self._reject_proposals(live.decision_ids, actor)
            for table in _PURGE_TABLES:
                self.db.execute(
                    f"""
                    DELETE FROM {table.full_name}
                    WHERE source_origin = ?
                    """,  # TableRef + parameterized value
                    [live.provider_item_id],
                )
            self.db.execute(
                f"""
                DELETE FROM {SECURITY_PRICES.full_name}
                WHERE source_type = ? AND source_origin = ?
                """,  # TableRef + parameterized values
                [_PROVIDER, live.provider_item_id],
            )
            membership.reconcile_after_removal(baseline, actor=actor)

    def _count_item_rows(self, table: TableRef, provider_item_id: str) -> int:
        row = self.db.execute(
            f"""
            SELECT COUNT(*) FROM {table.full_name}
            WHERE source_origin = ?
            """,  # TableRef + parameterized value
            [provider_item_id],
        ).fetchone()
        return int(row[0]) if row else 0

    def _count_item_prices(self, provider_item_id: str) -> int:
        # Shared across providers, so the provider scopes it as well as the item.
        row = self.db.execute(
            f"""
            SELECT COUNT(*) FROM {SECURITY_PRICES.full_name}
            WHERE source_type = ? AND source_origin = ?
            """,  # TableRef + parameterized values
            [_PROVIDER, provider_item_id],
        ).fetchone()
        return int(row[0]) if row else 0

    def _orphaned_proposals(self, provider_item_id: str) -> tuple[str, ...]:
        """Pending merge proposals that only this item's accounts still describe.

        An account this item linked is orphaned by the purge when no other
        accepted link — another item, an OFX statement, a CSV — feeds it. A
        proposal naming an orphaned account on either side would be reviewing a
        ledger that no longer exists, so it is withdrawn with the rows.
        """
        rows = self.db.execute(
            f"""
            WITH mine AS (
                SELECT account_id
                FROM {ACCOUNT_LINKS.full_name}
                WHERE status = 'accepted' AND source_type = ? AND source_origin = ?
            ),
            orphaned AS (
                SELECT m.account_id
                FROM mine AS m
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM {ACCOUNT_LINKS.full_name} AS o
                    WHERE o.account_id = m.account_id
                      AND o.status = 'accepted'
                      AND NOT (o.source_type = ? AND o.source_origin = ?)
                )
            )
            SELECT d.decision_id
            FROM {ACCOUNT_LINK_DECISIONS.full_name} AS d
            WHERE d.status = 'pending'
              AND d.reversed_at IS NULL
              AND (
                  d.provisional_account_id IN (SELECT account_id FROM orphaned)
                  OR d.candidate_account_id IN (SELECT account_id FROM orphaned)
              )
            ORDER BY d.decision_id
            """,  # TableRef + parameterized values
            [_PROVIDER, provider_item_id, _PROVIDER, provider_item_id],
        ).fetchall()
        return tuple(str(row[0]) for row in rows)

    def _reject_proposals(self, decision_ids: tuple[str, ...], actor: str) -> None:
        """Reject withdrawn proposals, freezing both names while they can be read."""
        if not decision_ids:
            return
        placeholders = ", ".join("?" for _ in decision_ids)
        pairs = self.db.execute(
            f"""
            SELECT decision_id, provisional_account_id, candidate_account_id
            FROM {ACCOUNT_LINK_DECISIONS.full_name}
            WHERE decision_id IN ({placeholders})
            """,  # TableRef + parameterized values
            list(decision_ids),
        ).fetchall()
        names = fetch_account_names(
            self.db, {str(row[1]) for row in pairs} | {str(row[2]) for row in pairs}
        )
        decisions = AccountLinkDecisionsRepo(self.db)
        for decision_id, provisional_id, candidate_id in pairs:
            decisions.update_status(
                str(decision_id),
                status="rejected",
                decided_by="user",
                actor=actor,
                provisional_account_name=names.get(str(provisional_id), ""),
                candidate_account_name=names.get(str(candidate_id), ""),
                in_outer_txn=True,
            )

    def _guidance_for(
        self, *, status: str, error_code: str | None, connection_id: str, provider: str
    ) -> str | None:
        if status == "active":
            return None
        link = f"moneybin sync link --connection-id {connection_id}"
        if status == "revoked" or error_code in {
            "ITEM_NOT_FOUND",
            "authorization_revoked",
        }:
            return f"this connection was revoked. Inspect the grant, then use `{link}` for re-authentication."
        if status != "error":
            return None
        if error_code == "payment_required":
            return f"Resolve the SimpleFIN Bridge subscription, then use `{link}` to relink this connection before another pull."
        if error_code in {"RATE_LIMIT_EXCEEDED", "rate_limited", "request_budget"}:
            return "this connection is rate limited. Wait before explicitly requesting another pull."
        if error_code in {
            "INSTITUTION_NOT_RESPONDING",
            "INSTITUTION_DOWN",
            "upstream_unavailable",
        }:
            return "this connection is temporarily unavailable. Try again later."
        if error_code in {"PRODUCTS_NOT_READY", "PRODUCT_NOT_READY"}:
            return "this connection is still processing initial data. Try again in a few minutes."
        if error_code == "PRODUCTS_NOT_SUPPORTED":
            return "this connection does not provide investment data; cash accounts can still sync."
        if provider == "simplefin" and error_code == "claim_outcome_unknown":
            return "The claim outcome is unknown. Disable the token in SimpleFIN Bridge before starting a new link; do not retry that claim."
        return f"this connection needs re-authentication or attention. Inspect it with `{link}`."

    # ------------------------------ Helpers ------------------------------

    def _find_institution(self, name: str) -> ConnectedInstitution | None:
        """Look up a connected institution by case-insensitive name match.

        Returns None when no connection matches (caller decides what to do).
        Raises UserError when multiple connections share the name — the name
        is ambiguous and must be disambiguated by the caller before any
        action runs.
        """
        institutions = self.client.list_institutions()
        matches = [
            inst
            for inst in institutions
            if inst.institution_name and inst.institution_name.lower() == name.lower()
        ]
        if len(matches) > 1:
            candidates = ", ".join(
                f"{item.id} (linked {item.created_at.date().isoformat()})"
                for item in matches
            )
            raise UserError(
                f"Multiple connections match this institution: {candidates}. Select one with --connection-id or connection_id.",
                code=error_codes.SYNC_INSTITUTION_AMBIGUOUS,
            )
        return matches[0] if matches else None

    def _find_connection(self, connection_id: str) -> ConnectedInstitution | None:
        """Select one tenant-owned broker grant by its UUID."""
        return next(
            (
                item
                for item in self.client.list_institutions()
                if item.id == connection_id
            ),
            None,
        )

    def _find_institution_by_item(
        self, provider_item_id: str
    ) -> ConnectedInstitution | None:
        """Look up a connected institution by its exact provider_item_id.

        Unambiguous by construction — unlike institution name, the server
        assigns one item id per connection, so this never raises.
        """
        institutions = self.client.list_institutions()
        for inst in institutions:
            if inst.provider_item_id == provider_item_id:
                return inst
        return None
