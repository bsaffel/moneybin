"""Check Plaid's broker batches before any write, and judge their scope after."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

from pydantic import ValidationError

from moneybin.connectors.sync_errors import SyncAPIError
from moneybin.connectors.sync_models import (
    PlaidItemScope,
    PlaidSource,
    PlaidSyncDataResponse,
    ProviderBatch,
    ScopeOutcome,
)


@dataclass(frozen=True)
class PlaidBatch:
    """One checked batch and the digest that proves a redelivery is identical."""

    data: PlaidSyncDataResponse
    digest: str


@dataclass(frozen=True)
class PlaidJob:
    """Every checked Plaid batch of one broker job, by batch id."""

    batches: dict[UUID, PlaidBatch]
    items_overlap: bool


def read_plaid_job(
    sources: Iterable[PlaidSource], job_id: str, *, expected_item_id: str | None
) -> PlaidJob:
    """Check every batch of a job, so a bad one stops the sync before any write."""
    batches: dict[UUID, PlaidBatch] = {}
    seen_items: set[str] = set()
    items_overlap = False
    for source in sources:
        for batch in source.batches:
            # Plaid snapshot identity contains job and batch, not connection.
            if batch.batch_id in batches:
                raise SyncAPIError("Sync job contains duplicate Plaid batch IDs")
            try:
                data = PlaidSyncDataResponse.model_validate(batch.payload)
            except ValidationError:
                # Never expose Pydantic's input dump.
                raise SyncAPIError("Sync provider payload validation failed") from None
            _check_scope(data, job_id, expected_item_id)
            items = reported_item_ids(data)
            items_overlap = items_overlap or bool(seen_items & items)
            seen_items |= items
            batches[batch.batch_id] = PlaidBatch(data, _digest(source, batch, job_id))
    return PlaidJob(batches, items_overlap)


def reported_item_ids(data: PlaidSyncDataResponse) -> set[str]:
    """Plaid items the batch's metadata reports on."""
    return {inst.provider_item_id for inst in data.metadata.institutions}


def _check_scope(
    data: PlaidSyncDataResponse, job_id: str, expected_item_id: str | None
) -> None:
    if data.metadata.job_id != job_id:
        raise SyncAPIError(
            "Sync provider job metadata does not match the accepted result"
        )
    items = reported_item_ids(data)
    if data.removed_transactions and not items:
        raise SyncAPIError("Sync transaction removals require reported item scope")
    if expected_item_id is not None and any(
        row.provider_item_id != expected_item_id
        for row in (
            *data.metadata.institutions,
            *data.securities,
            *data.investment_transactions,
            *data.investment_holdings,
        )
    ):
        raise SyncAPIError("Sync provider item is outside the requested scope")
    if any(security.provider_item_id not in items for security in data.securities):
        raise SyncAPIError("Sync security item scope is not reported by its batch")


def _digest(source: PlaidSource, batch: ProviderBatch, job_id: str) -> str:
    return sha256(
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


def scope_outcomes(
    source: PlaidSource, account_scopes: set[tuple[str, str]], item_ids: set[str]
) -> list[ScopeOutcome]:
    """The broker's outcomes, plus a partial one wherever they and the data disagree.

    ``account_scopes`` and ``item_ids`` are what the batches actually delivered.
    """
    reported = [
        (outcome, outcome.account_id, outcome.native_scope.provider_item_id)
        for outcome in source.outcomes
        if isinstance(outcome.native_scope, PlaidItemScope)
    ]
    unreported_accounts = sorted(
        account_scopes
        - {(account, item) for _, account, item in reported if account is not None}
    )
    covered_items = {item for _, _, item in reported} | {
        item for _, item in unreported_accounts
    }
    return [
        *source.outcomes,
        *(_partial(account, item) for account, item in unreported_accounts),
        *(_partial(None, item) for item in sorted(item_ids - covered_items)),
        # Broker credit cannot substitute for a delivered native scope.
        *(
            outcome.model_copy(
                update={"status": "partial", "error_code": "provider_error"}
            )
            for outcome, account, item in reported
            if outcome.status == "complete"
            and (
                item not in item_ids
                if account is None
                else (account, item) not in account_scopes
            )
        ),
    ]


def _partial(account_id: str | None, item_id: str) -> ScopeOutcome:
    return ScopeOutcome(
        account_id=account_id,
        native_scope=PlaidItemScope(kind="plaid_item", provider_item_id=item_id),
        window=None,
        status="partial",
        error_code="provider_error",
    )
