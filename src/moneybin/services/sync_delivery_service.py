"""Authenticate a complete encrypted job before handing any rows to the loader."""

from __future__ import annotations

import json
import sys
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from typing import TYPE_CHECKING, NamedTuple, cast

from pydantic import BaseModel

from moneybin.connectors.sync_encryption_models import (
    DeliveryDescriptor,
    DeliveryLimits,
    Fragment,
    Manifest,
)
from moneybin.connectors.sync_errors import SyncAPIError
from moneybin.connectors.sync_key_models import parse_key_json
from moneybin.connectors.sync_models import (
    EncryptedDeliveryReceipt,
    InstitutionResult,
    PlaidSyncAccount,
    PlaidSyncBalance,
    PlaidSyncDataResponse,
    SyncMetadata,
    SyncSecurity,
)
from moneybin.privacy.sync_crypto import decrypt_fragment, recipient_for
from moneybin.services.sync_key_service import SyncKeyService

if TYPE_CHECKING:
    from moneybin.connectors.sync_client import SyncClient
    from moneybin.extractors.plaid import PlaidExtractor
    from moneybin.secrets import SecretStore


class _ValidatedDelivery(NamedTuple):
    data: tuple[PlaidSyncDataResponse, ...]
    receipt: EncryptedDeliveryReceipt


def _check_decoded(value: object) -> int:
    """Check for lossy projections and charge decoded model storage."""
    size = sys.getsizeof(value)
    if isinstance(value, BaseModel):
        # Provider extensions are valid wire data, but ACK would discard their
        # only copy if the current Raw loader cannot represent a supplied value.
        if value.model_extra and any(v is not None for v in value.model_extra.values()):
            raise SyncAPIError(
                "This client cannot preserve all delivered provider fields."
            )
        size += sys.getsizeof(value.model_fields_set) + _check_decoded(vars(value))
    elif isinstance(value, dict):
        size += sum(_check_decoded(v) for v in cast(dict[str, object], value).values())
    elif isinstance(value, list):
        size += sum(_check_decoded(v) for v in cast(list[object], value))
    return size


@dataclass
class _Item:
    """Combine pages with the broker's cash and investment precedence."""

    data: PlaidSyncDataResponse
    accounts: dict[str, PlaidSyncAccount] = field(default_factory=dict)
    balances: dict[str, PlaidSyncBalance] = field(default_factory=dict)
    securities: dict[str, SyncSecurity] = field(default_factory=dict)

    def append(self, fragment: Fragment) -> int:
        metadata = self.data.metadata
        institution = metadata.institutions[0]
        kind = fragment.kind
        for row in fragment.records:
            if kind == "accounts":
                row["institution_name"] = institution.institution_name
            elif kind == "balances":
                row["balance_date"] = metadata.synced_at.date().isoformat()
            elif kind in {
                "securities",
                "investment_transactions",
                "investment_holdings",
            }:
                if (
                    row.get("provider_item_id", institution.provider_item_id)
                    != institution.provider_item_id
                ):
                    raise ValueError
                row["provider_item_id"] = institution.provider_item_id
            if kind == "transactions" and "pending" not in row:
                raise ValueError
            if kind == "investment_holdings" and "tax_lots" not in row:
                raise ValueError
            for key in (
                "transaction_id",
                "account_id",
                "investment_transaction_id",
                "security_id",
            ):
                value = row.get(key)
                if isinstance(value, str) and not value.strip():
                    raise ValueError
        # Strict JSON validation still accepts wire dates and decimal strings.
        page = PlaidSyncDataResponse.model_validate_json(
            json.dumps(
                {
                    "accounts": [],
                    "balances": [],
                    "transactions": [],
                    "removed_transactions": [],
                    "metadata": metadata.model_dump(mode="json"),
                    kind: fragment.records,
                },
                allow_nan=False,
            ),
            strict=True,
            extra="allow",
        )
        decoded = _check_decoded(page)
        for account in page.accounts:
            if fragment.domain == "cash":
                self.accounts[account.account_id] = account
            else:
                self.accounts.setdefault(account.account_id, account)
        for balance in page.balances:
            if fragment.domain == "cash":
                self.balances[balance.account_id] = balance
            else:
                self.balances.setdefault(balance.account_id, balance)
        for security in page.securities:
            self.securities[security.security_id] = security
        self.data.transactions.extend(page.transactions)
        self.data.removed_transactions.extend(page.removed_transactions)
        self.data.investment_transactions.extend(page.investment_transactions)
        self.data.investment_holdings.extend(page.investment_holdings)
        return decoded

    def finish(self, loader: PlaidExtractor) -> PlaidSyncDataResponse:
        self.data.accounts = list(self.accounts.values())
        self.data.balances = list(self.balances.values())
        self.data.securities = list(self.securities.values())
        loader.validate_delivery_precision(self.data)
        loader.build_account_to_item_map(self.data)
        return self.data


def _items(manifest: Manifest) -> dict[str, _Item]:
    outcomes = {(o.connection_id, o.domain): o for o in manifest.outcomes}
    items: dict[str, _Item] = {}
    for connection in manifest.connections:
        key = connection.connection_id
        cash = outcomes[key, "cash"]
        investments = outcomes[key, "investments"]
        delivered = (
            cash.state in {"complete", "partial_resumable"}
            or investments.holdings_fetched
        )
        institution = InstitutionResult(
            provider_item_id=connection.provider_item_id,
            institution_name=connection.institution_name,
            status="completed" if delivered else "failed",
            error_code=cash.error or investments.error,
            transactions_window_start=(
                date.fromisoformat(investments.transactions_window_start)
                if investments.transactions_window_start
                else None
            ),
        )
        items[key] = _Item(
            PlaidSyncDataResponse(
                accounts=[],
                balances=[],
                transactions=[],
                removed_transactions=[],
                metadata=SyncMetadata(
                    job_id=manifest.job_id,
                    synced_at=datetime.fromisoformat(manifest.fetched_at),
                    institutions=[institution],
                ),
            )
        )
    return items


class SyncDeliveryService:
    """Read only from the pinned, authenticated v1 transport."""

    def __init__(
        self,
        client: SyncClient,
        *,
        secrets: SecretStore,
        loader: PlaidExtractor,
        limits: DeliveryLimits = DeliveryLimits(),
    ) -> None:
        """Bind the loader and local custody to one broker client."""
        self.client = client
        self.keys = SyncKeyService(client, secrets=secrets)
        self.loader = loader
        self.limits = limits

    def validate_and_decrypt(
        self, descriptor: DeliveryDescriptor
    ) -> _ValidatedDelivery:
        """Reject the entire job on any mismatch, without exposing provider values."""
        try:
            return self._validate(descriptor)
        except (ValueError, RecursionError, OverflowError):
            raise SyncAPIError("Invalid encrypted sync delivery.") from None

    def _validate(self, descriptor: DeliveryDescriptor) -> _ValidatedDelivery:
        limits = self.limits
        expires = datetime.fromisoformat(descriptor.expires_at)
        if (
            expires <= datetime.now(UTC)
            or descriptor.manifest_bytes > limits.manifest_ciphertext_bytes
        ):
            raise ValueError
        owner = self.keys.delivery_owner()
        identity = self.keys.delivery_identity(descriptor.generation)
        job = descriptor.job_id
        ciphertext = self.client.get_manifest(job, expected=owner)
        if (
            len(ciphertext) != descriptor.manifest_bytes
            or sha256(ciphertext).hexdigest() != descriptor.manifest_digest
        ):
            raise ValueError
        manifest = Manifest.model_validate(
            parse_key_json(decrypt_fragment(ciphertext, identity, limits))
        )
        if (
            manifest.subject != owner
            or manifest.job_id != job
            or manifest.generation != descriptor.generation
            or len(manifest.fragments) > limits.fragments_per_job
        ):
            raise ValueError
        items = _items(manifest)
        total = decoded = 0
        for entry in manifest.fragments:
            ciphertext = self.client.get_fragment(job, entry.sequence, expected=owner)
            if (
                len(ciphertext) != entry.ciphertext_bytes
                or sha256(ciphertext).hexdigest() != entry.ciphertext_digest
            ):
                raise ValueError
            plain = decrypt_fragment(ciphertext, identity, limits)
            total += len(plain)
            if total > limits.plaintext_job_bytes:
                raise ValueError
            part = Fragment.model_validate(parse_key_json(plain))
            if (
                part.subject != owner
                or part.job_id != job
                or part.generation != descriptor.generation
                or part.sequence != entry.sequence
                or part.connection_id != entry.connection_id
                or part.provider != entry.provider
                or part.domain != entry.domain
                or part.kind != entry.kind
            ):
                raise ValueError
            decoded += items[part.connection_id].append(part)
            if decoded > limits.plaintext_job_bytes:
                raise ValueError
        data = tuple(item.finish(self.loader) for item in items.values())
        if expires <= datetime.now(UTC):
            raise ValueError
        return _ValidatedDelivery(
            data,
            EncryptedDeliveryReceipt(
                server_url=self.client.server_url,
                descriptor=descriptor,
                recipient=recipient_for(identity),
                outcomes=manifest.outcomes,
            ),
        )
