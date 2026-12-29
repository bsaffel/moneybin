"""Strict encrypted-sync v1 wire contracts; mirrored by fixture parity."""

import base64
import binascii
import math
from dataclasses import dataclass
from datetime import date, datetime
from typing import Annotated, Literal, Self, cast
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator


class WireModel(BaseModel):
    """Reject coercion and envelope extensions at the trust boundary."""

    model_config = ConfigDict(
        strict=True, extra="forbid", hide_input_in_errors=True, frozen=True
    )

    @model_validator(mode="before")
    @classmethod
    def _strict_versions(cls, value: object) -> object:
        if isinstance(value, dict):
            data = cast(dict[str, object], value)
            for name in ("version", "schema_version"):
                if name in data and type(data[name]) is not int:
                    raise ValueError("Invalid wire version")
            nullable = {
                "expected_generation",
                "active",
                "current_generation",
                "error",
                "transactions_update_status",
                "institution_name",
            }
            for name, item in data.items():
                if item is None and name not in nullable:
                    raise ValueError("Invalid null field")
                try:
                    if name.endswith("_at") and isinstance(item, str):
                        datetime.fromisoformat(item)
                    if name == "transactions_window_start" and isinstance(item, str):
                        date.fromisoformat(item)
                except ValueError:
                    raise ValueError("Invalid wire date") from None
            return data
        return value


class Subject(WireModel):
    """Validated issuer and subject, with exact scalar-value comparison."""

    issuer: Annotated[str, Field(min_length=1, max_length=2048)]
    subject: Annotated[str, Field(min_length=1, max_length=2048)]

    @model_validator(mode="after")
    def _valid_unicode(self) -> Self:
        self.issuer.encode("utf-8")
        self.subject.encode("utf-8")
        return self


def decode_backup_carrier(value: str) -> bytes:
    """Decode only the bounded canonical padded-base64 HTTP carrier."""
    if not 44 <= len(value) <= 87384 or not value.isascii():
        raise ValueError("Invalid backup carrier")
    try:
        decoded = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error):
        raise ValueError("Invalid backup carrier") from None
    if (
        not 33 <= len(decoded) <= 65536
        or base64.b64encode(decoded).decode("ascii") != value
    ):
        raise ValueError("Invalid backup carrier")
    return decoded


def validate_payload_kind(domain: str, kind: str) -> None:
    """Keep payload kinds within their checkpoint domain."""
    allowed = (
        {"accounts", "transactions", "balances", "removed_transactions"}
        if domain == "cash"
        else {
            "accounts",
            "balances",
            "securities",
            "investment_transactions",
            "investment_holdings",
        }
    )
    if kind not in allowed:
        raise ValueError("Invalid payload domain")


_DELIVERY_CAPS = {
    "plaintext_fragment_bytes": 1048576,
    "ciphertext_fragment_bytes": 2097152,
    "provider_response_bytes": 16777216,
    "fragments_per_job": 256,
    "plaintext_job_bytes": 134217728,
    "manifest_ciphertext_bytes": 1048576,
    "recovery_backup_bytes": 65536,
    "job_deadline_seconds": 900,
    "delivery_ttl_seconds": 3600,
    "sweep_interval_seconds": 300,
    "active_jobs_per_user": 1,
    "active_workers": 4,
    "staged_registration_ttl_seconds": 900,
    "challenge_ttl_seconds": 300,
    "staged_registration_cleanup_seconds": 300,
    "ack_receipt_minimum_seconds": 86400,
    "activation_receipt_minimum_seconds": 86400,
    "recovery_plaintext_bytes": 65503,
    "native_age_header_bytes": 4096,
    "native_age_recipient_stanzas": 32,
    "native_age_x25519_stanzas": 1,
}


@dataclass(frozen=True)
class DeliveryLimits:
    """Reviewed ceilings; reduced limits support bounded callers and tests."""

    plaintext_fragment_bytes: int = _DELIVERY_CAPS["plaintext_fragment_bytes"]
    ciphertext_fragment_bytes: int = _DELIVERY_CAPS["ciphertext_fragment_bytes"]
    provider_response_bytes: int = _DELIVERY_CAPS["provider_response_bytes"]
    fragments_per_job: int = _DELIVERY_CAPS["fragments_per_job"]
    plaintext_job_bytes: int = _DELIVERY_CAPS["plaintext_job_bytes"]
    manifest_ciphertext_bytes: int = _DELIVERY_CAPS["manifest_ciphertext_bytes"]
    recovery_backup_bytes: int = _DELIVERY_CAPS["recovery_backup_bytes"]
    job_deadline_seconds: int = _DELIVERY_CAPS["job_deadline_seconds"]
    delivery_ttl_seconds: int = _DELIVERY_CAPS["delivery_ttl_seconds"]
    sweep_interval_seconds: int = _DELIVERY_CAPS["sweep_interval_seconds"]
    active_jobs_per_user: int = _DELIVERY_CAPS["active_jobs_per_user"]
    active_workers: int = _DELIVERY_CAPS["active_workers"]
    staged_registration_ttl_seconds: int = _DELIVERY_CAPS[
        "staged_registration_ttl_seconds"
    ]
    challenge_ttl_seconds: int = _DELIVERY_CAPS["challenge_ttl_seconds"]
    staged_registration_cleanup_seconds: int = _DELIVERY_CAPS[
        "staged_registration_cleanup_seconds"
    ]
    ack_receipt_minimum_seconds: int = _DELIVERY_CAPS["ack_receipt_minimum_seconds"]
    activation_receipt_minimum_seconds: int = _DELIVERY_CAPS[
        "activation_receipt_minimum_seconds"
    ]
    recovery_plaintext_bytes: int = _DELIVERY_CAPS["recovery_plaintext_bytes"]
    native_age_header_bytes: int = _DELIVERY_CAPS["native_age_header_bytes"]
    native_age_recipient_stanzas: int = _DELIVERY_CAPS["native_age_recipient_stanzas"]
    native_age_x25519_stanzas: int = 1

    def __post_init__(self) -> None:
        """Reject coercion, nonpositive values and raised protocol ceilings."""
        for name, value in vars(self).items():
            if type(value) is not int or not 1 <= value <= _DELIVERY_CAPS[name]:
                raise ValueError("Invalid delivery limit")
            if name.endswith("_minimum_seconds") and value != _DELIVERY_CAPS[name]:
                raise ValueError("Receipt retention cannot change")


class KeyReadinessActive(WireModel):
    """KeyReadinessActive encrypted-sync contract."""

    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    recipient: Annotated[
        str, Field(pattern="^age1[023456789acdefghjklmnpqrstuvwxyz]{58}$")
    ]
    backup_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]


class KeyReadiness(WireModel):
    """KeyReadiness encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    subject: Subject
    ready: bool
    active: KeyReadinessActive | None
    recovery_ready: bool
    current_generation: (
        Annotated[
            str,
            Field(
                pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            ),
        ]
        | None
    )

    @model_validator(mode="after")
    def _validate_readiness(self) -> Self:
        if self.ready:
            if (
                self.active is None
                or not self.recovery_ready
                or self.current_generation is None
            ):
                raise ValueError("Invalid key readiness")
        elif self.active is not None or self.recovery_ready:
            raise ValueError("Invalid key readiness")
        return self


class DeliveryReadiness(KeyReadiness):
    """Opt-in status projection for a verified personal profile."""

    pending_generations: Annotated[
        list[
            Annotated[
                str,
                Field(
                    pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
                ),
            ]
        ],
        Field(max_length=1),
    ]


_CHALLENGE_MAX_ENCODED = 87_384


class RegistrationChallenge(WireModel):
    """RegistrationChallenge encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    registration_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    challenge_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    challenge_ciphertext: Annotated[
        str,
        Field(
            min_length=4,
            max_length=_CHALLENGE_MAX_ENCODED,
            pattern="^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$",
        ),
    ]
    challenge_expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]
    registration_expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]

    @model_validator(mode="after")
    def _validate_challenge_size(self) -> Self:
        # The same final base64 quartet can represent 65,536–65,538 bytes.
        ciphertext = self.challenge_ciphertext
        if len(ciphertext) == _CHALLENGE_MAX_ENCODED and not ciphertext.endswith("=="):
            raise ValueError("Challenge ciphertext exceeds the byte limit")
        return self


class ChallengePlaintext(WireModel):
    """ChallengePlaintext encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    subject: Subject
    registration_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    expected_generation: (
        Annotated[
            str,
            Field(
                pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            ),
        ]
        | None
    )
    operation: Literal["enroll", "rotate", "replace_compromised"]
    challenge_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    challenge_response: Annotated[
        str, Field(min_length=44, max_length=44, pattern="^[A-Za-z0-9+/]{43}=$")
    ]


class ActivationRequest(WireModel):
    """ActivationRequest encrypted-sync contract."""

    challenge_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    challenge_response: Annotated[
        str, Field(min_length=44, max_length=44, pattern="^[A-Za-z0-9+/]{43}=$")
    ]
    reauth_proof: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]


class RevokeRequest(WireModel):
    """RevokeRequest encrypted-sync contract."""

    action_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]


class RecoveryPlaintext(WireModel):
    """RecoveryPlaintext encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    broker_origin: Annotated[str, Field(max_length=2048)]
    subject: Subject
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    recipient: Annotated[
        str, Field(pattern="^age1[023456789acdefghjklmnpqrstuvwxyz]{58}$")
    ]
    private_key: Annotated[
        str,
        Field(
            repr=False,
            pattern="^AGE-SECRET-KEY-1[023456789ACDEFGHJKLMNPQRSTUVWXYZ]{58}$",
        ),
    ]


class ActivationResult(WireModel):
    """ActivationResult encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    expected_generation: (
        Annotated[
            str,
            Field(
                pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            ),
        ]
        | None
    )
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    recipient: Annotated[
        str, Field(pattern="^age1[023456789acdefghjklmnpqrstuvwxyz]{58}$")
    ]
    backup_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    subject: Subject
    registration_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    committed_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]
    receipt_expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]


class RegistrationRequest(WireModel):
    """RegistrationRequest encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    expected_generation: (
        Annotated[
            str,
            Field(
                pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
            ),
        ]
        | None
    )
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    recipient: Annotated[
        str, Field(pattern="^age1[023456789acdefghjklmnpqrstuvwxyz]{58}$")
    ]
    backup_ciphertext: Annotated[
        str,
        Field(
            min_length=44,
            max_length=87384,
            pattern="^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$",
        ),
    ]
    backup_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    operation: Literal["enroll", "rotate", "replace_compromised"]

    @model_validator(mode="after")
    def _validate_operation(self) -> Self:
        if (self.operation == "enroll") != (self.expected_generation is None):
            raise ValueError("Invalid registration operation")
        decode_backup_carrier(self.backup_ciphertext)
        return self


def _require_finite_numbers(value: JsonValue) -> None:
    # JsonValue bypasses allow_inf_nan in JSON mode and serializes NaN/Inf as null.
    if isinstance(value, dict):
        for item in value.values():
            _require_finite_numbers(item)
    elif isinstance(value, list):
        for item in value:
            _require_finite_numbers(item)
    elif isinstance(value, float) and not math.isfinite(value):
        raise ValueError("Invalid provider number")


class Fragment(WireModel):
    """Fragment encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    subject: Subject
    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    sequence: Annotated[int, Field(ge=0, le=255)]
    connection_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    provider: Literal["plaid"]
    domain: Literal["cash", "investments"]
    kind: Literal[
        "accounts",
        "transactions",
        "balances",
        "removed_transactions",
        "securities",
        "investment_transactions",
        "investment_holdings",
    ]
    records: list[dict[str, JsonValue]]

    @model_validator(mode="after")
    def _validate_fragment(self) -> Self:
        validate_payload_kind(self.domain, self.kind)
        for record in self.records:
            _require_finite_numbers(record)
        return self


class ManifestEntry(WireModel):
    """ManifestEntry encrypted-sync contract."""

    sequence: Annotated[int, Field(ge=0, le=255)]
    connection_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    provider: Literal["plaid"]
    domain: Literal["cash", "investments"]
    kind: Literal[
        "accounts",
        "transactions",
        "balances",
        "removed_transactions",
        "securities",
        "investment_transactions",
        "investment_holdings",
    ]
    ciphertext_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    ciphertext_bytes: Annotated[int, Field(ge=1, le=2097152)]

    @model_validator(mode="after")
    def _validate_domain(self) -> Self:
        validate_payload_kind(self.domain, self.kind)
        return self


class DomainOutcome(WireModel):
    """DomainOutcome encrypted-sync contract."""

    connection_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    provider: Literal["plaid"]
    domain: Literal["cash", "investments"]
    state: Literal["complete", "partial_resumable", "failed", "not_requested"]
    error: Literal[
        None,
        "NEEDS_REAUTH",
        "ACCESS_REVOKED",
        "PROVIDER_ERROR",
        "payload_limit_exceeded",
    ]
    transactions_update_status: str | None = None
    holdings_fetched: bool | None = None
    transactions_window_start: (
        Annotated[str, Field(pattern="^\\d{4}-\\d\\d-\\d\\d$")] | None
    ) = None

    @model_validator(mode="after")
    def _validate_outcome(self) -> Self:
        if (self.state == "failed") != (self.error is not None):
            raise ValueError("Invalid domain error")
        fields = self.model_fields_set
        if self.domain == "cash":
            if fields & {"holdings_fetched", "transactions_window_start"}:
                raise ValueError("Invalid cash outcome")
            if (self.state in {"complete", "partial_resumable"}) != (
                "transactions_update_status" in fields
            ):
                raise ValueError("Invalid cash outcome")
        else:
            if (
                self.state == "partial_resumable"
                or "transactions_update_status" in fields
            ):
                raise ValueError("Invalid investment outcome")
            complete = self.state == "complete"
            if (
                "holdings_fetched" not in fields
                or self.holdings_fetched != complete
                or ("transactions_window_start" in fields) != complete
            ):
                raise ValueError("Invalid investment outcome")
        return self


class ManifestConnection(WireModel):
    """Bind a broker connection to its source item inside the encrypted manifest."""

    connection_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    provider: Literal["plaid"]
    provider_item_id: Annotated[str, Field(min_length=1, max_length=255, pattern=r"\S")]
    institution_name: Annotated[str, Field(max_length=255)] | None


class Manifest(WireModel):
    """Manifest encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    subject: Subject
    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    schema_version: Literal[1]
    fetched_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]
    connections: Annotated[list[ManifestConnection], Field(min_length=1)]
    fragments: Annotated[list[ManifestEntry], Field(max_length=256)]
    outcomes: Annotated[list[DomainOutcome], Field(min_length=1)]

    @model_validator(mode="after")
    def _validate_connections(self) -> Self:
        connections = {(c.connection_id, c.provider) for c in self.connections}
        items = {(c.provider, c.provider_item_id) for c in self.connections}
        if len(connections) != len(self.connections) or len(items) != len(
            self.connections
        ):
            raise ValueError("Duplicate manifest connection or item")
        domains = {
            (o.connection_id, o.provider, o.domain): o.state for o in self.outcomes
        }
        if len(domains) != len(self.outcomes):
            raise ValueError("Duplicate domain outcome")
        if domains.keys() != {
            (connection_id, provider, domain)
            for connection_id, provider in connections
            for domain in ("cash", "investments")
        }:
            raise ValueError("Manifest connections must exactly match both outcomes")
        for sequence, entry in enumerate(self.fragments):
            if entry.sequence != sequence:
                raise ValueError("Invalid fragment sequence")
            key = (entry.connection_id, entry.provider, entry.domain)
            if domains.get(key) not in {"complete", "partial_resumable"}:
                raise ValueError("Fragment requires a delivered domain")
        return self


class DeliveryErrorDetails(WireModel):
    """DeliveryErrorDetails encrypted-sync contract."""

    code: Literal[
        "upgrade_required",
        "encryption_not_ready",
        "step_up_required",
        "step_up_unavailable",
        "generation_conflict",
        "delivery_expired",
        "delivery_invalid",
        "payload_limit_exceeded",
        "busy",
    ]


class DeliveryError(WireModel):
    """DeliveryError encrypted-sync contract."""

    error: Literal["Sync request refused"]
    details: DeliveryErrorDetails


class AckRequest(WireModel):
    """AckRequest encrypted-sync contract."""

    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    manifest_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]


class AckResponse(WireModel):
    """AckResponse encrypted-sync contract."""

    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    status: Literal["acked"]


class DeliveryStatus(WireModel):
    """DeliveryStatus encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    status: Literal["queued", "running", "complete", "failed"]
    expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]
    error: Literal[
        None,
        "upgrade_required",
        "encryption_not_ready",
        "step_up_required",
        "step_up_unavailable",
        "generation_conflict",
        "delivery_expired",
        "delivery_invalid",
        "payload_limit_exceeded",
        "busy",
    ]

    @model_validator(mode="after")
    def _validate_error(self) -> Self:
        if (self.status == "failed") != (self.error is not None):
            raise ValueError("Invalid delivery status")
        return self


class DeliveryAdmission(WireModel):
    """DeliveryAdmission encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    status: Literal["queued"]
    expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]


class TriggerRequest(WireModel):
    """TriggerRequest encrypted-sync contract."""

    provider_item_id: Annotated[str, Field(min_length=1, max_length=2048)] | None = None
    reset_cursor: bool = False


class DeliveryDescriptor(WireModel):
    """DeliveryDescriptor encrypted-sync contract."""

    version: Literal[1]
    suite: Literal["age-x25519-v1"]
    job_id: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    generation: Annotated[
        str,
        Field(pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
    ]
    manifest_digest: Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
    manifest_bytes: Annotated[int, Field(ge=1, le=1048576)]
    expires_at: Annotated[
        str, Field(pattern="^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d(?:\\.\\d+)?Z$")
    ]


@dataclass(frozen=True)
class LocalKeyReadiness:
    """Readiness of this device, independently of broker registration state."""

    ready: bool
    generation: UUID | None
    recovery_ready: bool
    action: str | None
    pending_generation: UUID | None = None
