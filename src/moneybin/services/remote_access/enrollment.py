"""One private enrollment per profile. Only initial setup may write it."""

import json
from dataclasses import dataclass, field
from typing import cast

from pydantic import SecretStr

from moneybin.secrets import (
    REMOTE_MCP_ENROLLMENT,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretStore,
    SecretUnavailableError,
)
from moneybin.services.remote_access.identity_setup import (
    IdentitySetupError,
    PreparedIdentitySetup,
)
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.setup_journal import (
    SetupJournal,
    SetupJournalError,
)
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
)

_ERROR = "Remote enrollment unavailable. Check local setup or recover the existing enrollment."


class EnrollmentError(RuntimeError):
    """The existing enrollment cannot be trusted or safely created."""


@dataclass(frozen=True, slots=True)
class Enrollment:
    """Never include provider secrets or node identity in diagnostics."""

    node_id: str = field(repr=False)
    encryption_key: SecretStr = field(repr=False)

    def encode(self, deployment: ProfileDeployment, client_id: str) -> str:
        """Canonical private representation used only for secure storage."""
        if type(self.encryption_key) is not SecretStr or type(self.node_id) is not str:
            raise EnrollmentError(_ERROR)
        key = self.encryption_key.get_secret_value()
        if (
            not 1 <= len(self.node_id) <= 256
            or not self.node_id.isascii()
            or not self.node_id.isprintable()
            or " " in self.node_id
            or type(key) is not str
            or not 16 <= len(key.encode()) <= 1024
            or not key.isprintable()
            or key.strip() != key
        ):
            raise EnrollmentError(_ERROR)
        return json.dumps(
            {
                "version": 1,
                "deployment_digest": deployment.identity_digest,
                "client_id": client_id,
                "node_id": self.node_id,
                "encryption_key": key,
            },
            separators=(",", ":"),
        )


def read_enrollment(
    store: SecretStore, deployment: ProfileDeployment, client_id: str
) -> Enrollment:
    """Require exact canonical bytes, including version, deployment and client."""
    try:
        raw = deployment.get_secret(store, REMOTE_MCP_ENROLLMENT)
        if type(raw) is not str or len(raw) > 16384:
            raise EnrollmentError(_ERROR)
        data = json.loads(raw)
        if type(data) is not dict:
            raise EnrollmentError(_ERROR)
        fields = cast(dict[str, object], data)
        node, key = fields["node_id"], fields["encryption_key"]
        if type(node) is not str or type(key) is not str:
            raise EnrollmentError(_ERROR)
        record = Enrollment(node, SecretStr(key))
        # Re-encoding also rejects duplicate fields, alternate versions and extra data.
        if record.encode(deployment, client_id) != raw:
            raise EnrollmentError(_ERROR)
        return record
    except (
        SecretNotFoundError,
        SecretStorageUnavailableError,
        ValueError,
        TypeError,
        KeyError,
        RecursionError,
    ):
        raise EnrollmentError(_ERROR) from None


def load_enrollment(store: SecretStore, journal: SetupJournal) -> Enrollment:
    """Resume with the original setup identity even before publishing configuration."""
    return read_enrollment(
        store,
        journal.bootstrap.finalize(owner_subject=journal.owner_id),
        journal.client_id,
    )


def save_enrollment(
    store: SecretStore,
    owner: ProfileOwnership,
    prepared: PreparedIdentitySetup,
    *,
    node_id: str,
    encryption_key: SecretStr,
) -> Enrollment:
    """Create once before provisioning. Never replace or regenerate a missing runtime key."""
    journal = prepared.journal
    profile = journal.bootstrap.profile_id
    record = Enrollment(node_id, encryption_key)
    try:
        prepared.require_owned_lifetime(owner)
        journal.require_unprovisioned(owner)
        payload = record.encode(
            journal.bootstrap.finalize(owner_subject=journal.owner_id),
            journal.client_id,
        )
        try:
            store.get_remote_key(REMOTE_MCP_ENROLLMENT, profile=profile)
        except SecretUnavailableError:
            raise EnrollmentError(_ERROR) from None
        except SecretNotFoundError:
            pass
        else:
            raise EnrollmentError(_ERROR)
        prepared.claim_enrollment_write(owner)
        store.set_remote_key(REMOTE_MCP_ENROLLMENT, payload, profile=profile)
        if load_enrollment(store, journal) != record:
            raise EnrollmentError(_ERROR)
        prepared.require_owned_lifetime(owner)
        return record
    except (
        IdentitySetupError,
        SetupJournalError,
        ProfileOwnershipError,
        SecretStorageUnavailableError,
        SecretNotFoundError,
        ValueError,
        OSError,
    ):
        raise EnrollmentError(_ERROR) from None
