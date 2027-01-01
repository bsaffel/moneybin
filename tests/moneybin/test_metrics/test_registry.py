"""Synthetic encryption measurements must not identify a profile or payload."""

import pytest
from prometheus_client import REGISTRY

from moneybin.connectors.sync_encryption_models import DeliveryLimits
from moneybin.metrics.registry import METRIC_DOMAINS
from moneybin.privacy.sync_crypto import (
    SyncCryptoError,
    decrypt_fragment,
    generate_identity,
)


@pytest.mark.unit
def test_encryption_metrics_are_bounded() -> None:
    labels = {"outcome": "failed"}
    name = "moneybin_sync_decryption_duration_seconds"
    before = REGISTRY.get_sample_value(name + "_count", labels) or 0
    with pytest.raises(SyncCryptoError):
        decrypt_fragment(b"synthetic-private", generate_identity(), DeliveryLimits())
    assert REGISTRY.get_sample_value(name + "_count", labels) == before + 1
    assert METRIC_DOMAINS[name] == "Sync"
