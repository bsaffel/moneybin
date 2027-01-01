"""Closed-vocabulary Literal types for the write-coordination surface.

``OperationType`` is also the label on ``DB_WRITE_LOCK_TIMEOUT_TOTAL``.
"""

from __future__ import annotations

from typing import Literal

OperationType = Literal["interactive", "migration", "transform_apply", "backup"]
"""Classifies a write-mode get_database() call for telemetry + recovery action."""

CheckpointReason = Literal[
    "post_migration",
    "post_transform",
    "pre_backup",
    "post_compact",
    "post_large_import",
]
"""Names the durable boundary that motivated a CHECKPOINT call."""
