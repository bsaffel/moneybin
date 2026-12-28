"""Finite profile and verified-grant admission without forwarding-header keys."""

from unittest.mock import patch

import pytest

from moneybin.config import RemoteMCPConfig


async def test_anonymous_bucket_uses_one_profile_budget_and_refills() -> None:
    from moneybin.mcp.remote.limits import RemoteLimits

    with patch(
        "fastmcp.server.middleware.rate_limiting.time.monotonic", return_value=0
    ):
        limits = RemoteLimits(RemoteMCPConfig(anonymous_burst=2))
        assert await limits.anonymous()
        assert await limits.anonymous()
        assert not await limits.anonymous()
    with patch(
        "fastmcp.server.middleware.rate_limiting.time.monotonic", return_value=3
    ):
        assert await limits.anonymous()


async def test_protected_buckets_are_per_grant_and_profile_concurrency_is_shared() -> (
    None
):
    from moneybin.mcp.remote.limits import RemoteLimitError, RemoteLimits

    limits = RemoteLimits(
        RemoteMCPConfig(protected_burst=1, max_concurrent_operations=1)
    )
    await limits.acquire("verified-a")
    with pytest.raises(RemoteLimitError, match="concurrency"):
        await limits.acquire("verified-b")
    limits.release()
    with pytest.raises(RemoteLimitError, match="rate"):
        await limits.acquire("verified-a")
    await limits.acquire("verified-b")
    limits.release()


async def test_active_bucket_budget_is_bounded_without_resetting_depleted_grants() -> (
    None
):
    from moneybin.mcp.remote.limits import RemoteLimitError, RemoteLimits

    with patch("moneybin.mcp.remote.limits._MAX_TRACKED_GRANTS", 2):
        limits = RemoteLimits(RemoteMCPConfig(protected_burst=1))
        with (
            patch(
                "fastmcp.server.middleware.rate_limiting.time.monotonic", return_value=0
            ),
            patch("moneybin.mcp.remote.limits.time.monotonic", return_value=0),
        ):
            for grant in ("a", "b"):
                await limits.acquire(grant)
                limits.release()
            with pytest.raises(RemoteLimitError, match="capacity"):
                await limits.acquire("c")
            with pytest.raises(RemoteLimitError, match="rate"):
                await limits.acquire("a")
        with (
            patch(
                "fastmcp.server.middleware.rate_limiting.time.monotonic",
                return_value=61,
            ),
            patch("moneybin.mcp.remote.limits.time.monotonic", return_value=61),
        ):
            await limits.acquire("c")
            limits.release()


def test_release_cannot_silently_corrupt_concurrency_count() -> None:
    from moneybin.mcp.remote.limits import RemoteLimits

    with pytest.raises(RuntimeError, match="admission"):
        RemoteLimits(RemoteMCPConfig()).release()


async def test_default_bucket_cap_is_finite_at_one_thousand_grants() -> None:
    from moneybin.mcp.remote.limits import RemoteLimitError, RemoteLimits

    with (
        patch("fastmcp.server.middleware.rate_limiting.time.monotonic", return_value=0),
        patch("moneybin.mcp.remote.limits.time.monotonic", return_value=0),
    ):
        limits = RemoteLimits(RemoteMCPConfig(protected_burst=1))
        for number in range(1000):
            await limits.acquire(f"synthetic-{number}")
            limits.release()
        with pytest.raises(RemoteLimitError, match="capacity"):
            await limits.acquire("overflow-synthetic")
        with pytest.raises(RemoteLimitError, match="rate"):
            await limits.acquire("synthetic-0")
