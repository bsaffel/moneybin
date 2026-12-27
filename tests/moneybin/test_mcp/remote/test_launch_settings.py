"""Synthetic launch-only settings across the private guardian and worker transports."""

import json
import os
import plistlib
import subprocess  # noqa: S404  # clean interpreter fixtures
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from moneybin.mcp.remote.guardian_job import GuardianRequest
from moneybin.mcp.remote.native_session import native_request
from moneybin.mcp.remote.worker import (
    WorkerUnavailableError,
    _settings_for_launch,  # pyright: ignore[reportPrivateUsage]  # actual worker settings boundary
    _WorkerLaunch,  # pyright: ignore[reportPrivateUsage]  # private wire format
)
from moneybin.services.remote_access.launch_gate import (
    ProfileLaunchError,
    profile_launch,
)
from tests.moneybin.test_services.test_remote_launch_gate import saved_profile

_GUARDIAN = """
import asyncio, sys
from moneybin.mcp.remote.guardian_job import GuardianRequest
from moneybin.mcp.remote.session import profile_session
from moneybin.mcp.remote.worker import _WorkerLaunch
request = GuardianRequest.model_validate_json(sys.stdin.read())
spec = request.spec
class Admitted(Exception): pass
def build(launch):
    launch.require(launch.owner, spec.deployment, spec.config, spec.database_path)
    assert launch.settings.mcp.remote == spec.config
    assert launch.settings.database.path == spec.database_path
    print(_WorkerLaunch(spec=spec, moneybin_home=launch.moneybin_home).model_dump_json())
    raise Admitted
async def check():
    try:
        async with profile_session(spec.deployment.profile_id, spec, build, startup_timeout=5):
            raise AssertionError
    except Admitted:
        pass
asyncio.run(check())
"""
_WORKER = """
import sys
from moneybin.mcp.remote.worker import _WorkerLaunch, _settings_for_launch
launch = _WorkerLaunch.model_validate_json(sys.stdin.read())
fresh = _settings_for_launch(launch)
assert fresh.mcp.remote == launch.spec.config
assert fresh.database.path == launch.spec.database_path
"""


@pytest.mark.parametrize("slash", [False, True])
@pytest.mark.parametrize("source", ["saved", "nested", "json", "mixed"])
def test_clean_guardian_and_worker_replay_only_requested_fields(
    tmp_path: Path, source: str, slash: bool
) -> None:
    home = tmp_path / "home"
    profile, deployment, _, database = saved_profile(
        home, tmp_path / "state", enabled=True if source == "saved" else None
    )
    path = home / "profiles" / profile / "config.yaml"
    env = {"MONEYBIN_HOME": str(home), "UNRELATED_SECRET": "never-forward"}
    if source != "saved":
        database = home / "temporary.duckdb"
        if source == "nested":
            env.update(
                moneybin_mcp__remote__enabled="true",
                MONEYBIN_MCP__REMOTE__ACCESS_TOKEN_SECONDS=str(60),
                MONEYBIN_DATABASE__PATH=str(database),
            )
        else:
            env.update(
                MONEYBIN_MCP='{"remote":{"enabled":true,"access_token_seconds":60}}',
                MONEYBIN_DATABASE=json.dumps({
                    "path": str(database),
                    "backup_path": "never-forward",
                }),
            )
            if source == "mixed":
                env["MONEYBIN_MCP__REMOTE__ACCESS_TOKEN_SECONDS"] = str(45)
    if slash:
        issuer = deployment.identity_issuer
        if source == "saved":
            path.write_text(path.read_text().replace(issuer, issuer + "/"))
        elif source == "nested":
            env["MONEYBIN_MCP__REMOTE__IDENTITY_ISSUER"] = issuer + "/"
        else:
            overrides = json.loads(env["MONEYBIN_MCP"])
            overrides["remote"]["identity_issuer"] = issuer + "/"
            env["MONEYBIN_MCP"] = json.dumps(overrides)
    before = path.read_bytes()
    with patch.dict(os.environ, env, clear=True):
        request = native_request(profile)
    assert request.spec.deployment.identity_digest == deployment.identity_digest
    assert request.spec.config.identity_issuer == deployment.identity_issuer
    assert request.spec.database_path == database
    assert request.spec.config.access_token_seconds == {"mixed": 45, "saved": 300}.get(
        source, 60
    )
    plist = plistlib.loads(
        request.plist(Path("/synthetic/guardian"), Path("/synthetic/socket"))
    )
    assert plist["EnvironmentVariables"] == {"MONEYBIN_HOME": str(home)}
    payload = request.model_dump_json()
    stages: tuple[tuple[str, dict[str, str]], ...] = (
        (_GUARDIAN, plist["EnvironmentVariables"]),
        (_WORKER, {}),
    )
    for script, environment in stages:
        assert "never-forward" not in payload
        payload = subprocess.run(  # noqa: S603  # fixed isolated interpreter and synthetic input
            [sys.executable, "-I", "-c", script],
            env=environment,
            input=payload,
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        ).stdout
    assert before == path.read_bytes()
    assert not database.exists()


@pytest.mark.parametrize("change", ["disable", "database", "duration"])
def test_launch_only_enable_cannot_mask_saved_changes(
    tmp_path: Path, change: str
) -> None:
    home = tmp_path / "home"
    profile, deployment, _, database = saved_profile(
        home, tmp_path / "state", enabled=None
    )
    with patch.dict(os.environ, {"MONEYBIN_HOME": str(home)}, clear=True):
        with patch.dict(os.environ, {"MONEYBIN_MCP__REMOTE__ENABLED": "true"}):
            spec = native_request(profile).spec
        path = home / "profiles" / profile / "config.yaml"
        original = path.read_text()
        with profile_launch(
            profile, deployment, spec.config, database, launch_fields=spec.launch_fields
        ) as launch:
            if change == "disable":
                saved_profile(home, deployment.state_dir, enabled=False)
            elif change == "database":
                path.write_text(
                    original.replace(str(database), str(home / "changed.duckdb"))
                )
            else:
                path.write_text(
                    original.replace(
                        "access_token_seconds: 300", "access_token_seconds: 60"
                    )
                )
            with pytest.raises(ProfileLaunchError):
                launch.require(launch.owner, deployment, spec.config, database)
            with pytest.raises(WorkerUnavailableError):
                _settings_for_launch(_WorkerLaunch(spec=spec, moneybin_home=home))
        with (
            pytest.raises(ProfileLaunchError),
            profile_launch(
                profile,
                deployment,
                spec.config,
                database,
                launch_fields=spec.launch_fields,
            ),
        ):
            pytest.fail("stale launch admitted")


@pytest.mark.parametrize(
    "fields", [["database.backup_path"], ["__dict__"], ["enabled", "enabled"]]
)
def test_request_rejects_noncanonical_or_unknown_fields(
    tmp_path: Path, fields: list[str]
) -> None:
    profile, *_ = saved_profile(tmp_path, tmp_path / "state")
    with patch.dict(os.environ, {"MONEYBIN_HOME": str(tmp_path)}, clear=True):
        request = native_request(profile)
    wire = json.loads(request.model_dump_json())
    wire["spec"]["launch_fields"] = fields
    with pytest.raises(ValueError):
        GuardianRequest.model_validate_json(json.dumps(wire))


@pytest.mark.parametrize(
    "field,value",
    [("MCP__REMOTE__ENABLED", "false"), ("DATABASE__PATH", "/other.duckdb")],
)
def test_local_admission_checks_actual_process_values(
    tmp_path: Path, field: str, value: str
) -> None:
    profile, deployment, config, database = saved_profile(tmp_path, tmp_path / "state")
    with patch.dict(
        os.environ,
        {"MONEYBIN_HOME": str(tmp_path), "MONEYBIN_" + field: value},
        clear=True,
    ):
        with (
            pytest.raises(ProfileLaunchError),
            profile_launch(profile, deployment, config, database),
        ):
            pytest.fail("local settings were replaced by stale spec")
