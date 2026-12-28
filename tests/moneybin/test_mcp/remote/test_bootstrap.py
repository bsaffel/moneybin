"""Native setup can pin endpoints before a real owner subject is enrolled."""

from pathlib import Path
from typing import cast

import pytest
from pydantic import ValidationError

from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.services.remote_access import models
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateError, RemoteStateStore
from tests.moneybin.test_mcp.remote.test_state import MemorySecrets

pytestmark = pytest.mark.unit


def values(tmp_path: Path) -> dict[str, object]:
    return {
        "profile_id": "alpha",
        "resource_url": "https://mb-alpha.tailtest.ts.net/mcp",
        "identity_issuer": "https://mb-alpha.tailtest.ts.net:8443",
        "state_dir": tmp_path / "alpha",
    }


def test_bootstrap_has_no_placeholder_owner_or_authority_capability(
    tmp_path: Path,
) -> None:
    bootstrap = models.ProfileBootstrap.model_validate(values(tmp_path))
    assert set(bootstrap.model_dump()) == {
        "profile_id",
        "resource_url",
        "identity_issuer",
        "state_dir",
    }
    assert not isinstance(bootstrap, ProfileDeployment)
    assert not hasattr(bootstrap, "get_secret")
    with pytest.raises(ValidationError):
        models.ProfileBootstrap.model_validate({
            **values(tmp_path),
            "owner_subject": "placeholder",
        })


def test_finalization_pins_verified_owner_and_preserves_endpoints(
    tmp_path: Path,
) -> None:
    bootstrap = models.ProfileBootstrap.model_validate(values(tmp_path))
    deployment = bootstrap.finalize(owner_subject="enrolled-owner")
    assert deployment.owner_subject == "enrolled-owner"
    assert deployment.model_dump(exclude={"owner_subject"}) == bootstrap.model_dump()
    assert len(deployment.model_dump()) == 5
    with pytest.raises(ValidationError):
        bootstrap.finalize(owner_subject=" ")


@pytest.mark.parametrize(
    "change",
    [
        {"profile_id": "../other"},
        {"resource_url": "http://wrong/mcp"},
        {"identity_issuer": "https://mb-alpha.tailtest.ts.net"},
        {"state_dir": "relative"},
    ],
)
def test_bootstrap_validates_pinned_profile_and_origins(
    tmp_path: Path, change: dict[str, object]
) -> None:
    with pytest.raises(ValidationError):
        models.ProfileBootstrap.model_validate({**values(tmp_path), **change})


async def test_bootstrap_cannot_initialize_delegation_authority(tmp_path: Path) -> None:
    bootstrap = models.ProfileBootstrap.model_validate(values(tmp_path))
    secrets = MemorySecrets()
    with pytest.raises(RemoteStateError):
        await RemoteStateStore.initialize(
            cast(ProfileDeployment, bootstrap), secrets, max_size_bytes=67108864
        )
    assert not secrets.values


def ingress(tmp_path: Path) -> TailscaleIngress:
    return TailscaleIngress(
        deployment=models.ProfileBootstrap.model_validate(values(tmp_path)),
        generation="a" * 32,
        cli_path=Path("/opt/tailscale"),
        daemon_path=Path("/opt/tailscaled"),
    )


def test_bootstrap_refuses_public_funnel_commands(tmp_path: Path) -> None:
    plan = ingress(tmp_path)
    with pytest.raises(ValueError, match="owner"):
        _ = plan.privileged_setup_argvs


def test_private_bootstrap_plans_final_issuer_without_public_routes(
    tmp_path: Path,
) -> None:
    plan = ingress(tmp_path)
    commands = plan.private_bootstrap_argvs
    assert commands[0][-2:] == ("serve", "reset")
    assert commands[1][-4:] == ("serve", "--bg", "--https=8443", "unix:pocket.sock")
    assert all("funnel" not in argv for argv in commands)
    expected = {
        "TCP": {"8443": {"HTTPS": True}},
        "Web": {
            "mb-alpha.tailtest.ts.net:8443": {
                "Handlers": {"/": {"Proxy": "unix:pocket.sock"}}
            }
        },
    }
    assert plan.expected_private_bootstrap_config() == expected
    plan.validate_private_bootstrap_config(expected)
    with pytest.raises(ValueError):
        plan.validate_private_bootstrap_config({
            **expected,
            "AllowFunnel": {"mb-alpha.tailtest.ts.net:8443": True},
        })


def test_native_identity_plan_can_prepare_without_delegated_owner(
    tmp_path: Path,
) -> None:
    recipe = NativeIdentityRecipe(
        ingress=ingress(tmp_path),
        pocket_path=Path("/opt/pocket-id"),
        caddy_path=Path("/opt/caddy"),
        actor_port=24567,
        static_assets=("/_app/immutable/start.js",),
    )
    assert recipe.cwd == tmp_path / "alpha"
    assert recipe.pocket_argv == ("/opt/pocket-id",)
