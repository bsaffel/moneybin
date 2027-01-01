"""Native identity plans isolate provider storage and default-deny public routes."""

import json
import re
import subprocess  # noqa: S404  # Compare the standard DEVNULL constant only.
from dataclasses import replace
from pathlib import Path
from typing import Any, NoReturn

import pytest
from pydantic import SecretStr

from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.services.remote_access.models import ProfileDeployment


def _recipe(tmp_path: Path, **changes: Any) -> NativeIdentityRecipe:
    ingress = TailscaleIngress(
        deployment=ProfileDeployment(
            profile_id="synthetic-a",
            resource_url="https://node-a.tail123.ts.net/mcp",
            identity_issuer="https://node-a.tail123.ts.net:8443",
            owner_subject="synthetic-owner",
            state_dir=tmp_path / "profile-a",
        ),
        generation="a" * 32,
        cli_path=Path("/opt/tailscale"),
        daemon_path=Path("/opt/tailscaled"),
    )
    values: dict[str, Any] = {
        "ingress": ingress,
        "pocket_path": Path("/opt/pocket-id"),
        "caddy_path": Path("/opt/caddy"),
        "actor_port": 24567,
        "static_assets": ("/_app/immutable/entry/start.synthetic.js",),
        **changes,
    }
    return NativeIdentityRecipe(**values)


def _server(recipe: NativeIdentityRecipe) -> dict[str, Any]:
    return recipe.caddy_config()["apps"]["http"]["servers"]["identity"]


def _patterns(recipe: NativeIdentityRecipe) -> list[tuple[str, str]]:
    patterns: list[tuple[str, str]] = []
    for route in _server(recipe)["routes"]:
        if route["handle"][0]["handler"] != "reverse_proxy":
            continue
        expression = route["match"][0]["expression"]
        match = re.fullmatch(
            r"\{http.request.orig_method\} == '([A-Z]+)' && "
            r"\{http.request.orig_uri\}\.matches\(r'(.*)'\)",
            expression,
        )
        assert match is not None
        patterns.append((match[1], match[2]))
    return patterns


def test_caddy_matcher_uses_the_native_json_string_interface(tmp_path: Path) -> None:
    expressions = [
        matcher["expression"]
        for route in _server(_recipe(tmp_path))["routes"]
        for matcher in route.get("match", [])
        if "expression" in matcher
    ]
    assert expressions
    assert all(isinstance(expression, str) for expression in expressions)


def test_pocket_native_environment_is_private_and_secret_free_in_argv(
    tmp_path: Path,
) -> None:
    recipe = _recipe(tmp_path)
    key = SecretStr("synthetic-encryption-key-for-tests-only")
    env = recipe.pocket_environment(key)
    assert recipe.cwd == tmp_path / "profile-a"
    assert recipe.pocket_argv == ("/opt/pocket-id",)
    assert env["UNIX_SOCKET"] == "pocket.sock"
    assert env["UNIX_SOCKET_MODE"] == "0600"
    assert env["APP_URL"] == "https://node-a.tail123.ts.net:8443"
    assert env["APP_NAME"] == "MoneyBin"
    assert env["ALLOW_USER_SIGNUPS"] == "disabled"
    assert env["ENCRYPTION_KEY"] == key.get_secret_value()
    assert env["DB_CONNECTION_STRING"] == "identity-data"
    assert env["CACHE_PATH"] == "identity-data/cache"
    assert env["UPLOAD_PATH"] == "identity-data/uploads"
    assert env["CLUSTER_ADDRESS"] == "127.0.0.1"
    assert env["CLUSTER_PORT"] == "24567"
    assert env["FRANCIS_RUNTIME_ADDRESS"] == "embedded"
    assert env["HA_ENABLED"] == "false"
    assert {"ACTORS_HOST", "ACTORS_PORT", "GEOLITE_DB_PATH"}.isdisjoint(env)
    assert env["TRUST_PROXY"] == "false"
    assert env["WEBAUTHN_USER_VERIFICATION"] == "required"
    assert env["ALLOW_INSECURE_CALLBACK_URLS"] == "false"
    assert "STATIC_API_KEY" not in env
    assert recipe.output_stdio == (subprocess.DEVNULL, subprocess.DEVNULL)
    assert key.get_secret_value() not in repr(recipe)
    assert key.get_secret_value() not in json.dumps(recipe.caddy_config())
    assert not recipe.cwd.exists()


def test_pocket_uses_packaged_branding_on_bootstrap_and_restart(tmp_path: Path) -> None:
    recipe = _recipe(tmp_path)
    key = SecretStr("synthetic-encryption-key")
    setup = recipe.private_bootstrap_environment(key, SecretStr("synthetic-api-key"))
    ordinary = recipe.pocket_environment(key)
    assert setup == {**ordinary, "STATIC_API_KEY": "synthetic-api-key"}
    assert ordinary == _recipe(tmp_path).pocket_environment(key)
    assert ordinary["UI_CONFIG_DISABLED"] == "true"
    assert json.loads(ordinary["APPEARANCE"]) == {"primary": "#2E7D74"}
    root = Path(__file__).resolve().parents[4]
    for mode in ("light", "dark"):
        path = Path(ordinary[f"LOGO_{mode.upper()}_PATH"])
        assert path.is_absolute() and path.is_relative_to(root / "src/moneybin")
        assert (
            path.read_bytes()
            == (root / "docs/assets" / f"moneybin-logo-on-{mode}.svg").read_bytes()
        )
    favicon = Path(ordinary["FAVICON_PATH"])
    assert favicon.is_absolute() and favicon.is_relative_to(root / "src/moneybin")
    assert 'viewBox="0 0 48 48"' in favicon.read_text()
    assert not recipe.cwd.exists()


def test_two_profiles_keep_embedded_actor_ports_and_storage_separate(
    tmp_path: Path,
) -> None:
    first = _recipe(tmp_path)
    second = replace(
        first,
        actor_port=24568,
        ingress=replace(
            first.ingress,
            generation="b" * 32,
            deployment=ProfileDeployment(
                profile_id="synthetic-b",
                resource_url="https://node-b.tail123.ts.net/mcp",
                identity_issuer="https://node-b.tail123.ts.net:8443",
                owner_subject="synthetic-owner-b",
                state_dir=tmp_path / "profile-b",
            ),
        ),
    )
    encryption = SecretStr("synthetic-encryption-key-for-tests-only")
    first_env = first.pocket_environment(encryption)
    second_env = second.pocket_environment(encryption)
    assert (first_env["CLUSTER_PORT"], second_env["CLUSTER_PORT"]) == ("24567", "24568")
    assert first_env["CLUSTER_ADDRESS"] == second_env["CLUSTER_ADDRESS"] == "127.0.0.1"
    assert (
        first_env["FRANCIS_RUNTIME_ADDRESS"]
        == second_env["FRANCIS_RUNTIME_ADDRESS"]
        == "embedded"
    )
    for name, relative in (
        ("DB_CONNECTION_STRING", "identity-data"),
        ("CACHE_PATH", "identity-data/cache"),
        ("UPLOAD_PATH", "identity-data/uploads"),
    ):
        assert first.cwd / first_env[name] == tmp_path / "profile-a" / relative
        assert second.cwd / second_env[name] == tmp_path / "profile-b" / relative
        assert first.cwd / first_env[name] != second.cwd / second_env[name]
    assert not first.cwd.exists()
    assert not second.cwd.exists()


def test_environment_generation_never_opens_storage_or_launches_processes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    recipe = _recipe(tmp_path)
    encryption = SecretStr("synthetic-encryption-key-for-tests-only")
    bootstrap = SecretStr("synthetic-bootstrap-key-for-tests-only")

    def forbidden(*args: Any, **kwargs: Any) -> NoReturn:
        raise AssertionError("Pure environment generation attempted IO")

    with monkeypatch.context() as patch:
        patch.setattr("builtins.open", forbidden)
        patch.setattr("os.open", forbidden)
        patch.setattr("os.mkdir", forbidden)
        patch.setattr(Path, "open", forbidden)
        patch.setattr(Path, "mkdir", forbidden)
        patch.setattr(subprocess, "Popen", forbidden)
        patch.setattr(subprocess, "run", forbidden)
        ordinary = recipe.pocket_environment(encryption)
        private = recipe.private_bootstrap_environment(encryption, bootstrap)
    assert ordinary["DB_CONNECTION_STRING"] == "identity-data"
    assert private == {**ordinary, "STATIC_API_KEY": bootstrap.get_secret_value()}
    assert not recipe.cwd.exists()


def test_private_bootstrap_key_is_not_retained_for_ordinary_launch(
    tmp_path: Path,
) -> None:
    recipe = _recipe(tmp_path)
    encryption = SecretStr("synthetic-encryption-key-for-tests-only")
    bootstrap = SecretStr("synthetic-bootstrap-key-for-tests-only")
    env = recipe.private_bootstrap_environment(encryption, bootstrap)
    assert env["STATIC_API_KEY"] == bootstrap.get_secret_value()
    assert "STATIC_API_KEY" not in recipe.pocket_environment(encryption)
    assert bootstrap.get_secret_value() not in repr(recipe)


@pytest.mark.parametrize("secret", ["", "short", "a" * 32 + "\x00"])
def test_rejects_unusable_environment_secrets(tmp_path: Path, secret: str) -> None:
    with pytest.raises(ValueError):
        _recipe(tmp_path).pocket_environment(SecretStr(secret))


@pytest.mark.parametrize(
    "changes",
    [
        {"actor_port": 0},
        {"actor_port": True},
        {"actor_port": 65536},
        {"pocket_path": Path("pocket-id")},
        {"caddy_path": Path("/opt/../caddy")},
        {"static_assets": ()},
        {"static_assets": ("/api/users",)},
        {"static_assets": ("/_app/immutable/../setup",)},
        {"static_assets": ("/_app/immutable/a//b.js",)},
        {"static_assets": ("/_app/immutable/a.js?query",)},
        {"static_assets": ("/_app/immutable/a%2fadmin.js",)},
    ],
)
def test_rejects_unsafe_native_configuration(
    tmp_path: Path, changes: dict[str, Any]
) -> None:
    with pytest.raises(ValueError):
        _recipe(tmp_path, **changes)


@pytest.mark.parametrize(
    "method,path,allowed",
    [
        ("GET", "/authorize?state=a%25%2F..&state=b", True),
        ("POST", "/authorize", True),
        ("GET", "/interaction", True),
        ("GET", "/api/webauthn/login/start", True),
        ("POST", "/api/webauthn/login/finish", True),
        ("POST", "/api/webauthn/reauthenticate", True),
        ("POST", "/api/oidc/token", True),
        ("GET", "/api/oidc/interactions/12345678-1234-4123-8123-123456789abc", True),
        (
            "POST",
            "/api/oidc/interactions/12345678-1234-4123-8123-123456789abc/complete",
            True,
        ),
        ("HEAD", "/api/application-images/background", True),
        ("GET", "/api/application-assets/logo?default=false", True),
        ("GET", "/api/application-assets/logo?light=false&default=false", True),
        ("GET", "/api/application-assets/favicon", True),
        ("GET", "/api/application-images/logo", False),
        ("GET", "/api/application-images/favicon", False),
        ("GET", "/api/application-assets/email", False),
        ("GET", "/api/admin/application-assets/logo", False),
        ("PUT", "/api/admin/application-assets/favicon", False),
        ("POST", "/api/application-assets/logo", False),
        ("GET", "/_app/immutable/entry/start.synthetic.js", True),
        ("GET", "/_app/immutable/unknown.js", False),
        ("HEAD", "/api/webauthn/register/start", False),
        ("GET", "/setup", False),
        ("GET", "/settings", False),
        ("GET", "/api/application-configuration/all", False),
        ("POST", "/api/signup/setup", False),
        ("GET", "/metrics", False),
        ("GET", "/api/oidc/clients", False),
        ("GET", "/healthz", False),
        ("GET", "/api/%75sers/me", False),
        ("GET", "/api//users/me", False),
        ("GET", "/api/./users/me", False),
        ("GET", "/AUTHORIZE", False),
        ("GET", "/api/users/me/", False),
        ("PUT", "/api/users/me", False),
        ("OPTIONS", "/api/oidc/token", False),
    ],
)
def test_emitted_raw_target_allowlist(
    tmp_path: Path, method: str, path: str, allowed: bool
) -> None:
    matches = any(
        method == candidate and re.fullmatch(pattern, path) is not None
        for candidate, pattern in _patterns(_recipe(tmp_path))
    )
    assert matches is allowed


def test_caddy_uses_only_private_uds_and_canonical_forwarding(tmp_path: Path) -> None:
    recipe = _recipe(tmp_path)
    config = recipe.caddy_config()
    assert config["admin"] == {"disabled": True, "config": {"persist": False}}
    assert config["logging"]["logs"]["default"]["writer"] == {"output": "discard"}
    server = _server(recipe)
    assert server["listen"] == ["unix/identity.sock|0600"]
    assert server["automatic_https"] == {"disable": True}
    routes = server["routes"]
    assert routes[0]["handle"][0]["status_code"] == 421
    assert routes[0]["match"][0]["expression"] == (
        "{http.request.hostport} != 'node-a.tail123.ts.net:8443'"
    )
    proxies = [
        route["handle"][0]
        for route in routes
        if route["handle"][0]["handler"] == "reverse_proxy"
    ]
    assert len(proxies) == 3
    for proxy in proxies:
        assert proxy["upstreams"] == [{"dial": "unix/pocket.sock"}]
        assert proxy["headers"]["request"] == {
            "set": {
                "Host": ["node-a.tail123.ts.net:8443"],
                "X-Forwarded-Host": ["node-a.tail123.ts.net:8443"],
                "X-Forwarded-Proto": ["https"],
            }
        }
    assert routes[-1]["handle"][0]["status_code"] == 404
    assert recipe.caddy_argv(recipe.cwd / "identity.json") == (
        "/opt/caddy",
        "run",
        "--config",
        str(recipe.cwd / "identity.json"),
    )
    with pytest.raises(ValueError):
        recipe.caddy_argv(tmp_path / "other.json")
