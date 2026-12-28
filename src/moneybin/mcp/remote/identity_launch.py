"""Ordinary identity companions for an already provisioned profile."""

from __future__ import annotations

import asyncio
import json
import os
import stat
from collections.abc import Generator
from contextlib import ExitStack, contextmanager, suppress
from functools import partial
from pathlib import Path

from pydantic import SecretStr

from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.session import ChildPlan
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    ProfileOwnershipError,
    open_state_directory,
    validate_state_directory,
)


async def _wait_socket(
    owner: ProfileOwnership, path: Path, child: OwnedProcess
) -> None:
    """The guardian bounds this probe and the worker verifies the provider."""
    while True:
        owner.require_cleanup_ownership()
        child.check_running()
        try:
            info = path.lstat()
        except FileNotFoundError:
            await asyncio.sleep(0.05)
            continue
        if (
            not stat.S_ISSOCK(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise ProfileOwnershipError("Identity backend socket is not private.")
        owner.record_socket(path, expected_identity=(info.st_dev, info.st_ino))
        return


@contextmanager
def _caddy_config(
    owner: ProfileOwnership, recipe: NativeIdentityRecipe
) -> Generator[Path, None, None]:
    # The guardian releases ownership before this context exits. Retain both
    # descriptors so a replacement directory or reused inode cannot be removed.
    name = f"caddy-{owner.generation}.json"
    with ExitStack() as stack:
        directory = open_state_directory(owner.state_dir, create=False)
        stack.callback(os.close, directory)
        owner.require_cleanup_ownership()
        descriptor = os.open(
            name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=directory,
        )
        stack.callback(os.close, descriptor)
        original = os.fstat(descriptor)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", closefd=False) as stream:
                json.dump(recipe.caddy_config(), stream, allow_nan=False)
            owner.require_cleanup_ownership()
            named = os.stat(name, dir_fd=directory, follow_symlinks=False)
            if (
                not os.path.samestat(original, named)
                or named.st_nlink != 1
                or stat.S_IMODE(named.st_mode) != 0o600
                or named.st_uid != os.geteuid()
            ):
                raise ProfileOwnershipError("Identity configuration is not private.")
            yield owner.state_dir / name
        finally:
            with suppress(FileNotFoundError):
                named = os.stat(name, dir_fd=directory, follow_symlinks=False)
                if os.path.samestat(original, named):
                    os.unlink(name, dir_fd=directory)


@contextmanager
def identity_plans(
    owner: ProfileOwnership, recipe: NativeIdentityRecipe, encryption_key: SecretStr
) -> Generator[tuple[ChildPlan, ChildPlan], None, None]:
    """Prepare Pocket ID and Caddy in launch order without provisioning either."""
    owner.require_cleanup_ownership()
    if (
        not isinstance(recipe.ingress.deployment, ProfileDeployment)
        or recipe.ingress.generation != owner.generation
        or recipe.cwd != owner.state_dir
    ):
        raise ProfileOwnershipError("Identity launch does not match this deployment.")
    validate_state_directory(owner.state_dir / "identity-data")
    pocket = owner.backend_path("pocket.sock")
    identity = owner.backend_path("identity.sock")
    with _caddy_config(owner, recipe) as config:
        yield (
            ChildPlan(
                executable=recipe.pocket_path,
                arguments=recipe.pocket_argv[1:],
                cwd=recipe.cwd,
                environment=recipe.pocket_environment(encryption_key),
                healthy=partial(_wait_socket, owner, pocket),
            ),
            ChildPlan(
                executable=recipe.caddy_path,
                arguments=recipe.caddy_argv(config)[1:],
                cwd=recipe.cwd,
                environment=recipe.caddy_environment,
                healthy=partial(_wait_socket, owner, identity),
            ),
        )
